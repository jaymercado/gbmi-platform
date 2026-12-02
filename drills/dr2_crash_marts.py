"""Drill DR2, mart half: a dbt process is killed during the swap of a partition (blueprint 9.8;
week 4 plan 3.3 and WP-10 step 6).

Fault: the dbt process which builds one news fact is killed with SIGKILL, once before the swap
of the partition and once after the swap. The materialisation holds the build at the point with
a query which sleeps (the variable partition_replace_hold). The drill finds the query in the
list of the running queries, kills the process and ends the query.

Recovery: the next run of marts_build. A run which is cut records nothing, so the day is still
stale, and the next run plans the day again without a parameter.

Checked for the fact fct_news_org_mention and one day:

1. Killed before the swap: the mart shows the partition of the build before and nothing of the
   new build. The new rows wait in the staging table of the killed build.
2. Killed after the swap: the partition holds the rows of the new build. The watermark still
   names the build before, and the planned build has no result.
3. In both cases the next run of marts_build lists the day by itself and ends with the rows and
   the content digest of the undisturbed build.

Without an option the drill takes the recorded day of the demo stack, after ``make demo``.
With ``--day YYYY-MM-DD`` the drill takes a real day of the stack.
"""

from __future__ import annotations

import argparse
import json
import signal
import subprocess
import tempfile
import time
import uuid
from datetime import date
from pathlib import Path
from typing import Any

from clickhouse_connect.driver.client import Client

from drills.common import Drill
from drills.marts import RECORDED_HOUR, RefusedError, Stack, clock_of, stack, target_day
from gbmi.ops.watermarks import PLANNED
from gbmi.warehouse.build import plan_task
from gbmi.warehouse.marts import MARTS_DATABASE
from tests.e2e.airflow import DagRunError

MODEL = "fct_news_org_mention"
POINTS = ("before_swap", "after_swap")
KILLED = -signal.SIGKILL
#: The longest hold of a build, in seconds: the drill kills the process long before.
HOLD_SECONDS = 240
GBMI = "/opt/venvs/gbmi/bin/gbmi"
DBT = "/opt/venvs/dbt/bin/dbt"
PROJECT = Path(__file__).resolve().parents[1] / "dbt"


def make_stale(day: date, recorded: bool) -> subprocess.CompletedProcess[str]:
    """One more silver build of the day, with the same files: silver holds a newer version of
    the day than the watermark of the fact names."""
    if recorded:
        build = ["build-hour", "--hour", RECORDED_HOUR, "--feed", "gkg", "--as-of", clock_of(day)]
    else:
        build = ["build-day", "--day", day.isoformat(), "--feed", "gkg"]
    return subprocess.run(
        [GBMI, "silver", *build], capture_output=True, text=True, check=False, timeout=3600
    )


def start_dbt(planned: dict[str, Any], point: str, work: Path) -> subprocess.Popen[bytes]:
    """dbt for the one fact, as a process of the drill, with the variables of the plan and the
    hold at the point."""
    variables = {
        "silver_snapshot_ids": planned["snapshot_ids"],
        "pipeline_version": planned["pipeline_version"],
        "model_partitions": planned["model_partitions"],
        "match_version": planned["match_version"],
        "partition_replace_hold": {"model": MODEL, "point": point, "seconds": HOLD_SECONDS},
    }
    command = [
        DBT,
        "run",
        "--select",
        MODEL,
        "--project-dir",
        str(PROJECT),
        "--profiles-dir",
        str(PROJECT / "profiles"),
        "--target-path",
        str(work / "target"),
        "--vars",
        json.dumps(variables),
    ]
    log = (work / "dbt.log").open("wb")
    return subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)


def hold_query(admin: Client, point: str) -> str | None:
    """The identifier of the query which holds the build at the point, when the query runs."""
    rows = admin.query(
        "SELECT query_id FROM system.processes WHERE query LIKE %(marker)s "
        "AND query NOT LIKE '%%system.processes%%'",
        parameters={"marker": f"%gbmi partition_replace hold: {MODEL} {point}%"},
    ).result_rows
    return str(rows[0][0]) if rows else None


def kill_at(admin: Client, process: subprocess.Popen[bytes], point: str) -> int | None:
    """Wait until the build holds at the point, kill the process and end the hold query.

    Returns the exit code of the killed process; None when the build never reached the point.
    """
    deadline = time.monotonic() + HOLD_SECONDS - 30
    query_id = None
    while query_id is None and time.monotonic() < deadline and process.poll() is None:
        query_id = hold_query(admin, point)
        if query_id is None:
            time.sleep(0.5)
    process.kill()
    code = process.wait(timeout=60)
    if query_id is None:
        return None
    admin.command(f"KILL QUERY WHERE query_id = '{query_id}' SYNC")
    return code


def staging_tables(admin: Client) -> dict[str, int]:
    """The staging tables which a build of the fact left behind, with their rows."""
    rows = admin.query(
        "SELECT name, total_rows FROM system.tables WHERE database = %(database)s "
        "AND startsWith(name, %(prefix)s)",
        parameters={"database": MARTS_DATABASE, "prefix": f"{MODEL}__dbt_new_data_"},
    ).result_rows
    return {str(name): int(total or 0) for name, total in rows}


def state(services: Stack, partition: str) -> dict[str, Any]:
    """What the mart and the ledger hold for the partition of the fact."""
    content = services.content(MODEL, partition)
    return {
        "invocations": services.invocations(MODEL, partition),
        "rows": content.rows,
        "digest": content.digest,
        "watermark": services.watermark(MODEL, partition),
    }


def one_point(
    drill: Drill, services: Stack, day: date, recorded: bool, point: str
) -> dict[str, Any]:
    partition = day.isoformat()
    before = state(services, partition)
    reference = before["watermark"]
    facts: dict[str, Any] = {"before": before}
    if not drill.check(
        "the partition of the day equals the build which its watermark names",
        reference is not None
        and (before["rows"], before["digest"]) == (reference["rows"], reference["digest"])
        and len(before["invocations"]) == 1,
        before,
    ):
        return facts

    drill.step(f"{point}: silver gets a new version of the day, and a run plans the day")
    silver = make_stale(day, recorded)
    drill.check(
        "the silver build ended with exit code 0", silver.returncode == 0, silver.stderr[-400:]
    )
    run_id = f"drill-dr2-{point}-{uuid.uuid4().hex[:8]}"
    planned = plan_task(mode="hourly", as_of=clock_of(day), run_id=run_id)
    drill.check(
        "the plan lists the day for the fact",
        partition in planned["model_partitions"][MODEL],
        planned["model_partitions"][MODEL],
    )

    drill.step(f"{point}: dbt builds the fact and is killed at the point")
    with tempfile.TemporaryDirectory(prefix="gbmi-dr2-") as work:
        process = start_dbt(planned, point, Path(work))
        code = kill_at(services.admin, process, point)
        tail = (Path(work) / "dbt.log").read_text(encoding="utf-8", errors="replace")[-600:]
    drill.check("the build held at the point and was killed with SIGKILL", code == KILLED, tail)
    cut = state(services, partition)
    left = staging_tables(services.admin)
    facts.update({"after_the_kill": cut, "staging_tables": left})
    if point == "before_swap":
        drill.check(
            "the mart shows the partition of the build before, and nothing of the new build",
            (cut["invocations"], cut["rows"], cut["digest"])
            == (before["invocations"], before["rows"], before["digest"]),
            cut,
        )
        drill.check(
            "the new rows wait in the staging table of the killed build",
            list(left.values()) == [before["rows"]],
            left,
        )
    else:
        drill.check(
            "the partition holds the rows of the new build: the same rows and content digest",
            len(cut["invocations"]) == 1
            and cut["invocations"] != before["invocations"]
            and (cut["rows"], cut["digest"]) == (before["rows"], before["digest"]),
            cut,
        )
    drill.check("the watermark still names the build before", cut["watermark"] == reference, cut)
    cut_build = services.builds(run_id).get((MODEL, partition))
    drill.check(
        "the planned build has no result",
        cut_build is not None and cut_build.status == PLANNED,
        None if cut_build is None else cut_build.status,
    )
    for name in left:
        services.admin.command(f"DROP TABLE IF EXISTS {MARTS_DATABASE}.{name}")

    drill.step(f"{point}: the next run of marts_build")
    try:
        run, plan = services.run_marts({"mode": "hourly", "as_of": clock_of(day)})
    except DagRunError as error:
        drill.check("the next run of marts_build ended with success", False, str(error)[-600:])
        return facts
    drill.check("the run lists the day by itself", partition in plan["days"], plan["days"])
    after = state(services, partition)
    facts.update(
        {"next_run": {"run_id": run.run_id, "seconds": round(run.seconds)}, "after": after}
    )
    drill.check(
        "the watermark names a new build with the rows and the digest of the undisturbed build",
        after["watermark"] is not None
        and after["watermark"]["mart_build_id"] > reference["mart_build_id"]
        and (after["watermark"]["rows"], after["watermark"]["digest"])
        == (reference["rows"], reference["digest"]),
        after["watermark"],
    )
    drill.check(
        "the mart holds the partition of the run, with the same rows and content digest",
        len(after["invocations"]) == 1
        and after["invocations"] != cut["invocations"]
        and (after["rows"], after["digest"]) == (reference["rows"], reference["digest"]),
        after,
    )
    return facts


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--day", help="a UTC day of the stack, YYYY-MM-DD; default: the demo day")
    arguments = parser.parse_args()
    try:
        day = target_day(arguments.day)
    except RefusedError as refusal:
        print(f"DR2, mart half: refused: {refusal}")
        return 2
    drill = Drill("DR2", f"a dbt process killed during the swap of {MODEL} {day} is repaired")
    facts: dict[str, Any] = {"day": day.isoformat(), "model": MODEL}
    with stack() as services:
        for point in POINTS:
            facts[point] = one_point(drill, services, day, arguments.day is None, point)
    return drill.finish(facts)


if __name__ == "__main__":
    raise SystemExit(main())
