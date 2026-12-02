"""One run of marts_build on the working stack, measured (week 4 plan, WP-12 step 2).

The script starts one run of the DAG through the API of Airflow and waits for the end, or
reads a run which has ended (--run-id). The script writes one JSON document: the seconds of
the run, the days and the partitions of the plan, the rows of each recorded mart, the tasks
which took the longest, and the queries of the dbt user with the most memory in the time of
the run. The peak memory of each container comes from a second tool, which samples
``docker stats`` on the laptop while the script runs:

    python benchmarks/p0_memory_probe/docker_stats.py watch --label run-1 --out memory.json -- \\
        make toolbox CMD="python -m benchmarks.p3_marts.run_build --mode daily --out run.json"

The script reads counts and the statements of the models only: no row of a mart is printed.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from benchmarks.p3_marts.mart_sizes import admin
from tests.e2e.airflow import PAGE_SIZE, AirflowClient

DAG = "marts_build"
#: A run of ten real days takes longer than a run on the recorded hour of the demo.
TIMEOUT = 5400
#: The model of a statement, from the comment which dbt puts in front of every statement.
MODEL = 'extract(query, \'"node_id": "[a-z_]+\\\\.[a-z_]+\\\\.([A-Za-z0-9_]+)\')'
STATEMENT = (
    "substring(replaceRegexpAll(replaceRegexpOne(query, '^\\\\s*/\\\\*.*?\\\\*/', ''), "
    "'\\\\s+', ' '), 1, 120)"
)


class Runs(AirflowClient):
    """The client of the end-to-end tests, with two readings of a run which has ended."""

    def details(self, run_id: str) -> dict[str, Any]:
        details: dict[str, Any] = self._get(f"/dags/{DAG}/dagRuns/{run_id}")
        return details

    def task_seconds(self, run_id: str) -> dict[str, float]:
        """The seconds of each successful task of a run."""
        seconds: dict[str, float] = {}
        read = 0
        while True:
            page = self._get(
                f"/dags/{DAG}/dagRuns/{run_id}/taskInstances", limit=PAGE_SIZE, offset=read
            )
            instances = page["task_instances"]
            seconds.update(
                {
                    item["task_id"]: round(float(item["duration"] or 0), 1)
                    for item in instances
                    if item["state"] == "success"
                }
            )
            read += len(instances)
            if not instances or read >= int(page.get("total_entries", read)):
                return seconds


def queries(started: datetime, ended: datetime, top: int = 5) -> dict[str, Any]:
    """The statements of the dbt user in the time of a run: the number, and the ones with the
    most memory."""
    client = admin()
    window = (
        "type = 'QueryFinish' AND user = 'dbt' AND event_time >= toDateTime(%(first)s) "
        "AND event_time <= toDateTime(%(last)s)"
    )
    bounds = {"first": int(started.timestamp()), "last": int(ended.timestamp()) + 1}
    try:
        client.command("SYSTEM FLUSH LOGS")
        count, memory, seconds = client.query(
            "SELECT count(), max(memory_usage), sum(query_duration_ms) / 1000 "
            f"FROM system.query_log WHERE {window}",
            parameters=bounds,
        ).result_rows[0]
        rows = client.query(
            f"SELECT {MODEL}, query_kind, memory_usage, query_duration_ms, read_rows, "
            f"read_bytes, written_rows, {STATEMENT} "
            f"FROM system.query_log WHERE {window} ORDER BY memory_usage DESC LIMIT %(top)s",
            parameters={**bounds, "top": top},
        ).result_rows
        errors = client.query(
            "SELECT count() FROM system.query_log WHERE user = 'dbt' "
            "AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') "
            "AND event_time >= toDateTime(%(first)s) AND event_time <= toDateTime(%(last)s)",
            parameters=bounds,
        ).result_rows[0][0]
    finally:
        client.close()
    return {
        "statements": int(count),
        "statements_with_an_error": int(errors),
        "seconds_of_all_statements": round(float(seconds), 1),
        "largest_memory_mib": round(int(memory) / 1048576, 1),
        "with_the_most_memory": [
            {
                "model": model,
                "kind": kind,
                "memory_mib": round(int(used) / 1048576, 1),
                "seconds": round(int(duration) / 1000, 1),
                "read_rows": int(read_rows),
                "read_mib": round(int(read_bytes) / 1048576, 1),
                "written_rows": int(written),
                "statement": text.strip(),
            }
            for model, kind, used, duration, read_rows, read_bytes, written, text in rows
        ],
    }


def measure(client: Runs, run_id: str, conf: dict[str, Any] | None) -> dict[str, Any]:
    details = client.details(run_id)
    if details["state"] != "success":
        raise SystemExit(f"the run {run_id} has the state {details['state']}")
    started = datetime.fromisoformat(details["start_date"])
    ended = datetime.fromisoformat(details["end_date"])
    plan = client.xcom(DAG, run_id, "plan")
    record = client.xcom(DAG, run_id, "record")
    tasks = client.task_seconds(run_id)
    states: dict[str, int] = {}
    for state in client.task_states(DAG, run_id).values():
        states[state] = states.get(state, 0) + 1
    longest = sorted(tasks.items(), key=lambda item: item[1], reverse=True)[:10]
    return {
        "run_id": run_id,
        "conf": conf if conf is not None else details.get("conf"),
        "mode": plan["mode"],
        "as_of": plan["as_of"],
        "started_at": started.isoformat(timespec="seconds"),
        "ended_at": ended.isoformat(timespec="seconds"),
        "seconds": round((ended - started).total_seconds()),
        "tasks": states,
        "days": plan["days"],
        "left_out": plan["left_out"],
        "model_partitions": plan["model_partitions"],
        "planned_builds": len(plan["builds"]),
        "recorded_builds": record["recorded"],
        "match_version": plan["match_version"],
        "bridge_revision": plan["bridge_revision"],
        "pipeline_version": plan["pipeline_version"],
        "rows_of_the_lake_tables": record["silver"],
        "rows_of_the_built_partitions": {
            model: state["rows"] for model, state in sorted(record["marts"].items())
        },
        "seconds_of_the_longest_tasks": dict(longest),
        "queries_of_dbt": queries(started, ended),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="One measured run of marts_build.")
    parser.add_argument("--mode", default="daily", choices=["auto", "hourly", "daily"])
    parser.add_argument("--partitions", default="", help="days to name, separated by commas")
    parser.add_argument("--as-of", dest="as_of", default=None)
    parser.add_argument("--run-id", dest="run_id", default=None, help="read a run which ended")
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    client = Runs()
    conf: dict[str, Any] | None = None
    run_id = options.run_id
    if run_id is None:
        conf = {"mode": options.mode}
        if options.partitions:
            conf["partitions"] = options.partitions.split(",")
        if options.as_of:
            conf["as_of"] = options.as_of
        run_id = client.run(DAG, conf, timeout=TIMEOUT).run_id
    result = measure(client, run_id, conf)
    options.out.parent.mkdir(parents=True, exist_ok=True)
    options.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    summary = ("run_id", "mode", "seconds", "days", "recorded_builds")
    print(json.dumps({key: result[key] for key in summary}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
