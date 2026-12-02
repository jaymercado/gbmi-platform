"""What Airflow prints for a dry run of a backfill of gdelt_silver_daily (week 4 plan, WP-15).

The phase silver of drill DR1 reads the output of ``airflow backfill create --dry-run``
(drills/dr1_backfill.py). The script shows the output for four states of the runs of seven
days, with the Airflow of the image and a database of its own inside one container. The
container has no network and is removed at the end, and no stack is touched. From the
repository folder:

    docker run --rm --network none \\
        -v "$PWD/dags/gdelt_silver_daily.py:/opt/gbmi/dags/gdelt_silver_daily.py:ro" \\
        -v "$PWD/dags/common:/opt/gbmi/dags/common:ro" \\
        -v "$PWD/benchmarks/p3_host/backfill_dry_run.py:/opt/gbmi/backfill_dry_run.py:ro" \\
        --entrypoint python gbmi-airflow:dev /opt/gbmi/backfill_dry_run.py

The image names /opt/gbmi/dags as the folder of the DAG files.

The four states:

1. no run exists: the dry run names one run for each day;
2. a backfill waits: the dry run names no run, and Airflow refuses a second backfill;
3. two runs failed and five succeeded: the dry run names the two failed days;
4. every run succeeded: the dry run names no run.

The standard library only: the script sets the states of the runs in the database file, as
the scheduler does when a run ends.
"""

from __future__ import annotations

import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

HOME = Path(tempfile.mkdtemp(prefix="airflow-of-the-dry-run-"))
DATABASE = HOME / "airflow.db"
DAG = "gdelt_silver_daily"
#: The two dates are the times at which the runs may start: the runs build the seven days
#: from 2026-11-01 to 2026-11-07.
BACKFILL = (
    "airflow backfill create",
    f"--dag-id {DAG}",
    "--from-date 2026-11-02T16:25:00+00:00 --to-date 2026-11-08T16:25:00+00:00",
    "--max-active-runs 1 --reprocess-behavior failed",
)
ENVIRONMENT = {
    **os.environ,
    "AIRFLOW_HOME": str(HOME),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{DATABASE}",
}
#: A line of a log starts with its time.
LOG_LINE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z \[")


def run(command: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        command.split(), capture_output=True, text=True, check=False, env=ENVIRONMENT
    )


def prepare() -> None:
    for command in ("airflow db migrate", "airflow dags reserialize"):
        done = run(command)
        if done.returncode != 0:
            sys.exit(f"{command} failed:\n{(done.stderr or done.stdout)[-2000:]}")


def show(title: str, *, dry_run: bool) -> None:
    """One call of the backfill command: the output of a dry run without the lines of the log,
    or the exit code of a creation with the last line of its error output."""
    command = " ".join(BACKFILL) + (" --dry-run" if dry_run else "")
    done = run(command)
    print(f"\n== {title}\n$ {command}")
    if dry_run:
        log_lines = [line for line in done.stdout.splitlines() if LOG_LINE.match(line)]
        printed = [line for line in done.stdout.splitlines() if not LOG_LINE.match(line)]
        print(f"({len(log_lines)} lines of a log stand before the output)")
        print("\n".join(printed))
    elif done.returncode != 0:
        print(done.stderr.strip().splitlines()[-1])
    print(f"exit code: {done.returncode}")


def end_the_runs(*failed: int) -> None:
    """Every run ends: the runs at the given places fail, the other runs succeed. The backfill
    is closed, as the scheduler closes a backfill whose runs have ended."""
    with sqlite3.connect(DATABASE) as connection:
        runs = connection.execute(
            "SELECT id, logical_date FROM dag_run WHERE dag_id = ? ORDER BY logical_date", (DAG,)
        ).fetchall()
        for place, (identifier, logical_date) in enumerate(runs):
            state = "failed" if place in failed else "success"
            connection.execute("UPDATE dag_run SET state = ? WHERE id = ?", (state, identifier))
            print(f"  the run of the logical date {logical_date[:10]}: {state}")
        connection.execute(
            "UPDATE backfill SET completed_at = CURRENT_TIMESTAMP WHERE completed_at IS NULL"
        )


def main() -> int:
    prepare()
    print(run("airflow version").stdout.strip().splitlines()[-1])
    show("1. No run exists", dry_run=True)
    show("2. A backfill is created: seven runs wait", dry_run=False)
    show("2. The dry run beside the backfill which waits", dry_run=True)
    show("2. A second backfill beside the backfill which waits", dry_run=False)
    print("\n== 3. The second and the fifth run fail, the other five succeed")
    end_the_runs(1, 4)
    show("3. The dry run after the two failed runs", dry_run=True)
    show("3. The second backfill is created for the two failed days", dry_run=False)
    print("\n== 4. Every run succeeds")
    end_the_runs()
    show("4. The dry run after seven runs with success", dry_run=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
