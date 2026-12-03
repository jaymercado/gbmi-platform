"""The DAG runs in flight at each stop of the AWS host (week 4 plan, WP-15 step 9).

    python3 benchmarks/p3_host/runs_at_a_stop.py --events events.json --runs runs.jsonl

The script reads two files and asks no service. The events file is the document which
``instance_events.py`` prints. The runs file holds one JSON object in each line, one for each
DAG run of the host, with the keys ``dag``, ``run_id``, ``state``, ``start`` and ``end``: the
fields which ``airflow dags list-runs <dag> -o json`` prints in the scheduler container.

A stop is a stop call which succeeded and follows a start of the instance: the Spot service
repeats its call while an interruption lasts, and a repeated call is no stop. A run was in
flight at a stop when the run had not ended at the stop call and started before the start which
followed the stop: the instance halts some seconds after the call, a run can still start in
these seconds, and no run starts while the instance is stopped. For a stop without a later
start in the document, the run started before the stop call. The document lists each stop with
its caller, the start which followed and the runs in flight with the state of each run at the
reading, and counts for each UTC day the stops by caller and the runs in flight by state.

The standard library only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

STOP = "StopInstances"
RUN_KEYS = ("dag", "run_id", "state", "start", "end")


def moment(text: str) -> datetime:
    """A time of CloudTrail or of Airflow as a time with its zone."""
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def stops(events: list[dict[str, str]]) -> list[dict[str, Any]]:
    """Each stop call which succeeded and follows a start, with the start which followed."""
    found: list[dict[str, Any]] = []
    running = False
    for row in sorted(events, key=lambda item: (item["time"], item["event"])):
        if row["result"] != "ok":
            continue
        if row["event"] == STOP:
            if running:
                found.append({"time": row["time"], "caller": row["caller"], "next_start": None})
            running = False
            continue
        if not running and found and found[-1]["next_start"] is None:
            found[-1]["next_start"] = row["time"]
        running = True
    return found


def in_flight(
    runs: list[dict[str, Any]], at: datetime, next_start: datetime | None = None
) -> list[dict[str, Any]]:
    """The runs which had not ended at the time of the stop call and which started before the
    start which followed, or before the call when no start followed; the oldest first."""
    limit = next_start or at
    found = []
    for run in runs:
        if not run.get("start") or moment(run["start"]) >= limit:
            continue
        if run.get("end") and moment(run["end"]) <= at:
            continue
        found.append({key: run.get(key) for key in RUN_KEYS})
    return sorted(found, key=lambda run: (run["start"], run["dag"]))


def by_day(found: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """For each UTC day with a stop: the stops by caller and the runs in flight by state."""
    counts: dict[str, Counter[str]] = {}
    for stop in found:
        day = counts.setdefault(stop["time"][:10], Counter())
        day[f"stops by {stop['caller']}"] += 1
        for run in stop["runs_in_flight"]:
            day[f"runs in flight, state {run['state']}"] += 1
    return [{"day": day, **dict(sorted(count.items()))} for day, count in sorted(counts.items())]


def document(events: dict[str, Any], runs: list[dict[str, Any]]) -> dict[str, Any]:
    """The stops of the events document, each with the runs in flight."""
    found = stops(events["events"])
    for stop in found:
        following = moment(stop["next_start"]) if stop["next_start"] else None
        stop["runs_in_flight"] = in_flight(runs, moment(stop["time"]), following)
    starts = sorted(run["start"] for run in runs if run.get("start"))
    return {
        "events_read_at": events.get("read_at"),
        "from": events.get("from"),
        "to": events.get("to"),
        "runs_read": len(runs),
        "first_run_started": starts[0] if starts else None,
        "last_run_started": starts[-1] if starts else None,
        "stops": found,
        "days": by_day(found),
    }


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--events", required=True, type=Path, help="document of instance_events.py")
    parser.add_argument(
        "--runs", required=True, type=Path, help="one DAG run in each line, as JSON"
    )
    options = parser.parse_args(arguments)
    events = json.loads(options.events.read_text(encoding="utf-8"))
    lines = options.runs.read_text(encoding="utf-8").splitlines()
    runs = [json.loads(line) for line in lines if line.strip()]
    json.dump(document(events, runs), sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
