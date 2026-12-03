"""benchmarks/p3_host/runs_at_a_stop.py: the DAG runs in flight at each stop of the host (week 4
plan, WP-15 step 9).

The tests give the script a made-up events document in the form of ``instance_events.py`` and
made-up runs in the form of ``airflow dags list-runs``.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "runs_at_a_stop", REPO / "benchmarks" / "p3_host" / "runs_at_a_stop.py"
)
assert SPEC is not None and SPEC.loader is not None
runs_at_a_stop = importlib.util.module_from_spec(SPEC)
sys.modules["runs_at_a_stop"] = runs_at_a_stop
SPEC.loader.exec_module(runs_at_a_stop)


def event(time: str, name: str, caller: str, result: str = "ok") -> dict[str, str]:
    return {"time": time, "event": name, "caller": caller, "result": result}


def run(dag: str, start: str | None, end: str | None, state: str = "success") -> dict[str, Any]:
    return {"dag": dag, "run_id": f"scheduled__{start}", "state": state, "start": start, "end": end}


EVENTS = {
    "read_at": "2026-12-02T09:00:00+00:00",
    "from": "2026-12-01",
    "to": "2026-12-02",
    "events": [
        event("2026-12-01T16:00:20Z", "StartInstances", "schedule"),
        event("2026-12-01T19:11:02Z", "StopInstances", "spot_service"),
        # The Spot service repeats its call while the interruption lasts.
        event("2026-12-01T19:12:02Z", "StopInstances", "spot_service"),
        event(
            "2026-12-01T19:12:10Z",
            "StartInstances",
            "root_user",
            "Client.IncorrectSpotRequestState",
        ),
        event("2026-12-01T19:15:30Z", "StartInstances", "spot_service"),
        event("2026-12-02T08:00:20Z", "StopInstances", "schedule"),
        # A call of the Spot service which follows the stop by the schedule.
        event("2026-12-02T08:02:08Z", "StopInstances", "spot_service"),
    ],
}
RUNS = [
    # Ended before the first stop.
    run("gdelt_ingest", "2026-12-01T19:08:00.5+00:00", "2026-12-01T19:08:20+00:00"),
    # In flight at the first stop; the run ended after the next start.
    run("gdelt_silver_hourly", "2026-12-01T19:10:59+00:00", "2026-12-01T19:19:00+00:00"),
    # Started after the first stop.
    run("er_resolve", "2026-12-01T19:30:00+00:00", "2026-12-01T19:30:40+00:00"),
    # In flight at the stop by the schedule, and not ended at the reading.
    run("marts_build", "2026-12-02T07:59:00+00:00", None, "running"),
    # A run which waits has no start.
    run("sec_filings", None, None, "queued"),
]


def test_a_stop_follows_a_start_and_a_repeated_call_is_no_stop() -> None:
    found = runs_at_a_stop.stops(EVENTS["events"])

    assert found == [
        {
            "time": "2026-12-01T19:11:02Z",
            "caller": "spot_service",
            "next_start": "2026-12-01T19:15:30Z",
        },
        {"time": "2026-12-02T08:00:20Z", "caller": "schedule", "next_start": None},
    ]


def test_a_stop_call_before_the_first_start_of_the_document_is_no_stop() -> None:
    events = [event("2026-12-01T08:00:21Z", "StopInstances", "schedule"), *EVENTS["events"]]

    assert len(runs_at_a_stop.stops(events)) == 2


def test_a_run_is_in_flight_when_the_run_started_before_and_had_not_ended() -> None:
    at = runs_at_a_stop.moment("2026-12-01T19:11:02Z")

    found = runs_at_a_stop.in_flight(RUNS, at)

    assert [row["dag"] for row in found] == ["gdelt_silver_hourly"]
    assert set(found[0]) == {"dag", "run_id", "state", "start", "end"}


def test_a_run_which_starts_between_the_stop_call_and_the_halt_is_in_flight() -> None:
    at = runs_at_a_stop.moment("2026-12-01T19:11:02Z")
    following = runs_at_a_stop.moment("2026-12-01T19:15:30Z")
    runs = [
        *RUNS,
        # Started two seconds after the stop call, before the instance halted.
        run("tracer_gdelt_events", "2026-12-01T19:11:04+00:00", "2026-12-01T19:24:00+00:00"),
    ]

    with_the_start = runs_at_a_stop.in_flight(runs, at, following)
    without_a_start = runs_at_a_stop.in_flight(runs, at)

    assert [row["dag"] for row in with_the_start] == ["gdelt_silver_hourly", "tracer_gdelt_events"]
    assert [row["dag"] for row in without_a_start] == ["gdelt_silver_hourly"]


def test_the_document_counts_the_stops_and_the_runs_in_flight_for_each_day() -> None:
    document = runs_at_a_stop.document(EVENTS, RUNS)

    assert [len(stop["runs_in_flight"]) for stop in document["stops"]] == [1, 1]
    assert document["days"] == [
        {"day": "2026-12-01", "runs in flight, state success": 1, "stops by spot_service": 1},
        {"day": "2026-12-02", "runs in flight, state running": 1, "stops by schedule": 1},
    ]
    assert document["runs_read"] == 5
    assert document["first_run_started"] == "2026-12-01T19:08:00.5+00:00"


def test_the_command_reads_the_two_files_and_prints_one_document(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    events = tmp_path / "events.json"
    events.write_text(json.dumps(EVENTS), encoding="utf-8")
    runs = tmp_path / "runs.jsonl"
    runs.write_text("\n".join(json.dumps(row) for row in RUNS) + "\n\n", encoding="utf-8")

    code = runs_at_a_stop.main(["--events", str(events), "--runs", str(runs)])

    assert code == 0
    document = json.loads(capsys.readouterr().out)
    assert document["events_read_at"] == "2026-12-02T09:00:00+00:00"
    assert [stop["caller"] for stop in document["stops"]] == ["spot_service", "schedule"]
