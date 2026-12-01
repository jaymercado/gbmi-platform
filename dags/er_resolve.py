"""Pipeline PL-6: entity resolution of the organisation strings (blueprint 8.8; week 4 plan 3.3).

    resolve -> evaluate -> export_queue -> summary

Two schedules in one timetable, both UTC: minute 30 of the hours 16 to 4 for the incremental
run, and 05:00 for the run which also evaluates the match version on the gold set and exports
the review queue. No run starts between 05:00 and 07:00: the SEC pipelines own the hours.

resolve decides the strings of the units of gdelt_gkg_org which no run has read, or every
string under a new match version when an input of the decisions changed. The task commits to
the decision table and takes the pool silver_writer: the plan task of marts_build pins the lake
tables under the same pool. evaluate and export_queue work in the run of 05:00, and in a run
by hand which asks for both; in every other run the two tasks report that they did nothing.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.sdk import MultipleCronTriggerTimetable, Param, dag, task

from common import (
    AS_OF,
    GBMI_PYTHON,
    POOL_SILVER_WRITER,
    SILVER_ARGS,
    as_of_param,
    schedule,
)

#: The two schedules of the DAG (UTC).
HOURLY_CRON = "30 16-23,0-4 * * *"
DAILY_CRON = "0 5 * * *"
#: True, as a text, in the run of 05:00 and in a run by hand which sets the parameter.
DAILY = (
    "{{ params.evaluate or (dag_run.logical_date is not none "
    "and dag_run.logical_date.strftime('%H:%M') == '05:00') }}"
)
#: The full run of a new match version decides every string of the lake. Three times the
#: seconds of the laptop are 210 seconds; the limit leaves room for the smaller host.
RESOLVE_TIMEOUT = timedelta(minutes=30)


@dag(
    dag_id="er_resolve",
    description="Decide the new organisation strings; at 05:00 also evaluate and export the queue.",
    schedule=schedule(MultipleCronTriggerTimetable(HOURLY_CRON, DAILY_CRON, timezone="UTC")),
    catchup=False,
    max_active_runs=1,
    default_args=SILVER_ARGS,
    params={
        "as_of": as_of_param(),
        "promote_aliases": Param(
            False,
            type="boolean",
            description="Build and promote a new alias snapshot before the run.",
        ),
        "evaluate": Param(
            False,
            type="boolean",
            description="Also evaluate on the gold set and export the review queue.",
        ),
    },
    tags=["er"],
)
def er_resolve() -> None:
    @task.external_python(
        python=GBMI_PYTHON,
        expect_airflow=False,
        pool=POOL_SILVER_WRITER,
        execution_timeout=RESOLVE_TIMEOUT,
    )
    def resolve(as_of: str, promote_aliases: str, run_id: str) -> dict[str, Any]:
        from gbmi.er.tasks import build_aliases_task, resolve_task
        from gbmi.logging import configure_logging

        configure_logging(run_id=run_id)
        snapshot = None
        if promote_aliases == "True":
            snapshot = build_aliases_task(promote=True, run_id=run_id)["alias_snapshot_id"]
        return {"promoted_alias_snapshot": snapshot, **resolve_task(as_of, run_id=run_id)}

    @task.external_python(python=GBMI_PYTHON, expect_airflow=False)
    def evaluate(daily: str, run_id: str) -> dict[str, Any]:
        from gbmi.er.tasks import evaluate_task
        from gbmi.logging import configure_logging

        configure_logging(run_id=run_id)
        if daily != "True":
            return {"ran": False}
        return {"ran": True, **evaluate_task(run_id)}

    @task.external_python(python=GBMI_PYTHON, expect_airflow=False)
    def export_queue(daily: str, as_of: str, run_id: str) -> dict[str, Any]:
        from gbmi.core.clock import parse_instant
        from gbmi.er.tasks import export_queue_task
        from gbmi.logging import configure_logging

        configure_logging(run_id=run_id)
        if daily != "True":
            return {"ran": False}
        day = parse_instant(as_of).date().isoformat()
        return {"ran": True, **export_queue_task(as_of=day, run_id=run_id)}

    @task.external_python(python=GBMI_PYTHON, expect_airflow=False)
    def summary(
        resolved: dict[str, Any], evaluated: dict[str, Any], exported: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "match_version": resolved.get("match_version"),
            "status": resolved.get("status"),
            "strings_added": resolved.get("strings_added", 0),
            "promoted_alias_snapshot": resolved.get("promoted_alias_snapshot"),
            "evaluated": bool(evaluated.get("ran")),
            "files": [entry["file"] for entry in exported.get("files", [])],
        }

    resolved = resolve(
        as_of=AS_OF, promote_aliases="{{ params.promote_aliases }}", run_id="{{ run_id }}"
    )
    evaluated = evaluate(daily=DAILY, run_id="{{ run_id }}")
    exported = export_queue(daily=DAILY, as_of=AS_OF, run_id="{{ run_id }}")
    resolved >> evaluated >> exported
    summary(resolved=resolved, evaluated=evaluated, exported=exported)


er_resolve()
