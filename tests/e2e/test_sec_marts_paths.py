"""The two paths of marts_build and the stale rule on the demo stack (week 4 plan, WP-09 steps
6 and 8; exit-gate row 10 on the recorded files).

The module runs after ``test_sec_marts.py`` and reads the daily run of that module. An hourly
run follows at once: nothing is stale, the group of the core models is skipped, and no
partition of a fact is replaced. Then one silver build of the recorded hour writes a new
partition version of the two GKG tables, and the next hourly run builds exactly the day of the
hour.
"""

from __future__ import annotations

import subprocess
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.ledger.db import connect as connect_ledger
from gbmi.warehouse.client import connect
from gbmi.warehouse.marts import AGGREGATES, EVENTS, FACTS
from tests.e2e.airflow import FIXTURE_HOUR, AirflowClient, DagRun
from tests.e2e.conftest import MARTS_AS_OF, MARTS_DAG, MARTS_TIMEOUT
from tests.e2e.news_marts import DAY, MONTH, rows

pytestmark = pytest.mark.e2e

GKG_TABLES = ("gdelt_gkg_doc", "gdelt_gkg_org")
WIRING = ("plan", "choose_path", "join", "record")
HOURLY = {"mode": "hourly", "as_of": MARTS_AS_OF}


@pytest.fixture(scope="module")
def airflow() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


def invocations(clickhouse: Client) -> dict[str, list[str]]:
    """The dbt invocations which wrote the partition of the recorded day of each fact."""
    return {
        fact: sorted(
            str(row[0])
            for row in rows(
                clickhouse,
                f"SELECT DISTINCT _dbt_invocation_id FROM marts.{fact} WHERE slot_date = '{DAY}'",
            )
        )
        for fact in FACTS
    }


def watermarks() -> dict[str, tuple[int | None, int, str]]:
    """The silver version, the rows and the content digest of the recorded day of each fact."""
    with connect_ledger(autocommit=True) as connection:
        found = connection.execute(
            "SELECT model, silver_partition_version_id, row_count, content_digest "
            "FROM ops.mart_watermark WHERE model = ANY(%s) AND partition_id = %s",
            (list(FACTS), DAY),
        ).fetchall()
    return {row[0]: (row[1], int(row[2]), str(row[3])) for row in found}


def newest_versions() -> dict[str, int]:
    """The newest partition version of the recorded day of each GKG table."""
    with connect_ledger(autocommit=True) as connection:
        found = connection.execute(
            "SELECT table_name, max(partition_version_id) FROM ops.silver_partition "
            "WHERE source = 'gdelt' AND table_name = ANY(%s) AND slot_date = %s "
            "GROUP BY table_name",
            (list(GKG_TABLES), DAY),
        ).fetchall()
    return {row[0]: int(row[1]) for row in found}


def group(run: DagRun, name: str) -> set[str]:
    """The states of the tasks of one dbt group of a run."""
    return {state for task, state in run.task_states.items() if task.startswith(f"{name}.")}


@pytest.fixture(scope="module")
def nothing_stale(
    airflow: AirflowClient, daily_marts_run: DagRun, clickhouse: Client
) -> dict[str, Any]:
    """An hourly run right after the daily run, with what the facts held before and after."""
    before = invocations(clickhouse)
    run = airflow.run(MARTS_DAG, HOURLY, timeout=MARTS_TIMEOUT)
    return {
        "run": run,
        "before": before,
        "after": invocations(clickhouse),
        "plan": airflow.xcom(MARTS_DAG, run.run_id, "plan"),
        "record": airflow.xcom(MARTS_DAG, run.run_id, "record"),
    }


def test_a_daily_run_builds_both_groups_and_an_hourly_run_skips_the_core_group(
    daily_marts_run: DagRun, nothing_stale: dict[str, Any]
) -> None:
    hourly: DagRun = nothing_stale["run"]

    assert group(daily_marts_run, "dbt_core") == {"success"}
    assert group(hourly, "dbt_core") == {"skipped"}
    for run in (daily_marts_run, hourly):
        assert group(run, "dbt_news") == {"success"}
        assert {run.task_states[task] for task in WIRING} == {"success"}
    # One DAG with two paths: both runs hold the same tasks.
    assert set(hourly.task_states) == set(daily_marts_run.task_states)
    assert nothing_stale["plan"]["mode"] == "hourly"


def test_a_run_without_a_stale_day_replaces_no_partition_of_a_fact(
    nothing_stale: dict[str, Any],
) -> None:
    plan, record = nothing_stale["plan"], nothing_stale["record"]

    assert plan["days"] == []
    # One entry for each partition-replaced model, an empty list included. The aggregates are
    # built for the month of the trailing days of the clock.
    assert plan["model_partitions"] == {
        **{fact: [] for fact in FACTS},
        EVENTS: [],
        **{aggregate: [MONTH] for aggregate in AGGREGATES},
    }
    assert plan["left_out"] == {"pin_consistency": [], "mart_partition_stuck": []}
    # Each fact holds the rows of one dbt invocation, the same before and after the run.
    assert nothing_stale["after"] == nothing_stale["before"]
    assert {len(found) for found in nothing_stale["before"].values()} == {1}
    assert sorted(record["marts"]) == sorted([*AGGREGATES, "bridge_org_company", "dim_news_source"])
    assert (record["status"], record["recorded"]) == ("success", len(AGGREGATES) + 2)


def test_a_new_version_of_the_hour_makes_exactly_the_day_of_the_hour_stale(
    airflow: AirflowClient, nothing_stale: dict[str, Any], clickhouse: Client
) -> None:
    before = watermarks()
    built = subprocess.run(
        [
            "/opt/venvs/gbmi/bin/gbmi",
            "silver",
            "build-hour",
            "--hour",
            FIXTURE_HOUR,
            "--feed",
            "gkg",
            "--as-of",
            MARTS_AS_OF,
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )
    assert built.returncode == 0, built.stdout[-2000:] + built.stderr[-2000:]
    versions = newest_versions()
    assert set(versions) == set(GKG_TABLES)
    assert min(versions.values()) > max(version or 0 for version, _, _ in before.values())

    run = airflow.run(MARTS_DAG, HOURLY, timeout=MARTS_TIMEOUT)
    plan = airflow.xcom(MARTS_DAG, run.run_id, "plan")
    record = airflow.xcom(MARTS_DAG, run.run_id, "record")

    assert plan["days"] == [DAY]
    assert plan["model_partitions"] == {
        **{fact: [DAY] for fact in FACTS},
        EVENTS: [],
        **{aggregate: [MONTH] for aggregate in AGGREGATES},
    }
    assert group(run, "dbt_core") == {"skipped"}
    assert record["recorded"] == len(FACTS) + len(AGGREGATES) + 2
    # The partition of the day was replaced, and no other day exists.
    after = invocations(clickhouse)
    for fact in FACTS:
        assert len(after[fact]) == 1 and after[fact] != nothing_stale["after"][fact], fact
        assert rows(clickhouse, f"SELECT DISTINCT toString(slot_date) FROM marts.{fact}") == [
            (DAY,)
        ], fact
    # Each watermark names the new version of silver. The rebuilt hour holds the same files:
    # the rows and the content digest of each fact are unchanged.
    marks = watermarks()
    assert marks["fct_news_document"][0] == versions["gdelt_gkg_doc"]
    assert marks["fct_news_org_mention"][0] == max(versions.values())
    assert {fact: mark[1:] for fact, mark in marks.items()} == {
        fact: mark[1:] for fact, mark in before.items()
    }
