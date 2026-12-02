"""Entity resolution on the demo stack (week 4 plan: WP-03 step 9, WP-05 step 7, WP-10 step 3).

The SEC DAGs of ``test_sec_dags.py`` have loaded the ten companies of the recorded files. The
module starts one run of the DAG er_resolve which builds and promotes the alias snapshot first,
as the first run of a new stack does. The curated seed names the 50 watchlist companies, so the
build leaves out every curated row of a company which the recorded files do not hold. The run
then decides the strings of the recorded GKG hour: the strings link the news to the demo
companies through the curated aliases.

A second run of the demo on the same stack finds the alias snapshot promoted and the match
version published, so the assertions read the state of the stack and not the kind of the run.
"""

from __future__ import annotations

import os
from typing import Any

import pytest

from gbmi.config import get_settings
from gbmi.er.lake import ErRun
from gbmi.er.resolve import check_published, version_rows
from gbmi.er.tasks import build_aliases_task, status_task
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops import er as registry
from gbmi.warehouse.client import connect
from tests.e2e.airflow import AirflowClient

pytestmark = pytest.mark.e2e

DAG = "er_resolve"
#: The clock of the run: the day after the recorded hour.
AS_OF = "2026-11-26T12:00:00+00:00"
#: The curated seed has 70 rows; 18 name one of the ten companies of the recorded files.
LEFT_OUT = 52
META, NVIDIA, MICROSOFT, MATTEL = 1326801, 1045810, 789019, 63276
#: The strings of the recorded hour which name a demo company (week 4 plan, finding F21).
ACCEPTED = {
    "instagram": (META, "curated", "brand"),
    "facebook": (META, "curated", "brand"),
    "nvidia": (NVIDIA, "curated", "short_name"),
    "linkedin": (MICROSOFT, "curated", "subsidiary"),
    "microsoft": (MICROSOFT, "curated", "short_name"),
    "mattel": (MATTEL, "curated", "short_name"),
}


@pytest.fixture(scope="module")
def run() -> dict[str, Any]:
    """One run of er_resolve with a new alias snapshot, and what its tasks returned."""
    airflow = AirflowClient()
    dag_run = airflow.run(DAG, {"promote_aliases": True, "as_of": AS_OF})
    returned = {
        task: airflow.xcom(DAG, dag_run.run_id, task)
        for task in ("resolve", "evaluate", "export_queue", "summary")
    }
    return {
        "states": dag_run.task_states,
        **returned,
        "match_version": returned["resolve"]["match_version"],
    }


@pytest.fixture(scope="module")
def decisions(run: dict[str, Any]) -> dict[str, dict[str, object]]:
    columns = ("org_string_norm", "decision", "method", "cik", "alias_type", "alias_kind")
    rows = version_rows(ErRun(settings=get_settings()), str(run["match_version"]), columns)
    return {row["org_string_norm"]: row for row in rows.to_pylist()}


def dbt_client() -> Any:
    host, port = os.environ.get("DBT_CH_HOST", "clickhouse"), os.environ.get("DBT_CH_PORT", "8123")
    return connect(f"http://dbt:{os.environ['DBT_CH_PASSWORD']}@{host}:{port}")


def test_the_run_of_the_dag_decides_and_leaves_the_evaluation_to_the_run_of_0500(
    run: dict[str, Any],
) -> None:
    assert set(run["states"].values()) == {"success"}
    assert set(run["states"]) == {"resolve", "evaluate", "export_queue", "summary"}
    # The run names no evaluation: the two tasks report that they did nothing.
    assert (run["evaluate"], run["export_queue"]) == ({"ran": False}, {"ran": False})
    assert run["summary"] == {
        "match_version": run["match_version"],
        "status": run["resolve"]["status"],
        "strings_added": run["resolve"]["strings_added"],
        "promoted_alias_snapshot": run["resolve"]["promoted_alias_snapshot"],
        "evaluated": False,
        "files": [],
    }


def test_the_run_promotes_an_alias_snapshot_of_the_ten_companies(run: dict[str, Any]) -> None:
    promoted = run["resolve"]["promoted_alias_snapshot"]
    status = status_task()

    assert promoted is not None
    assert status["alias_snapshot"]["alias_snapshot_id"] == promoted
    assert status["alias_snapshot"]["curated_left_out"] == LEFT_OUT
    # Equal inputs give an equal identifier: a second build keeps the promoted snapshot.
    again = build_aliases_task()
    assert again["alias_snapshot_id"] == promoted
    assert (again["companies_of_the_snapshot"], again["companies"]) == (10, 10)
    assert (again["curated_left_out"], again["by_type"]["curated"]) == (LEFT_OUT, 18)
    assert again["by_type"]["sec_name"] == 10
    assert again["state"] == registry.PROMOTED
    with connect_ledger(autocommit=True) as connection:
        states = connection.execute(
            "SELECT count(*) FROM ops.er_alias_snapshot WHERE state = 'promoted'"
        ).fetchone()
        versions = connection.execute(
            "SELECT count(*) FROM ops.silver_partition WHERE source = 'er' AND unit_label = %s",
            (again["unit"],),
        ).fetchone()
    assert states == (1,)
    assert versions is not None and versions[0] >= 2


def test_clickhouse_reads_the_promoted_snapshot_through_the_reader_view(
    run: dict[str, Any],
) -> None:
    status = status_task()["alias_snapshot"]
    assert status is not None, "no alias snapshot is promoted: the run of the module failed"

    found = (
        dbt_client()
        .query(
            "SELECT alias_snapshot_id, toString(sec_snapshot_date), alias_rows, company_count, "
            "curated_left_out "
            "FROM postgresql(pg_ops, schema = 'ops', table = 'v_er_alias_snapshot') "
            "WHERE state = 'promoted'"
        )
        .result_rows
    )

    assert found == [
        (
            status["alias_snapshot_id"],
            str(status["sec_snapshot_date"]),
            status["rows"],
            10,
            LEFT_OUT,
        )
    ]


def test_a_run_publishes_one_match_version_with_a_decision_for_every_string(
    run: dict[str, Any],
) -> None:
    status = status_task(check=True)

    assert status["match_version"] == run["match_version"]
    assert status["publication"]["match_version"] == run["match_version"]
    assert status["publication"]["bridge_revision"] >= 1
    check = status["check"]
    assert check["strings_of_the_news"] == check["decisions"] > 100
    assert (check["strings_without_a_decision"], check["strings_with_two_decisions"]) == (0, 0)
    assert check["units_not_read_yet"] == 0
    with connect_ledger(autocommit=True) as connection:
        assert check == check_published(ErRun(settings=get_settings()), connection)


def test_the_strings_of_the_demo_companies_are_accepted_through_the_curated_aliases(
    decisions: dict[str, dict[str, object]],
) -> None:
    for text, (cik, alias_type, alias_kind) in ACCEPTED.items():
        row = decisions[text]
        assert (row["decision"], row["method"], row["cik"]) == ("auto_accept", "exact", cik), text
        assert (row["alias_type"], row["alias_kind"]) == (alias_type, alias_kind), text


def test_the_name_of_the_news_agency_waits_for_a_review_until_a_round_decides(
    decisions: dict[str, dict[str, object]],
) -> None:
    # The curated seed marks the alias: in most documents the name stands as the source of
    # the text, so the cascade never accepts the string. The review round trip of the demo
    # (test_review_round_trip) accepts the string, and the demo stack keeps the decision: on a
    # stack on which the demo ran before, the string is accepted by the override.
    row = decisions["reuters"]

    if row["decision"] == "needs_review":
        assert (row["method"], row["cik"]) == ("exact", None)
        assert (row["alias_type"], row["alias_kind"]) == ("curated", "brand")
    else:
        assert (row["decision"], row["method"]) == ("accepted_override", "override")
        assert row["cik"] is not None
    # The cascade alone accepts a string through an alias only; an override is the one other way.
    accepted = [item for item in decisions.values() if item["cik"] is not None]
    assert {item["decision"] for item in accepted} <= {"auto_accept", "accepted_override"}
    assert [item for item in accepted if item["decision"] == "accepted_override"] in (
        [],
        [row],
    )
    assert len(accepted) >= len(ACCEPTED)


def test_the_first_evaluation_of_the_version_is_recorded(run: dict[str, Any]) -> None:
    with connect_ledger(autocommit=True) as connection:
        rows = connection.execute(
            "SELECT variant, half, gold_strings, verdict FROM ops.er_eval_run "
            "WHERE match_version = %s ORDER BY eval_run_id LIMIT 6",
            (run["match_version"],),
        ).fetchall()

    assert [(row[0], row[1], row[2]) for row in rows] == [
        ("automatic", "tuning", 200),
        ("automatic", "held_out", 200),
        ("without_lists", "tuning", 200),
        ("without_lists", "held_out", 200),
        ("effective", "tuning", 200),
        ("effective", "held_out", 200),
    ]
    # The demo stack holds ten companies: few strings of the gold set are accepted, and the
    # gate is advisory.
    assert (rows[0][3], rows[1][3]) == ("publication_allowed", "gate_advisory")


def test_clickhouse_reads_the_published_version_through_the_reader_views(
    run: dict[str, Any],
) -> None:
    dbt = dbt_client()

    versions = dbt.query(
        "SELECT match_version FROM "
        "postgresql(pg_ops, schema = 'ops', table = 'v_er_match_version') "
        "WHERE state = 'published'"
    ).result_rows
    newest = dbt.query(
        "SELECT match_version, bridge_revision FROM "
        "postgresql(pg_ops, schema = 'ops', table = 'v_er_publication') "
        "ORDER BY publication_id DESC LIMIT 1"
    ).result_rows

    assert versions == [(run["match_version"],)]
    assert newest[0][0] == run["match_version"] and newest[0][1] >= 1
