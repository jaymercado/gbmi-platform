"""Entity resolution on the demo stack (week 4 plan, WP-05 step 7).

``test_sec_er_aliases.py`` has promoted an alias snapshot of the ten companies of the recorded
SEC files. The module runs ``gbmi er resolve`` on the recorded GKG hour: the strings of the hour
link the news to the demo companies through the curated aliases. A second run of the demo on
the same stack finds the match version published, so the assertions read the state of the
stack and not the kind of the run.
"""

from __future__ import annotations

import os

import pytest

from gbmi.config import get_settings
from gbmi.er.lake import ErRun
from gbmi.er.resolve import check_published, version_rows
from gbmi.er.tasks import resolve_task, status_task
from gbmi.ledger.db import connect as connect_ledger
from gbmi.warehouse.client import connect

pytestmark = pytest.mark.e2e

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
def run() -> dict[str, object]:
    return resolve_task()


@pytest.fixture(scope="module")
def decisions(run: dict[str, object]) -> dict[str, dict[str, object]]:
    columns = ("org_string_norm", "decision", "method", "cik", "alias_type", "alias_kind")
    rows = version_rows(ErRun(settings=get_settings()), str(run["match_version"]), columns)
    return {row["org_string_norm"]: row for row in rows.to_pylist()}


def test_a_run_publishes_one_match_version_with_a_decision_for_every_string(
    run: dict[str, object],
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
    # (test_sec_review_round) accepts the string, and the demo stack keeps the decision: on a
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


def test_the_first_evaluation_of_the_version_is_recorded(run: dict[str, object]) -> None:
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
    run: dict[str, object],
) -> None:
    host, port = os.environ.get("DBT_CH_HOST", "clickhouse"), os.environ.get("DBT_CH_PORT", "8123")
    dbt = connect(f"http://dbt:{os.environ['DBT_CH_PASSWORD']}@{host}:{port}")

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
