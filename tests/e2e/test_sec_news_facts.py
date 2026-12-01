"""The news facts and the bridge on the demo stack (week 4 plan, WP-06).

The module runs after ``test_sec_er_resolve.py`` and ``test_sec_marts.py``: the lake holds the
decisions of a published match version, and the company dimension is built. The module pins the
four lake tables of the news models, builds the models with dbt for the day of the recorded
hour, and builds the models a second time. Expected numbers come from ``fixture_counts``, code
which shares nothing with the pipeline.

No DAG builds the news models before the DAG marts_build gains the group of the news models
(WP-09). Until then the module is the proof that the models build from pinned tables.

The module runs on a stack on which ``make demo`` may have run before. The first build of a
stack creates the two facts from a list of one day; a later build replaces the day.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.config import get_settings
from gbmi.er.lake import ErRun
from gbmi.er.resolve import version_rows
from gbmi.lake.tables import ER_ORG_MATCH, GDELT_GKG_DOC, GDELT_GKG_ORG, REF_COMPANY_ALIAS
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops.er import published_match_version
from gbmi.warehouse.client import connect
from gbmi.warehouse.digest import PartitionContent, partition_contents
from gbmi.warehouse.pin import pin_silver_tables_task
from tests.e2e import fixture_counts as recorded

pytestmark = pytest.mark.e2e

DBT = Path(__file__).resolve().parents[2] / "dbt"
#: The UTC day of the recorded hour: the one partition of each fact on the demo stack.
DAY = f"{recorded.HOUR_STAMPS[0][:4]}-{recorded.HOUR_STAMPS[0][4:6]}-{recorded.HOUR_STAMPS[0][6:8]}"
#: Each fact with the silver table whose snapshot the fact records.
FACTS = {"fct_news_document": GDELT_GKG_DOC, "fct_news_org_mention": GDELT_GKG_ORG}
#: The models with the tag news.
MODELS = {
    "stg_gdelt__gkg_doc",
    "stg_gdelt__gkg_org",
    "stg_er__org_match",
    "stg_ref__company_alias",
    "stg_ops__er_match_version",
    "int_news__documents",
    "int_news__org_mentions",
    "bridge_org_company",
    *FACTS,
}
#: The seven theme flags of a document with the theme code of each flag (blueprint 4.2).
THEMES = {
    "has_bankruptcy_theme": "ECON_BANKRUPTCY",
    "has_ipo_theme": "ECON_IPO",
    "has_earnings_report_theme": "ECON_EARNINGSREPORT",
    "has_outlook_cut_theme": "ECON_CUTOUTLOOK",
    "has_venture_capital_theme": "WB_383_ANGEL_AND_VENTURE_CAPITAL",
    "has_strike_theme": "STRIKE",
    "has_unemployment_theme": "UNEMPLOYMENT",
}
META, NVIDIA, MICROSOFT, MATTEL = 1326801, 1045810, 789019, 63276
#: Strings of the recorded hour which the curated aliases link to a demo company.
LINKED = {
    "facebook": META,
    "instagram": META,
    "nvidia": NVIDIA,
    "linkedin": MICROSOFT,
    "microsoft": MICROSOFT,
    "mattel": MATTEL,
}


@dataclass(frozen=True)
class Build:
    """One dbt build of the news models and what the two facts held after the build."""

    statuses: dict[str, str]
    contents: dict[str, PartitionContent]
    invocations: dict[str, str]


def dbt(work: Path, *arguments: str, variables: dict[str, Any] | None = None) -> dict[str, str]:
    """Run dbt in the toolbox; give the status of each node by the unique identifier."""
    command = [
        "/opt/venvs/dbt/bin/dbt",
        *arguments,
        "--project-dir",
        str(DBT),
        "--profiles-dir",
        str(DBT / "profiles"),
        "--target-path",
        str(work / "target"),
        "--vars",
        json.dumps(variables or {}),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False, timeout=900)
    assert result.returncode == 0, result.stdout[-4000:]
    results = json.loads((work / "target" / "run_results.json").read_text(encoding="utf-8"))
    return {entry["unique_id"]: entry["status"] for entry in results["results"]}


def rows(clickhouse: Client, statement: str) -> list[tuple[Any, ...]]:
    return list(clickhouse.query(statement).result_rows)


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


@pytest.fixture(scope="module")
def pinned() -> dict[str, Any]:
    """The four lake tables of the news models, each bound to the current metadata file."""
    return pin_silver_tables_task([GDELT_GKG_DOC, GDELT_GKG_ORG, ER_ORG_MATCH, REF_COMPANY_ALIAS])


@pytest.fixture(scope="module")
def published() -> str:
    with connect_ledger(autocommit=True) as connection:
        version = published_match_version(connection)
    assert version is not None, "no match version is published: test_sec_er_resolve did not run"
    return version


def build(work: Path, pinned: dict[str, Any], published: str, clickhouse: Client) -> Build:
    """Build the models with the tag news as a run of the mart build will: one list of days for
    each fact, the pinned snapshots, the version of the code and the published match version."""
    statuses = dbt(
        work,
        "build",
        "--select",
        "tag:news",
        "--exclude",
        "resource_type:unit_test",
        variables={
            "model_partitions": {fact: [DAY] for fact in FACTS},
            "silver_snapshot_ids": pinned["snapshot_ids"],
            "pipeline_version": pinned["pipeline_version"],
            "match_version": published,
        },
    )
    contents, invocations = {}, {}
    for fact in FACTS:
        contents[fact] = partition_contents(
            clickhouse, "marts", fact, "slot_date", partitions=[DAY]
        )[DAY]
        ((invocations[fact],),) = rows(
            clickhouse,
            f"SELECT DISTINCT _dbt_invocation_id FROM marts.{fact} WHERE slot_date = '{DAY}'",
        )
    return Build(statuses, contents, invocations)


@pytest.fixture(scope="module")
def first(
    pinned: dict[str, Any],
    published: str,
    clickhouse: Client,
    tmp_path_factory: pytest.TempPathFactory,
) -> Build:
    return build(tmp_path_factory.mktemp("first"), pinned, published, clickhouse)


@pytest.fixture(scope="module")
def second(
    first: Build,
    pinned: dict[str, Any],
    published: str,
    clickhouse: Client,
    tmp_path_factory: pytest.TempPathFactory,
) -> Build:
    return build(tmp_path_factory.mktemp("second"), pinned, published, clickhouse)


def test_the_news_models_build_from_the_pinned_tables(
    first: Build, pinned: dict[str, Any], expected_rows: dict[str, int], clickhouse: Client
) -> None:
    assert set(first.statuses.values()) == {"success", "pass"}
    built = {name.rsplit(".", 1)[-1] for name in first.statuses if name.startswith("model.")}
    assert built == MODELS
    # A build checks data, not code: no unit test is part of the build.
    assert [name for name in first.statuses if name.startswith("unit_test.")] == []
    assert {name: entry["created"] for name, entry in pinned["tables"].items()} == dict.fromkeys(
        (GDELT_GKG_DOC, GDELT_GKG_ORG, ER_ORG_MATCH, REF_COMPANY_ALIAS), False
    )

    # Each fact holds the rows of the recorded hour, and no other day.
    for fact, silver in FACTS.items():
        assert first.contents[fact].rows == expected_rows[silver], fact
        assert rows(clickhouse, f"SELECT DISTINCT toString(slot_date) FROM marts.{fact}") == [
            (DAY,)
        ], fact
        # The provenance of the partition: the pinned snapshot and the version of the code.
        assert rows(
            clickhouse,
            f"SELECT DISTINCT _silver_snapshot_id, _pipeline_version FROM marts.{fact}",
        ) == [(pinned["snapshot_ids"][silver], pinned["pipeline_version"])], fact


def test_a_second_build_replaces_the_day_with_equal_rows(first: Build, second: Build) -> None:
    # The incremental contract (blueprint 7.7, item 6): the same inputs give the same content.
    assert second.contents == first.contents
    assert set(second.statuses.values()) == {"success", "pass"}
    # The rows of the day come from the second run: the partition was replaced, not kept.
    for fact in FACTS:
        assert second.invocations[fact] != first.invocations[fact], fact


def test_the_theme_flags_follow_the_themes_of_the_recorded_files(
    second: Build, clickhouse: Client
) -> None:
    expected = recorded.theme_documents(tuple(THEMES.values()))

    flags = ", ".join(f"countIf({column})" for column in THEMES)
    counted = rows(clickhouse, f"SELECT {flags} FROM marts.fct_news_document")
    of_mentions = rows(
        clickhouse,
        f"SELECT {flags} FROM (SELECT DISTINCT gkg_record_id, {', '.join(THEMES)} "
        "FROM marts.fct_news_org_mention)",
    )

    assert counted == [tuple(expected[code] for code in THEMES.values())]
    # The recorded hour holds a theme of the seven: the comparison is not empty.
    assert sum(counted[0]) > 0
    # A mention carries the flags of its document. A document without an organisation has no
    # mention, so the mentions can show fewer documents, never more.
    assert all(some <= every for some, every in zip(of_mentions[0], counted[0], strict=True))


def test_the_bridge_holds_the_accepted_strings_of_the_published_version(
    second: Build, pinned: dict[str, Any], published: str, clickhouse: Client
) -> None:
    decisions = version_rows(
        ErRun(settings=get_settings()), published, ("org_string_id", "cik", "decision")
    ).to_pylist()
    accepted = sorted(
        (row["org_string_id"], row["cik"], row["decision"], published)
        for row in decisions
        if row["decision"] in ("auto_accept", "accepted_override")
    )

    bridge = rows(
        clickhouse,
        "SELECT org_string_id, cik, decision, match_version FROM marts.bridge_org_company "
        "ORDER BY org_string_id",
    )
    names = dict(rows(clickhouse, "SELECT org_string_norm, cik FROM marts.bridge_org_company"))

    assert bridge == accepted
    assert len(bridge) < len(decisions)
    assert {text: names.get(text) for text in LINKED} == LINKED
    snapshots = rows(
        clickhouse, "SELECT DISTINCT _silver_snapshot_id FROM marts.bridge_org_company"
    )
    assert snapshots == [(pinned["snapshot_ids"][ER_ORG_MATCH],)]


def test_a_mention_reaches_a_company_through_the_bridge(second: Build, clickhouse: Client) -> None:
    # The join key of the two models is the identifier of the organisation string.
    linked = dict(
        rows(
            clickhouse,
            "SELECT bridge.org_string_norm, uniqExact(mentions.gkg_record_id) "
            "FROM marts.fct_news_org_mention AS mentions "
            "INNER JOIN marts.bridge_org_company AS bridge "
            "ON mentions.org_string_id = bridge.org_string_id GROUP BY 1",
        )
    )

    expected = {text: recorded.documents_naming(text) for text in LINKED}
    assert {text: linked.get(text) for text in LINKED} == expected
    assert all(count > 0 for count in expected.values())


def test_a_build_without_a_variable_reads_the_published_version(
    second: Build, clickhouse: Client, tmp_path: Path
) -> None:
    # make dbt-build and make docs pass no variable of a run (week 4 plan 3.3).
    statement = (
        "SELECT org_string_id, cik, decision, method, match_version FROM marts.bridge_org_company "
        "ORDER BY org_string_id"
    )
    with_the_variable = rows(clickhouse, statement)

    statuses = dbt(tmp_path, "build", "--select", "bridge_org_company")

    assert set(statuses.values()) == {"success", "pass"}
    assert rows(clickhouse, statement) == with_the_variable
    assert with_the_variable


def test_the_unit_tests_of_the_news_models_pass(second: Build, tmp_path: Path) -> None:
    # The unit tests of test_sec_marts leave out the models with the tag news: the input views
    # of a unit test have to exist, and the build of this module creates them.
    statuses = dbt(tmp_path, "test", "--select", "tag:news,test_type:unit")

    assert set(statuses.values()) == {"pass"}
    assert {name.rsplit(".", 1)[-1] for name in statuses} == {
        "documents_set_a_theme_flag_for_a_whole_theme_code_only",
        "org_mentions_take_the_story_and_the_flags_of_their_article",
    }
