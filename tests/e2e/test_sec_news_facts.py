"""The news marts on the demo stack (week 4 plan, WP-06 and WP-07).

The module runs after ``test_sec_er_resolve.py`` and ``test_sec_marts.py``: the lake holds the
decisions of a published match version, and the company dimension is built. The module pins the
lake tables of the news models, builds the models with the tag news as a run of the mart build
will, and builds the models a second time. Expected numbers come from ``fixture_counts``, code
which shares nothing with the pipeline.

No DAG builds the news models before the DAG marts_build gains the group of the news models
(WP-09). Until then the module is the proof that the models build from pinned tables.

The module runs on a stack on which ``make demo`` may have run before. The first build of a
stack creates the facts and the aggregates from one list for each model; a later build
replaces the listed partitions.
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
from gbmi.lake.tables import (
    ER_ORG_MATCH,
    GDELT_EVENT,
    GDELT_GKG_DOC,
    GDELT_GKG_ORG,
    REF_COMPANY_ALIAS,
)
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops.er import published_match_version
from gbmi.warehouse.client import connect
from gbmi.warehouse.digest import PartitionContent, PartitionValue, partition_contents
from gbmi.warehouse.pin import pin_silver_tables_task
from tests.e2e import fixture_counts as recorded

pytestmark = pytest.mark.e2e

DBT = Path(__file__).resolve().parents[2] / "dbt"
STAMP = recorded.HOUR_STAMPS[0]
#: The UTC day and the month of the recorded hour: the one partition of each model on the stack.
DAY = f"{STAMP[:4]}-{STAMP[4:6]}-{STAMP[6:8]}"
MONTH = int(STAMP[:6])
#: The lake tables of the news models.
TABLES = (GDELT_EVENT, GDELT_GKG_DOC, GDELT_GKG_ORG, ER_ORG_MATCH, REF_COMPANY_ALIAS)
#: The two facts by day, each with the silver table whose snapshot the fact records.
FACTS = {"fct_news_document": GDELT_GKG_DOC, "fct_news_org_mention": GDELT_GKG_ORG}
#: The aggregates by month, each with the silver table whose snapshot the aggregate records.
AGGREGATES = {
    "fct_company_news_daily": GDELT_GKG_ORG,
    "fct_company_news_story_daily": GDELT_GKG_ORG,
    "fct_industry_news_daily": GDELT_GKG_ORG,
    "fct_gdelt_event_daily": GDELT_EVENT,
}
#: Every partition-replaced model with its partition expression and the partition of the hour.
REPLACED: dict[str, tuple[str, PartitionValue]] = {
    **dict.fromkeys(FACTS, ("slot_date", DAY)),
    **dict.fromkeys(AGGREGATES, ("toYYYYMM(date)", MONTH)),
}
#: The models with the tag news.
MODELS = {
    "stg_gdelt__event",
    "stg_gdelt__gkg_doc",
    "stg_gdelt__gkg_org",
    "stg_er__org_match",
    "stg_ref__company_alias",
    "stg_ops__er_match_version",
    "stg_ops__er_publication",
    "stg_ops__er_eval_run",
    "stg_ops__pipeline_run",
    "stg_ops__dq_result",
    "stg_ops__mart_watermark",
    "int_news__documents",
    "int_news__org_mentions",
    "int_news__company_mentions",
    "bridge_org_company",
    "dim_news_source",
    "ops_pipeline_runs",
    "ops_dq_results",
    "ops_er_metrics",
    "ops_mart_freshness",
    *REPLACED,
}
UNIT_TESTS = {
    "documents_set_a_theme_flag_for_a_whole_theme_code_only",
    "org_mentions_take_the_story_and_the_flags_of_their_article",
    "company_mentions_count_an_article_once_for_a_company",
    "company_news_daily_counts_a_story_once_and_an_article_once",
    "company_news_story_daily_takes_the_title_of_the_earliest_article",
    "industry_news_daily_counts_an_article_once_for_an_industry",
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
    """One dbt build of the news models and what each partition-replaced model held after."""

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


def in_partition(model: str) -> str:
    """The condition which is true for the rows of the partition of the recorded hour."""
    expression, value = REPLACED[model]
    return f"{expression} = {value!r}" if isinstance(value, str) else f"{expression} = {value}"


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


@pytest.fixture(scope="module")
def pinned() -> dict[str, Any]:
    """The lake tables of the news models, each bound to the current metadata file."""
    return pin_silver_tables_task(list(TABLES))


@pytest.fixture(scope="module")
def published() -> str:
    with connect_ledger(autocommit=True) as connection:
        version = published_match_version(connection)
    assert version is not None, "no match version is published: test_sec_er_resolve did not run"
    return version


def build(work: Path, pinned: dict[str, Any], published: str, clickhouse: Client) -> Build:
    """Build the models with the tag news as a run of the mart build will: one list of
    partitions for each partition-replaced model, the pinned snapshots, the version of the
    code and the published match version."""
    statuses = dbt(
        work,
        "build",
        "--select",
        "tag:news",
        "--exclude",
        "resource_type:unit_test",
        variables={
            "model_partitions": {model: [value] for model, (_, value) in REPLACED.items()},
            "silver_snapshot_ids": pinned["snapshot_ids"],
            "pipeline_version": pinned["pipeline_version"],
            "match_version": published,
        },
    )
    contents, invocations = {}, {}
    for model, (expression, value) in REPLACED.items():
        contents[model] = partition_contents(
            clickhouse, "marts", model, expression, partitions=[value]
        )[str(value)]
        ((invocations[model],),) = rows(
            clickhouse,
            f"SELECT DISTINCT _dbt_invocation_id FROM marts.{model} WHERE {in_partition(model)}",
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


@pytest.fixture(scope="module")
def bridge_strings(second: Build, clickhouse: Client) -> dict[int, list[str]]:
    """The accepted strings of each company, as the bridge holds them after the builds."""
    found = rows(
        clickhouse,
        "SELECT cik, groupArray(org_string_norm) FROM marts.bridge_org_company GROUP BY cik",
    )
    return {int(cik): sorted(names) for cik, names in found}


def test_the_news_models_build_from_the_pinned_tables(
    first: Build, pinned: dict[str, Any], expected_rows: dict[str, int], clickhouse: Client
) -> None:
    assert set(first.statuses.values()) == {"success", "pass"}
    built = {name.rsplit(".", 1)[-1] for name in first.statuses if name.startswith("model.")}
    assert built == MODELS
    # A build checks data, not code: no unit test is part of the build.
    assert [name for name in first.statuses if name.startswith("unit_test.")] == []
    assert {name: entry["created"] for name, entry in pinned["tables"].items()} == dict.fromkeys(
        TABLES, False
    )

    # Each fact holds the rows of the recorded hour, and no other day.
    for fact, silver in FACTS.items():
        assert first.contents[fact].rows == expected_rows[silver], fact
        assert rows(clickhouse, f"SELECT DISTINCT toString(slot_date) FROM marts.{fact}") == [
            (DAY,)
        ], fact
    # The provenance of each partition: the pinned snapshot and the version of the code.
    for model, silver in {**FACTS, **AGGREGATES}.items():
        assert rows(
            clickhouse,
            f"SELECT DISTINCT _silver_snapshot_id, _pipeline_version FROM marts.{model} "
            f"WHERE {in_partition(model)}",
        ) == [(pinned["snapshot_ids"][silver], pinned["pipeline_version"])], model


def test_a_second_build_replaces_each_partition_with_equal_rows(
    first: Build, second: Build
) -> None:
    # The incremental contract (blueprint 7.7, item 6): the same inputs give the same content.
    assert second.contents == first.contents
    assert all(content.rows > 0 for content in first.contents.values())
    assert set(second.statuses.values()) == {"success", "pass"}
    # The rows come from the second run: each partition was replaced, not kept.
    for model in REPLACED:
        assert second.invocations[model] != first.invocations[model], model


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
    snapshots = rows(
        clickhouse, "SELECT DISTINCT _silver_snapshot_id FROM marts.bridge_org_company"
    )

    assert bridge == accepted
    assert len(bridge) < len(decisions)
    assert {text: names.get(text) for text in LINKED} == LINKED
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


def test_the_company_aggregate_counts_each_article_of_a_company_once(
    second: Build, bridge_strings: dict[int, list[str]], published: str, clickhouse: Client
) -> None:
    # An article which names two strings of one company is one article of the company: the
    # expected number counts the documents of the zip files which name a string of the company.
    expected = {cik: recorded.documents_naming(*names) for cik, names in bridge_strings.items()}
    expected = {cik: count for cik, count in expected.items() if count}

    daily = rows(
        clickhouse,
        "SELECT cik, toString(date), documents, stories, sources, completeness_pct, "
        "bridge_revision, _match_version FROM marts.fct_company_news_daily ORDER BY cik",
    )
    of_stories = {
        int(cik): (int(stories), int(documents))
        for cik, stories, documents in rows(
            clickhouse,
            "SELECT cik, count(), sum(documents) FROM marts.fct_company_news_story_daily "
            "GROUP BY cik",
        )
    }
    ((completeness, revision),) = rows(
        clickhouse,
        "SELECT (SELECT round(100 * completeness, 2) FROM ops.ops_slot_status_daily "
        f"WHERE source = 'gdelt' AND feed = 'gkg' AND slot_date = '{DAY}'), "
        "(SELECT max(bridge_revision) FROM marts.bridge_org_company)",
    )

    assert {int(row[0]): int(row[2]) for row in daily} == expected
    assert len(expected) >= 4 and expected[META] >= expected[MATTEL] > 0
    for cik, day, documents, stories, sources, completeness_pct, bridge_revision, version in daily:
        assert day == DAY
        assert 1 <= stories <= documents and 1 <= sources <= documents, cik
        # The stories of the company add up to the articles of the company.
        assert of_stories[int(cik)] == (stories, documents), cik
        # The completeness of the day is the value of the ledger model for the GKG feed.
        assert completeness_pct == completeness and 0 < completeness_pct <= 100, cik
        assert (bridge_revision, version) == (revision, published), cik


def test_the_industry_aggregate_counts_each_article_of_an_industry_once(
    second: Build, bridge_strings: dict[int, list[str]], clickhouse: Client
) -> None:
    codes = dict(
        rows(
            clickhouse,
            "SELECT cik, coalesce(sic, '') FROM marts.dim_company WHERE is_current",
        )
    )
    strings: dict[str, list[str]] = {}
    companies: dict[str, int] = {}
    for cik, names in bridge_strings.items():
        if recorded.documents_naming(*names):
            strings.setdefault(codes[cik], []).extend(names)
            companies[codes[cik]] = companies.get(codes[cik], 0) + 1
    expected = {
        sic: (recorded.documents_naming(*names), companies[sic]) for sic, names in strings.items()
    }

    by_industry = rows(
        clickhouse,
        "SELECT news.sic, news.documents, news.companies_mentioned, news.stories, "
        "industries.industry_title FROM marts.fct_industry_news_daily AS news "
        "LEFT JOIN marts.dim_industry AS industries ON news.sic = industries.sic",
    )

    assert {sic: (int(documents), int(named)) for sic, documents, named, _, _ in by_industry} == (
        expected
    )
    # Every industry of the aggregate has a row in the dimension, the empty code included.
    assert all(title for *_, title in by_industry)
    assert all(1 <= stories <= documents for _, documents, _, stories, _ in by_industry)


def test_the_source_dimension_holds_every_source_of_the_recorded_files(
    second: Build, expected_rows: dict[str, int], clickhouse: Client
) -> None:
    sources = rows(clickhouse, "SELECT source, documents FROM marts.dim_news_source")

    assert {name for name, _ in sources} == recorded.source_names()
    assert sum(count for _, count in sources) == expected_rows[GDELT_GKG_DOC]


def test_the_events_mart_takes_the_snapshot_from_the_mapping(
    second: Build, pinned: dict[str, Any], expected_rows: dict[str, int], clickhouse: Client
) -> None:
    # The events mart reads its snapshot through the macro mart_provenance, like every other
    # mart; each root code of the events has a description, and each country code a name.
    ((events, snapshots),) = rows(
        clickhouse,
        "SELECT sum(events), groupUniqArray(_silver_snapshot_id) FROM marts.fct_gdelt_event_daily "
        f"WHERE toYYYYMM(date) = {MONTH}",
    )
    ((roots, countries),) = rows(
        clickhouse,
        "SELECT (SELECT uniqExact(event_root_code) FROM marts.fct_gdelt_event_daily "
        "WHERE event_root_code != '' AND event_root_code NOT IN "
        "(SELECT event_code FROM marts.dim_cameo_event WHERE is_root_code)), "
        "(SELECT uniqExact(action_geo_country_code) FROM marts.fct_gdelt_event_daily "
        "WHERE action_geo_country_code != '' AND action_geo_country_code NOT IN "
        "(SELECT country_code FROM marts.dim_country))",
    )

    assert (int(events), list(snapshots)) == (
        expected_rows[GDELT_EVENT],
        [pinned["snapshot_ids"][GDELT_EVENT]],
    )
    assert (roots, countries) == (0, 0)


def test_the_operational_marts_show_the_runs_and_the_published_version(
    second: Build, published: str, clickhouse: Client
) -> None:
    decisions = version_rows(ErRun(settings=get_settings()), published, ("org_string_id",)).num_rows

    newest = rows(
        clickhouse,
        "SELECT match_version, decisions, auto_accept + accepted_override, evaluation_id != '', "
        "held_out_verdict, tuning_verdict FROM ops.ops_er_metrics WHERE is_latest",
    )
    accepted = rows(clickhouse, "SELECT count() FROM marts.bridge_org_company")
    runs = dict(
        rows(clickhouse, "SELECT entry_point, sum(runs) FROM ops.ops_pipeline_runs GROUP BY 1")
    )
    gates = dict(rows(clickhouse, "SELECT gate, sum(results) FROM ops.ops_dq_results GROUP BY 1"))
    in_the_marts = rows(
        clickhouse,
        "SELECT (SELECT sum(runs) FROM ops.ops_pipeline_runs), "
        "(SELECT sum(results) FROM ops.ops_dq_results)",
    )
    with connect_ledger(autocommit=True) as connection:
        recorded_rows = connection.execute(
            "SELECT (SELECT count(*) FROM ops.pipeline_run), (SELECT count(*) FROM ops.dq_result)"
        ).fetchone()

    # One newest publication: the published version with every decision and its evaluation.
    assert newest == [
        (published, decisions, accepted[0][0], True, "gate_advisory", "publication_allowed")
    ]
    assert {"er.resolve", "er.build_aliases", "marts.build", "gdelt.silver_hour"} <= set(runs)
    assert {"G1", "G2", "G3"} <= set(gates)
    # The two marts count every row of the record of the runs and of the quality results.
    # The test itself writes no row, but a row can arrive between the build and the reading:
    # the marts never hold more rows than the operational tables.
    assert recorded_rows is not None
    assert 0 < in_the_marts[0][0] <= recorded_rows[0]
    assert 0 < in_the_marts[0][1] <= recorded_rows[1]
    # No mart has a watermark before the mart build records one (WP-09).
    assert rows(clickhouse, "SELECT count() FROM ops.ops_mart_freshness") == [(0,)]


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
    # The unit tests of test_sec_marts leave out the models with the tag news: the input
    # relations of a unit test have to exist, and the build of this module creates them.
    statuses = dbt(tmp_path, "test", "--select", "tag:news,test_type:unit")

    assert set(statuses.values()) == {"pass"}
    assert {name.rsplit(".", 1)[-1] for name in statuses} == UNIT_TESTS
