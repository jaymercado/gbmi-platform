"""The news marts on the demo stack (week 4 plan: WP-06, WP-07, WP-09 steps 6 and 8, WP-10).

The module runs after ``test_er.py`` and ``test_sec_marts.py``: a match version is published,
and the daily run of marts_build, which the modules share, has built every mart from pinned
tables. Expected numbers come from ``fixture_counts``, code which shares nothing with the
pipeline.

The first tests read the marts as the daily run left the marts. Then two hourly runs follow:
one at once, with nothing stale, and one after a silver build of the recorded hour. The last
test runs every dbt unit test: the models of the stack give the unit tests the types of their
input columns.

The module runs on a stack on which ``make demo`` may have run before: every assertion holds
for the first demo of a stack and for a later one.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.config import get_settings
from gbmi.er.lake import ErRun
from gbmi.er.resolve import version_rows
from gbmi.lake.tables import ER_ORG_MATCH, GDELT_EVENT, GDELT_GKG_DOC
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops.er import published_match_version
from gbmi.ops.watermarks import BUILT, builds_of_run
from gbmi.warehouse.client import connect
from gbmi.warehouse.marts import AGGREGATES, EVENTS, FACTS, MART, MARTS, NEWS
from tests.e2e import fixture_counts as recorded
from tests.e2e.airflow import FIXTURE_HOUR, AirflowClient, DagRun
from tests.e2e.conftest import MARTS_AS_OF, MARTS_DAG, MARTS_TIMEOUT
from tests.e2e.news_marts import DAY, MONTH, dbt, in_partition, rows, watermark

pytestmark = pytest.mark.e2e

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
    "stg_ops__source_slot",
    "int_news__documents",
    "int_news__org_mentions",
    "int_news__company_mentions",
    "ops_pipeline_runs",
    "ops_dq_results",
    "ops_er_metrics",
    "ops_mart_freshness",
    "ops_slot_status_daily",
    *(mart.name for mart in MARTS if mart.group == NEWS),
}
#: The partition-replaced marts: the two facts, the events mart and the three aggregates.
REPLACED = (*FACTS, EVENTS, *AGGREGATES)
NEWS_UNIT_TESTS = {
    "documents_set_a_theme_flag_for_a_whole_theme_code_only",
    "org_mentions_take_the_story_and_the_flags_of_their_article",
    "company_mentions_count_an_article_once_for_a_company",
    "company_news_daily_counts_a_story_once_and_an_article_once",
    "company_news_story_daily_takes_the_title_of_the_earliest_article",
    "industry_news_daily_counts_an_article_once_for_an_industry",
}
#: Unit tests for validity intervals and for as-of logic (exit-gate row 3 of week 3).
SEC_UNIT_TESTS = {
    "snapshot_versions_a_b_a_gives_three_intervals",
    "former_name_versions_end_where_the_snapshots_start",
    "metric_facts_as_of_a_time_before_the_restatement_give_the_first_value",
    "quarters_derive_the_missing_quarter_as_year_minus_nine_months",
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
GKG_TABLES = ("gdelt_gkg_doc", "gdelt_gkg_org")
WIRING = ("plan", "choose_path", "join", "record")
HOURLY = {"mode": "hourly", "as_of": MARTS_AS_OF}


@pytest.fixture(scope="module")
def airflow() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


@pytest.fixture(scope="module")
def published(daily_marts_run: DagRun) -> str:
    """The published match version; the fixture also starts the daily run of the mart build."""
    with connect_ledger(autocommit=True) as connection:
        version = published_match_version(connection)
    assert version is not None, "no match version is published: test_er did not run"
    return version


@pytest.fixture(scope="module")
def bridge_strings(published: str, clickhouse: Client) -> dict[int, list[str]]:
    """The accepted strings of each company, as the bridge holds them after the daily run."""
    found = rows(
        clickhouse,
        "SELECT cik, groupArray(org_string_norm) FROM marts.bridge_org_company GROUP BY cik",
    )
    return {int(cik): sorted(names) for cik, names in found}


def news_models(run: DagRun) -> set[str]:
    """The models which the group dbt_news of a run built."""
    models = set()
    for task in run.task_states:
        parts = task.split(".")
        if parts[0] != "dbt_news":
            continue
        if len(parts) == 3 and parts[2] == "run":
            models.add(parts[1])
        elif len(parts) == 2 and parts[1].endswith("_run"):
            models.add(parts[1].removesuffix("_run"))
    return models


def test_the_daily_run_builds_the_news_models_and_records_each_mart(
    daily_marts_run: DagRun, published: str, expected_rows: dict[str, int], clickhouse: Client
) -> None:
    assert news_models(daily_marts_run) == MODELS
    # A build checks data, not code: no unit test is a task of the run.
    assert [task for task in daily_marts_run.task_states if "unit" in task] == []

    # Each fact holds the rows of the recorded hour, and no other day.
    for fact in FACTS:
        counted = rows(
            clickhouse, f"SELECT toString(slot_date), count() FROM marts.{fact} GROUP BY 1"
        )
        assert counted == [(DAY, expected_rows[str(MART[fact].silver)])], fact
    # Each mart of the news group has a watermark for the partition of the recorded hour. The
    # partition carries the provenance of the build which the watermark names: the pinned
    # snapshot of the silver table of the mart, and the version of the code.
    version = get_settings().pipeline_version
    for mart in MARTS:
        if mart.group != NEWS:
            continue
        mark = watermark(mart.name)
        counted = rows(
            clickhouse,
            f"SELECT count(), groupUniqArray(_silver_snapshot_id), "
            f"groupUniqArray(_pipeline_version) FROM marts.{mart.name} "
            f"WHERE {in_partition(mart.name)}",
        )
        assert mark["pipeline_version"] == version, mart.name
        assert counted == [(mark["rows"], [mark["snapshot_ids"][str(mart.silver)]], [version])], (
            mart.name
        )
        assert mark["rows"] > 0, mart.name


def test_the_theme_flags_follow_the_themes_of_the_recorded_files(
    published: str, clickhouse: Client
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
    published: str, clickhouse: Client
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
    assert snapshots == [(watermark("bridge_org_company")["snapshot_ids"][ER_ORG_MATCH],)]


def test_a_mention_reaches_a_company_through_the_bridge(published: str, clickhouse: Client) -> None:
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
    bridge_strings: dict[int, list[str]], published: str, clickhouse: Client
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


def test_the_articles_and_the_stories_of_a_demo_company_equal_the_counts_from_the_files(
    published: str, clickhouse: Client
) -> None:
    # The table of the test: string and company for four of the five demo companies. The
    # fifth company is named by the string of the review round trip, which waits for a review
    # on a new stack and is accepted on a later one: the test leaves the string out. The two
    # numbers of a company come from the zip files: the documents which name a string of the
    # company, and the distinct titles of the documents.
    strings: dict[int, list[str]] = {}
    for text, cik in LINKED.items():
        strings.setdefault(cik, []).append(text)
    expected = {
        cik: (recorded.documents_naming(*names), recorded.stories_naming(*names))
        for cik, names in strings.items()
    }
    companies = ", ".join(str(cik) for cik in strings)

    daily = rows(
        clickhouse,
        "SELECT cik, documents, stories FROM marts.fct_company_news_daily "
        f"WHERE cik IN ({companies}) AND date = '{DAY}'",
    )
    by_story = rows(
        clickhouse,
        "SELECT cik, sum(documents), count(), uniqExact(story_id) "
        f"FROM marts.fct_company_news_story_daily WHERE cik IN ({companies}) AND date = '{DAY}' "
        "GROUP BY cik",
    )

    assert {int(cik): (int(documents), int(stories)) for cik, documents, stories in daily} == (
        expected
    )
    # One row for each story of a company and day.
    assert {
        int(cik): (int(documents), int(stories)) for cik, documents, stories, _ in by_story
    } == expected
    assert all(stories == distinct for _, _, stories, distinct in by_story)
    # The recorded hour holds a company with two articles of one story.
    assert all(documents >= stories > 0 for documents, stories in expected.values())
    assert any(documents > stories for documents, stories in expected.values())


def test_the_industry_aggregate_counts_each_article_of_an_industry_once(
    bridge_strings: dict[int, list[str]], clickhouse: Client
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
    published: str, expected_rows: dict[str, int], clickhouse: Client
) -> None:
    sources = rows(clickhouse, "SELECT source, documents FROM marts.dim_news_source")

    assert {name for name, _ in sources} == recorded.source_names()
    assert sum(count for _, count in sources) == expected_rows[GDELT_GKG_DOC]


def test_the_events_mart_takes_the_snapshot_from_the_mapping(
    published: str, expected_rows: dict[str, int], clickhouse: Client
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
        [watermark(EVENTS)["snapshot_ids"][GDELT_EVENT]],
    )
    assert (roots, countries) == (0, 0)


def test_the_operational_marts_show_the_runs_and_the_published_version(
    nothing_stale: dict[str, Any], published: str, clickhouse: Client
) -> None:
    # The operational marts are models of the news group: each run builds them from the
    # ledger as the ledger is during the run. The record of a run and its watermarks are
    # written by the last task, so the test reads the marts after the hourly run which
    # follows the daily run.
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
    # The daily run of the mart build recorded a watermark for each mart, also for a mart which
    # is rebuilt in full (change C60).
    freshness = dict(rows(clickhouse, "SELECT model, partitions FROM ops.ops_mart_freshness"))
    assert set(freshness) == {mart.name for mart in MARTS}
    assert min(freshness.values()) >= 1


def test_a_build_without_a_variable_reads_the_published_version(
    published: str, clickhouse: Client, tmp_path: Path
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


# --- the two paths of marts_build, and the stale rule (WP-09 steps 6 and 8) ---------------------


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
    """An hourly run after the daily run, with what the facts held before and after."""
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


def test_an_aggregate_built_twice_from_the_same_inputs_has_one_content_digest(
    daily_marts_run: DagRun, nothing_stale: dict[str, Any]
) -> None:
    # The incremental contract (blueprint 7.7, item 6): the daily run and the hourly run at
    # once after read the same silver versions, the same builds of the two facts and the same
    # revision of the bridge.
    with connect_ledger(autocommit=True) as connection:
        first = {row.model: row for row in builds_of_run(connection, daily_marts_run.run_id)}
        second = {row.model: row for row in builds_of_run(connection, nothing_stale["run"].run_id)}

    for name in (*AGGREGATES, "bridge_org_company", "dim_news_source"):
        assert (first[name].status, second[name].status) == (BUILT, BUILT), name
        assert second[name].mart_build_id != first[name].mart_build_id, name
        assert second[name].inputs == first[name].inputs, name
        assert second[name].content_digest == first[name].content_digest, name
        assert second[name].row_count == first[name].row_count, name


def test_a_new_version_of_the_hour_makes_exactly_the_day_of_the_hour_stale(
    airflow: AirflowClient, nothing_stale: dict[str, Any], clickhouse: Client
) -> None:
    before = {fact: watermark(fact) for fact in FACTS}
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
    assert min(versions.values()) > max(mark["silver_version"] or 0 for mark in before.values())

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
    marks = {fact: watermark(fact) for fact in FACTS}
    assert marks["fct_news_document"]["silver_version"] == versions["gdelt_gkg_doc"]
    assert marks["fct_news_org_mention"]["silver_version"] == max(versions.values())
    for fact in FACTS:
        assert marks[fact]["mart_build_id"] > before[fact]["mart_build_id"], fact
        assert (marks[fact]["rows"], marks[fact]["digest"]) == (
            before[fact]["rows"],
            before[fact]["digest"],
        ), fact


# --- the unit tests of the dbt project ------------------------------------------------------------


def test_the_dbt_unit_tests_pass(published: str, tmp_path: Path) -> None:
    # Exit-gate row 3 of week 3, and the unit tests of the news models. The models of the
    # stack give the unit tests the types of their input columns, so the tests run after the
    # build of every model; they build no model.
    statuses = dbt(tmp_path, "test", "--select", "test_type:unit")

    assert set(statuses.values()) == {"pass"}
    assert all(name.startswith("unit_test.gbmi.") for name in statuses)
    # The step fails when no unit test ran: an empty selection is no proof.
    names = {name.rsplit(".", 1)[-1] for name in statuses}
    assert names >= NEWS_UNIT_TESTS | SEC_UNIT_TESTS
    assert len(names) >= 14
