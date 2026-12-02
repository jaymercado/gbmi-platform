"""The three dashboards on the demo stack (week 4 plan, WP-11; exit-gate rows 3 and 14 on the
recorded files).

The module runs last: the pipeline modules have built every mart, and the Makefile has run
the provisioning of Metabase behind them (change C35). The tests read Metabase through its
API: the three dashboards exist and end with the attribution, the check of the filters passes,
a second run of the provisioning keeps every identifier, and the total of the chart of phase
P0 still equals the rows of the recorded files.
"""

from __future__ import annotations

import os
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.warehouse.client import connect
from monitoring.metabase.check import check
from monitoring.metabase.dashboards import (
    ATTRIBUTION,
    DASHBOARDS,
    GOLD_LABEL_LIMITS,
    HEALTH,
    INDUSTRY,
    TRACER_DASHBOARD,
    WATCHLIST,
)
from monitoring.metabase.provision import CARD_NAME, MetabaseClient, provision

pytestmark = pytest.mark.e2e

DENIED = r"ACCESS_DENIED|Not enough privileges"


@pytest.fixture(scope="module")
def metabase() -> MetabaseClient:
    client = MetabaseClient()
    client.wait_until_healthy()
    client.set_up_and_log_in()
    return client


@pytest.fixture(scope="module")
def bi() -> Client:
    """ClickHouse as the user of the dashboards."""
    host, port = os.environ.get("DBT_CH_HOST", "clickhouse"), os.environ.get("DBT_CH_PORT", "8123")
    return connect(f"http://bi:{os.environ['CH_BI_PASSWORD']}@{host}:{port}")


@pytest.fixture(scope="module")
def provisioned(metabase: MetabaseClient) -> dict[str, Any]:
    """The state after one more run of the provisioning: the run of the Makefile came first."""
    return provision(metabase)


@pytest.fixture(scope="module")
def checked(provisioned: dict[str, Any], metabase: MetabaseClient, bi: Client) -> dict[str, Any]:
    return check(metabase, bi)


def layout(metabase: MetabaseClient, dashboard_id: int) -> list[dict[str, Any]]:
    """The cards of a dashboard in the order of the layout."""
    cards = metabase.dashboard(dashboard_id)["dashcards"]
    return sorted(cards, key=lambda card: (card["row"], card["col"]))


def test_the_three_dashboards_exist_and_each_ends_with_the_attribution(
    provisioned: dict[str, Any], metabase: MetabaseClient
) -> None:
    assert list(provisioned["dashboards"]) == [
        "Watchlist: news, filings and financials",
        "Industry: news and events",
        "Pipeline health",
    ]
    for dashboard in DASHBOARDS:
        dashboard_id = metabase.find_dashboard(dashboard.name)
        assert dashboard_id == provisioned["dashboards"][dashboard.name]
        held = metabase.dashboard(dashboard_id)
        cards = layout(metabase, dashboard_id)
        questions = [card["card"]["name"] for card in cards if card["card_id"] is not None]
        texts = [
            card["visualization_settings"].get("text") for card in cards if card["card_id"] is None
        ]
        assert questions == [question.name for question in dashboard.questions], dashboard.name
        # The dashboard ends with the attribution of GDELT and of the SEC (blueprint 4.7).
        assert texts == [*dashboard.notes, ATTRIBUTION], dashboard.name
        assert cards[-1]["visualization_settings"]["text"] == ATTRIBUTION
        assert [item["slug"] for item in held["parameters"]] == [
            parameter.slug for parameter in dashboard.parameters
        ], dashboard.name
    assert "https://www.gdeltproject.org/" in ATTRIBUTION and "https://www.sec.gov/" in ATTRIBUTION
    # The dashboard of phase P0 is gone; its question is a part of the industry dashboard.
    assert metabase.find_dashboard(TRACER_DASHBOARD) is None
    assert CARD_NAME in [question.name for question in INDUSTRY.questions]


def test_the_filters_of_the_three_dashboards_work(checked: dict[str, Any]) -> None:
    # The check sets each filter to two values with data, through the dashboard, and compares
    # one result of each dashboard with a direct query of the user bi.
    assert (checked["passed"], checked["problems"]) == (True, [])
    filters = {name: sorted(entry["filters"]) for name, entry in checked["dashboards"].items()}
    assert filters == {
        WATCHLIST.name: ["company", "date_from", "date_to"],
        INDUSTRY.name: ["country", "date_from", "date_to", "division", "event_root_code"],
        HEALTH.name: ["date_from", "date_to"],
    }
    for name, entry in checked["dashboards"].items():
        assert len(entry["questions"]) == len(
            next(item for item in DASHBOARDS if item.name == name).questions
        )
        for slug, record in entry["filters"].items():
            assert len(record["values"]) == 2 and record["changes"], (name, slug)
        comparison = entry["comparison"]
        assert comparison["through_metabase"] == comparison["direct_as_bi"] > 0, name


def test_the_company_filter_offers_the_watchlist_companies(
    provisioned: dict[str, Any], metabase: MetabaseClient, bi: Client
) -> None:
    offered = metabase.parameter_values(provisioned["dashboards"][WATCHLIST.name], "company")

    names = bi.query(
        "SELECT name FROM marts.dim_company WHERE is_current AND is_watchlist ORDER BY name"
    ).result_rows
    assert offered == [row[0] for row in names]
    # The five demo companies.
    assert len(offered) == 5


def test_a_precision_number_stands_beside_the_limits_of_the_gold_labels() -> None:
    (question,) = [item for item in HEALTH.questions if "precision" in item.sql]

    assert GOLD_LABEL_LIMITS in question.description
    assert HEALTH.notes == (GOLD_LABEL_LIMITS,)


def test_a_second_run_of_the_provisioning_changes_no_identifier(
    provisioned: dict[str, Any], metabase: MetabaseClient
) -> None:
    def identifiers() -> dict[str, list[tuple[int, int | None]]]:
        return {
            name: [(card["id"], card["card_id"]) for card in layout(metabase, dashboard_id)]
            for name, dashboard_id in provisioned["dashboards"].items()
        }

    before = identifiers()

    again = provision(metabase)

    assert again["cards"] == provisioned["cards"]
    assert again["dashboards"] == provisioned["dashboards"]
    assert again["removed_dashboards"] == []
    assert identifiers() == before


def test_the_chart_of_the_tracer_equals_raw_minus_quarantined_minus_duplicates(
    provisioned: dict[str, Any],
    metabase: MetabaseClient,
    bi: Client,
    expected: dict[str, int],
) -> None:
    # The acceptance criterion of phase P0, read after every module of the demo: the total of
    # the question, through the API of Metabase, equals the rows which the recorded files give.
    rows = metabase.card_rows(provisioned["cards"][CARD_NAME])
    total = sum(int(row[1]) for row in rows)

    assert total == expected["raw_lines"] - expected["quarantined"] - expected["duplicates"]
    assert total == expected["committed"]
    assert len(rows) > 1  # a chart of several CAMEO root codes, not a single number
    in_the_mart = bi.query("SELECT sum(events) FROM marts.fct_gdelt_event_daily").result_rows
    assert in_the_mart == [(total,)]


def test_the_user_bi_reads_marts_and_ops_and_nothing_below(bi: Client) -> None:
    """Metabase connects as ``bi``: the user reads the two databases of the dashboards and
    nothing below them, and changes nothing (blueprint 5.8)."""
    assert bi.query("SELECT count() FROM marts.fct_gdelt_event_daily").result_rows[0][0] > 0
    assert bi.query("SELECT count() FROM ops.ops_mart_freshness").result_rows[0][0] > 0
    for forbidden in (
        "lake.gdelt_event",
        "staging.stg_gdelt__event",
        "intermediate.int_news__documents",
        "seeds.watchlist",
    ):
        with pytest.raises(Exception, match=DENIED):
            bi.query(f"SELECT count() FROM {forbidden}")
    with pytest.raises(Exception, match=DENIED):
        bi.query("SELECT count() FROM postgresql(pg_ops, schema = 'ops', table = 'pipeline_run')")
    with pytest.raises(Exception, match=DENIED):
        bi.command("TRUNCATE TABLE marts.fct_gdelt_event_daily")
