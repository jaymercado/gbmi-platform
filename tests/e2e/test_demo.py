"""End-to-end assertions on the tracer of a ``make demo`` (week 1 plan, WP-09; week 2 plan,
WP-07).

The demo has run the tracer on the committed fixture hour. These tests then check the
acceptance criterion of phase P0 from the outside:

(a) the fixture hour holds the rows which the plan names, counted here straight from the
    fixture zips; the total of the chart is compared in ``test_dashboards.py``, after the
    provisioning of Metabase (week 4 plan, change C35);
(b) silver and the mart agree;
(c) a second run of the DAG leaves the content checksums of silver and of the mart unchanged
    (blueprint 1.5, recommendation 7).

Since week 2 the tracer works through the ledger and builds the three feeds:

(d) the twelve slots of the fixture hour are loaded in the ledger;
(e) each of the four silver tables holds the rows which an independent count of the fixture
    zips gives (``tests/e2e/fixture_counts.py``);
(f) a second run downloads nothing and leaves the content of the four tables unchanged.

They run on the Compose network: ``make demo``, or ``make e2e`` against a stack that is up.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.config import get_settings
from gbmi.core.checksum import ContentChecksum, content_checksum
from gbmi.lake.catalog import load_lake_catalog
from gbmi.lake.commit import Unit
from gbmi.ledger.db import connect as connect_ledger
from gbmi.warehouse.client import connect
from tests.e2e.airflow import FIXTURE_HOUR, AirflowClient, run_tracer

pytestmark = pytest.mark.e2e

UNIT = Unit(date(2026, 11, 25), 8)


# --- The running platform ---------------------------------------------------------------------


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


def silver_state(name: str = "gdelt_event") -> tuple[int | None, ContentChecksum]:
    """Current snapshot and content checksum of the fixture hour in a silver table."""
    settings = get_settings()
    table = load_lake_catalog(settings).load_table((settings.silver_namespace, name))
    snapshot = table.current_snapshot()
    checksum = content_checksum(table.scan(row_filter=UNIT.row_filter).to_arrow())
    return (snapshot.snapshot_id if snapshot else None), checksum


def mart_state(clickhouse: Client) -> dict[str, Any]:
    """Row count, event total and a checksum over the mart's business columns for November."""
    rows, events, checksum, snapshots, builds = clickhouse.query(
        """
        SELECT count(),
               sum(events),
               sum(cityHash64(date, action_geo_country_code, event_root_code, actor1_type1_code,
                              events, mentions, round(mean_tone, 6))),
               groupUniqArray(_silver_snapshot_id),
               groupUniqArray(_dbt_invocation_id)
        FROM marts.fct_gdelt_event_daily
        WHERE toYYYYMM(date) = 202611
        """
    ).result_rows[0]
    return {
        "rows": int(rows),
        "events": int(events),
        "checksum": int(checksum),
        "snapshots": [int(value) for value in snapshots],
        "builds": list(builds),
    }


# --- (a) ---------------------------------------------------------------------------------------


def test_fixture_hour_is_what_the_plan_says(expected: dict[str, int]) -> None:
    """The four slots of 2026-11-25 08:00-08:45 UTC: 4,023 rows, none bad, none repeated."""
    assert expected == {"raw_lines": 4023, "quarantined": 0, "duplicates": 0, "committed": 4023}


# --- (d) and (e): the ledger and the four tables ------------------------------------------------


def test_the_fixture_hour_gives_the_planned_rows_to_the_four_tables(
    expected_rows: dict[str, int],
) -> None:
    """7,882 mention lines hold 120 repeated pairs; 240 documents name 541 organisations."""
    assert expected_rows == {
        "gdelt_event": 4023,
        "gdelt_mention": 7762,
        "gdelt_gkg_doc": 240,
        "gdelt_gkg_org": 541,
    }


def test_the_twelve_slots_of_the_fixture_hour_are_loaded() -> None:
    with connect_ledger(autocommit=True) as ledger:
        states = ledger.execute(
            "SELECT feed, state, count(*), "
            "count(*) FILTER (WHERE raw_lines = parsed_rows + quarantined_rows) "
            "FROM ops.source_slot WHERE source = 'gdelt' "
            "AND slot_ts >= '2026-11-25 08:00+00' AND slot_ts < '2026-11-25 09:00+00' "
            "GROUP BY feed, state ORDER BY feed"
        ).fetchall()

    # Four slots of each feed, each loaded, each with a balanced accounting.
    assert states == [
        ("export", "loaded", 4, 4),
        ("gkg", "loaded", 4, 4),
        ("mentions", "loaded", 4, 4),
    ]


def test_the_four_silver_tables_hold_the_rows_counted_from_the_fixture_zips(
    expected_rows: dict[str, int],
) -> None:
    stored = {name: silver_state(name)[1].rows for name in expected_rows}

    assert stored == expected_rows


# --- (b) ---------------------------------------------------------------------------------------


def test_silver_and_mart_agree(clickhouse: Client, expected: dict[str, int]) -> None:
    _, silver = silver_state()
    mart = mart_state(clickhouse)

    assert silver.rows == expected["committed"]
    assert mart["events"] == silver.rows
    # ClickHouse reads the same rows through the pinned table.
    assert clickhouse.query("SELECT count() FROM lake.gdelt_event").result_rows[0][0] == silver.rows


# --- (c) ---------------------------------------------------------------------------------------


def test_second_run_leaves_the_content_checksums_unchanged(
    clickhouse: Client, expected: dict[str, int]
) -> None:
    snapshot_before, silver_before = silver_state()
    others = ("gdelt_mention", "gdelt_gkg_doc", "gdelt_gkg_org")
    others_before = {name: silver_state(name) for name in others}
    mart_before = mart_state(clickhouse)

    rerun = run_tracer(AirflowClient(), FIXTURE_HOUR, "fixture")

    snapshot_after, silver_after = silver_state()
    mart_after = mart_state(clickhouse)
    # (f) The other three tables: the same content, and a new snapshot for each.
    for name, (snapshot, checksum) in others_before.items():
        snapshot_now, checksum_now = silver_state(name)
        assert checksum_now == checksum, name
        assert snapshot_now != snapshot, name
    assert rerun["land"]["states"] == {"loaded": 12}
    # Same rows in silver; a new snapshot, by design (blueprint 5.6).
    assert silver_after == silver_before
    assert snapshot_after != snapshot_before
    assert rerun["build_silver"]["snapshot_operations"] == ["delete", "append"]
    counts = rerun["build_silver"]["counts"]
    assert {name: counts[name] for name in expected} == expected
    assert counts["parsed"] == expected["raw_lines"] - expected["quarantined"]
    # Nothing was downloaded again: the files were already in bronze.
    assert rerun["land"]["written"] == 0
    # Same rows in the mart, rebuilt by a new dbt run from the new snapshot.
    assert mart_after["checksum"] == mart_before["checksum"]
    assert (mart_after["rows"], mart_after["events"]) == (
        mart_before["rows"],
        mart_before["events"],
    )
    assert mart_after["builds"] != mart_before["builds"]
    assert mart_after["snapshots"] == [snapshot_after]
