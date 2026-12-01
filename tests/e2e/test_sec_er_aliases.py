"""The alias dictionary on the demo stack (week 4 plan, WP-03 step 9).

The SEC DAGs of ``test_sec_dags.py`` have loaded the ten companies of the recorded files. The
curated seed names the 50 watchlist companies, so a build on the demo stack leaves out every
curated row of a company which the recorded files do not hold. The module runs after the SEC
DAGs: pytest takes the modules of the folder in the order of their names.
"""

from __future__ import annotations

import os

import pytest

from gbmi.er.tasks import build_aliases_task, status_task
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops import er as registry
from gbmi.warehouse.client import connect

pytestmark = pytest.mark.e2e

#: The curated seed has 70 rows; 18 name one of the ten companies of the recorded files.
LEFT_OUT = 52


def test_a_build_reads_the_ten_companies_and_promotes_the_snapshot() -> None:
    summary = build_aliases_task(promote=True)

    assert (summary["companies_of_the_snapshot"], summary["companies"]) == (10, 10)
    assert (summary["curated_left_out"], summary["by_type"]["curated"]) == (LEFT_OUT, 18)
    assert summary["by_type"]["sec_name"] == 10
    assert summary["state"] == registry.PROMOTED
    status = status_task()
    assert status["alias_snapshot"]["alias_snapshot_id"] == summary["alias_snapshot_id"]
    assert status["alias_snapshot"]["curated_left_out"] == LEFT_OUT

    # Equal inputs give an equal identifier: a second build keeps the promoted snapshot.
    again = build_aliases_task()
    assert again["alias_snapshot_id"] == summary["alias_snapshot_id"]
    assert again["state"] == registry.PROMOTED
    with connect_ledger(autocommit=True) as connection:
        promoted = connection.execute(
            "SELECT count(*) FROM ops.er_alias_snapshot WHERE state = 'promoted'"
        ).fetchone()
        versions = connection.execute(
            "SELECT count(*) FROM ops.silver_partition WHERE source = 'er' AND unit_label = %s",
            (summary["unit"],),
        ).fetchone()
    assert promoted == (1,)
    assert versions is not None and versions[0] >= 2


def test_clickhouse_reads_the_promoted_snapshot_through_the_reader_view() -> None:
    status = status_task()["alias_snapshot"]
    assert status is not None, "no alias snapshot is promoted: the build of the module did not run"
    host, port = os.environ.get("DBT_CH_HOST", "clickhouse"), os.environ.get("DBT_CH_PORT", "8123")
    dbt = connect(f"http://dbt:{os.environ['DBT_CH_PASSWORD']}@{host}:{port}")

    found = dbt.query(
        "SELECT alias_snapshot_id, toString(sec_snapshot_date), alias_rows, company_count, "
        "curated_left_out FROM postgresql(pg_ops, schema = 'ops', table = 'v_er_alias_snapshot') "
        "WHERE state = 'promoted'"
    ).result_rows

    assert found == [
        (
            status["alias_snapshot_id"],
            str(status["sec_snapshot_date"]),
            status["rows"],
            10,
            LEFT_OUT,
        )
    ]
