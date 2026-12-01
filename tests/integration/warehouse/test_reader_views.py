"""ClickHouse reads the reader views of the operational database (week 4 plan, F10 and WP-02).

The operational marts of phase P3 read the run records, the quality results, the registry of
entity resolution and the watermarks through the named collection ``pg_ops``, as the read-only
PostgreSQL role ``gbmi_ro``. A view of ``0008_reader_views.sql`` stands between ClickHouse and
each table. The tests read the views of the stack, as a dbt model does, and write nothing.
"""

from __future__ import annotations

import pytest
from clickhouse_connect.driver.client import Client

pytestmark = pytest.mark.integration

#: Each view with the columns which a jsonb column of the table became.
VIEWS = {
    "v_pipeline_run": {"detail"},
    "v_dq_result": {"detail"},
    "v_er_alias_snapshot": {"counts"},
    "v_er_match_version": {"inputs"},
    "v_er_publication": {"detail"},
    "v_er_eval_run": {"detail"},
    "v_mart_build": {"other_inputs", "silver_snapshot_ids"},
    "v_mart_watermark": {"other_inputs", "silver_snapshot_ids"},
}
#: What the function postgresql() makes of the plain column types of a view. Every column of
#: a view arrives as Nullable: PostgreSQL knows no NOT NULL for a column of a view.
PLAIN = {
    "Nullable(String)",
    "Nullable(Int64)",
    "Nullable(Int32)",
    "Nullable(Float64)",
    "Nullable(DateTime64(6))",
    "Nullable(Date32)",
    "Nullable(Date)",
    "Nullable(Bool)",
}


def reader(view: str) -> str:
    return f"postgresql(pg_ops, schema = 'ops', table = '{view}')"


def columns(client: Client, view: str) -> dict[str, str]:
    rows = client.query(f"DESCRIBE TABLE {reader(view)}").result_rows
    return {str(row[0]): str(row[1]) for row in rows}


@pytest.mark.parametrize("view", sorted(VIEWS))
def test_clickhouse_reads_a_reader_view_with_plain_column_types(
    clickhouse_dbt: Client, view: str
) -> None:
    found = columns(clickhouse_dbt, view)

    assert found, f"ClickHouse found no column of ops.{view}"
    assert {name: kind for name, kind in found.items() if kind not in PLAIN} == {}
    # A jsonb column of the table arrives as the text of the document.
    for name in VIEWS[view]:
        assert found[name] == "Nullable(String)"
    # The view answers a query; the stack of a test run can hold no row yet.
    count = clickhouse_dbt.query(f"SELECT count() FROM {reader(view)}").result_rows[0][0]
    assert count >= 0


def test_the_key_columns_of_the_views_keep_their_types(clickhouse_dbt: Client) -> None:
    runs = columns(clickhouse_dbt, "v_pipeline_run")
    assert (runs["pipeline_run_id"], runs["started_at"], runs["duration_ms"]) == (
        "Nullable(Int64)",
        "Nullable(DateTime64(6))",
        "Nullable(Int32)",
    )
    publications = columns(clickhouse_dbt, "v_er_publication")
    assert (
        publications["bridge_revision"]
        == publications["read_through_version_id"]
        == "Nullable(Int64)"
    )
    evaluations = columns(clickhouse_dbt, "v_er_eval_run")
    assert evaluations["precision_observed"] == "Nullable(Float64)"
    watermarks = columns(clickhouse_dbt, "v_mart_watermark")
    assert (watermarks["model"], watermarks["partition_id"], watermarks["built_at"]) == (
        "Nullable(String)",
        "Nullable(String)",
        "Nullable(DateTime64(6))",
    )
    snapshots = columns(clickhouse_dbt, "v_er_alias_snapshot")
    # A date of PostgreSQL arrives as Date32.
    assert (snapshots["sec_snapshot_date"], snapshots["alias_rows"]) == (
        "Nullable(Date32)",
        "Nullable(Int64)",
    )
    builds = columns(clickhouse_dbt, "v_mart_build")
    assert (builds["mart_build_id"], builds["status"], builds["planned_at"]) == (
        "Nullable(Int64)",
        "Nullable(String)",
        "Nullable(DateTime64(6))",
    )
