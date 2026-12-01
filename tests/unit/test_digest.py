"""The content digest of a mart partition (week 4 plan 3.3): the statement and the result."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.warehouse.digest import (
    EMPTY_DIGEST,
    LEFT_OUT,
    PartitionContent,
    business_columns,
    digest_statement,
    partition_contents,
    partition_literal,
)

COLUMNS = ["slot_date", "story_id", "title", "bridge_revision", "_match_version", "_built_at"]


class Warehouse:
    """A stand-in for the client: the columns of one table and the rows of the next answer."""

    def __init__(self, columns: list[str], answer: list[tuple[Any, ...]] | None = None) -> None:
        self.columns = columns
        self.answer = answer or []
        self.statements: list[str] = []

    @property
    def client(self) -> Client:
        return cast(Client, self)

    def query(self, statement: str, parameters: dict[str, Any] | None = None) -> Any:
        self.statements.append(statement)
        if "system.columns" in statement:
            assert parameters == {"database": "marts", "table": "fct_news_document"}
            return SimpleNamespace(result_rows=[(name,) for name in self.columns])
        return SimpleNamespace(result_rows=self.answer)


def test_a_digest_reads_the_business_columns_in_table_order() -> None:
    warehouse = Warehouse(COLUMNS)

    assert business_columns(warehouse.client, "marts", "fct_news_document") == [
        "slot_date",
        "story_id",
        "title",
    ]


def test_the_provenance_the_revision_and_the_match_version_are_left_out() -> None:
    assert (
        frozenset(
            {
                "_silver_snapshot_id",
                "_pipeline_version",
                "_built_at",
                "_dbt_invocation_id",
                "bridge_revision",
                "_match_version",
            }
        )
        == LEFT_OUT
    )


def test_a_table_without_a_business_column_is_an_error() -> None:
    with pytest.raises(ValueError, match="does not exist or has no business column"):
        business_columns(Warehouse([]).client, "marts", "fct_news_document")
    with pytest.raises(ValueError, match="does not exist or has no business column"):
        business_columns(Warehouse(["_built_at"]).client, "marts", "fct_news_document")


def test_a_row_is_hashed_as_one_tuple_and_the_hashes_are_summed() -> None:
    statement = digest_statement("marts", "fct_news_document", "slot_date", ["slot_date", "title"])

    # A tuple has a hash also when the title is NULL; the sum does not depend on the row order.
    assert statement == (
        "SELECT toString(slot_date) AS partition, count() AS row_count, "
        "toString(sum(cityHash64(tuple(`slot_date`, `title`)))) AS digest "
        "FROM `marts`.`fct_news_document` GROUP BY partition ORDER BY partition"
    )


def test_the_statement_reads_the_named_partitions_only() -> None:
    by_day = digest_statement("marts", "f", "slot_date", ["a"], ["2026-11-25", "2026-11-26"])
    by_month = digest_statement("marts", "f", "toYYYYMM(date)", ["a"], [202611])

    assert " WHERE slot_date IN ('2026-11-25', '2026-11-26') GROUP BY" in by_day
    assert " WHERE toYYYYMM(date) IN (202611) GROUP BY" in by_month
    assert by_month.startswith("SELECT toString(toYYYYMM(date)) AS partition")


def test_a_partition_value_is_a_number_or_a_quoted_text() -> None:
    assert partition_literal(202611) == "202611"
    assert partition_literal("2026-11-25") == "'2026-11-25'"
    assert partition_literal("a'b\\") == "'a\\'b\\\\'"
    with pytest.raises(TypeError):
        partition_literal(True)


def test_a_statement_needs_a_column_and_a_list_with_a_value() -> None:
    with pytest.raises(ValueError, match="one column or more"):
        digest_statement("marts", "f", "slot_date", [])
    with pytest.raises(ValueError, match="needs no statement"):
        digest_statement("marts", "f", "slot_date", ["a"], [])


def test_every_partition_with_a_row_is_in_the_result() -> None:
    warehouse = Warehouse(COLUMNS, [("2026-11-24", 3, "17"), ("2026-11-25", 240, "99")])

    contents = partition_contents(warehouse.client, "marts", "fct_news_document", "slot_date")

    assert contents == {
        "2026-11-24": PartitionContent("2026-11-24", 3, "17"),
        "2026-11-25": PartitionContent("2026-11-25", 240, "99"),
    }
    assert "`bridge_revision`" not in warehouse.statements[-1]
    assert "tuple(`slot_date`, `story_id`, `title`)" in warehouse.statements[-1]


def test_a_named_partition_without_a_row_has_the_empty_digest() -> None:
    warehouse = Warehouse(COLUMNS, [(202611, 5, "42")])

    contents = partition_contents(
        warehouse.client,
        "marts",
        "fct_news_document",
        "toYYYYMM(slot_date)",
        partitions=[202610, 202611],
    )

    assert contents == {
        "202610": PartitionContent("202610", 0, EMPTY_DIGEST),
        "202611": PartitionContent("202611", 5, "42"),
    }
    assert PartitionContent.empty("2026-11-25") == PartitionContent("2026-11-25", 0, "0")


def test_an_empty_list_of_partitions_reads_nothing() -> None:
    warehouse = Warehouse(COLUMNS)

    assert partition_contents(warehouse.client, "marts", "f", "slot_date", partitions=[]) == {}
    assert warehouse.statements == []
