"""The macro mean_of gives a mean which does not depend on the order of the rows (week 4 plan
3.5, change C68).

A sum of floats depends on the order of the additions in its last digits. Two builds of one
mart partition read equal rows in an order which ClickHouse does not fix, so a mean of floats
makes the content digest of the partition differ between two builds. The tests read the
expression of the macro from the macro file and run the expression in ClickHouse over the same
rows in two orders.
"""

from __future__ import annotations

import math
from pathlib import Path

import pytest
from clickhouse_connect.driver.client import Client

pytestmark = pytest.mark.integration

MACRO = Path(__file__).resolve().parents[3] / "dbt" / "macros" / "mean.sql"
#: 200,000 values in 50 groups, the same values in every run.
ROWS = (
    "SELECT number % 50 AS grp, (cityHash64(number) % 1000000) / 9973 - 50 AS value, number "
    "FROM numbers(200000)"
)


def expression(column: str) -> str:
    """The SQL which the macro writes for a column."""
    body = MACRO.read_text(encoding="utf-8").split("{% macro mean_of(expression) -%}")[1]
    body = body.split("{%- endmacro %}")[0]
    usable = body.split("{%- set usable -%}")[1].split("{%- endset -%}")[0].strip()
    written = body.split("{%- endset -%}")[1].strip()
    return written.replace("{{ usable }}", usable).replace("{{ expression }}", column)


def means(client: Client, seed: int, mean: str) -> dict[int, float]:
    """The mean of each group, with the rows in the order which the seed gives."""
    # The LIMIT keeps the order: ClickHouse drops an ORDER BY of a subquery without a LIMIT.
    result = client.query(
        f"SELECT grp, {mean} FROM (SELECT grp, value FROM ({ROWS}) "
        f"ORDER BY cityHash64(number, {seed}) LIMIT 1000000) GROUP BY grp ORDER BY grp",
        settings={"max_threads": 1},
    ).result_rows
    return {int(group): value for group, value in result}


def test_the_macro_gives_the_same_mean_for_two_orders_of_the_rows(clickhouse: Client) -> None:
    first = means(clickhouse, 1, expression("value"))
    second = means(clickhouse, 2, expression("value"))

    assert len(first) == 50
    assert first == second


def test_a_mean_of_floats_differs_between_two_orders_of_the_rows(clickhouse: Client) -> None:
    # The reason for the macro. When the test fails, ClickHouse adds floats in a fixed order,
    # and the macro is no longer needed.
    assert means(clickhouse, 1, "avg(value)") != means(clickhouse, 2, "avg(value)")


def test_the_macro_stays_close_to_the_mean_of_the_floats(clickhouse: Client) -> None:
    exact = means(clickhouse, 1, expression("value"))
    floats = means(clickhouse, 1, "avg(value)")

    assert max(abs(exact[group] - floats[group]) for group in exact) < 1e-9


def test_a_value_which_is_no_finite_number_counts_as_no_value(clickhouse: Client) -> None:
    values = "[1.5, 2.5, nan, inf, -inf, 1e12, NULL]::Array(Nullable(Float64))"
    mean = expression("value")

    mixed = clickhouse.query(
        f"SELECT {mean}, toTypeName({mean}) FROM (SELECT arrayJoin({values}) AS value)"
    ).result_rows[0]
    empty = clickhouse.query(
        f"SELECT {mean} FROM (SELECT arrayJoin([NULL, NULL]::Array(Nullable(Float64))) AS value)"
    ).result_rows[0]

    assert mixed[0] == 2.0 and not math.isnan(mixed[0])
    assert mixed[1] == "Nullable(Float64)"
    assert empty[0] is None
