"""A commit of a unit of fixed values on the local catalog (week 4 plan, WP-02 step 5).

The decisions of one match version live in one partition. One commit replaces one unit of the
partition: one match version and one decided unit. The tests show what the plan needs from
PyIceberg: two units of one partition do not touch each other, and each unit is one data file.
"""

from __future__ import annotations

import pyarrow as pa
import pytest
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import LongType, NestedField, StringType

from gbmi.config import get_settings
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import Scope, UnitMismatchError, overwrite_scope, unit_rows
from gbmi.lake.tables import create_table_if_missing

VERSION = "m0123456789ab"
OTHER = "mfedcba987654"
SCHEMA = Schema(
    NestedField(1, "match_version", StringType(), required=True),
    NestedField(2, "decided_unit", StringType(), required=True),
    NestedField(3, "org_string_id", StringType(), required=True),
    NestedField(4, "bridge_revision", LongType(), required=True),
)


@pytest.fixture
def table(stack: str) -> Table:
    settings = get_settings()
    catalog = load_lake_catalog(settings)
    namespace = ensure_silver_namespace(catalog, settings)
    return create_table_if_missing(
        catalog, namespace, "unit_of_values", SCHEMA, partition_column="match_version"
    )


def unit(decided_unit: str, version: str = VERSION) -> Scope:
    return Scope.for_values({"match_version": version, "decided_unit": decided_unit})


def decisions(scope: Scope, count: int, revision: int = 1) -> pa.Table:
    version, decided_unit = dict(scope.values)["match_version"], dict(scope.values)["decided_unit"]
    return pa.Table.from_pylist(
        [
            {
                "match_version": version,
                "decided_unit": decided_unit,
                "org_string_id": f"{decided_unit}-{number:06d}"[:16],
                "bridge_revision": revision,
            }
            for number in range(count)
        ],
        schema=SCHEMA.as_arrow(),
    )


def files(table: Table, scope: Scope | None = None) -> set[str]:
    scan = table.scan() if scope is None else table.scan(row_filter=scope.row_filter)
    return {task.file.file_path for task in scan.plan_files()}


def test_two_units_of_one_partition_do_not_touch_each_other(table: Table) -> None:
    full, day, next_day = unit("full"), unit("2026-12-01"), unit("2026-12-02")
    overwrite_scope(table, decisions(full, 50), full)
    overwrite_scope(table, decisions(day, 7), day)
    overwrite_scope(table, decisions(next_day, 3), next_day)

    # Each unit is one data file of the one partition.
    assert len(files(table)) == 3
    kept = files(table, full) | files(table, next_day)
    assert len(files(table, full)) == len(files(table, day)) == 1

    # The incremental run of the day adds decisions and replaces the unit of the day.
    result = overwrite_scope(table, decisions(day, 9, revision=2), day)

    # The commit dropped one file and added one file: no data file was read and written again.
    assert result.operations == ("delete", "append")
    assert files(table, full) | files(table, next_day) == kept
    assert len(files(table)) == 3
    assert (unit_rows(table, full), unit_rows(table, day), unit_rows(table, next_day)) == (50, 9, 3)
    assert table.scan().count() == 62


def test_a_unit_of_another_version_lives_in_another_partition(table: Table) -> None:
    first, second = unit("full"), unit("full", OTHER)
    overwrite_scope(table, decisions(first, 5), first)
    overwrite_scope(table, decisions(second, 6), second)
    before = files(table, first)

    # A full run of the second version replaces the unit of the second version only.
    overwrite_scope(table, decisions(second, 8), second)

    assert files(table, first) == before
    assert (unit_rows(table, first), unit_rows(table, second)) == (5, 8)


def test_an_empty_result_empties_the_unit_and_a_foreign_row_stops_the_commit(table: Table) -> None:
    full, day = unit("full"), unit("2026-12-01")
    overwrite_scope(table, decisions(full, 5), full)
    overwrite_scope(table, decisions(day, 4), day)

    with pytest.raises(UnitMismatchError, match="decided_unit full"):
        overwrite_scope(table, decisions(full, 2), day)
    assert (unit_rows(table, full), unit_rows(table, day)) == (5, 4)

    overwrite_scope(table, decisions(day, 0), day)

    assert (unit_rows(table, full), unit_rows(table, day)) == (5, 0)
    assert len(files(table)) == 1
