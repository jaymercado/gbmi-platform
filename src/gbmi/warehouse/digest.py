"""The content digest of a mart partition (blueprint 7.7, item 6; week 4 plan 3.3).

One number for each partition of a mart, computed in ClickHouse over the business columns of
the mart. The number is the sum of one hash for each row: the order of the rows does not change
the number, and a row which stands twice does.

The digest leaves out the columns which differ between two builds of equal rows: the four
provenance columns of a build, and the two columns which name the match version and the revision
of the bridge. Two builds of one partition are compared only when both had the same inputs.

A row is hashed as one tuple. ``cityHash64`` over the columns as arguments gives NULL for a row
with a NULL in one column, and a sum leaves a NULL out: an article without a title would not
count. The hash of a tuple exists also when an element is NULL, and differs from the hash of a
tuple with an empty text in the same place.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from clickhouse_connect.driver.client import Client

from gbmi.warehouse.client import quote_identifier, quote_string

#: The provenance columns of a mart (blueprint 7.12).
PROVENANCE = ("_silver_snapshot_id", "_pipeline_version", "_built_at", "_dbt_invocation_id")
#: The columns which a digest leaves out.
LEFT_OUT = frozenset({*PROVENANCE, "bridge_revision", "_match_version"})
#: The digest of a partition without a row.
EMPTY_DIGEST = "0"

#: A value of a partition expression, as the variable model_partitions of dbt holds the value:
#: a text such as "2026-11-25" for a day, a number such as 202611 for a month.
PartitionValue = str | int


@dataclass(frozen=True)
class PartitionContent:
    """The rows of one partition of a mart and the digest over the business columns."""

    #: The value of the partition expression as a text: "2026-11-25", "202611".
    partition: str
    rows: int
    #: A whole number of 64 bits as a text.
    digest: str

    @classmethod
    def empty(cls, partition: PartitionValue) -> PartitionContent:
        """The content of a partition without a row."""
        return cls(str(partition), 0, EMPTY_DIGEST)


def business_columns(client: Client, database: str, table: str) -> list[str]:
    """The columns of a mart which a digest reads, in the order of the table."""
    rows = client.query(
        "SELECT name FROM system.columns WHERE database = %(database)s AND table = %(table)s "
        "ORDER BY position",
        parameters={"database": database, "table": table},
    ).result_rows
    columns = [str(row[0]) for row in rows if row[0] not in LEFT_OUT]
    if not columns:
        raise ValueError(f"{database}.{table} does not exist or has no business column")
    return columns


def partition_literal(value: PartitionValue) -> str:
    """A partition value as a literal of ClickHouse: a number as the number, a text quoted.

    The macro partition_literal of the dbt project follows the same rule.
    """
    if isinstance(value, bool):
        raise TypeError("a partition value is a text or a whole number")
    if isinstance(value, int):
        return str(value)
    return quote_string(value)


def digest_statement(
    database: str,
    table: str,
    partition_expression: str,
    columns: Sequence[str],
    partitions: Sequence[PartitionValue] | None = None,
) -> str:
    """The statement which gives the rows and the digest of each partition of a mart.

    ``partition_expression`` is the partition expression of the model as the model writes the
    expression, for example ``slot_date`` or ``toYYYYMM(date)``: code of the repository, never a
    value of a run. ``partitions`` limits the read to the named partitions.
    """
    if not columns:
        raise ValueError("a digest needs one column or more")
    relation = f"{quote_identifier(database)}.{quote_identifier(table)}"
    row = ", ".join(quote_identifier(column) for column in columns)
    where = ""
    if partitions is not None:
        if not partitions:
            raise ValueError("an empty list of partitions needs no statement")
        values = ", ".join(partition_literal(value) for value in partitions)
        where = f" WHERE {partition_expression} IN ({values})"
    return (
        f"SELECT toString({partition_expression}) AS partition, count() AS row_count, "  # noqa: S608
        f"toString(sum(cityHash64(tuple({row})))) AS digest FROM {relation}{where} "
        "GROUP BY partition ORDER BY partition"
    )


def partition_contents(
    client: Client,
    database: str,
    table: str,
    partition_expression: str,
    *,
    partitions: Sequence[PartitionValue] | None = None,
) -> dict[str, PartitionContent]:
    """The rows and the digest of each partition of a mart, by the text of the partition value.

    Without ``partitions`` the result holds every partition with a row. With ``partitions`` the
    result holds each named partition: a partition without a row has zero rows and the digest
    of an empty partition.
    """
    if partitions is not None and not partitions:
        return {}
    columns = business_columns(client, database, table)
    statement = digest_statement(database, table, partition_expression, columns, partitions)
    found = {
        str(partition): PartitionContent(str(partition), int(rows), str(digest))
        for partition, rows, digest in client.query(statement).result_rows
    }
    if partitions is None:
        return found
    return {
        str(value): found.get(str(value), PartitionContent.empty(value)) for value in partitions
    }
