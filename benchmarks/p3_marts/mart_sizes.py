"""The rows and the bytes on disk of each mart of the working stack (week 4 plan, WP-12 step 2).

One entry for each table of the databases marts and ops: the rows, the bytes on disk, the
bytes before compression, the partitions and the parts. The script reads the system tables of
ClickHouse as the administrator of the stack, and no row of a mart.

    make toolbox CMD="python -m benchmarks.p3_marts.mart_sizes --out <file>"
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from gbmi.warehouse.client import connect

DATABASES = ("marts", "ops")


def admin() -> Any:
    """A ClickHouse client which may read the system tables."""
    host, port = os.environ["DBT_CH_HOST"], os.environ.get("DBT_CH_PORT", "8123")
    return connect(f"http://default:{os.environ['CLICKHOUSE_ADMIN_PASSWORD']}@{host}:{port}")


def sizes(client: Any) -> dict[str, dict[str, int]]:
    tables = client.query(
        "SELECT database, name FROM system.tables WHERE database IN %(databases)s "
        "AND engine LIKE '%%MergeTree' AND name NOT LIKE '%%__dbt_%%' ORDER BY database, name",
        parameters={"databases": DATABASES},
    ).result_rows
    parts = {
        (database, table): (rows, on_disk, uncompressed, partitions, count)
        for database, table, rows, on_disk, uncompressed, partitions, count in client.query(
            "SELECT database, table, sum(rows), sum(bytes_on_disk), "
            "sum(data_uncompressed_bytes), uniqExact(partition), count() FROM system.parts "
            "WHERE database IN %(databases)s AND active GROUP BY database, table",
            parameters={"databases": DATABASES},
        ).result_rows
    }
    result: dict[str, dict[str, int]] = {}
    for database, table in tables:
        rows, on_disk, uncompressed, partitions, count = parts.get((database, table), (0,) * 5)
        result[f"{database}.{table}"] = {
            "rows": int(rows),
            "bytes_on_disk": int(on_disk),
            "bytes_uncompressed": int(uncompressed),
            "partitions": int(partitions),
            "parts": int(count),
        }
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="The size of each mart.")
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    client = admin()
    try:
        result = sizes(client)
    finally:
        client.close()
    total = {
        key: sum(entry[key] for entry in result.values())
        for key in ("rows", "bytes_on_disk", "bytes_uncompressed")
    }
    options.out.parent.mkdir(parents=True, exist_ok=True)
    options.out.write_text(
        json.dumps({"tables": result, "total": total}, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps({"tables": len(result), **total}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
