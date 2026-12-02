"""What the modules of the news marts share on the demo stack: the day and the month of the
recorded hour, a reader for ClickHouse, the watermark of a partition, and dbt in the toolbox."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

from clickhouse_connect.driver.client import Client

from gbmi.ledger.db import connect as connect_ledger
from gbmi.warehouse.marts import ALL, MART
from gbmi.warehouse.marts import DAY as BY_DAY
from gbmi.warehouse.marts import MONTH as BY_MONTH
from tests.e2e import fixture_counts as recorded

DBT = Path(__file__).resolve().parents[2] / "dbt"
STAMP = recorded.HOUR_STAMPS[0]
#: The UTC day and the month of the recorded hour: the one partition of each model on the stack.
DAY = f"{STAMP[:4]}-{STAMP[4:6]}-{STAMP[6:8]}"
MONTH = int(STAMP[:6])


def dbt(work: Path, *arguments: str, variables: dict[str, Any] | None = None) -> dict[str, str]:
    """Run dbt in the toolbox; give the status of each node by the unique identifier."""
    command = [
        "/opt/venvs/dbt/bin/dbt",
        *arguments,
        "--project-dir",
        str(DBT),
        "--profiles-dir",
        str(DBT / "profiles"),
        "--target-path",
        str(work / "target"),
        "--vars",
        json.dumps(variables or {}),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False, timeout=900)
    assert result.returncode == 0, result.stdout[-4000:]
    results = json.loads((work / "target" / "run_results.json").read_text(encoding="utf-8"))
    return {entry["unique_id"]: entry["status"] for entry in results["results"]}


def rows(clickhouse: Client, statement: str) -> list[tuple[Any, ...]]:
    return list(clickhouse.query(statement).result_rows)


def partition_of(model: str) -> str:
    """The partition of a mart which holds the recorded hour, as a watermark names it."""
    grain = MART[model].grain
    return DAY if grain == BY_DAY else str(MONTH) if grain == BY_MONTH else ALL


def in_partition(model: str) -> str:
    """The condition which is true for the rows of the partition of the recorded hour."""
    mart = MART[model]
    if mart.grain == BY_DAY:
        return f"{mart.partition_expression} = '{DAY}'"
    if mart.grain == BY_MONTH:
        return f"{mart.partition_expression} = {MONTH}"
    return "1 = 1"


def watermark(model: str) -> dict[str, Any]:
    """The watermark of the partition of a mart which holds the recorded hour."""
    with connect_ledger(autocommit=True) as connection:
        row = connection.execute(
            "SELECT mart_build_id, silver_snapshot_ids, pipeline_version, row_count, "
            "content_digest, silver_partition_version_id FROM ops.mart_watermark "
            "WHERE model = %s AND partition_id = %s",
            (model, partition_of(model)),
        ).fetchone()
    assert row is not None, f"{model} has no watermark for the partition {partition_of(model)}"
    return {
        "mart_build_id": int(row[0]),
        "snapshot_ids": dict(row[1]),
        "pipeline_version": str(row[2]),
        "rows": int(row[3]),
        "digest": str(row[4]),
        "silver_version": row[5],
    }
