"""The evidence of the AWS host for the exit gate of week 3 (work package WP-13).

Reads the operational database, the lake and the warehouse of the stack in which it runs and
prints one JSON document: the GDELT ledger with the latency of a period, the request log and
the object ledger of the SEC, the sizes of the silver tables, the marts, the pipeline version
of rows and runs, and the commit times on the lake. The script sends no request to a source
and changes nothing.

The script is not part of the image. On the host it reaches the interpreter of the scheduler
container on standard input, from the release folder or from the laptop:

    docker exec -i gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/python - \\
        --from 2026-11-29T08:00:00+00:00 --to 2026-11-29T16:15:00+00:00 \\
        < benchmarks/p2_host/evidence.py > evidence.json

On the laptop the same command works in the toolbox of a stack.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from collections import Counter
from typing import Any

from gbmi.config import get_settings
from gbmi.core.clock import parse_instant, utc_now
from gbmi.lake.catalog import load_lake_catalog
from gbmi.lake.tables import SEC_SCHEMAS, SILVER_SCHEMAS
from gbmi.ledger.db import connect
from gbmi.ops.requests import max_requests_in_session_window, max_requests_in_window, request_counts
from gbmi.warehouse.client import connect as warehouse

SEC = "sec"
GDELT = "gdelt"
ARCHIVE_PATH = "/Archives/edgar/daily-index/bulkdata/submissions.zip"
FINAL_STATES = ("loaded", "not_published", "superseded")
META = 1326801
SEC_MARTS = (
    "dim_company",
    "fct_filing",
    "fct_filing_item",
    "fct_financial_fact",
    "fct_financial_metric",
)


def rows(connection: Any, statement: str, *arguments: Any) -> list[dict[str, Any]]:
    cursor = connection.execute(statement, arguments)
    names = [column.name for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def summary(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    p95 = ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]
    return {
        "count": len(values),
        "median": round(statistics.median(values), 1),
        "p95": round(p95, 1),
        "max": round(ordered[-1], 1),
    }


def gdelt_evidence(connection: Any, first: Any, last: Any) -> dict[str, Any]:
    slots = rows(
        connection,
        "SELECT feed, state, extract(epoch FROM verified_at - listed_at) AS verified, "
        "extract(epoch FROM loaded_at - listed_at) AS loaded FROM ops.source_slot "
        "WHERE source = %s AND slot_ts >= %s AND slot_ts <= %s",
        GDELT,
        first,
        last,
    )
    latency: dict[str, dict[str, list[float]]] = {}
    for slot in slots:
        if slot["state"] != "loaded":
            continue
        for scope in (slot["feed"], "all"):
            measures = latency.setdefault(scope, {"listed_to_verified": [], "listed_to_silver": []})
            if slot["verified"] is not None:
                measures["listed_to_verified"].append(float(slot["verified"]))
            if slot["loaded"] is not None:
                measures["listed_to_silver"].append(float(slot["loaded"]))
    return {
        "slots_by_day": rows(
            connection,
            "SELECT (slot_ts AT TIME ZONE 'UTC')::date AS day, state, count(*) AS slots "
            "FROM ops.source_slot WHERE source = %s GROUP BY 1, 2 ORDER BY 1, 2",
            GDELT,
        ),
        "period": {
            "from": first,
            "to": last,
            "slots_by_state": dict(Counter(slot["state"] for slot in slots)),
            "latency_seconds": {
                scope: {name: summary(values) for name, values in measures.items()}
                for scope, measures in sorted(latency.items())
            },
            "runs": rows(
                connection,
                "SELECT dag_id, task_id, status, count(*) AS runs, min(started_at) AS first, "
                "max(started_at) AS last, max(gap) AS longest_gap_seconds FROM ("
                "SELECT dag_id, task_id, status, started_at, extract(epoch FROM started_at - "
                "lag(started_at) OVER (PARTITION BY dag_id, task_id ORDER BY started_at)) AS gap "
                "FROM ops.pipeline_run WHERE dag_id LIKE 'gdelt%%' AND started_at >= %s "
                "AND started_at <= %s) AS run GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
                first,
                last,
            ),
        },
    }


def sec_evidence(connection: Any) -> dict[str, Any]:
    return {
        "requests": {
            "by_outcome": request_counts(connection, source=SEC),
            "max_in_one_second": max_requests_in_window(connection, source=SEC),
            "max_in_one_second_of_one_client": max_requests_in_session_window(
                connection, source=SEC
            ),
            "by_run": rows(
                connection,
                "SELECT coalesce(run_id, '(none)') AS run_id, count(*) AS requests, "
                "sum(byte_count) AS bytes, min(granted_at) AS first_request, "
                "max(granted_at) AS last_request, sum(waited_ms) AS waited_ms "
                "FROM ops.source_request WHERE source = %s GROUP BY 1 ORDER BY min(request_id)",
                SEC,
            ),
            "by_status": rows(
                connection,
                "SELECT http_status, outcome, count(*) AS requests FROM ops.source_request "
                "WHERE source = %s GROUP BY 1, 2 ORDER BY 1, 2",
                SEC,
            ),
            "archive": rows(
                connection,
                "SELECT granted_at, duration_ms, byte_count, http_status, outcome "
                "FROM ops.source_request WHERE source = %s AND path = %s ORDER BY request_id",
                SEC,
                ARCHIVE_PATH,
            ),
        },
        "circuit": rows(
            connection,
            "SELECT open_count, locked, blocked_until FROM ops.source_circuit WHERE source = %s",
            SEC,
        ),
        "circuit_events": rows(connection, "SELECT count(*) AS events FROM ops.circuit_event"),
        "runs": rows(
            connection,
            "SELECT entry_point, run_id, status, started_at, duration_ms, row_count, byte_count, "
            "pipeline_version FROM ops.pipeline_run WHERE entry_point LIKE 'sec.%%' "
            "ORDER BY pipeline_run_id",
        ),
        "objects": rows(
            connection,
            "SELECT dataset, state, count(*) AS objects, min(object_date) AS first_date, "
            "max(object_date) AS last_date, sum(byte_count) AS bytes FROM ops.source_object "
            "WHERE source = %s GROUP BY 1, 2 ORDER BY 1, 2",
            SEC,
        ),
        "objects_not_final": rows(
            connection,
            "SELECT count(*) AS objects FROM ops.source_object WHERE source = %s "
            "AND state <> ALL(%s)",
            SEC,
            list(FINAL_STATES),
        ),
        "units": rows(
            connection,
            "SELECT table_name, count(*) AS versions, sum(committed_rows) AS committed_rows, "
            "sum(quarantined_rows) AS quarantined_rows, sum(duration_ms) AS duration_ms "
            "FROM ops.silver_partition WHERE source = %s GROUP BY 1 ORDER BY 1",
            SEC,
        ),
        "failed_checks": rows(
            connection,
            "SELECT gate, check_name, unit, status FROM ops.dq_result WHERE status IN "
            "('failed', 'accepted') ORDER BY created_at",
        ),
    }


def version_evidence(connection: Any) -> dict[str, Any]:
    return {
        "run_records": rows(
            connection,
            "SELECT pipeline_version, count(*) AS records, min(started_at) AS first, "
            "max(started_at) AS last FROM ops.pipeline_run GROUP BY 1 ORDER BY 3",
        ),
        "partition_versions": rows(
            connection,
            "SELECT pipeline_version, count(*) AS versions FROM ops.silver_partition "
            "GROUP BY 1 ORDER BY 1",
        ),
    }


def commit_evidence(connection: Any) -> list[dict[str, Any]]:
    """The seconds of the Iceberg commits, from the partition versions (commit_ms)."""
    found = rows(
        connection,
        "SELECT source, table_name, (detail->>'commit_ms')::float AS commit_ms "
        "FROM ops.silver_partition WHERE detail->>'commit_ms' IS NOT NULL",
    )
    by_table: dict[tuple[str, str], list[float]] = {}
    for row in found:
        by_table.setdefault((row["source"], row["table_name"]), []).append(row["commit_ms"] / 1000)
        by_table.setdefault((row["source"], "(all tables)"), []).append(row["commit_ms"] / 1000)
    return [
        {"source": source, "table": table, "commit_seconds": summary(values)}
        for (source, table), values in sorted(by_table.items())
    ]


def lake_evidence() -> dict[str, Any]:
    settings = get_settings()
    catalog = load_lake_catalog(settings)
    result: dict[str, Any] = {"backend": settings.lake_backend.value, "tables": {}}
    for name in (*SILVER_SCHEMAS, *SEC_SCHEMAS):
        identifier = (settings.silver_namespace, name)
        if not catalog.table_exists(identifier):
            result["tables"][name] = {"exists": False}
            continue
        table = catalog.load_table(identifier)
        files = [task.file for task in table.scan().plan_files()]
        versions = table.scan(selected_fields=("_pipeline_version",)).to_arrow()
        result["tables"][name] = {
            "rows": sum(file.record_count for file in files),
            "data_files": len(files),
            "bytes": sum(file.file_size_in_bytes for file in files),
            "rows_by_pipeline_version": dict(Counter(versions["_pipeline_version"].to_pylist())),
        }

    def column(name: str, field: str) -> list[Any]:
        table = catalog.load_table((settings.silver_namespace, name))
        return list(table.scan(selected_fields=(field,)).to_arrow()[field].to_pylist())

    if result["tables"].get("sec_filing_index", {}).get("rows"):
        dates = sorted(set(column("sec_filing_index", "index_date")))
        result["index_files"] = {"count": len(dates), "first": dates[0], "last": dates[-1]}
    if result["tables"].get("sec_company_snapshot", {}).get("rows"):
        days = column("sec_company_snapshot", "snapshot_date")
        result["snapshot"] = {"days": sorted({str(day) for day in days}), "rows": len(days)}
    for name in ("sec_filing_detail", "sec_xbrl_fact", "sec_company_former_name"):
        if result["tables"].get(name, {}).get("rows"):
            result[f"{name}_companies"] = len(set(column(name, "cik")))
    return result


def warehouse_evidence() -> dict[str, Any]:
    client = warehouse()
    try:
        tables = client.query(
            "SELECT database, name, total_rows FROM system.tables "
            "WHERE database IN ('marts', 'ops', 'lake') ORDER BY database, name"
        ).result_rows
        meta = client.query(
            "SELECT name, history_source, toString(valid_from), toString(valid_to), is_current "
            f"FROM marts.dim_company WHERE cik = {META} ORDER BY valid_from"
        ).result_rows
        provenance = {}
        for mart in SEC_MARTS:
            provenance[mart] = client.query(
                "SELECT _pipeline_version, _silver_snapshot_id, toString(max(_built_at)), "
                f"count() FROM marts.{mart} GROUP BY 1, 2 ORDER BY 1, 2"
            ).result_rows
    finally:
        client.close()
    return {
        "tables": [list(row) for row in tables],
        "dim_company_of_meta": [list(row) for row in meta],
        "mart_rows_by_pipeline_version": {
            mart: [list(row) for row in found] for mart, found in provenance.items()
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--from", dest="first", required=True, help="start of the period")
    parser.add_argument("--to", dest="last", required=True, help="end of the period")
    arguments = parser.parse_args()
    first, last = parse_instant(arguments.first), parse_instant(arguments.last)
    result: dict[str, Any] = {"evaluated_at": utc_now().isoformat(timespec="seconds")}
    with connect(autocommit=True) as connection:
        result["gdelt"] = gdelt_evidence(connection, first, last)
        result["sec"] = sec_evidence(connection)
        result["versions"] = version_evidence(connection)
        result["commits"] = commit_evidence(connection)
    result["lake"] = lake_evidence()
    result["warehouse"] = warehouse_evidence()
    json.dump(result, sys.stdout, default=str)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
