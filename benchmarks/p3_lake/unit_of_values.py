"""The cost of one commit of a unit of fixed values (week 4 plan, WP-02 step 6).

The decisions of one match version live in one partition of ``er_org_match``. The full run of a
version commits one large unit; each later day commits one small unit. The script builds a
made-up decision table with one partition which holds 30 units (one unit with a million rows
and 29 day units with 30,000 rows each), and then replaces one day unit with
``overwrite_scope`` and ``Scope.for_values``. The result says how many data files the commit
kept, wrote and removed: a commit which read and wrote the file of another unit again would
show a third operation and a new file for the other unit.

Each step runs in a process of its own, so the peak memory of the commit is the memory of the
commit alone.

Usage, in the toolbox of the demo stack:

    make toolbox STACK=gbmi-demo CMD="python -m benchmarks.p3_lake.unit_of_values"

The result is written to benchmarks/p3_lake/results/unit_of_values.json.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from gbmi.config import Environment, LakeBackend, Settings
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import Scope, overwrite_scope
from gbmi.lake.tables import TABLE_PROPERTIES, identity_partition

RESULTS = Path(__file__).resolve().parent / "results" / "unit_of_values.json"
TABLE = "er_org_match_benchmark"
VERSION = "m0123456789ab"
FIRST_DAY = date(2026, 11, 1)
DECIDED_AT = datetime(2026, 12, 1, tzinfo=UTC)
#: The columns of a decision which decide the size of a row; the real table has more.
SCHEMA = Schema(
    NestedField(1, "match_version", StringType(), required=True),
    NestedField(2, "org_string_id", StringType(), required=True),
    NestedField(3, "org_string_norm", StringType(), required=True),
    NestedField(4, "cik", LongType(), required=False),
    NestedField(5, "decision", StringType(), required=True),
    NestedField(6, "method", StringType(), required=False),
    NestedField(7, "bridge_revision", LongType(), required=True),
    NestedField(8, "decided_unit", StringType(), required=True),
    NestedField(9, "decided_at", TimestamptzType(), required=True),
)


def settings(root: Path) -> Settings:
    return Settings(
        env=Environment.LOCAL,
        lake_backend=LakeBackend.LOCAL,
        lake_uri=f"file://{root}",
        catalog_uri=f"sqlite:///{root}/catalog/catalog.db",
    )


def unit(decided_unit: str) -> Scope:
    return Scope.for_values({"match_version": VERSION, "decided_unit": decided_unit})


def decisions(decided_unit: str, rows: int, *, revision: int) -> pa.Table:
    """Made-up decisions of one unit: one accepted string in fifty."""
    identifiers = [
        hashlib.sha256(f"{decided_unit}:{number}".encode()).hexdigest()[:16]
        for number in range(rows)
    ]
    accepted = [number % 50 == 0 for number in range(rows)]
    return pa.table(
        {
            "match_version": [VERSION] * rows,
            "org_string_id": identifiers,
            "org_string_norm": [
                f"organisation name {identifier[:9]}" for identifier in identifiers
            ],
            "cik": [1_000_000 + number if hit else None for number, hit in enumerate(accepted)],
            "decision": ["auto_accept" if hit else "unmatched" for hit in accepted],
            "method": ["exact" if hit else None for hit in accepted],
            "bridge_revision": [revision] * rows,
            "decided_unit": [decided_unit] * rows,
            "decided_at": [DECIDED_AT] * rows,
        },
        schema=SCHEMA.as_arrow(),
    )


def peak_mib() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux reports kilobytes, macOS reports bytes.
    return round(peak / (1024 * 1024 if platform.system() == "Darwin" else 1024), 1)


def files(table: Any, scope: Scope | None = None) -> dict[str, int]:
    scan = table.scan() if scope is None else table.scan(row_filter=scope.row_filter)
    return {task.file.file_path: task.file.file_size_in_bytes for task in scan.plan_files()}


def load(root: Path, full_rows: int, day_rows: int, days: int) -> dict[str, Any]:
    config = settings(root)
    catalog = load_lake_catalog(config)
    namespace = ensure_silver_namespace(catalog, config)
    table = catalog.create_table(
        (namespace, TABLE),
        schema=SCHEMA,
        partition_spec=identity_partition(SCHEMA, "match_version"),
        properties=TABLE_PROPERTIES,
    )
    started = time.monotonic()
    overwrite_scope(
        table, decisions("full", full_rows, revision=1), unit("full"), run_id="benchmark"
    )
    full_seconds = time.monotonic() - started
    started = time.monotonic()
    for number in range(days):
        day = (FIRST_DAY + timedelta(days=number)).isoformat()
        overwrite_scope(
            table, decisions(day, day_rows, revision=2 + number), unit(day), run_id="benchmark"
        )
    held = files(table)
    return {
        "units": days + 1,
        "rows": table.scan().count(),
        "data_files": len(held),
        "bytes": sum(held.values()),
        "seconds_of_the_full_unit": round(full_seconds, 2),
        "seconds_of_the_day_units": round(time.monotonic() - started, 2),
        "peak_mib": peak_mib(),
    }


def replace(root: Path, day_rows: int, days: int) -> dict[str, Any]:
    config = settings(root)
    catalog = load_lake_catalog(config)
    table = catalog.load_table((config.silver_namespace, TABLE))
    # A day in the middle: units before and after the day stay in the partition.
    day = (FIRST_DAY + timedelta(days=days // 2)).isoformat()
    scope = unit(day)
    before, own = files(table), files(table, scope)
    rows_before = table.scan().count()
    data = decisions(day, day_rows + 500, revision=days + 2)
    after_data = peak_mib()
    started = time.monotonic()
    result = overwrite_scope(table, data, scope, run_id="benchmark")
    seconds = time.monotonic() - started
    after = files(table)
    return {
        "replaced_unit": scope.label,
        "new_rows": data.num_rows,
        "rows_before": rows_before,
        "rows_after": table.scan().count(),
        "seconds": round(seconds, 2),
        "peak_mib_before_the_commit": after_data,
        "peak_mib": peak_mib(),
        "operations": list(result.operations),
        "data_files_before": len(before),
        "data_files_of_the_unit_before": len(own),
        "data_files_after": len(after),
        "data_files_kept": len(set(before) & set(after)),
        "data_files_removed": len(set(before) - set(after)),
        "data_files_written": len(set(after) - set(before)),
        "bytes_written": sum(size for path, size in after.items() if path not in before),
        "files_of_other_units_changed": len((set(before) - set(own)) - set(after)),
    }


def step(arguments: list[str]) -> dict[str, Any]:
    """Run one step in a process of its own and read its result."""
    command = [sys.executable, "-m", "benchmarks.p3_lake.unit_of_values", *arguments]
    finished = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603
    if finished.returncode != 0:
        raise RuntimeError(finished.stderr[-2000:])
    loaded: dict[str, Any] = json.loads(finished.stdout.splitlines()[-1])
    return loaded


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--full-rows", type=int, default=1_000_000)
    parser.add_argument("--day-rows", type=int, default=30_000)
    parser.add_argument("--days", type=int, default=29)
    parser.add_argument("--out", type=Path, default=RESULTS)
    parser.add_argument("--phase", choices=["load", "replace"])
    parser.add_argument("--root", type=Path)
    args = parser.parse_args()

    if args.phase == "load":
        print(json.dumps(load(args.root, args.full_rows, args.day_rows, args.days)))
        return
    if args.phase == "replace":
        print(json.dumps(replace(args.root, args.day_rows, args.days)))
        return

    shared = Path("/lake/_test")
    base = shared if shared.parent.is_dir() else Path(tempfile.gettempdir())
    root = base / "p3-unit-of-values"
    shutil.rmtree(root, ignore_errors=True)
    sizes = ["--full-rows", str(args.full_rows), "--day-rows", str(args.day_rows)]
    sizes += ["--days", str(args.days)]
    try:
        results = {
            "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "machine": f"{platform.system()} {platform.machine()}",
            "full_rows": args.full_rows,
            "day_rows": args.day_rows,
            "load": step(["--phase", "load", "--root", str(root), *sizes]),
            "replace_one_day_unit": step(["--phase", "replace", "--root", str(root), *sizes]),
        }
    finally:
        shutil.rmtree(root, ignore_errors=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
