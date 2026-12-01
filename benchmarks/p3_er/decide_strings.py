"""Measure the cascade on the strings of a stack without a commit (week 4 plan, WP-05 step 3).

The script reads the distinct organisation strings of a range of days of ``gdelt_gkg_org``,
decides every string with the promoted alias snapshot and the seed lists of the stack, builds
the rows of the decision table block by block as a run of a new match version does, and writes
nothing to the lake and nothing to the registry. The result gives the seconds of the
read and of the decisions, the peak memory of the process, and the decisions by kind and by
method. The fuzzy stage is the expensive part: the blocking in DuckDB and the scoring.

Usage, in the toolbox of the working stack, after ``gbmi er build-aliases --promote``:

    BENCH="python -m benchmarks.p3_er.decide_strings"
    make toolbox CMD="$BENCH --from 2026-11-24 --to 2026-11-24 --write"
    make toolbox CMD="$BENCH --from 2026-10-26 --to 2026-11-24 --write"
"""

from __future__ import annotations

import argparse
import json
import resource
import sys
import time
from collections import Counter
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from gbmi.config import get_settings
from gbmi.core.checksum import content_checksum
from gbmi.er.cascade import Decision
from gbmi.er.fuzzy import BLOCKING_MEMORY, Blocker
from gbmi.er.lake import ErRun
from gbmi.er.resolve import (
    BLOCK_ROWS,
    decide_all,
    decisions_table,
    load_inputs,
    strings_of_units,
)
from gbmi.ledger.db import connect
from gbmi.ops import er as registry

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "benchmarks" / "p3_er" / "results"


def measure(first: date, last: date, blocking_memory: str) -> dict[str, Any]:
    settings = get_settings()
    run = ErRun(settings=settings)
    with connect(autocommit=True) as connection:
        promoted = registry.promoted_alias_snapshot(connection)
    if promoted is None:
        raise SystemExit("no alias snapshot is promoted: run gbmi er build-aliases --promote")
    started = time.monotonic()
    inputs = load_inputs(
        run, promoted.alias_snapshot_id, Path(settings.er_seeds_dir), settings.er_review_threshold
    )
    loaded = time.monotonic()
    days = [first + timedelta(days=offset) for offset in range((last - first).days + 1)]
    table = strings_of_units(run, [(day, None) for day in days])
    read = time.monotonic()
    methods: Counter[str] = Counter()
    decisions: Counter[str] = Counter()
    rows = megabytes = 0.0
    with Blocker(inputs.index.bases, memory_limit=blocking_memory) as blocker:
        # The blocks of a run of a version which is not published: each block is decided, built
        # as rows and checksummed, and then dropped; the commit of the block is left out.
        for start in range(0, table.num_rows, BLOCK_ROWS):
            part = table.slice(start, BLOCK_ROWS)
            texts = part["org_string_norm"].to_pylist()
            written = dict(zip(texts, part["org_string_raw"].to_pylist(), strict=True))

            def counted(texts: list[str] = texts) -> Iterator[Decision]:
                for decision in decide_all(texts, inputs, blocker=blocker):
                    methods[decision.method] += 1
                    yield decision

            added = decisions_table(
                run,
                inputs.match_version,
                counted(),
                written,
                bridge_revision=0,
                decided_unit="full",
            )
            content_checksum(added.table)
            decisions.update(added.by_decision)
            rows += added.rows
            megabytes = max(megabytes, added.table.nbytes / 1e6)
    decided = time.monotonic()
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "window": [first.isoformat(), last.isoformat()],
        "days": len(days),
        "alias_snapshot_id": promoted.alias_snapshot_id,
        "aliases": len(inputs.dictionary),
        "match_version": inputs.match_version,
        "review_threshold": inputs.threshold,
        "distinct_strings": table.num_rows,
        "rows_built": int(rows),
        "rows_of_a_block": BLOCK_ROWS,
        "megabytes_of_the_largest_block": round(megabytes, 1),
        "memory_of_the_blocking": blocking_memory,
        "seconds_inputs": round(loaded - started, 2),
        "seconds_read": round(read - loaded, 2),
        "seconds_decide": round(decided - read, 2),
        "strings_a_second": round(table.num_rows / max(decided - read, 0.001)),
        "peak_memory_mib": round(peak / (1024 * 1024 if sys.platform == "darwin" else 1024), 1),
        "decisions": dict(sorted(decisions.items())),
        "methods": dict(sorted(methods.items())),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--from", dest="first", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="last", type=date.fromisoformat, required=True)
    parser.add_argument("--write", action="store_true", help="write the result file")
    parser.add_argument(
        "--blocking-memory", default=BLOCKING_MEMORY, help="the memory limit of DuckDB"
    )
    args = parser.parse_args()
    result = measure(args.first, args.last, args.blocking_memory)
    print(json.dumps(result, indent=2))
    if args.write:
        RESULTS.mkdir(parents=True, exist_ok=True)
        target = RESULTS / f"decide-strings-{args.first}-to-{args.last}.json"
        target.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"wrote {target.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
