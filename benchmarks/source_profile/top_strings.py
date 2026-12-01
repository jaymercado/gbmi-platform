"""Profile the organisation strings of the open side (week 4 plan 3.3 and WP-03 step 3).

A profile, not a matcher. The seed lists of entity resolution are written from what the profile
shows, and the profile shows strings of the open side only: the last character of the
identifier of a string is 0 to 7. The strings of the held-out side stay unseen, so the held-out
half of the gold set can measure the lists (week 4 plan 3.3, "The open side and the held-out
side").

The script reads ``gdelt_gkg_org`` of the stack for a range of days and sends no request. The
result lists the strings of the open side with the most documents, with the document count of
each string, and marks the strings which the first gold sheet holds.

Usage, in the toolbox of the working stack:

    PROFILE="python -m benchmarks.source_profile.top_strings"
    make toolbox CMD="$PROFILE"            # prints the first rows and writes nothing
    make toolbox CMD="$PROFILE --write"    # writes the result file
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.compute as pc

from gbmi.config import get_settings
from gbmi.core.text import normalise_text
from gbmi.er.seeds import OPEN_SIDE, is_open_side
from gbmi.lake.catalog import load_lake_catalog
from gbmi.lake.commit import Unit
from gbmi.lake.tables import GDELT_GKG_ORG

REPO = Path(__file__).resolve().parents[2]
GOLD_SHEET = REPO / "config" / "labelling" / "gold_sheet_v0.csv"
RESULTS = REPO / "benchmarks" / "source_profile" / "results"
#: The 30 days of phase P1.
FIRST_DAY, LAST_DAY = date(2026, 10, 26), date(2026, 11, 24)
SIZE = 500
_OPEN_SIDE = f"[{''.join(sorted(OPEN_SIDE))}]$"


def gold_sheet_strings() -> set[str]:
    """The strings of the first gold sheet, in the normal form."""
    with GOLD_SHEET.open(encoding="utf-8", newline="") as stream:
        return {normalise_text(row["org_string"]) for row in csv.DictReader(stream)}


def documents_of_the_open_side(first: date, last: date) -> tuple[Counter[str], dict[str, int]]:
    """The documents of each string of the open side, and what the script read."""
    settings = get_settings()
    table = load_lake_catalog(settings).load_table((settings.silver_namespace, GDELT_GKG_ORG))
    found: Counter[str] = Counter()
    read = {"days": 0, "days_with_rows": 0, "rows": 0, "rows_of_the_open_side": 0}
    day = first
    while day <= last:
        read["days"] += 1
        rows_of_day = 0
        scan = table.scan(
            row_filter=Unit(day).row_filter, selected_fields=("org_string_id", "org_string_norm")
        )
        for batch in scan.to_arrow_batch_reader():
            rows_of_day += batch.num_rows
            # One row is one document and one string: the rows of a string are its documents.
            kept = batch.filter(pc.match_substring_regex(batch["org_string_id"], _OPEN_SIDE))
            read["rows_of_the_open_side"] += kept.num_rows
            for item in pc.value_counts(kept["org_string_norm"]).to_pylist():
                found[item["values"]] += item["counts"]
        read["rows"] += rows_of_day
        read["days_with_rows"] += rows_of_day > 0
        day += timedelta(days=1)
    return found, read


def profile(first: date, last: date, size: int) -> dict[str, Any]:
    documents, read = documents_of_the_open_side(first, last)
    in_sheet = gold_sheet_strings()
    ranked = sorted(documents.items(), key=lambda item: (-item[1], item[0]))
    # The filter of the scan and the rule of the package have to agree on every listed string.
    assert all(is_open_side(text) for text, _ in ranked[:size])
    return {
        "profiled_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "window": [first.isoformat(), last.isoformat()],
        **read,
        "strings_of_the_open_side": len(documents),
        "gold_sheet_strings_of_the_open_side": sum(text in documents for text in in_sheet),
        "strings": [
            {
                "rank": rank,
                "org_string_norm": text,
                "documents": count,
                "in_gold_sheet_v0": text in in_sheet,
            }
            for rank, (text, count) in enumerate(ranked[:size], start=1)
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--from", dest="first", type=date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--to", dest="last", type=date.fromisoformat, default=LAST_DAY)
    parser.add_argument("--size", type=int, default=SIZE, help="the strings of the result")
    parser.add_argument("--write", action="store_true", help="write the result file")
    args = parser.parse_args()
    result = profile(args.first, args.last, args.size)
    summary = {key: value for key, value in result.items() if key != "strings"}
    print(json.dumps(summary, indent=2))
    for row in result["strings"][:40]:
        mark = "sheet" if row["in_gold_sheet_v0"] else ""
        print(f"{row['rank']:>4} {row['documents']:>8}  {row['org_string_norm']}  {mark}")
    if not args.write:
        return 0
    if result["days_with_rows"] != result["days"]:
        print("a day of the window holds no row: nothing was written")
        return 1
    target = RESULTS / f"top-strings-open-side-{args.first}-to-{args.last}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {target.relative_to(REPO)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
