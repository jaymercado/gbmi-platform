"""Merge the labelling passes of a sheet (week 4 plan, change C29).

Two passes label every row of a sheet with one method, and no pass has the labels of the other
pass. A third pass labels each row on which the two passes differ, in the label or in the CIK,
without the two labels. The label of a row is the label of the two passes when the passes
agree, and the label of the third pass otherwise.

A file of a pass has the columns ``row``, ``org_string``, ``label``, ``cik`` and ``note``; the
file of the third pass holds the rows which differ, with the row numbers of the sheet.

Usage:
    # 1. The rows on which the two passes differ, as a sheet for the third pass:
    uv run python tools/merge_label_passes.py --sheet S --pass-1 A --pass-2 B --differ-out D
    # 2. The labels into the sheet, and the labels of each pass into the key file:
    uv run python tools/merge_label_passes.py --sheet S --key K --pass-1 A --pass-2 B --pass-3 C
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from collections import Counter
from pathlib import Path

LABELS = frozenset({"company_in_universe", "company_not_in_universe", "not_a_company", "ambiguous"})
PASS_COLUMNS = ("row", "org_string", "label", "cik", "note")
KEY_PASS_COLUMNS = (
    "label_pass_1",
    "cik_pass_1",
    "label_pass_2",
    "cik_pass_2",
    "label_pass_3",
    "cik_pass_3",
)


class PassError(ValueError):
    """A file of a pass does not fit the sheet."""


def read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        return list(reader.fieldnames or []), list(reader)


def render(columns: list[str], rows: list[dict[str, str]]) -> str:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def read_pass(path: Path, sheet: list[dict[str, str]]) -> dict[int, dict[str, str]]:
    """The labels of one pass by the row number of the sheet, checked against the sheet."""
    columns, rows = read(path)
    if tuple(columns) != PASS_COLUMNS:
        raise PassError(f"{path.name}: the header has to be {','.join(PASS_COLUMNS)}")
    found: dict[int, dict[str, str]] = {}
    for row in rows:
        number = int(row["row"])
        if not 1 <= number <= len(sheet) or number in found:
            raise PassError(f"{path.name}: the row number {number} is unknown or stands twice")
        if row["org_string"] != sheet[number - 1]["org_string"]:
            raise PassError(f"{path.name}: row {number} does not name the string of the sheet")
        label, cik = row["label"].strip(), row["cik"].strip()
        if label not in LABELS:
            raise PassError(f"{path.name}: row {number} has no label of the four")
        if cik and not cik.isdigit():
            raise PassError(f"{path.name}: row {number}: the CIK is not digits only")
        if (label == "company_in_universe") > bool(cik):
            raise PassError(f"{path.name}: row {number} needs a CIK")
        if label in ("company_not_in_universe", "not_a_company") and cik:
            raise PassError(f"{path.name}: row {number} has a CIK but the label {label}")
        found[number] = {"label": label, "cik": cik, "note": row["note"].strip()}
    return found


def differing(first: dict[int, dict[str, str]], second: dict[int, dict[str, str]]) -> list[int]:
    """The rows on which the two passes differ in the label or in the CIK."""
    return [
        number
        for number in sorted(first)
        if (first[number]["label"], first[number]["cik"])
        != (second[number]["label"], second[number]["cik"])
    ]


def merge(
    sheet: list[dict[str, str]],
    first: dict[int, dict[str, str]],
    second: dict[int, dict[str, str]],
    third: dict[int, dict[str, str]],
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """The sheet with the labels, and the labels of each pass for the key file."""
    numbers = set(range(1, len(sheet) + 1))
    if set(first) != numbers or set(second) != numbers:
        raise PassError("a pass does not hold every row of the sheet")
    differ = set(differing(first, second))
    if set(third) != differ:
        raise PassError("the third pass does not hold exactly the rows which differ")
    labelled: list[dict[str, str]] = []
    passes: list[dict[str, str]] = []
    for number, row in enumerate(sheet, start=1):
        final = third[number] if number in differ else first[number]
        labelled.append({**row, **final})
        decided = third.get(number, {"label": "", "cik": ""})
        passes.append(
            {
                "label_pass_1": first[number]["label"],
                "cik_pass_1": first[number]["cik"],
                "label_pass_2": second[number]["label"],
                "cik_pass_2": second[number]["cik"],
                "label_pass_3": decided["label"],
                "cik_pass_3": decided["cik"],
            }
        )
    return labelled, passes


def summary(
    first: dict[int, dict[str, str]],
    second: dict[int, dict[str, str]],
    third: dict[int, dict[str, str]] | None = None,
) -> dict[str, object]:
    differ = differing(first, second)
    labels_differ = [
        number for number in differ if first[number]["label"] != second[number]["label"]
    ]
    result: dict[str, object] = {
        "rows": len(first),
        "rows_on_which_the_passes_agree": len(first) - len(differ),
        "rows_on_which_the_passes_differ": len(differ),
        "rows_which_differ_in_the_label": len(labels_differ),
        "rows_which_differ_in_the_cik_alone": len(differ) - len(labels_differ),
        "labels_pass_1": dict(sorted(Counter(row["label"] for row in first.values()).items())),
        "labels_pass_2": dict(sorted(Counter(row["label"] for row in second.values()).items())),
    }
    if third is not None:
        with_first = sum(
            (third[n]["label"], third[n]["cik"]) == (first[n]["label"], first[n]["cik"])
            for n in differ
        )
        with_second = sum(
            (third[n]["label"], third[n]["cik"]) == (second[n]["label"], second[n]["cik"])
            for n in differ
        )
        result["third_pass_equals_pass_1"] = with_first
        result["third_pass_equals_pass_2"] = with_second
        result["third_pass_equals_neither"] = len(differ) - with_first - with_second
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--sheet", type=Path, required=True)
    parser.add_argument("--key", type=Path)
    parser.add_argument("--pass-1", type=Path, required=True)
    parser.add_argument("--pass-2", type=Path, required=True)
    parser.add_argument("--pass-3", type=Path)
    parser.add_argument("--differ-out", type=Path, help="write the rows which differ, unlabelled")
    args = parser.parse_args()
    try:
        columns, sheet = read(args.sheet)
        first, second = read_pass(args.pass_1, sheet), read_pass(args.pass_2, sheet)
        if args.pass_3 is None:
            if args.differ_out is None:
                raise PassError("name --differ-out or --pass-3")
            rows = [
                {"row": str(number), **{**sheet[number - 1], "label": "", "cik": "", "note": ""}}
                for number in differing(first, second)
            ]
            args.differ_out.write_text(render(["row", *columns], rows), encoding="utf-8")
            print(json.dumps(summary(first, second), indent=2))
            return 0
        if args.key is None:
            raise PassError("the merge needs --key")
        third = read_pass(args.pass_3, sheet)
        labelled, passes = merge(sheet, first, second, third)
        key_columns, key = read(args.key)
        if [row["org_string"] for row in key] != [row["org_string"] for row in sheet]:
            raise PassError("the sheet and the key file do not hold the same rows")
        kept = [name for name in key_columns if name not in KEY_PASS_COLUMNS]
        merged_key = [
            {**{name: row[name] for name in kept}, **labels}
            for row, labels in zip(key, passes, strict=True)
        ]
    except (PassError, OSError, KeyError) as error:
        print(f"merge_label_passes: {error}")
        return 1
    args.sheet.write_text(render(columns, labelled), encoding="utf-8")
    args.key.write_text(render([*kept, *KEY_PASS_COLUMNS], merged_key), encoding="utf-8")
    print(json.dumps(summary(first, second, third), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
