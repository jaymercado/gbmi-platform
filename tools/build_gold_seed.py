"""Build the seed of the gold labels from the two labelling sheets (week 4 plan, WP-04 step 4).

The gold set v1 has two halves (week 4 plan 3.3):

* the tuning half: the first sheet, ``config/labelling/gold_sheet_v0.csv``, with document
  counts of eight slots;
* the held-out half: the second sheet, ``config/labelling/gold_sheet_v1_draw2.csv``, with
  document counts of 30 days. The key file of the sheet gives the stratum of each row.

The seed ``dbt/seeds/er_gold_label.csv`` holds one row for each string: the identifier, the
normal form, the string as the sheet shows it, the sheet, the stratum, the document count with
its basis, the label, the CIK, the markers of the note and the half. The free text of a note
stays in the sheet.

Usage:
    uv run python tools/build_gold_seed.py            # writes the seed
    uv run python tools/build_gold_seed.py --check    # fails when the seed differs from the sheets
"""

from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from pathlib import Path

from gbmi.core.text import normalise_text, org_string_id

REPO = Path(__file__).resolve().parents[1]
LABELLING = REPO / "config" / "labelling"
FIRST_SHEET = LABELLING / "gold_sheet_v0.csv"
SECOND_SHEET = LABELLING / "gold_sheet_v1_draw2.csv"
SECOND_KEY = LABELLING / "gold_sheet_v1_draw2.key.csv"
SEED = REPO / "dbt" / "seeds" / "er_gold_label.csv"

COLUMNS = (
    "org_string_id",
    "org_string_norm",
    "org_string",
    "sheet",
    "stratum",
    "doc_count",
    "doc_count_basis",
    "label",
    "cik",
    "note_marker",
    "half",
)
LABELS = frozenset({"company_in_universe", "company_not_in_universe", "not_a_company", "ambiguous"})
#: The markers of a note (labelling rules 3, 5 and 7): one or more at the start of the note,
#: and one at the start of a clause after a semicolon.
_MARKERS = "brand|subsidiary|otc|truncated|parsing error|generic"
_LEADING = re.compile(rf"({_MARKERS}):\s*")
_CLAUSE = re.compile(rf";\s*({_MARKERS}):")
_CIK = re.compile(r"[1-9][0-9]{0,9}")


class SheetError(ValueError):
    """A sheet breaks a rule of the labelling; the message names the sheet and the string."""


def note_markers(note: str) -> str:
    """The markers of a note in the order of the note, joined by a plus sign."""
    found: list[str] = []
    rest = note.strip()
    while (match := _LEADING.match(rest)) is not None:
        found.append(match.group(1))
        rest = rest[match.end() :]
    found += _CLAUSE.findall(rest)
    names = [marker.replace(" ", "_") for marker in found]
    return "+".join(dict.fromkeys(names))


def _read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def _row(row: dict[str, str], *, sheet: str, stratum: str, basis: str, half: str) -> dict[str, str]:
    name, label, cik = row["org_string"], row["label"].strip(), row["cik"].strip()
    if label not in LABELS:
        raise SheetError(f"{sheet}: {name!r} has no label of the four")
    if label == "company_in_universe" and not _CIK.fullmatch(cik):
        raise SheetError(f"{sheet}: {name!r} needs a CIK, digits only")
    if label == "ambiguous" and cik and not _CIK.fullmatch(cik):
        raise SheetError(f"{sheet}: {name!r}: the CIK is not digits only")
    if label in ("company_not_in_universe", "not_a_company") and cik:
        raise SheetError(f"{sheet}: {name!r} has a CIK but the label {label}")
    norm = normalise_text(name)
    if not norm:
        raise SheetError(f"{sheet}: {name!r} has no letter and no digit")
    return {
        "org_string_id": org_string_id(norm),
        "org_string_norm": norm,
        "org_string": name,
        "sheet": sheet,
        "stratum": stratum,
        "doc_count": row["doc_count"],
        "doc_count_basis": basis,
        "label": label,
        "cik": cik,
        "note_marker": note_markers(row["note"]),
        "half": half,
    }


def build(first_sheet: Path, second_sheet: Path, second_key: Path) -> list[dict[str, str]]:
    """The rows of the seed: the first sheet, then the second sheet, each in sheet order."""
    rows = [
        _row(row, sheet="v0", stratum=row["stratum"], basis="8_slots", half="tuning")
        for row in _read(first_sheet)
    ]
    second = _read(second_sheet)
    key = _read(second_key)
    if [row["org_string"] for row in second] != [row["org_string"] for row in key]:
        raise SheetError("v1_draw2: the sheet and the key file do not hold the same rows")
    rows += [
        _row(row, sheet="v1_draw2", stratum=entry["stratum"], basis="30_days", half="held_out")
        for row, entry in zip(second, key, strict=True)
    ]
    seen: dict[str, str] = {}
    for row in rows:
        if row["org_string_norm"] in seen:
            raise SheetError(
                f"{row['sheet']}: {row['org_string']!r} has the normal form of "
                f"{seen[row['org_string_norm']]!r}"
            )
        seen[row["org_string_norm"]] = row["org_string"]
    return rows


def render(rows: list[dict[str, str]]) -> str:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=list(COLUMNS), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--check", action="store_true", help="compare the seed, write nothing")
    args = parser.parse_args()
    try:
        text = render(build(FIRST_SHEET, SECOND_SHEET, SECOND_KEY))
    except SheetError as error:
        print(f"build_gold_seed: {error}")
        return 1
    if args.check:
        if not SEED.exists() or SEED.read_text(encoding="utf-8") != text:
            print(f"{SEED.relative_to(REPO)} differs from the two sheets: run the script again")
            return 1
        print(f"{SEED.relative_to(REPO)} equals the two sheets")
        return 0
    SEED.write_text(text, encoding="utf-8")
    print(f"wrote {SEED.relative_to(REPO)}: {text.count(chr(10)) - 1} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
