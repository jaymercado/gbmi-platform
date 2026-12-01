"""The second sheet of the gold set: the draw (blueprint 8.8; week 4 plan 3.3 and WP-04).

The gold set v1 has two halves. The tuning half is the first sheet of week 1. The held-out half
is a second sheet of 200 strings, drawn here from the held-out side of the organisation
strings: the last character of the identifier of a string is 8 to f. No profile and no seed
list has shown a string of that side (``gbmi.er.seeds``).

A stratum is drawn from what a string is, never from what the cascade decided:

* ``high_volume``: the 30 strings with the most documents;
* ``short_name``: 40 strings of one word with at most 6 characters, among the 2,000 strings
  with the most documents;
* ``alias_equal``: 100 strings whose normal form or base form equals an alias of the promoted
  alias snapshot, drawn in three bands of the document count;
* ``random``: 30 strings of the rest.

The sheet shows the string, the document count and up to five titles, in the order of the
identifiers. The sheet shows no stratum: the key file holds the stratum of each row and is
committed after the labels. The command prints counts and no string.
"""

from __future__ import annotations

import csv
import hashlib
import heapq
import io
import random
from collections import Counter
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gbmi.core.text import normalise_text, org_string_id
from gbmi.er.aliases import SNAPSHOT_COLUMN
from gbmi.er.lake import ErRun
from gbmi.er.normalise import base_form
from gbmi.er.seeds import OPEN_SIDE, is_open_side
from gbmi.lake.commit import Scope, Unit
from gbmi.lake.tables import (
    GDELT_GKG_DOC,
    GDELT_GKG_ORG,
    REF_COMPANY_ALIAS,
    SEC_COMPANY_FORMER_NAME,
    SEC_COMPANY_SNAPSHOT,
)

#: The seed of the draw of 2026-12-01.
SEED = 20261201
HIGH_VOLUME = "high_volume"
SHORT_NAME = "short_name"
ALIAS_EQUAL = "alias_equal"
RANDOM = "random"
#: The planned size of each stratum: 200 strings.
SIZES = {HIGH_VOLUME: 30, SHORT_NAME: 40, ALIAS_EQUAL: 100, RANDOM: 30}
#: A short name is one word of at most this many characters, among the strings with the most
#: documents.
SHORT_NAME_CHARACTERS = 6
SHORT_NAME_POOL = 2000
#: The three bands of the stratum alias_equal: the name, the lowest document count, and the
#: planned number of strings.
BANDS = (("100_or_more", 100, 34), ("10_to_99", 10, 33), ("1_to_9", 1, 33))
MAX_TITLES = 5
#: The documents of a string from which the titles are taken.
TITLE_DOCUMENTS = 40

TITLE_COLUMNS = tuple(f"title_{number}" for number in range(1, MAX_TITLES + 1))
SHEET_COLUMNS = ("org_string", "doc_count", *TITLE_COLUMNS, "label", "cik", "note")
KEY_COLUMNS = ("org_string_id", "org_string_norm", "org_string", "stratum", "band")
LOOKUP_COLUMNS = ("cik", "name", "tickers", "exchanges", "former_names")
_HELD_OUT_SIDE = f"[^{''.join(sorted(OPEN_SIDE))}]$"


class GoldError(RuntimeError):
    """The sheet cannot be drawn or written."""


@dataclass(frozen=True)
class Drawn:
    """One string of the sheet."""

    org_string_norm: str
    documents: int
    stratum: str
    #: The band of the document count; empty outside the stratum alias_equal.
    band: str = ""


def _sample(rng: random.Random, members: Sequence[str], size: int) -> list[str]:
    return rng.sample(list(members), min(size, len(members)))


def draw_sheet(
    documents: Mapping[str, int],
    aliases: AbstractSet[str],
    *,
    exclude: AbstractSet[str] = frozenset(),
    seed: int = SEED,
) -> list[Drawn]:
    """Draw the four strata from the strings of the held-out side.

    ``documents`` gives the document count of each string in the normal form. A string of the
    open side and a string of ``exclude`` (the first sheet) are never drawn, and a string joins
    one stratum only. A stratum with fewer strings than planned takes every string which
    exists, and the stratum ``random`` fills the rest (week 4 plan, WP-04).
    """
    population = {
        text: count
        for text, count in documents.items()
        if not is_open_side(text) and text not in exclude
    }
    ranked = sorted(population, key=lambda text: (-population[text], text))
    rng = random.Random(seed)  # noqa: S311 - a draw which a second run has to repeat
    drawn: dict[str, Drawn] = {}

    def take(texts: Sequence[str], stratum: str, band: str = "") -> None:
        for text in texts:
            drawn[text] = Drawn(text, population[text], stratum, band)

    take(ranked[: SIZES[HIGH_VOLUME]], HIGH_VOLUME)
    short = sorted(
        text
        for text in ranked[:SHORT_NAME_POOL]
        if text not in drawn and " " not in text and len(text) <= SHORT_NAME_CHARACTERS
    )
    take(_sample(rng, short, SIZES[SHORT_NAME]), SHORT_NAME)
    equal = [
        text
        for text in ranked
        if text not in drawn and (text in aliases or base_form(text) in aliases)
    ]
    carried = 0
    upper: int | None = None
    for band, lowest, size in BANDS:
        members = sorted(
            text
            for text in equal
            if population[text] >= lowest and (upper is None or population[text] < upper)
        )
        chosen = _sample(rng, members, size + carried)
        # A band with fewer strings than planned passes the rest to the next band.
        carried = size + carried - len(chosen)
        take(chosen, ALIAS_EQUAL, band)
        upper = lowest
    rest = sorted(text for text in population if text not in drawn)
    take(_sample(rng, rest, sum(SIZES.values()) - len(drawn)), RANDOM)
    return sorted(drawn.values(), key=lambda row: org_string_id(row.org_string_norm))


def holds_labels(path: Path) -> bool:
    """True when a sheet exists at ``path`` and one row or more has a label."""
    if not path.exists():
        return False
    with path.open(encoding="utf-8", newline="") as stream:
        return any(row.get("label") for row in csv.DictReader(stream))


def first_sheet_strings(path: Path) -> set[str]:
    """The strings of the first sheet, in the normal form."""
    with path.open(encoding="utf-8", newline="") as stream:
        return {normalise_text(row["org_string"]) for row in csv.DictReader(stream)}


def _csv(columns: Sequence[str], rows: Sequence[Sequence[object]]) -> str:
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows(rows)
    return buffer.getvalue()


# --- the data of a stack -------------------------------------------------------------------------


def _days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


def _table(run: ErRun, name: str) -> Any:
    table = run.silver(name)
    if table is None or table.current_snapshot() is None:
        raise GoldError(f"the stack holds no row of {name}")
    return table


def held_out_documents(run: ErRun, first: date, last: date) -> Counter[str]:
    """The documents of each string of the held-out side in a range of days."""
    table = _table(run, GDELT_GKG_ORG)
    found: Counter[str] = Counter()
    for day in _days(first, last):
        scan = table.scan(
            row_filter=Unit(day).row_filter, selected_fields=("org_string_id", "org_string_norm")
        )
        for batch in scan.to_arrow_batch_reader():
            kept = batch.filter(pc.match_substring_regex(batch["org_string_id"], _HELD_OUT_SIDE))
            # One row is one document and one string: the rows of a string are its documents.
            for item in pc.value_counts(kept["org_string_norm"]).to_pylist():
                found[item["values"]] += item["counts"]
    return found


def promoted_aliases(run: ErRun, alias_snapshot_id: str) -> set[str]:
    """The aliases of one snapshot, in the normal form."""
    table = _table(run, REF_COMPANY_ALIAS)
    rows = table.scan(
        row_filter=Scope.for_values({SNAPSHOT_COLUMN: alias_snapshot_id}).row_filter,
        selected_fields=("alias_norm",),
    ).to_arrow()
    return set(rows["alias_norm"].to_pylist())


def _rank(record_id: str) -> str:
    """The place of a document in an order which follows no date and which a second run repeats."""
    return hashlib.sha256(record_id.encode("utf-8")).hexdigest()


def written_forms_and_titles(
    run: ErRun, strings: AbstractSet[str], first: date, last: date
) -> tuple[dict[str, str], dict[str, list[str]]]:
    """One written form of each string, and up to five distinct titles of its documents.

    The written form is the smallest form which GDELT gives the string. The titles come from
    the 40 documents of the string which stand first in a fixed order without a date.
    """
    wanted = pa.array(sorted(strings), pa.string())
    forms: dict[str, str] = {}
    documents: dict[str, list[tuple[str, str]]] = {text: [] for text in strings}
    org = _table(run, GDELT_GKG_ORG)
    for day in _days(first, last):
        scan = org.scan(
            row_filter=Unit(day).row_filter,
            selected_fields=("gkg_record_id", "org_string_norm", "org_string_raw"),
        )
        for batch in scan.to_arrow_batch_reader():
            kept = batch.filter(pc.is_in(batch["org_string_norm"], value_set=wanted))
            for row in kept.to_pylist():
                text, raw, record = (
                    row["org_string_norm"],
                    row["org_string_raw"],
                    row["gkg_record_id"],
                )
                if text not in forms or raw < forms[text]:
                    forms[text] = raw
                documents[text].append((_rank(record), record))
        for text, found in documents.items():
            if len(found) > TITLE_DOCUMENTS:
                documents[text] = heapq.nsmallest(TITLE_DOCUMENTS, found)
    chosen = {text: [record for _, record in sorted(found)] for text, found in documents.items()}
    records = pa.array(
        sorted({record for found in chosen.values() for record in found}), pa.string()
    )
    titles: dict[str, str] = {}
    doc = _table(run, GDELT_GKG_DOC)
    for day in _days(first, last):
        scan = doc.scan(
            row_filter=Unit(day).row_filter, selected_fields=("gkg_record_id", "page_title")
        )
        for batch in scan.to_arrow_batch_reader():
            kept = batch.filter(pc.is_in(batch["gkg_record_id"], value_set=records))
            for row in kept.to_pylist():
                if row["page_title"]:
                    titles[row["gkg_record_id"]] = row["page_title"]
    shown: dict[str, list[str]] = {}
    for text, records_of_text in chosen.items():
        distinct: list[str] = []
        for record_id in records_of_text:
            title = titles.get(record_id)
            if title and title not in distinct:
                distinct.append(title)
            if len(distinct) == MAX_TITLES:
                break
        shown[text] = distinct
    return forms, shown


def universe_lookup(run: ErRun) -> str:
    """The companies of the newest SEC snapshot with their former names, as a CSV text.

    The labelling reads the CIK of a company from the file (week 4 plan, WP-04 step 2).
    """
    snapshot = _table(run, SEC_COMPANY_SNAPSHOT)
    days = [
        row["partition"]["snapshot_date"]
        for row in snapshot.inspect.partitions().to_pylist()
        if row["record_count"] > 0
    ]
    companies = snapshot.scan(
        row_filter=Scope.for_date("snapshot_date", max(days)).row_filter,
        selected_fields=("cik", "name", "tickers", "exchanges"),
    ).to_arrow()
    former: dict[int, list[str]] = {}
    names = run.silver(SEC_COMPANY_FORMER_NAME)
    if names is not None and names.current_snapshot() is not None:
        stored = names.scan(selected_fields=("cik", "former_name")).to_arrow().to_pylist()
        for row in stored:
            former.setdefault(row["cik"], []).append(row["former_name"])
    rows = [
        (
            row["cik"],
            row["name"],
            " ".join(row["tickers"]),
            " ".join(sorted(set(row["exchanges"]))),
            " | ".join(sorted(set(former.get(row["cik"], [])))),
        )
        for row in sorted(companies.to_pylist(), key=lambda row: row["cik"])
    ]
    return _csv(LOOKUP_COLUMNS, rows)


def sample_gold(
    run: ErRun,
    alias_snapshot_id: str,
    *,
    first: date,
    last: date,
    first_sheet: Path,
    sheet: Path,
    key: Path,
    lookup: Path | None = None,
    seed: int = SEED,
) -> dict[str, Any]:
    """Draw the second sheet from a stack and write the sheet and the key file.

    The result names counts and no string. A sheet which holds labels is not overwritten.
    """
    if holds_labels(sheet):
        raise GoldError(f"{sheet} holds labels and is not overwritten: name another file")
    excluded = first_sheet_strings(first_sheet)
    documents = held_out_documents(run, first, last)
    aliases = promoted_aliases(run, alias_snapshot_id)
    drawn = draw_sheet(documents, aliases, exclude=excluded, seed=seed)
    forms, titles = written_forms_and_titles(
        run, {row.org_string_norm for row in drawn}, first, last
    )
    sheet_rows = [
        (
            forms[row.org_string_norm],
            row.documents,
            *(titles[row.org_string_norm] + [""] * MAX_TITLES)[:MAX_TITLES],
            "",
            "",
            "",
        )
        for row in drawn
    ]
    key_rows = [
        (
            org_string_id(row.org_string_norm),
            row.org_string_norm,
            forms[row.org_string_norm],
            row.stratum,
            row.band,
        )
        for row in drawn
    ]
    sheet.parent.mkdir(parents=True, exist_ok=True)
    sheet.write_text(_csv(SHEET_COLUMNS, sheet_rows), encoding="utf-8")
    key.write_text(_csv(KEY_COLUMNS, key_rows), encoding="utf-8")
    if lookup is not None:
        lookup.parent.mkdir(parents=True, exist_ok=True)
        lookup.write_text(universe_lookup(run), encoding="utf-8")
    population = [text for text in documents if text not in excluded]
    equal = sum(1 for text in population if text in aliases or base_form(text) in aliases)
    return {
        "seed": seed,
        "window": [first.isoformat(), last.isoformat()],
        "alias_snapshot_id": alias_snapshot_id,
        "strings_of_the_held_out_side": len(documents),
        "strings_of_the_first_sheet_left_out": len(documents) - len(population),
        "strings_which_equal_an_alias": equal,
        "rows": len(drawn),
        "by_stratum": dict(sorted(Counter(row.stratum for row in drawn).items())),
        "by_band": dict(sorted(Counter(row.band for row in drawn if row.band).items())),
        "rows_with_five_titles": sum(
            len(titles[row.org_string_norm]) == MAX_TITLES for row in drawn
        ),
        "rows_without_a_title": sum(not titles[row.org_string_norm] for row in drawn),
        "sheet": str(sheet),
        "key": str(key),
        "lookup": str(lookup) if lookup is not None else None,
    }
