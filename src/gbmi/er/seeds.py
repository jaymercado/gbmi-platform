"""The seed files of entity resolution (blueprint 8.8; week 4 plan 3.3).

Every decision which a rule does not make stands in a file of the repository, where a change is
a pull request:

* ``er_curated_alias.csv``: the short names, brands and subsidiaries of the watchlist companies;
* ``er_negative_list.csv``: strings which name no company (places, public bodies, generic
  words, parsing errors);
* ``er_ambiguous_alias.csv``: aliases which are also a common word or name two organisations;
* ``er_override.csv``: the decisions of the review rounds; the latest row of a string wins.

The files live in the folder of the setting ``GBMI_ER_SEEDS_DIR``; dbt loads the same files for
the data dictionary. A reader refuses a file which breaks a rule and names the line.

The *open side* and the *held-out side* split every organisation string by the last character
of its identifier. A list is written from strings of the open side only, so the held-out half
of the gold set stays unseen by the writer of the lists.
"""

from __future__ import annotations

import csv
import hashlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from gbmi.core.text import normalise_text, org_string_id

CURATED_FILE = "er_curated_alias.csv"
NEGATIVE_FILE = "er_negative_list.csv"
AMBIGUOUS_FILE = "er_ambiguous_alias.csv"
OVERRIDE_FILE = "er_override.csv"

CURATED_COLUMNS = ("alias", "cik", "alias_kind", "is_ambiguous", "valid_from", "note", "added_on")
NEGATIVE_COLUMNS = ("org_string_norm", "reason", "note", "added_on")
AMBIGUOUS_COLUMNS = ("alias_norm", "reason", "added_on")
OVERRIDE_COLUMNS = ("org_string_norm", "decision", "cik", "reviewed_on", "queue_file", "note")

SHORT_NAME = "short_name"
BRAND = "brand"
SUBSIDIARY = "subsidiary"
ALIAS_KINDS = frozenset({SHORT_NAME, BRAND, SUBSIDIARY})
#: Why a string of the negative list names no company.
NEGATIVE_REASONS = frozenset({"place", "public_body", "generic_word", "parsing_error"})
ACCEPT = "accept"
REJECT = "reject"
OVERRIDE_DECISIONS = frozenset({ACCEPT, REJECT})

#: The last character of the identifier of a string of the open side.
OPEN_SIDE = frozenset("01234567")


class SeedError(ValueError):
    """A seed file breaks a rule; the message names the file and the line."""


@dataclass(frozen=True)
class CuratedAlias:
    """One alias of a watchlist company, from the curated seed."""

    alias: str
    alias_norm: str
    cik: int
    alias_kind: str
    is_ambiguous: bool
    valid_from: date | None
    note: str
    added_on: date


@dataclass(frozen=True)
class NegativeEntry:
    """One string which names no company."""

    org_string_norm: str
    reason: str
    note: str
    added_on: date


@dataclass(frozen=True)
class AmbiguousAlias:
    """One alias which the exact stage never accepts without a review."""

    alias_norm: str
    reason: str
    added_on: date


@dataclass(frozen=True)
class Override:
    """One decision of a review round for one string."""

    org_string_norm: str
    decision: str
    cik: int | None
    reviewed_on: date
    queue_file: str
    note: str


def is_open_side(org_string_norm: str) -> bool:
    """True for a string of the open side: the identifier ends with 0 to 7."""
    return org_string_id(org_string_norm)[-1] in OPEN_SIDE


def _rows(path: Path, columns: tuple[str, ...]) -> Iterable[tuple[int, dict[str, str]]]:
    """The rows of a seed file with the line number of each; an empty value is an empty text."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as error:
        raise SeedError(f"{path.name}: the seed file is missing in {path.parent}") from error
    reader = csv.DictReader(text.splitlines())
    if tuple(reader.fieldnames or ()) != columns:
        raise SeedError(f"{path.name}: the header has to be {','.join(columns)}")
    for number, row in enumerate(reader, start=2):
        if None in row or any(value is None for value in row.values()):
            raise SeedError(f"{path.name}:{number}: the row does not have {len(columns)} values")
        yield number, {name: (row[name] or "").strip() for name in columns}


def _fail(path: Path, number: int, problem: str) -> SeedError:
    return SeedError(f"{path.name}:{number}: {problem}")


def _day(path: Path, number: int, column: str, value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise _fail(path, number, f"{column} is no date of the form YYYY-MM-DD") from error


def _cik(path: Path, number: int, value: str) -> int:
    if not (value.isascii() and value.isdigit()) or int(value) <= 0:
        raise _fail(path, number, "cik is a positive whole number")
    return int(value)


def _normal(path: Path, number: int, column: str, value: str) -> str:
    if not value or normalise_text(value) != value:
        raise _fail(path, number, f"{column} has to be a text in the normal form, and not empty")
    return value


def _unique(path: Path, number: int, seen: set[object], key: object, what: str) -> None:
    if key in seen:
        raise _fail(path, number, f"{what} stands in the file twice")
    seen.add(key)


def read_curated_aliases(directory: Path) -> list[CuratedAlias]:
    """The curated aliases, in file order. An alias names one company once."""
    path = directory / CURATED_FILE
    found: list[CuratedAlias] = []
    seen: set[object] = set()
    for number, row in _rows(path, CURATED_COLUMNS):
        norm = normalise_text(row["alias"])
        if not norm:
            raise _fail(path, number, "alias has no letter and no digit")
        if row["alias_kind"] not in ALIAS_KINDS:
            raise _fail(path, number, f"alias_kind is one of {', '.join(sorted(ALIAS_KINDS))}")
        if row["is_ambiguous"] not in ("true", "false"):
            raise _fail(path, number, "is_ambiguous is true or false")
        cik = _cik(path, number, row["cik"])
        _unique(path, number, seen, (norm, cik), f"the alias {norm!r} of the company {cik}")
        found.append(
            CuratedAlias(
                alias=row["alias"],
                alias_norm=norm,
                cik=cik,
                alias_kind=row["alias_kind"],
                is_ambiguous=row["is_ambiguous"] == "true",
                valid_from=_day(path, number, "valid_from", row["valid_from"])
                if row["valid_from"]
                else None,
                note=row["note"],
                added_on=_day(path, number, "added_on", row["added_on"]),
            )
        )
    return found


def read_negative_list(directory: Path) -> list[NegativeEntry]:
    """The negative list, in file order."""
    path = directory / NEGATIVE_FILE
    found: list[NegativeEntry] = []
    seen: set[object] = set()
    for number, row in _rows(path, NEGATIVE_COLUMNS):
        norm = _normal(path, number, "org_string_norm", row["org_string_norm"])
        if row["reason"] not in NEGATIVE_REASONS:
            raise _fail(path, number, f"reason is one of {', '.join(sorted(NEGATIVE_REASONS))}")
        _unique(path, number, seen, norm, f"the string {norm!r}")
        found.append(
            NegativeEntry(
                norm, row["reason"], row["note"], _day(path, number, "added_on", row["added_on"])
            )
        )
    return found


def read_ambiguity_list(directory: Path) -> list[AmbiguousAlias]:
    """The ambiguity list, in file order."""
    path = directory / AMBIGUOUS_FILE
    found: list[AmbiguousAlias] = []
    seen: set[object] = set()
    for number, row in _rows(path, AMBIGUOUS_COLUMNS):
        norm = _normal(path, number, "alias_norm", row["alias_norm"])
        if not row["reason"]:
            raise _fail(path, number, "reason is empty")
        _unique(path, number, seen, norm, f"the alias {norm!r}")
        found.append(
            AmbiguousAlias(norm, row["reason"], _day(path, number, "added_on", row["added_on"]))
        )
    return found


def read_overrides(directory: Path) -> list[Override]:
    """Every row of the override seed, in file order: the history of the review rounds."""
    path = directory / OVERRIDE_FILE
    found: list[Override] = []
    for number, row in _rows(path, OVERRIDE_COLUMNS):
        norm = _normal(path, number, "org_string_norm", row["org_string_norm"])
        if row["decision"] not in OVERRIDE_DECISIONS:
            raise _fail(path, number, f"decision is one of {', '.join(sorted(OVERRIDE_DECISIONS))}")
        if (row["decision"] == ACCEPT) != bool(row["cik"]):
            raise _fail(
                path, number, "an accepted string names a cik, and a rejected string names none"
            )
        found.append(
            Override(
                org_string_norm=norm,
                decision=row["decision"],
                cik=_cik(path, number, row["cik"]) if row["cik"] else None,
                reviewed_on=_day(path, number, "reviewed_on", row["reviewed_on"]),
                queue_file=row["queue_file"],
                note=row["note"],
            )
        )
    return found


def latest_overrides(overrides: Iterable[Override]) -> dict[str, Override]:
    """The decision in force for each string: the latest row of the string wins."""
    return {override.org_string_norm: override for override in overrides}


def content_digest(lines: Iterable[str]) -> str:
    """A digest of the content of a list, whatever the order of the rows in the file."""
    digest = hashlib.sha256()
    for line in sorted(lines):
        digest.update(line.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def negative_digest(entries: Iterable[NegativeEntry]) -> str:
    """What the cascade reads of the negative list: the strings."""
    return content_digest(entry.org_string_norm for entry in entries)


def ambiguity_digest(aliases: Iterable[AmbiguousAlias]) -> str:
    """What the cascade reads of the ambiguity list: the aliases."""
    return content_digest(alias.alias_norm for alias in aliases)


def override_digest(overrides: Iterable[Override]) -> str:
    """What the cascade reads of the override seed: the decision in force for each string."""
    return content_digest(
        f"{override.org_string_norm}|{override.decision}|{override.cik or ''}"
        for override in latest_overrides(overrides).values()
    )


Reader = Callable[[Path], object]

#: Each seed file with its reader: ``check_seeds`` reads every file.
READERS: Mapping[str, Reader] = {
    CURATED_FILE: read_curated_aliases,
    NEGATIVE_FILE: read_negative_list,
    AMBIGUOUS_FILE: read_ambiguity_list,
    OVERRIDE_FILE: read_overrides,
}


def check_seeds(directory: Path) -> dict[str, int]:
    """Read every seed file; returns the number of rows of each. Raises SeedError."""
    counts: dict[str, int] = {}
    for name, reader in READERS.items():
        rows = reader(directory)
        counts[name] = len(rows) if isinstance(rows, list) else 0
    return counts
