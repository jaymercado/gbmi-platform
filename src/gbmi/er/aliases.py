"""The alias dictionary (blueprint 7.4 and 8.8; week 4 plan 3.3).

One alias snapshot holds the names under which the news can write a company of the universe.
``build_aliases`` derives the rows from three inputs and reads nothing itself:

* the companies of one SEC snapshot: the type ``sec_name`` (the current name without the marker
  at its end) and the type ``sec_name_base`` (the same name without the words of a legal form);
* the former names of the companies: the types ``former_name`` and ``former_name_base``;
* the curated seed: the type ``curated`` (a short name, a brand or a subsidiary).

Each row stores the reasons which make the alias ambiguous and which follow from the alias
alone. The exact stage of the cascade accepts a string only through an alias without a reason.

The identifier of a snapshot is the letter ``a``, the date of the SEC snapshot and six characters
of a hash over the rows and over what the build left out. Equal inputs give an equal
identifier, so a build on another day changes no decision while the inputs stay the same.

``build_snapshot`` reads the inputs of a stack, checks the rows, commits the snapshot as one
unit of ``ref_company_alias`` and records the build. Matching reads the promoted snapshot only.
"""

from __future__ import annotations

import hashlib
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gbmi.core.checksum import content_checksum
from gbmi.core.text import normalise_text
from gbmi.er.lake import FEED_ALIAS, ErRun, commit_unit, record_unit, unit_version
from gbmi.er.normalise import base_form, strip_place_marker, word_count
from gbmi.er.seeds import CuratedAlias, read_curated_aliases
from gbmi.lake.commit import Scope
from gbmi.lake.tables import (
    ER_TABLE_KEYS,
    REF_COMPANY_ALIAS,
    REF_COMPANY_ALIAS_SCHEMA,
    SEC_COMPANY_FORMER_NAME,
    SEC_COMPANY_SNAPSHOT,
)
from gbmi.ledger.db import Connection
from gbmi.ops import er as registry
from gbmi.quality.audit import check_keys, raise_if_failed
from gbmi.quality.results import FAILED, G3, PASSED, CheckResult

CURATED = "curated"
SEC_NAME = "sec_name"
SEC_NAME_BASE = "sec_name_base"
FORMER_NAME = "former_name"
FORMER_NAME_BASE = "former_name_base"
#: The alias types, in the order in which the exact stage of the cascade takes the types.
ALIAS_TYPES = (CURATED, SEC_NAME, SEC_NAME_BASE, FORMER_NAME, FORMER_NAME_BASE)
_BASE_TYPES = frozenset({SEC_NAME_BASE, FORMER_NAME_BASE})
_FORMER_TYPES = frozenset({FORMER_NAME, FORMER_NAME_BASE})

#: The kind of an alias which is a name of the SEC; a curated alias has the kind of the seed.
LEGAL_NAME = "legal_name"

SOURCE_SNAPSHOT = "sec_company_snapshot"
SOURCE_FORMER_NAME = "sec_company_former_name"
SOURCE_SEED = "er_curated_alias"

#: More than one company of the snapshot holds the alias.
SHARED = "shared_by_companies"
#: The alias is a base form of one word: often a common word.
ONE_WORD = "one_word"
#: The alias comes from a former name, which can belong to another organisation today.
FORMER = "former_name"
#: The curated seed marks the alias.
MARKED = "marked_in_seed"
#: The reasons which a snapshot stores, in the order of the column ``ambiguity_reasons``.
REASONS = (SHARED, ONE_WORD, FORMER, MARKED)

_SEPARATOR = "\x1f"
_KEY = ER_TABLE_KEYS[REF_COMPANY_ALIAS]
SNAPSHOT_COLUMN = "alias_snapshot_id"


class AliasError(RuntimeError):
    """The alias dictionary cannot be built: an input is missing."""


@dataclass(frozen=True)
class FormerName:
    """One former name of a company, as the SEC gives the name."""

    cik: int
    former_name: str
    valid_from: date
    valid_to: date | None = None


@dataclass(frozen=True)
class Alias:
    """One row of a snapshot."""

    alias_norm: str
    cik: int
    alias_type: str
    alias_raw: str
    alias_kind: str
    source: str
    reasons: tuple[str, ...] = ()
    valid_from: date | None = None
    valid_to: date | None = None

    @property
    def is_ambiguous(self) -> bool:
        return bool(self.reasons)

    @property
    def key(self) -> tuple[str, int, int]:
        return (self.alias_norm, self.cik, ALIAS_TYPES.index(self.alias_type))


@dataclass(frozen=True)
class AliasBuild:
    """One snapshot: the rows in key order, and what the build left out."""

    snapshot_date: date
    aliases: tuple[Alias, ...]
    alias_snapshot_id: str
    content_digest: str
    #: Curated rows whose company the SEC snapshot does not hold.
    curated_left_out: tuple[CuratedAlias, ...] = ()
    #: Curated rows whose first day lies after the date of the SEC snapshot.
    curated_not_yet_valid: tuple[CuratedAlias, ...] = ()
    #: Names of the SEC without a letter and without a digit: such a name gives no alias.
    names_without_alias: int = 0

    @property
    def company_count(self) -> int:
        """The companies with one alias or more."""
        return len({alias.cik for alias in self.aliases})

    @property
    def ambiguous_rows(self) -> int:
        return sum(alias.is_ambiguous for alias in self.aliases)

    def counts(self) -> dict[str, Any]:
        """The rows by alias type, the ambiguous rows by reason, and what was left out."""
        by_type = Counter(alias.alias_type for alias in self.aliases)
        by_reason = Counter(reason for alias in self.aliases for reason in alias.reasons)
        curated = [alias for alias in self.aliases if alias.alias_type == CURATED]
        return {
            "by_type": {name: by_type.get(name, 0) for name in ALIAS_TYPES},
            "ambiguous_by_reason": {name: by_reason.get(name, 0) for name in REASONS},
            "curated_by_kind": dict(sorted(Counter(alias.alias_kind for alias in curated).items())),
            "curated_not_yet_valid": len(self.curated_not_yet_valid),
            "names_without_alias": self.names_without_alias,
        }


def _sec_aliases(
    name: str,
    cik: int,
    full: str,
    base: str,
    source: str,
    valid_from: date | None = None,
    valid_to: date | None = None,
) -> Iterable[Alias]:
    """The alias of a name of the SEC, and the alias of its base form when the two differ."""
    raw = strip_place_marker(name).strip()
    norm = normalise_text(raw)
    if not norm:
        return
    yield Alias(norm, cik, full, raw, LEGAL_NAME, source, (), valid_from, valid_to)
    without_legal_form = base_form(norm)
    if without_legal_form != norm:
        yield Alias(
            without_legal_form, cik, base, raw, LEGAL_NAME, source, (), valid_from, valid_to
        )


def _reasons(alias: Alias, holders: Mapping[str, set[int]], marked: bool) -> tuple[str, ...]:
    held = {
        SHARED: len(holders[alias.alias_norm]) > 1,
        ONE_WORD: alias.alias_type in _BASE_TYPES and word_count(alias.alias_norm) == 1,
        FORMER: alias.alias_type in _FORMER_TYPES,
        MARKED: marked,
    }
    return tuple(reason for reason in REASONS if held[reason])


def _line(*values: object) -> str:
    return _SEPARATOR.join("" if value is None else str(value) for value in values)


def _digest(
    snapshot_date: date,
    aliases: Sequence[Alias],
    left_out: Sequence[CuratedAlias],
    not_yet_valid: Sequence[CuratedAlias],
    names_without_alias: int,
) -> str:
    """A hash over the rows and over what the build left out, whatever the order of the inputs."""
    lines = [
        _line("snapshot_date", snapshot_date.isoformat()),
        _line("names_without_alias", names_without_alias),
        *(
            _line(
                "alias",
                alias.alias_norm,
                alias.cik,
                alias.alias_type,
                alias.alias_raw,
                alias.alias_kind,
                alias.source,
                ",".join(alias.reasons),
                alias.valid_from,
                alias.valid_to,
            )
            for alias in aliases
        ),
        *sorted(_line("left_out", row.alias_norm, row.cik) for row in left_out),
        *sorted(_line("not_yet_valid", row.alias_norm, row.cik) for row in not_yet_valid),
    ]
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def build_aliases(
    companies: Mapping[int, str],
    former_names: Iterable[FormerName],
    curated: Iterable[CuratedAlias],
    *,
    snapshot_date: date,
) -> AliasBuild:
    """The rows of one snapshot from the companies, the former names and the curated seed.

    ``companies`` gives the current name of each company of the SEC snapshot. A former name and
    a curated alias of a company outside the snapshot give no row. A curated alias is used when
    the alias is valid on the date of the snapshot (week 4 plan 3.3).
    """
    found: dict[tuple[str, int, str], Alias] = {}
    marked: set[tuple[str, int]] = set()
    names_without_alias = 0
    for cik in sorted(companies):
        rows = list(_sec_aliases(companies[cik], cik, SEC_NAME, SEC_NAME_BASE, SOURCE_SNAPSHOT))
        names_without_alias += not rows
        for alias in rows:
            found[(alias.alias_norm, alias.cik, alias.alias_type)] = alias
    # Two former names of a company can share a normal form: the newer name keeps the row.
    in_order = sorted(former_names, key=lambda row: (row.cik, row.valid_from, row.former_name))
    for former in in_order:
        if former.cik not in companies:
            continue
        for alias in _sec_aliases(
            former.former_name,
            former.cik,
            FORMER_NAME,
            FORMER_NAME_BASE,
            SOURCE_FORMER_NAME,
            valid_from=former.valid_from,
            valid_to=former.valid_to,
        ):
            found[(alias.alias_norm, alias.cik, alias.alias_type)] = alias
    left_out: list[CuratedAlias] = []
    not_yet_valid: list[CuratedAlias] = []
    for row in curated:
        if row.cik not in companies:
            left_out.append(row)
        elif row.valid_from is not None and row.valid_from > snapshot_date:
            not_yet_valid.append(row)
        else:
            found[(row.alias_norm, row.cik, CURATED)] = Alias(
                row.alias_norm,
                row.cik,
                CURATED,
                row.alias,
                row.alias_kind,
                SOURCE_SEED,
                valid_from=row.valid_from,
            )
            if row.is_ambiguous:
                marked.add((row.alias_norm, row.cik))
    holders: dict[str, set[int]] = {}
    for alias in found.values():
        holders.setdefault(alias.alias_norm, set()).add(alias.cik)
    aliases = tuple(
        sorted(
            (
                Alias(
                    alias.alias_norm,
                    alias.cik,
                    alias.alias_type,
                    alias.alias_raw,
                    alias.alias_kind,
                    alias.source,
                    _reasons(
                        alias,
                        holders,
                        alias.alias_type == CURATED and (alias.alias_norm, alias.cik) in marked,
                    ),
                    alias.valid_from,
                    alias.valid_to,
                )
                for alias in found.values()
            ),
            key=lambda alias: alias.key,
        )
    )
    digest = _digest(snapshot_date, aliases, left_out, not_yet_valid, names_without_alias)
    return AliasBuild(
        snapshot_date=snapshot_date,
        aliases=aliases,
        alias_snapshot_id=f"a{snapshot_date:%Y%m%d}{digest[:6]}",
        content_digest=digest,
        curated_left_out=tuple(left_out),
        curated_not_yet_valid=tuple(not_yet_valid),
        names_without_alias=names_without_alias,
    )


def to_arrow(build: AliasBuild, run: ErRun) -> pa.Table:
    """The rows of a snapshot in the schema of ``ref_company_alias``."""
    aliases = build.aliases
    columns: dict[str, list[Any]] = {
        SNAPSHOT_COLUMN: [build.alias_snapshot_id] * len(aliases),
        "alias_norm": [alias.alias_norm for alias in aliases],
        "cik": [alias.cik for alias in aliases],
        "alias_type": [alias.alias_type for alias in aliases],
        "alias_raw": [alias.alias_raw for alias in aliases],
        "alias_kind": [alias.alias_kind for alias in aliases],
        "source": [alias.source for alias in aliases],
        "is_ambiguous": [alias.is_ambiguous for alias in aliases],
        "ambiguity_reasons": [",".join(alias.reasons) for alias in aliases],
        "valid_from": [alias.valid_from for alias in aliases],
        "valid_to": [alias.valid_to for alias in aliases],
        **run.provenance(len(aliases)),
    }
    return pa.Table.from_pydict(columns, schema=REF_COMPANY_ALIAS_SCHEMA.as_arrow())


# --- the inputs of a stack ---------------------------------------------------------------------


@dataclass(frozen=True)
class AliasInputs:
    """What one build reads."""

    snapshot_date: date
    companies: Mapping[int, str]
    former_names: tuple[FormerName, ...]
    curated: tuple[CuratedAlias, ...]

    def digests(self) -> dict[str, str]:
        """Each input with a digest of its content: the inputs of the partition version."""
        return {
            SOURCE_SNAPSHOT: _lines_digest(
                [self.snapshot_date.isoformat()],
                (_line(cik, name) for cik, name in self.companies.items()),
            ),
            SOURCE_FORMER_NAME: _lines_digest(
                [],
                (
                    _line(row.cik, row.former_name, row.valid_from, row.valid_to)
                    for row in self.former_names
                ),
            ),
            SOURCE_SEED: _lines_digest(
                [],
                (
                    _line(row.alias, row.cik, row.alias_kind, row.is_ambiguous, row.valid_from)
                    for row in self.curated
                ),
            ),
        }


def _lines_digest(head: Sequence[str], lines: Iterable[str]) -> str:
    text = "\n".join([*head, *sorted(lines)])
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _newest_snapshot_date(run: ErRun) -> date:
    table = run.silver(SEC_COMPANY_SNAPSHOT)
    if table is None or table.current_snapshot() is None:
        raise AliasError(f"{SEC_COMPANY_SNAPSHOT} holds no snapshot: run gbmi sec reference first")
    # The partitions come from the metadata of the table: no data file is read.
    partitions = table.inspect.partitions().to_pylist()
    days = [row["partition"]["snapshot_date"] for row in partitions if row["record_count"] > 0]
    if not days:
        raise AliasError(f"{SEC_COMPANY_SNAPSHOT} holds no row: run gbmi sec reference first")
    newest: date = max(days)
    return newest


def read_inputs(run: ErRun, seeds_dir: Path, snapshot_date: date | None = None) -> AliasInputs:
    """The companies of one SEC snapshot, the former names and the curated seed of a stack."""
    day = snapshot_date or _newest_snapshot_date(run)
    snapshot = run.silver(SEC_COMPANY_SNAPSHOT)
    if snapshot is None or snapshot.current_snapshot() is None:
        raise AliasError(f"{SEC_COMPANY_SNAPSHOT} holds no snapshot: run gbmi sec reference first")
    rows = snapshot.scan(
        row_filter=Scope.for_date("snapshot_date", day).row_filter, selected_fields=("cik", "name")
    ).to_arrow()
    if rows.num_rows == 0:
        raise AliasError(f"{SEC_COMPANY_SNAPSHOT} holds no company for {day.isoformat()}")
    companies = dict(zip(rows["cik"].to_pylist(), rows["name"].to_pylist(), strict=True))
    former: tuple[FormerName, ...] = ()
    names = run.silver(SEC_COMPANY_FORMER_NAME)
    if names is not None and names.current_snapshot() is not None:
        stored = names.scan(
            selected_fields=("cik", "former_name", "valid_from", "valid_to")
        ).to_arrow()
        inside = stored.filter(pc.is_in(stored["cik"], value_set=rows["cik"].combine_chunks()))
        former = tuple(
            FormerName(row["cik"], row["former_name"], row["valid_from"], row["valid_to"])
            for row in inside.to_pylist()
        )
    return AliasInputs(
        snapshot_date=day,
        companies=companies,
        former_names=former,
        curated=tuple(read_curated_aliases(seeds_dir)),
    )


# --- one build of a stack ------------------------------------------------------------------------


def _alias_check(build: AliasBuild, unit: Scope) -> CheckResult:
    """No alias is empty, and every alias stands in the normal form."""
    bad = [
        alias
        for alias in build.aliases
        if not alias.alias_norm
        or normalise_text(alias.alias_norm) != alias.alias_norm
        or not alias.alias_raw
    ]
    problem = (
        f"{len(bad)} aliases are empty or not in the normal form, for example the alias of "
        f"the company {bad[0].cik}"
        if bad
        else None
    )
    return CheckResult(
        gate=G3,
        check_name="alias_normal_form",
        status=FAILED if problem else PASSED,
        observed_value=len(bad),
        threshold="0 aliases which are empty or not in the normal form",
        feed=FEED_ALIAS,
        table_name=REF_COMPANY_ALIAS,
        unit=unit.label,
        detail={"problem": problem} if problem else {},
    )


def build_snapshot(
    run: ErRun,
    connection: Connection,
    seeds_dir: Path,
    *,
    promote: bool = False,
    snapshot_date: date | None = None,
) -> dict[str, Any]:
    """Build one snapshot of a stack, commit the rows as one unit and record the build.

    A second build from the same inputs has the same identifier: the build replaces the unit
    with equal rows and keeps the row of the registry with its state. ``promote`` makes the
    snapshot the promoted snapshot; the snapshot before is retired in the same transaction.
    """
    started = time.monotonic()
    inputs = read_inputs(run, seeds_dir, snapshot_date)
    build = build_aliases(
        inputs.companies, inputs.former_names, inputs.curated, snapshot_date=inputs.snapshot_date
    )
    data = to_arrow(build, run)
    unit = Scope.for_values({SNAPSHOT_COLUMN: build.alias_snapshot_id})
    results = [
        *check_keys(
            data.select(list(_KEY)), unit, key=_KEY, table=REF_COMPANY_ALIAS, feed=FEED_ALIAS
        ),
        _alias_check(build, unit),
    ]
    if any(result.status == FAILED for result in results):
        with connection.transaction():
            record_unit(connection, run, [], results)
        raise_if_failed(results, unit)
    result = commit_unit(run, REF_COMPANY_ALIAS, data, unit)
    counts = build.counts()
    version = unit_version(
        run,
        name=REF_COMPANY_ALIAS,
        feed=FEED_ALIAS,
        unit=unit,
        checksum=content_checksum(data),
        result=result,
        inputs=inputs.digests(),
        started=started,
        detail={"sec_snapshot_date": build.snapshot_date.isoformat(), **counts},
    )
    with connection.transaction():
        record_unit(connection, run, [version], results)
        registry.record_alias_snapshot(
            connection,
            registry.AliasSnapshot(
                alias_snapshot_id=build.alias_snapshot_id,
                sec_snapshot_date=build.snapshot_date,
                alias_rows=len(build.aliases),
                company_count=build.company_count,
                ambiguous_rows=build.ambiguous_rows,
                content_digest=build.content_digest,
                pipeline_version=run.settings.pipeline_version,
                curated_left_out=len(build.curated_left_out),
                counts=counts,
                lake_snapshot_id=result.snapshot_id,
                run_id=run.run_id,
            ),
        )
        promoted_before = (
            registry.promote_alias_snapshot(connection, build.alias_snapshot_id)
            if promote
            else None
        )
        recorded = registry.alias_snapshot(connection, build.alias_snapshot_id)
    return {
        "alias_snapshot_id": build.alias_snapshot_id,
        "sec_snapshot_date": build.snapshot_date.isoformat(),
        "state": recorded.state if recorded else None,
        "promoted_before": promoted_before,
        "rows": len(build.aliases),
        "companies": build.company_count,
        "companies_of_the_snapshot": len(inputs.companies),
        "ambiguous_rows": build.ambiguous_rows,
        **counts,
        "curated_rows": len(inputs.curated),
        "curated_left_out": len(build.curated_left_out),
        "left_out": [
            {"alias": row.alias, "cik": row.cik}
            for row in (*build.curated_left_out, *build.curated_not_yet_valid)
        ],
        "content_digest": build.content_digest,
        "unit": unit.label,
        "snapshot_id": result.snapshot_id,
        "snapshot_operations": list(result.operations),
        "seconds": run.seconds(),
    }
