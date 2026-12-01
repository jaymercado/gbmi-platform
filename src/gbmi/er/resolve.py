"""One run of entity resolution: read the strings, decide, commit, publish (blueprint 8.8).

A run decides the organisation strings of the news under one match version, which is the hash
of every input of the decisions (``gbmi.er.version``):

* **full**: the hash of the inputs is new. The run decides every string: the strings of the
  version which is published now and the strings of the units which no run has read. The
  first version reads every day of ``gdelt_gkg_org``. The run evaluates the version on the gold
  set before the publication; one rule on the tuning half refuses a publication.
* **incremental**: the version is the published version. The run reads the units of
  ``gdelt_gkg_org`` whose partition version is newer than the version which the last publication
  recorded, at most ``GBMI_ER_MAX_UNITS`` units, the oldest first, and decides the strings which
  have no decision yet.
* a version which was published before and retired is published again; the run decides only
  the strings which the version does not hold.

The unit of one commit of ``er_org_match`` is one match version and one value of
``decided_unit``: the text ``full``, or the UTC date of the run. The order of a build is the
order of every silver build: the rows, the checks of gate G3, the catalog commit, then one
PostgreSQL transaction with the partition version, the check results and the publication.

The memory of a run is bounded (blueprint 8.1 and 9.1). A run on the published version takes
units, the oldest first, until the new strings reach ``GBMI_ER_MAX_STRINGS``; the run reads the
rows of the unit of its date, adds the new decisions and replaces the unit in one commit. A
version which is not published has no reader: the run writes the unit block by block, the
first block as a replacement of the unit and the others as additions, so a stopped run leaves
nothing which a second run does not replace or skip.
"""

from __future__ import annotations

import resource
import sys
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.table import Table

from gbmi.core.checksum import ContentChecksum, combine_checksums, content_checksum
from gbmi.core.text import org_string_id
from gbmi.er import evaluate as evaluation
from gbmi.er.aliases import SNAPSHOT_COLUMN
from gbmi.er.cascade import (
    ACCEPTED,
    DECISIONS,
    METHODS,
    AliasEntry,
    Decision,
    Dictionary,
    Lists,
    decide_exact,
    decide_fuzzy,
    has_left_out_override,
)
from gbmi.er.fuzzy import CHUNK, Blocker, FuzzyIndex, candidates, fuzzy_index
from gbmi.er.lake import (
    FEED_MATCH,
    ErRun,
    append_unit,
    commit_unit,
    record_unit,
    unit_version,
)
from gbmi.er.seeds import (
    latest_overrides,
    read_ambiguity_list,
    read_negative_list,
    read_overrides,
)
from gbmi.er.version import MatchInputs, match_inputs
from gbmi.lake.commit import CommitResult, Scope, Unit
from gbmi.lake.tables import (
    ER_ORG_MATCH,
    ER_ORG_MATCH_SCHEMA,
    ER_TABLE_KEYS,
    GDELT_GKG_ORG,
    REF_COMPANY_ALIAS,
)
from gbmi.ledger.db import Connection
from gbmi.ops import er as registry
from gbmi.ops.partitions import UnitVersion, newest_version_id, versions_above
from gbmi.quality.audit import check_keys, raise_if_failed
from gbmi.quality.results import FAILED, G3, PASSED, CheckResult

FULL = "full"
VERSION_COLUMN = "match_version"
UNIT_COLUMN = "decided_unit"
#: The source of the partition versions of ``gdelt_gkg_org`` in the ledger.
GDELT = "gdelt"
_KEY = ER_TABLE_KEYS[ER_ORG_MATCH]
#: The rows of one commit of a version which is not published.
BLOCK_ROWS = 200_000
#: A string of the news with one written form.
STRINGS = pa.schema([("org_string_norm", pa.string()), ("org_string_raw", pa.string())])


class ResolveError(RuntimeError):
    """The run cannot publish: an input is missing, or the version is refused."""


@dataclass(frozen=True)
class Inputs:
    """What every decision of one run reads."""

    alias_snapshot_id: str
    dictionary: Dictionary
    index: FuzzyIndex
    lists: Lists
    match: MatchInputs
    threshold: float

    @property
    def match_version(self) -> str:
        return self.match.match_version


def load_dictionary(run: ErRun, alias_snapshot_id: str) -> Dictionary:
    """The aliases of one snapshot of ``ref_company_alias``."""
    table = run.silver(REF_COMPANY_ALIAS)
    if table is None or table.current_snapshot() is None:
        raise ResolveError(f"{REF_COMPANY_ALIAS} holds no row: run gbmi er build-aliases")
    rows = table.scan(
        row_filter=Scope.for_values({SNAPSHOT_COLUMN: alias_snapshot_id}).row_filter,
        selected_fields=("alias_norm", "cik", "alias_type", "alias_kind", "ambiguity_reasons"),
    ).to_arrow()
    if rows.num_rows == 0:
        raise ResolveError(f"{REF_COMPANY_ALIAS} holds no row of the snapshot {alias_snapshot_id}")
    return Dictionary(
        AliasEntry(
            row["alias_norm"],
            row["cik"],
            row["alias_type"],
            row["alias_kind"],
            tuple(reason for reason in row["ambiguity_reasons"].split(",") if reason),
        )
        for row in rows.to_pylist()
    )


def load_inputs(run: ErRun, alias_snapshot_id: str, seeds_dir: Path, threshold: float) -> Inputs:
    """The promoted aliases, the three seed lists and the match version of a run."""
    negative = read_negative_list(seeds_dir)
    ambiguous = read_ambiguity_list(seeds_dir)
    overrides = read_overrides(seeds_dir)
    dictionary = load_dictionary(run, alias_snapshot_id)
    return Inputs(
        alias_snapshot_id=alias_snapshot_id,
        dictionary=dictionary,
        index=fuzzy_index(dictionary),
        lists=Lists(
            negative=frozenset(entry.org_string_norm for entry in negative),
            ambiguous=frozenset(alias.alias_norm for alias in ambiguous),
            overrides=latest_overrides(overrides),
        ),
        match=match_inputs(alias_snapshot_id, negative, ambiguous, overrides, threshold),
        threshold=threshold,
    )


def decide_all(
    strings: Iterable[str],
    inputs: Inputs,
    *,
    block: int = CHUNK,
    blocker: Blocker | None = None,
) -> Iterator[Decision]:
    """One decision for each string, in the order of the strings.

    The strings go through in blocks, so a run holds the candidates of one block only. In a
    block the stages without the fuzzy stage run string by string, and the strings which are
    left go through one blocking query together. A caller with several calls passes one
    ``blocker`` of the aliases.
    """
    ordered = list(strings)
    own = blocker is None
    shared = blocker if blocker is not None else Blocker(inputs.index.bases)
    try:
        for start in range(0, len(ordered), block):
            part = ordered[start : start + block]
            decided: dict[str, Decision] = {}
            waiting: list[str] = []
            for text in part:
                decision = decide_exact(text, inputs.dictionary, inputs.lists)
                if decision is None:
                    waiting.append(text)
                else:
                    decided[text] = decision
            found = candidates(waiting, inputs.index, blocker=shared) if waiting else {}
            for text in waiting:
                decided[text] = decide_fuzzy(
                    text,
                    found.get(text, ()),
                    inputs.threshold,
                    override_left_out=has_left_out_override(text, inputs.dictionary, inputs.lists),
                )
            yield from (decided[text] for text in part)
    finally:
        if own:
            shared.close()


# --- the strings of a stack ----------------------------------------------------------------------


def distinct_strings(tables: Sequence[pa.Table]) -> pa.Table:
    """The distinct strings of some tables, each with its smallest written form, in order."""
    parts = [table.select(STRINGS.names).cast(STRINGS) for table in tables if table.num_rows]
    if not parts:
        return STRINGS.empty_table()
    grouped = (
        pa.concat_tables(parts).group_by("org_string_norm").aggregate([("org_string_raw", "min")])
    )
    return (
        grouped.select(["org_string_norm", "org_string_raw_min"])
        .rename_columns(STRINGS.names)
        .sort_by("org_string_norm")
    )


def _news(run: ErRun) -> Table:
    table = run.silver(GDELT_GKG_ORG)
    if table is None or table.current_snapshot() is None:
        raise ResolveError(f"the stack holds no row of {GDELT_GKG_ORG}")
    return table


def strings_of_units(run: ErRun, units: Iterable[tuple[date, int | None]]) -> pa.Table:
    """The distinct strings of some units of ``gdelt_gkg_org``, each with one written form."""
    table = _news(run)
    found = STRINGS.empty_table()
    for day, hour in sorted(
        set(units), key=lambda unit: (unit[0], -1 if unit[1] is None else unit[1])
    ):
        scan = table.scan(
            row_filter=Unit(day, hour).row_filter,
            selected_fields=("org_string_norm", "org_string_raw"),
        )
        # The strings of a unit are folded into the strings before: no day is held as rows.
        batches = [
            distinct_strings([pa.Table.from_batches([batch])])
            for batch in scan.to_arrow_batch_reader()
        ]
        found = distinct_strings([found, *batches])
    return found


def strings_of_every_day(run: ErRun) -> pa.Table:
    """The distinct strings of every day of ``gdelt_gkg_org``."""
    days = [
        row["partition"]["slot_date"]
        for row in _news(run).inspect.partitions().to_pylist()
        if row["record_count"] > 0
    ]
    return strings_of_units(run, [(day, None) for day in days])


def identifiers(strings: pa.Table) -> pa.Array:
    """The identifier of each string of a table of strings."""
    return pa.array(
        [org_string_id(text) for text in strings["org_string_norm"].to_pylist()], pa.string()
    )


def without_decision(strings: pa.Table, decided: pa.Array) -> pa.Table:
    """The strings whose identifier is not among the decided identifiers."""
    if strings.num_rows == 0 or len(decided) == 0:
        return strings
    return strings.filter(pc.invert(pc.is_in(identifiers(strings), value_set=decided)))


def _matches(run: ErRun) -> Table:
    return run.table(ER_ORG_MATCH)


def version_rows(run: ErRun, match_version: str, columns: Sequence[str]) -> pa.Table:
    """Some columns of every row of one match version."""
    table = _matches(run)
    schema = ER_ORG_MATCH_SCHEMA.as_arrow()
    wanted = pa.schema([schema.field(name) for name in columns])
    if table.current_snapshot() is None:
        return wanted.empty_table()
    rows = table.scan(
        row_filter=Scope.for_values({VERSION_COLUMN: match_version}).row_filter,
        selected_fields=tuple(columns),
    ).to_arrow()
    return rows.select(list(columns)).cast(wanted)


def unit_rows_of(run: ErRun, unit: Scope) -> pa.Table:
    """Every row of one unit, in the schema of the table."""
    table = _matches(run)
    schema = ER_ORG_MATCH_SCHEMA.as_arrow()
    if table.current_snapshot() is None:
        return schema.empty_table()
    rows = table.scan(row_filter=unit.row_filter).to_arrow()
    return rows.select(schema.names).cast(schema)


@dataclass
class Added:
    """What a run added: the rows, and the counts of the decisions."""

    table: pa.Table
    by_decision: Counter[str]
    overrides_left_out: int

    @property
    def rows(self) -> int:
        return int(self.table.num_rows)


_DECISION_COLUMNS = (
    "org_string_id",
    "org_string_norm",
    "org_string_raw",
    "cik",
    "decision",
    "method",
    "score",
    "alias_norm",
    "alias_type",
    "alias_kind",
    "evidence",
)


def decisions_table(
    run: ErRun,
    match_version: str,
    decisions: Iterable[Decision],
    written: Mapping[str, str],
    *,
    bridge_revision: int,
    decided_unit: str,
    block: int = CHUNK,
) -> Added:
    """The decisions of one run as rows of ``er_org_match``; the decisions are read once.

    The rows are built block by block, so the run holds the decisions of one block as Python
    objects and the rest as Arrow data.
    """
    schema = ER_ORG_MATCH_SCHEMA.as_arrow()
    columns: dict[str, list[Any]] = {name: [] for name in _DECISION_COLUMNS}
    parts: list[pa.Table] = []
    by_decision: Counter[str] = Counter()
    left_out = 0

    def flush() -> None:
        count = len(columns["org_string_id"])
        if count == 0:
            return
        parts.append(
            pa.Table.from_pydict(
                {
                    VERSION_COLUMN: [match_version] * count,
                    **columns,
                    "bridge_revision": [bridge_revision] * count,
                    UNIT_COLUMN: [decided_unit] * count,
                    "decided_at": [run.ingested_at] * count,
                    **run.provenance(count),
                },
                schema=schema,
            )
        )
        for values in columns.values():
            values.clear()

    for item in decisions:
        columns["org_string_id"].append(org_string_id(item.org_string_norm))
        columns["org_string_norm"].append(item.org_string_norm)
        columns["org_string_raw"].append(written[item.org_string_norm])
        columns["cik"].append(item.cik)
        columns["decision"].append(item.decision)
        columns["method"].append(item.method)
        columns["score"].append(item.score)
        columns["alias_norm"].append(item.alias_norm)
        columns["alias_type"].append(item.alias_type)
        columns["alias_kind"].append(item.alias_kind)
        columns["evidence"].append(item.evidence)
        by_decision[item.decision] += 1
        left_out += item.override_left_out
        if len(columns["org_string_id"]) >= block:
            flush()
    flush()
    table = pa.concat_tables(parts) if parts else schema.empty_table()
    return Added(table, by_decision, left_out)


# --- the checks before a commit ------------------------------------------------------------------


def _counts(values: pa.ChunkedArray) -> dict[str, int]:
    """The rows of each value of a column, counted without a Python object for each row."""
    return {
        str(item["values"]): int(item["counts"]) for item in pc.value_counts(values).to_pylist()
    }


def _check(
    name: str,
    problem: str | None,
    unit: Scope,
    *,
    observed: float,
    rule: str,
    detail: Mapping[str, Any] | None = None,
) -> CheckResult:
    return CheckResult(
        gate=G3,
        check_name=name,
        status=FAILED if problem else PASSED,
        observed_value=observed,
        threshold=rule,
        feed=FEED_MATCH,
        table_name=ER_ORG_MATCH,
        unit=unit.label,
        detail={**(detail or {}), **({"problem": problem} if problem else {})},
    )


def checks(
    data: pa.Table, unit: Scope, new: pa.Table, decided_before: pa.Array, ciks: frozenset[int]
) -> list[CheckResult]:
    """One decision for each string; every accepted CIK is a company of the promoted snapshot.

    ``data`` holds the rows of one commit, ``new`` the rows of the commit which the run decided,
    and ``decided_before`` the identifiers which had a decision in the version before the run.
    """
    second = pc.sum(pc.is_in(new["org_string_id"], value_set=decided_before)).as_py() or 0
    accepted = pc.is_in(data["decision"], value_set=pa.array(sorted(ACCEPTED)))
    companies = data.filter(accepted)["cik"]
    known = pa.array(sorted(ciks), pa.int64())
    outside = companies.null_count + (
        pc.sum(pc.invert(pc.is_in(companies, value_set=known))).as_py() or 0
    )
    named = data.filter(pc.invert(accepted))["cik"]
    named_without_acceptance = len(named) - named.null_count
    counts = _counts(data["decision"])
    unknown = sorted(set(counts) - set(DECISIONS))
    return [
        *check_keys(
            data.select([*_KEY, UNIT_COLUMN]), unit, key=_KEY, table=ER_ORG_MATCH, feed=FEED_MATCH
        ),
        _check(
            "one_decision_for_a_string",
            f"{second} strings have a decision in the version already" if second else None,
            unit,
            observed=second,
            rule="0 strings with a second decision",
        ),
        _check(
            "accepted_company_in_snapshot",
            f"{outside} accepted strings name no company of the promoted alias snapshot"
            if outside
            else (
                f"{named_without_acceptance} strings which are not accepted name a company"
                if named_without_acceptance
                else None
            ),
            unit,
            observed=outside + named_without_acceptance,
            rule="an accepted string names a company of the snapshot; no other string names one",
        ),
        _check(
            "decision_counts",
            f"unknown decisions: {', '.join(unknown)}" if unknown else None,
            unit,
            observed=data.num_rows,
            rule="every decision is one of the six",
            detail={"decisions": {name: counts.get(name, 0) for name in DECISIONS}},
        ),
    ]


# --- one run -------------------------------------------------------------------------------------


def _peak_memory_mib() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux counts kilobytes, macOS bytes.
    return round(peak / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)


@dataclass
class Read:
    """What a run read of the units of the news."""

    #: The strings of the units which have no decision in the version.
    strings: pa.Table
    units: int
    #: The newest partition version which the run has read.
    read_through: int
    #: The distinct strings of each unit, added up.
    strings_read: int


def read_new_units(
    run: ErRun,
    versions: Sequence[UnitVersion],
    decided: pa.Array,
    *,
    max_units: int,
    max_strings: int,
    read_through: int,
) -> Read:
    """Read the units of the oldest versions until a limit is reached.

    A unit is read whole. The run stops taking units when ``max_units`` units are read or when
    the strings without a decision reach ``max_strings``; the newest version which was read
    marks where the next run starts.
    """
    taken: list[tuple[date, int | None]] = []
    found = STRINGS.empty_table()
    strings_read = 0
    for version in versions:
        unit = (version.slot_date, version.slot_hour)
        if unit not in taken:
            if len(taken) >= max_units or found.num_rows >= max_strings:
                break
            taken.append(unit)
            of_unit = strings_of_units(run, [unit])
            strings_read += of_unit.num_rows
            found = distinct_strings([found, without_decision(of_unit, decided)])
        read_through = version.partition_version_id
    return Read(found, len(taken), read_through, strings_read)


@dataclass(frozen=True)
class VersionState:
    """What the lake holds of one match version."""

    by_decision: dict[str, int]
    by_method: dict[str, int]
    #: The newest bridge revision of a row, with the unit and the number of its rows.
    revision: int
    revision_unit: str | None
    revision_rows: int


def version_state(run: ErRun, match_version: str) -> VersionState:
    rows = version_rows(run, match_version, ("decision", "method", "bridge_revision", UNIT_COLUMN))
    decisions = _counts(rows["decision"])
    methods = _counts(rows["method"])
    newest = int(pc.max(rows["bridge_revision"]).as_py() or 0) if rows.num_rows else 0
    of_newest = rows.filter(pc.equal(rows["bridge_revision"], newest))
    units = sorted(pc.unique(of_newest[UNIT_COLUMN]).to_pylist())
    return VersionState(
        by_decision={name: decisions.get(name, 0) for name in DECISIONS},
        by_method={name: methods.get(name, 0) for name in METHODS},
        revision=newest,
        revision_unit=units[-1] if units else None,
        revision_rows=of_newest.num_rows,
    )


def _evaluate(
    run: ErRun, connection: Connection, inputs: Inputs, seeds_dir: Path
) -> list[evaluation.Metrics]:
    """Evaluate the version on the gold set and record one row for each variant and half."""
    gold = evaluation.read_gold(seeds_dir)
    found = candidates([row.org_string_norm for row in gold], inputs.index)
    metrics = evaluation.evaluate(
        gold, inputs.dictionary, inputs.lists, found, threshold=inputs.threshold
    )
    digest = evaluation.gold_digest(gold)
    registry.record_eval_runs(
        connection,
        [
            registry.EvalRun(
                match_version=inputs.match_version,
                variant=item.variant,
                half=item.half,
                gold_strings=item.gold_strings,
                in_universe=item.in_universe,
                accepted=item.accepted,
                correct=item.correct,
                needs_review=item.needs_review,
                gold_digest=digest,
                pipeline_version=run.settings.pipeline_version,
                precision_observed=item.precision_observed,
                precision_low=item.precision_low,
                precision_high=item.precision_high,
                recall=item.recall,
                review_queue_rate=item.review_queue_rate,
                verdict=item.verdict,
                detail=dict(item.detail),
                run_id=run.run_id,
            )
            for item in metrics
        ],
    )
    return metrics


def _ensure(run: ErRun, connection: Connection, inputs: Inputs) -> str:
    return registry.ensure_match_version(
        connection,
        registry.MatchVersion(
            match_version=inputs.match_version,
            alias_snapshot_id=inputs.alias_snapshot_id,
            inputs=inputs.match.document(),
            review_threshold=inputs.threshold,
            text_normalisation_version=inputs.match.text_normalisation_version,
            er_normalisation_version=inputs.match.er_normalisation_version,
            er_logic_version=inputs.match.er_logic_version,
            pipeline_version=run.settings.pipeline_version,
            run_id=run.run_id,
        ),
    )


def evaluate_version(
    run: ErRun, connection: Connection, seeds_dir: Path, *, threshold: float
) -> dict[str, Any]:
    """Evaluate the version of the inputs of the stack and record the rows; decides no string."""
    promoted = registry.promoted_alias_snapshot(connection)
    if promoted is None:
        raise ResolveError("no alias snapshot is promoted: run gbmi er build-aliases --promote")
    inputs = load_inputs(run, promoted.alias_snapshot_id, seeds_dir, threshold)
    state = _ensure(run, connection, inputs)
    metrics = _evaluate(run, connection, inputs, seeds_dir)
    return {
        "match_version": inputs.match_version,
        "state": state,
        "alias_snapshot_id": inputs.alias_snapshot_id,
        "evaluation": evaluation.summary(metrics),
    }


@dataclass
class Written:
    """What a run committed to the unit."""

    rows: int = 0
    commits: int = 0
    snapshot_id: int | None = None
    by_decision: Counter[str] = field(default_factory=Counter)
    overrides_left_out: int = 0
    results: list[CheckResult] = field(default_factory=list)
    last: CommitResult | None = None


def _refuse(
    connection: Connection, run: ErRun, results: Sequence[CheckResult], unit: Scope
) -> None:
    """Record the failed checks and stop the run before the commit."""
    if any(item.status == FAILED for item in results):
        with connection.transaction():
            record_unit(connection, run, [], results)
        raise_if_failed(results, unit)


def _blocks(strings: pa.Table, size: int) -> Iterator[dict[str, str]]:
    """The strings in blocks, each as a mapping from the normal form to the written form."""
    for start in range(0, strings.num_rows, size):
        part = strings.slice(start, size)
        yield dict(
            zip(
                part["org_string_norm"].to_pylist(), part["org_string_raw"].to_pylist(), strict=True
            )
        )


def resolve(
    run: ErRun,
    connection: Connection,
    seeds_dir: Path,
    *,
    threshold: float,
    max_units: int,
    max_strings: int,
    as_of: datetime,
) -> dict[str, Any]:
    """One run of entity resolution on a stack; returns what the run did, in built-in types."""
    started = time.monotonic()
    promoted = registry.promoted_alias_snapshot(connection)
    if promoted is None:
        return {"status": "nothing to do", "note": "no alias snapshot is promoted"}
    inputs = load_inputs(run, promoted.alias_snapshot_id, seeds_dir, threshold)
    version = inputs.match_version
    state = _ensure(run, connection, inputs)
    published = registry.published_match_version(connection)
    last = registry.latest_publication(connection)
    full = state == registry.BUILDING
    readable = version == published
    seconds: dict[str, float] = {"inputs": round(time.monotonic() - started, 3)}

    # 1. What the run reads, and which strings need a decision.
    clock = time.monotonic()
    decided_before = (
        pa.array([], pa.string())
        if full
        else version_rows(run, version, ("org_string_id",))["org_string_id"].combine_chunks()
    )
    if last is None:
        # The first version of a stack reads every day.
        every = versions_above(connection, source=GDELT, table_name=GDELT_GKG_ORG, above=0)
        strings = strings_of_every_day(run)
        read = Read(
            strings,
            len({(item.slot_date, item.slot_hour) for item in every}),
            newest_version_id(connection, source=GDELT, table_name=GDELT_GKG_ORG),
            strings.num_rows,
        )
    else:
        read = read_new_units(
            run,
            versions_above(
                connection,
                source=GDELT,
                table_name=GDELT_GKG_ORG,
                above=last.read_through_version_id,
            ),
            decided_before,
            max_units=max_units,
            max_strings=max_strings,
            read_through=last.read_through_version_id,
        )
    todo = read.strings
    if not readable and published is not None:
        # A version which is not published decides the strings of the published version too.
        before = version_rows(run, published, STRINGS.names)
        todo = distinct_strings([todo, without_decision(before, decided_before)])
    seconds["read"] = round(time.monotonic() - clock, 3)

    # 2. The decisions, the checks and the commits.
    clock = time.monotonic()
    changes = todo.num_rows > 0 or not readable
    revision = (
        registry.next_bridge_revision(connection)
        if changes
        else (last.bridge_revision if last else 0)
    )
    decided_unit = FULL if full else as_of.astimezone(UTC).date().isoformat()
    unit = Scope.for_values({VERSION_COLUMN: version, UNIT_COLUMN: decided_unit})
    written = Written()
    parts: list[ContentChecksum] = []
    with Blocker(inputs.index.bases) as blocker:
        # The published version has readers: one commit. Another version is written in blocks.
        size = max(todo.num_rows, 1) if readable else BLOCK_ROWS
        for texts in _blocks(todo, size):
            added = decisions_table(
                run,
                version,
                decide_all(sorted(texts), inputs, blocker=blocker),
                texts,
                bridge_revision=revision,
                decided_unit=decided_unit,
            )
            replace = readable or (full and written.commits == 0)
            data = (
                pa.concat_tables([unit_rows_of(run, unit), added.table])
                if readable
                else added.table
            )
            results = checks(data, unit, added.table, decided_before, inputs.dictionary.ciks)
            _refuse(connection, run, [*written.results, *results], unit)
            result = (
                commit_unit(run, ER_ORG_MATCH, data, unit)
                if replace
                else append_unit(run, ER_ORG_MATCH, data, unit)
            )
            parts.append(content_checksum(data))
            written.rows += added.rows
            written.commits += 1
            written.snapshot_id = result.snapshot_id
            written.last = result
            written.by_decision.update(added.by_decision)
            written.overrides_left_out += added.overrides_left_out
            written.results += results
    partition_versions = []
    if written.last is not None:
        partition_versions = [
            unit_version(
                run,
                name=ER_ORG_MATCH,
                feed=FEED_MATCH,
                unit=unit,
                checksum=combine_checksums(parts),
                result=written.last,
                inputs={
                    "alias_snapshot": inputs.alias_snapshot_id,
                    "match_version": version,
                    "read_through_version_id": str(read.read_through),
                },
                started=clock,
                detail={
                    "strings_added": written.rows,
                    "bridge_revision": revision,
                    "commits": written.commits,
                },
            )
        ]
    seconds["decide_and_commit"] = round(time.monotonic() - clock, 3)

    # 3. The evaluation of a version which is not published yet.
    clock = time.monotonic()
    metrics: list[evaluation.Metrics] = []
    if not readable:
        metrics = _evaluate(run, connection, inputs, seeds_dir)
        if evaluation.publication_refused(metrics):
            with connection.transaction():
                record_unit(connection, run, partition_versions, written.results)
            tuning = evaluation.result_of(metrics, evaluation.AUTOMATIC, evaluation.TUNING)
            raise ResolveError(
                f"the match version {version} is refused: the precision on the tuning half is "
                f"{tuning.precision_observed:.3f} on {tuning.accepted} accepted strings, below "
                f"{evaluation.REFUSE_BELOW}; the bridge keeps the version {published or 'before'}"
            )
    seconds["evaluate"] = round(time.monotonic() - clock, 3)

    # 4. The publication. A commit of an earlier run which stopped before its record shows as
    # a newer revision in the lake than in the registry: the row of this run records the commit.
    lake = version_state(run, version)
    strings_added, unit_of_row = written.rows, decided_unit if written.rows else None
    snapshot_id = written.snapshot_id
    recovered = False
    if not written.rows and readable and last is not None and lake.revision > revision:
        current = _matches(run).current_snapshot()
        revision, strings_added, unit_of_row = lake.revision, lake.revision_rows, lake.revision_unit
        snapshot_id = current.snapshot_id if current else None
        recovered = True
    with connection.transaction():
        record_unit(connection, run, partition_versions, written.results)
        retired = registry.publish_match_version(connection, version) if not readable else None
        publication_id = registry.record_publication(
            connection,
            registry.Publication(
                match_version=version,
                bridge_revision=revision,
                run_kind=registry.FULL if full else registry.INCREMENTAL,
                read_through_version_id=read.read_through,
                units_read=read.units,
                strings_added=strings_added,
                decisions=lake.by_decision,
                pipeline_version=run.settings.pipeline_version,
                decided_unit=unit_of_row,
                lake_snapshot_id=snapshot_id,
                detail={
                    "by_method": lake.by_method,
                    "overrides_left_out": written.overrides_left_out,
                    "commits": written.commits,
                    **({"recovered_commit": True} if recovered else {}),
                },
                run_id=run.run_id,
            ),
        )
    return {
        "status": "decided" if readable else "published",
        "match_version": version,
        "version_before": retired,
        "alias_snapshot_id": inputs.alias_snapshot_id,
        "run_kind": registry.FULL if full else registry.INCREMENTAL,
        "decided_unit": unit_of_row,
        "bridge_revision": revision,
        "publication_id": publication_id,
        "read_through_version_id": read.read_through,
        "units_read": read.units,
        "strings_read": read.strings_read,
        "strings_added": strings_added,
        "commits": written.commits,
        "added_by_decision": {name: written.by_decision.get(name, 0) for name in DECISIONS},
        "decisions": lake.by_decision,
        "by_method": lake.by_method,
        "overrides_left_out": written.overrides_left_out,
        "recovered_commit": recovered,
        "snapshot_id": snapshot_id,
        "evaluation": evaluation.summary(metrics),
        "seconds": {**seconds, "total": round(time.monotonic() - started, 3)},
        "peak_memory_mib": _peak_memory_mib(),
    }


def check_published(run: ErRun, connection: Connection) -> dict[str, Any]:
    """Count the strings of the news without a decision and with two, for the published version.

    A string of a unit which no run has read yet has no decision; the result names the number
    of such units, so the two cases can be told apart.
    """
    published = registry.published_match_version(connection)
    if published is None:
        return {"match_version": None}
    last = registry.latest_publication(connection, published)
    decided = version_rows(run, published, ("org_string_id",))["org_string_id"].combine_chunks()
    news = strings_of_every_day(run)
    read_through = last.read_through_version_id if last else 0
    waiting = versions_above(connection, source=GDELT, table_name=GDELT_GKG_ORG, above=read_through)
    return {
        "match_version": published,
        "strings_of_the_news": news.num_rows,
        "decisions": len(decided),
        "strings_with_two_decisions": len(decided) - pc.count_distinct(decided).as_py(),
        "strings_without_a_decision": without_decision(news, decided).num_rows,
        "units_not_read_yet": len({(item.slot_date, item.slot_hour) for item in waiting}),
    }
