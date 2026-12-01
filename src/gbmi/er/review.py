"""The review round trip of entity resolution (blueprint 8.8; week 4 plan 3.3).

A review round has four steps:

1. ``export_queue`` writes two files from the published match version: the strings which wait
   for a review, and the strings without a match, each with the most mentions in the news of
   the trailing 30 days.
2. A review fills the columns ``review_decision`` and ``review_cik`` of a file.
3. ``import_decisions`` checks the file and appends the decisions to the override seed.
4. The seed reaches a stack through a pull request, and the next run of entity resolution
   finds a new match version.

The export reads ClickHouse. The mentions and the titles come from the marts, so the export
runs after a mart build. The decisions come from the table ``lake.er_org_match_review``, which
the export binds to the current state of the decision table: the pinned table of the mart
builds stays as the last build left the table.

A file name holds the day of the export and the match version, and no clock time.
"""

from __future__ import annotations

import csv
import io
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from clickhouse_connect.driver.client import Client
from pyiceberg.expressions import And, In, Reference
from pyiceberg.expressions.literals import literal

from gbmi.core.text import normalise_text
from gbmi.er.cascade import NEEDS_REVIEW, UNMATCHED
from gbmi.er.lake import ErRun
from gbmi.er.resolve import VERSION_COLUMN, load_dictionary
from gbmi.er.seeds import (
    ACCEPT,
    OVERRIDE_DECISIONS,
    OVERRIDE_FILE,
    REJECT,
    SeedError,
    override_digest,
    read_overrides,
)
from gbmi.lake.commit import Scope
from gbmi.lake.objects import write_object
from gbmi.lake.tables import ER_ORG_MATCH
from gbmi.ledger.db import Connection
from gbmi.ops import er as registry
from gbmi.warehouse.client import quote_identifier
from gbmi.warehouse.pin import LAKE_DATABASE, lake_grant, pin_table

REVIEW_QUEUE = "review_queue"
UNMATCHED_QUEUE = "unmatched"
#: The decision of the strings of each file.
QUEUE_DECISIONS = {REVIEW_QUEUE: NEEDS_REVIEW, UNMATCHED_QUEUE: UNMATCHED}
#: The days of news behind the counts of a file, the day of the export included.
WINDOW_DAYS = 30
SAMPLE_TITLES = 5
#: The newest mentions of one string which the title query reads, so that a string with a
#: million mentions costs no more than a string with forty.
TITLE_MENTIONS = 40
#: The table of ClickHouse which the export binds to the current decisions.
REVIEW_TABLE = "er_org_match_review"
#: The folder of the files below the artifacts folder of a stack.
FOLDER = "er"

TITLE_COLUMNS = tuple(f"title_{number}" for number in range(1, SAMPLE_TITLES + 1))
REVIEW_COLUMNS = ("review_decision", "review_cik", "note")
QUEUE_COLUMNS = (
    "org_string_norm",
    "org_string",
    "decision",
    "method",
    "candidate_cik",
    "candidate_name",
    "candidate_alias",
    "score",
    "mentions",
    "documents",
    *TITLE_COLUMNS,
    *REVIEW_COLUMNS,
)
_CIK = re.compile(r"[1-9][0-9]{0,9}")


class ReviewError(RuntimeError):
    """An export or an import cannot go on; the message says why and names the rows."""


# --- export ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class QueueRow:
    """One string of a queue file, before the titles and the name of the company."""

    org_string_id: str
    org_string_norm: str
    org_string: str
    decision: str
    method: str
    candidate_cik: int | None
    candidate_alias: str | None
    score: float | None
    mentions: int
    documents: int


def queue_file_name(kind: str, as_of: date, match_version: str) -> str:
    """The name of a queue file: the kind, the day of the export and the match version."""
    if kind not in QUEUE_DECISIONS:
        raise ValueError(f"a queue file is one of {', '.join(QUEUE_DECISIONS)}")
    return f"{kind}_{as_of.isoformat()}_{match_version}.csv"


def window(as_of: date) -> tuple[date, date]:
    """The first and the last day of the news behind an export of the day ``as_of``."""
    return as_of - timedelta(days=WINDOW_DAYS - 1), as_of


def first_candidate(evidence: str | None) -> dict[str, Any] | None:
    """The best candidate of a decision: the first entry of the evidence of the cascade."""
    if not evidence:
        return None
    try:
        candidates = json.loads(evidence)
    except ValueError:
        return None
    if isinstance(candidates, list) and candidates and isinstance(candidates[0], dict):
        return candidates[0]
    return None


def _relation() -> str:
    return f"{quote_identifier(LAKE_DATABASE)}.{quote_identifier(REVIEW_TABLE)}"


def queue_statement() -> str:
    """The strings of one decision with their mentions, the string with the most first."""
    return (
        "SELECT decisions.org_string_id, decisions.org_string_norm, decisions.org_string_raw, "  # noqa: S608
        "decisions.method, decisions.score, decisions.alias_norm, decisions.evidence, "
        f"counts.mentions, counts.documents FROM {_relation()} AS decisions "
        "LEFT JOIN (SELECT org_string_id, sum(mention_count) AS mentions, count() AS documents "
        "FROM marts.fct_news_org_mention "
        "WHERE slot_date >= %(first)s AND slot_date <= %(last)s GROUP BY org_string_id) AS counts "
        "ON decisions.org_string_id = counts.org_string_id "
        "WHERE decisions.match_version = %(version)s AND decisions.decision = %(decision)s "
        "ORDER BY counts.mentions DESC, counts.documents DESC, decisions.org_string_norm ASC "
        "LIMIT %(limit)s"
    )


def titles_statement() -> str:
    """For each string the titles of the newest stories which name the string.

    The articles stand on the left of the join, and the chosen mentions on the right: the
    right side of a join is held in memory, and the mentions of a few hundred strings, forty
    for each string at most, are few.
    """
    return (
        "SELECT chosen.org_string_id, "
        "argMax(documents.title, (documents.slot_ts, documents.gkg_record_id)) AS title, "
        "max(documents.slot_ts) AS newest FROM marts.fct_news_document AS documents "
        "INNER JOIN (SELECT org_string_id, slot_date, gkg_record_id, story_id "
        "FROM marts.fct_news_org_mention "
        "WHERE org_string_id IN %(ids)s AND slot_date >= %(first)s AND slot_date <= %(last)s "
        "ORDER BY org_string_id ASC, slot_date DESC, gkg_record_id DESC "
        "LIMIT %(mentions)s BY org_string_id) AS chosen "
        "ON documents.slot_date = chosen.slot_date "
        "AND documents.gkg_record_id = chosen.gkg_record_id "
        "WHERE documents.slot_date >= %(first)s AND documents.slot_date <= %(last)s "
        "AND documents.title IS NOT NULL "
        "GROUP BY chosen.org_string_id, chosen.story_id "
        "ORDER BY chosen.org_string_id ASC, newest DESC, chosen.story_id ASC "
        "LIMIT %(titles)s BY chosen.org_string_id"
    )


def queue_rows(
    client: Client, *, match_version: str, decision: str, first: date, last: date, limit: int
) -> list[QueueRow]:
    """The strings of one decision with the most mentions between two days."""
    found = client.query(
        queue_statement(),
        parameters={
            "version": match_version,
            "decision": decision,
            "first": first,
            "last": last,
            "limit": limit,
        },
    ).result_rows
    rows = []
    for string_id, norm, raw, method, score, alias, evidence, mentions, documents in found:
        candidate = first_candidate(evidence) or {}
        cik = candidate.get("cik")
        best = candidate.get("score", score)
        rows.append(
            QueueRow(
                org_string_id=str(string_id),
                org_string_norm=str(norm),
                org_string=str(raw),
                decision=decision,
                method=str(method),
                candidate_cik=int(cik) if cik is not None else None,
                candidate_alias=candidate.get("alias") or alias,
                score=float(best) if best is not None else None,
                mentions=int(mentions or 0),
                documents=int(documents or 0),
            )
        )
    return rows


def titles_of(client: Client, ids: Sequence[str], first: date, last: date) -> dict[str, list[str]]:
    """At most five titles for each string: the newest stories between two days."""
    titles: dict[str, list[str]] = {}
    if not ids:
        return titles
    found = client.query(
        titles_statement(),
        parameters={
            "ids": list(ids),
            "first": first,
            "last": last,
            "mentions": TITLE_MENTIONS,
            "titles": SAMPLE_TITLES,
        },
    ).result_rows
    for string_id, title, _ in found:
        titles.setdefault(str(string_id), []).append(str(title))
    return titles


def company_names(client: Client, ciks: Iterable[int]) -> dict[int, str]:
    """The name of the current row of each company."""
    wanted = sorted(set(ciks))
    if not wanted:
        return {}
    found = client.query(
        "SELECT cik, name FROM marts.dim_company WHERE is_current AND cik IN %(ciks)s",
        parameters={"ciks": wanted},
    ).result_rows
    return {int(cik): str(name) for cik, name in found}


def queue_text(
    rows: Sequence[QueueRow], titles: Mapping[str, Sequence[str]], names: Mapping[int, str]
) -> str:
    """One queue file as CSV text: the rows in the given order, the three review columns empty."""
    stream = io.StringIO()
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(QUEUE_COLUMNS)
    for row in rows:
        samples = list(titles.get(row.org_string_id, ()))[:SAMPLE_TITLES]
        samples += [""] * (SAMPLE_TITLES - len(samples))
        writer.writerow(
            [
                row.org_string_norm,
                row.org_string,
                row.decision,
                row.method,
                "" if row.candidate_cik is None else row.candidate_cik,
                "" if row.candidate_cik is None else names.get(row.candidate_cik, ""),
                row.candidate_alias or "",
                "" if row.score is None else f"{row.score:.2f}",
                row.mentions,
                row.documents,
                *samples,
                "",
                "",
                "",
            ]
        )
    return stream.getvalue()


def _store(run: ErRun, out_dir: Path | None, name: str, text: str) -> str:
    """Write one file to a folder, or below the artifacts folder of the stack."""
    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / name
        path.write_text(text, encoding="utf-8", newline="")
        return str(path)
    root = run.settings.artifacts_root
    write_object(root, f"{FOLDER}/{name}", text.encode("utf-8"))
    return f"{root}/{FOLDER}/{name}"


def export_queue(
    run: ErRun,
    connection: Connection,
    client: Client,
    *,
    top: int,
    as_of: date,
    out_dir: Path | None = None,
) -> dict[str, Any]:
    """Write the two queue files of the published match version.

    ``top`` strings which wait for a review and half as many strings without a match, each
    with the most mentions in the 30 days which end on ``as_of``.
    """
    if top < 1:
        raise ReviewError("the number of strings of a queue is 1 or more")
    version = registry.published_match_version(connection)
    if version is None:
        raise ReviewError("no match version is published: run gbmi er resolve")
    table = run.silver(ER_ORG_MATCH)
    if table is None or table.current_snapshot() is None:
        raise ReviewError(f"{ER_ORG_MATCH} holds no row: run gbmi er resolve")
    grant = lake_grant(run.settings)
    pinned = pin_table(
        client, table, name=REVIEW_TABLE, credentials=grant.credentials, role_arn=grant.role_arn
    )
    first, last = window(as_of)
    files = []
    for kind, limit in ((REVIEW_QUEUE, top), (UNMATCHED_QUEUE, max(1, top // 2))):
        rows = queue_rows(
            client,
            match_version=version,
            decision=QUEUE_DECISIONS[kind],
            first=first,
            last=last,
            limit=limit,
        )
        titles = titles_of(client, [row.org_string_id for row in rows], first, last)
        names = company_names(
            client, (row.candidate_cik for row in rows if row.candidate_cik is not None)
        )
        name = queue_file_name(kind, as_of, version)
        files.append(
            {
                "file": name,
                "decision": QUEUE_DECISIONS[kind],
                "rows": len(rows),
                "with_a_mention": sum(1 for row in rows if row.mentions),
                "location": _store(run, out_dir, name, queue_text(rows, titles, names)),
            }
        )
    return {
        "match_version": version,
        "as_of": as_of.isoformat(),
        "first_day": first.isoformat(),
        "last_day": last.isoformat(),
        "lake_snapshot_id": pinned.snapshot_id,
        "files": files,
    }


# --- import ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Decided:
    """One row of a queue file with a review decision."""

    org_string_norm: str
    decision: str
    cik: int | None
    note: str
    #: The line of the file, counted from 1 with the header line.
    line: int


def read_decisions(path: Path) -> tuple[list[Decided], list[str]]:
    """The rows of a filled queue file which carry a decision, and what is wrong with the file.

    A row without a decision is no part of the import. The second value names every row which
    breaks a rule: a decision which is not accept or reject, an accepted string without a CIK,
    a rejected string with a CIK, a CIK without a decision, a string which is not in its normal
    form, and a string with two decisions.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise ReviewError(
            f"{path.name}: the file cannot be read ({type(error).__name__})"
        ) from error
    reader = csv.DictReader(io.StringIO(text))
    needed = {"org_string_norm", *REVIEW_COLUMNS}
    missing = sorted(needed - set(reader.fieldnames or ()))
    if missing:
        raise ReviewError(f"{path.name}: the file has no column {', '.join(missing)}")
    decided: list[Decided] = []
    problems: list[str] = []
    for line, row in enumerate(reader, start=2):
        norm = (row["org_string_norm"] or "").strip()
        decision = (row["review_decision"] or "").strip()
        cik = (row["review_cik"] or "").strip()
        if not decision:
            if cik:
                problems.append(f"line {line}: a CIK without a decision")
            continue
        if decision not in OVERRIDE_DECISIONS:
            allowed = " or ".join(sorted(OVERRIDE_DECISIONS))
            problems.append(f"line {line}: the decision is {allowed}, not {decision!r}")
            continue
        if not norm or normalise_text(norm) != norm:
            problems.append(f"line {line}: {norm!r} is not a string in the normal form")
            continue
        if decision == ACCEPT and not _CIK.fullmatch(cik):
            problems.append(f"line {line}: an accepted string names a CIK, digits only")
            continue
        if decision == REJECT and cik:
            problems.append(f"line {line}: a rejected string names no CIK")
            continue
        decided.append(
            Decided(
                org_string_norm=norm,
                decision=decision,
                cik=int(cik) if cik else None,
                note=" ".join((row["note"] or "").split()),
                line=line,
            )
        )
    counted = Counter(row.org_string_norm for row in decided)
    for norm in sorted(name for name, count in counted.items() if count > 1):
        lines = ", ".join(str(row.line) for row in decided if row.org_string_norm == norm)
        problems.append(f"lines {lines}: {norm!r} has more than one decision")
    return decided, problems


def check_decisions(
    decided: Sequence[Decided], *, known: frozenset[str] | set[str], universe: frozenset[int]
) -> list[str]:
    """What the stack says against the decisions: an unknown string, a CIK outside the universe."""
    problems = []
    for row in decided:
        if row.org_string_norm not in known:
            problems.append(
                f"line {row.line}: {row.org_string_norm!r} has no decision in the published "
                "match version"
            )
        if row.cik is not None and row.cik not in universe:
            problems.append(
                f"line {row.line}: the CIK {row.cik} is no company of the promoted alias snapshot"
            )
    return problems


def known_strings(run: ErRun, match_version: str, names: Sequence[str]) -> set[str]:
    """The strings among ``names`` which have a decision in one match version."""
    table = run.silver(ER_ORG_MATCH)
    if table is None or table.current_snapshot() is None or not names:
        return set()
    rows = table.scan(
        row_filter=And(
            Scope.for_values({VERSION_COLUMN: match_version}).row_filter,
            In(term=Reference("org_string_norm"), literals={literal(name) for name in names}),
        ),
        selected_fields=("org_string_norm",),
    ).to_arrow()
    return set(rows.column("org_string_norm").to_pylist())


def append_overrides(
    seeds_dir: Path, decided: Sequence[Decided], *, reviewed_on: date, queue_file: str
) -> int:
    """Append the decisions to the override seed, in the order of the strings; returns the
    number of new rows.

    A row which the seed holds already, with the same string, decision, CIK and queue file,
    is not written again: a second import of one file adds no row. An older decision of a
    string stays in the file as history, and the latest row of a string is the decision in
    force.
    """
    path = seeds_dir / OVERRIDE_FILE
    try:
        present = {
            (row.org_string_norm, row.decision, row.cik, row.queue_file)
            for row in read_overrides(seeds_dir)
        }
    except SeedError as error:
        raise ReviewError(str(error)) from error
    new = [
        row
        for row in sorted(decided, key=lambda row: row.org_string_norm)
        if (row.org_string_norm, row.decision, row.cik, queue_file) not in present
    ]
    if not new:
        return 0
    before = path.read_text(encoding="utf-8")
    stream = io.StringIO()
    writer = csv.writer(stream, lineterminator="\n")
    for row in new:
        writer.writerow(
            [
                row.org_string_norm,
                row.decision,
                "" if row.cik is None else row.cik,
                reviewed_on.isoformat(),
                queue_file,
                row.note,
            ]
        )
    path.write_text(
        before + ("" if before.endswith("\n") else "\n") + stream.getvalue(), encoding="utf-8"
    )
    try:
        read_overrides(seeds_dir)
    except SeedError as error:
        # The file which the readers refuse never stays: the seed is as before the import.
        path.write_text(before, encoding="utf-8")
        raise ReviewError(f"the seed refuses the decisions: {error}") from error
    return len(new)


def import_decisions(
    run: ErRun, connection: Connection, path: Path, seeds_dir: Path, *, reviewed_on: date
) -> dict[str, Any]:
    """Check a filled queue file and append its decisions to the override seed.

    A file with one bad row changes nothing: the error names every bad row.
    """
    decided, problems = read_decisions(path)
    version = registry.published_match_version(connection)
    promoted = registry.promoted_alias_snapshot(connection)
    if version is None or promoted is None:
        raise ReviewError("no match version is published: a review round needs one")
    known = known_strings(run, version, [row.org_string_norm for row in decided])
    universe = load_dictionary(run, promoted.alias_snapshot_id).ciks
    problems += check_decisions(decided, known=known, universe=universe)
    if problems:
        raise ReviewError(f"{path.name}: nothing was imported. " + "; ".join(problems))
    added = append_overrides(seeds_dir, decided, reviewed_on=reviewed_on, queue_file=path.name)
    return {
        "file": path.name,
        "match_version": version,
        "decisions": len(decided),
        "accepted": sum(1 for row in decided if row.decision == ACCEPT),
        "rejected": sum(1 for row in decided if row.decision == REJECT),
        "added": added,
        "already_in_the_seed": len(decided) - added,
        "seed": str(seeds_dir / OVERRIDE_FILE),
        "reviewed_on": reviewed_on.isoformat(),
        "override_digest": override_digest(read_overrides(seeds_dir)),
    }
