"""The registry of entity resolution: four tables of the schema ``ops`` (blueprint 7.3 and 8.8).

* ``ops.er_alias_snapshot``: one row for each alias snapshot of the lake table
  ``ref_company_alias``. At most one snapshot is promoted; matching reads that one only.
* ``ops.er_match_version``: one row for each match version, with the hashed inputs and a state.
  At most one version is published; the bridge reads that one.
* ``ops.er_publication``: one row for each run of ``er_resolve`` on the published version, also
  for a run which added no decision. Append-only.
* ``ops.er_eval_run``: one row for each evaluation of a version on one half of the gold set.

The functions here read and write the rows. The rules (when a version is new, what the gate
decides, when a run publishes) belong to the package ``gbmi.er`` (week 4 plan 3.3). Every time
of the four tables is the clock of the database.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

from psycopg.types.json import Jsonb

from gbmi.ledger.db import Connection

BUILT = "built"
PROMOTED = "promoted"
BUILDING = "building"
PUBLISHED = "published"
RETIRED = "retired"

FULL = "full"
INCREMENTAL = "incremental"

#: The six decisions of the cascade, as the columns of ``ops.er_publication`` name them.
DECISIONS = (
    "auto_accept",
    "accepted_override",
    "rejected_negative",
    "rejected_override",
    "needs_review",
    "unmatched",
)


class RegistryError(RuntimeError):
    """A row which a step needs is missing, or a recorded row differs from the row of the step."""


@dataclass(frozen=True)
class AliasSnapshot:
    """One build of the alias dictionary."""

    alias_snapshot_id: str
    sec_snapshot_date: date
    alias_rows: int
    company_count: int
    ambiguous_rows: int
    content_digest: str
    pipeline_version: str
    curated_left_out: int = 0
    #: Rows by alias type, and ambiguous rows by reason.
    counts: Mapping[str, Any] = field(default_factory=dict)
    lake_snapshot_id: int | None = None
    run_id: str | None = None
    state: str = BUILT
    promoted_at: datetime | None = None


@dataclass(frozen=True)
class MatchVersion:
    """The inputs of the decisions of one match version."""

    match_version: str
    alias_snapshot_id: str
    inputs: Mapping[str, Any]
    review_threshold: float
    text_normalisation_version: int
    er_normalisation_version: int
    er_logic_version: int
    pipeline_version: str
    run_id: str | None = None


@dataclass(frozen=True)
class Publication:
    """What one run of entity resolution on the published version read and added."""

    match_version: str
    bridge_revision: int
    run_kind: str
    read_through_version_id: int
    units_read: int
    strings_added: int
    #: The decisions of the version after the run, by kind; a kind without a value counts 0.
    decisions: Mapping[str, int]
    pipeline_version: str
    decided_unit: str | None = None
    lake_snapshot_id: int | None = None
    #: More counts of the run, for example decisions by method.
    detail: Mapping[str, Any] = field(default_factory=dict)
    run_id: str | None = None
    publication_id: int | None = None
    published_at: datetime | None = None


@dataclass(frozen=True)
class EvalRun:
    """One evaluation of a match version on one half of the gold set, in one variant."""

    match_version: str
    variant: str
    half: str
    gold_strings: int
    in_universe: int
    accepted: int
    correct: int
    needs_review: int
    gold_digest: str
    pipeline_version: str
    precision_observed: float | None = None
    precision_low: float | None = None
    precision_high: float | None = None
    recall: float | None = None
    review_queue_rate: float | None = None
    verdict: str | None = None
    detail: Mapping[str, Any] = field(default_factory=dict)
    run_id: str | None = None


def _utc(value: object) -> datetime | None:
    return value.astimezone(UTC) if isinstance(value, datetime) else None


def _document(value: Mapping[str, Any]) -> Any:
    """A mapping as PostgreSQL returns the stored document: a tuple becomes a list."""
    return json.loads(json.dumps(dict(value)))


# --- alias snapshots ------------------------------------------------------------------------


def record_alias_snapshot(connection: Connection, snapshot: AliasSnapshot) -> None:
    """Store the build of a snapshot. A second build of the same rows keeps the row and its state.

    Equal inputs give an equal identifier (week 4 plan 3.3), so a second build can only bring a
    new commit: the Iceberg snapshot, the run and the build time follow the newest build. A
    build with another content under a recorded identifier is refused.
    """
    row = connection.execute(
        "INSERT INTO ops.er_alias_snapshot AS s (alias_snapshot_id, sec_snapshot_date, "
        "alias_rows, company_count, ambiguous_rows, curated_left_out, counts, content_digest, "
        "lake_snapshot_id, run_id, pipeline_version) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (alias_snapshot_id) DO UPDATE "
        "SET lake_snapshot_id = EXCLUDED.lake_snapshot_id, "
        "run_id = EXCLUDED.run_id, pipeline_version = EXCLUDED.pipeline_version, "
        "built_at = clock_timestamp() "
        "WHERE (s.sec_snapshot_date, s.alias_rows, s.company_count, s.ambiguous_rows, "
        "s.curated_left_out, s.counts, s.content_digest) = (EXCLUDED.sec_snapshot_date, "
        "EXCLUDED.alias_rows, EXCLUDED.company_count, EXCLUDED.ambiguous_rows, "
        "EXCLUDED.curated_left_out, EXCLUDED.counts, EXCLUDED.content_digest) "
        "RETURNING s.alias_snapshot_id",
        (
            snapshot.alias_snapshot_id,
            snapshot.sec_snapshot_date,
            snapshot.alias_rows,
            snapshot.company_count,
            snapshot.ambiguous_rows,
            snapshot.curated_left_out,
            Jsonb(dict(snapshot.counts)),
            snapshot.content_digest,
            snapshot.lake_snapshot_id,
            snapshot.run_id,
            snapshot.pipeline_version,
        ),
    ).fetchone()
    if row is None:
        raise RegistryError(
            f"the alias snapshot {snapshot.alias_snapshot_id!r} is recorded with another content"
        )


def promote_alias_snapshot(connection: Connection, alias_snapshot_id: str) -> str | None:
    """Make one snapshot the promoted snapshot; returns the snapshot which was promoted before.

    The snapshot before is retired in the same transaction, so a reader never finds two
    promoted snapshots and never finds none after the first promotion. Promoting the promoted
    snapshot again changes nothing and returns None.
    """
    with connection.transaction():
        row = connection.execute(
            "UPDATE ops.er_alias_snapshot SET state = 'retired', retired_at = clock_timestamp() "
            "WHERE state = 'promoted' AND alias_snapshot_id <> %s RETURNING alias_snapshot_id",
            (alias_snapshot_id,),
        ).fetchone()
        promoted = connection.execute(
            "UPDATE ops.er_alias_snapshot SET state = 'promoted', retired_at = NULL, "
            "promoted_at = CASE WHEN state = 'promoted' THEN promoted_at "
            "ELSE clock_timestamp() END "
            "WHERE alias_snapshot_id = %s RETURNING alias_snapshot_id",
            (alias_snapshot_id,),
        ).fetchone()
        if promoted is None:
            raise RegistryError(f"no alias snapshot {alias_snapshot_id!r} is recorded")
    return None if row is None else str(row[0])


_ALIAS_COLUMNS = (
    "alias_snapshot_id, sec_snapshot_date, alias_rows, company_count, ambiguous_rows, "
    "content_digest, pipeline_version, curated_left_out, counts, lake_snapshot_id, run_id, "
    "state, promoted_at"
)


def _alias_snapshot(row: tuple[Any, ...]) -> AliasSnapshot:
    return AliasSnapshot(
        alias_snapshot_id=str(row[0]),
        sec_snapshot_date=row[1],
        alias_rows=int(row[2]),
        company_count=int(row[3]),
        ambiguous_rows=int(row[4]),
        content_digest=str(row[5]),
        pipeline_version=str(row[6]),
        curated_left_out=int(row[7]),
        counts=dict(row[8]),
        lake_snapshot_id=None if row[9] is None else int(row[9]),
        run_id=None if row[10] is None else str(row[10]),
        state=str(row[11]),
        promoted_at=_utc(row[12]),
    )


def alias_snapshot(connection: Connection, alias_snapshot_id: str) -> AliasSnapshot | None:
    """One recorded snapshot, or None."""
    row = connection.execute(
        f"SELECT {_ALIAS_COLUMNS} FROM ops.er_alias_snapshot WHERE alias_snapshot_id = %s",  # noqa: S608 - a fixed column list
        (alias_snapshot_id,),
    ).fetchone()
    return None if row is None else _alias_snapshot(row)


def promoted_alias_snapshot(connection: Connection) -> AliasSnapshot | None:
    """The promoted snapshot, or None before the first promotion."""
    row = connection.execute(
        f"SELECT {_ALIAS_COLUMNS} FROM ops.er_alias_snapshot WHERE state = 'promoted'"  # noqa: S608 - a fixed column list
    ).fetchone()
    return None if row is None else _alias_snapshot(row)


# --- match versions -------------------------------------------------------------------------


def ensure_match_version(connection: Connection, version: MatchVersion) -> str:
    """Store a version which is not recorded yet; returns the state of the version.

    A version which is recorded keeps its row: the hash of the inputs is the identifier, so
    equal inputs find the row of an earlier run, whatever the state of the row is. A recorded
    row with other inputs under the identifier is an error of the hash and is refused.
    """
    connection.execute(
        "INSERT INTO ops.er_match_version (match_version, alias_snapshot_id, inputs, "
        "review_threshold, text_normalisation_version, er_normalisation_version, "
        "er_logic_version, run_id, pipeline_version) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (match_version) DO NOTHING",
        (
            version.match_version,
            version.alias_snapshot_id,
            Jsonb(dict(version.inputs)),
            version.review_threshold,
            version.text_normalisation_version,
            version.er_normalisation_version,
            version.er_logic_version,
            version.run_id,
            version.pipeline_version,
        ),
    )
    row = connection.execute(
        "SELECT state, alias_snapshot_id, inputs, review_threshold, text_normalisation_version, "
        "er_normalisation_version, er_logic_version FROM ops.er_match_version "
        "WHERE match_version = %s",
        (version.match_version,),
    ).fetchone()
    if row is None:
        raise RegistryError(f"the match version {version.match_version!r} was not stored")
    stored = (str(row[1]), row[2], float(row[3]), int(row[4]), int(row[5]), int(row[6]))
    given = (
        version.alias_snapshot_id,
        _document(version.inputs),
        float(version.review_threshold),
        version.text_normalisation_version,
        version.er_normalisation_version,
        version.er_logic_version,
    )
    if stored != given:
        raise RegistryError(
            f"the match version {version.match_version!r} is recorded with other inputs"
        )
    return str(row[0])


def match_version_state(connection: Connection, match_version: str) -> str | None:
    """``building``, ``published`` or ``retired``; None for a version which is not recorded."""
    row = connection.execute(
        "SELECT state FROM ops.er_match_version WHERE match_version = %s", (match_version,)
    ).fetchone()
    return None if row is None else str(row[0])


def published_match_version(connection: Connection) -> str | None:
    """The published version, or None before the first publication."""
    row = connection.execute(
        "SELECT match_version FROM ops.er_match_version WHERE state = 'published'"
    ).fetchone()
    return None if row is None else str(row[0])


def publish_match_version(connection: Connection, match_version: str) -> str | None:
    """Make one version the published version; returns the version which was published before.

    The version before is retired in the same transaction. Publishing the published version
    again changes nothing and returns None.
    """
    with connection.transaction():
        row = connection.execute(
            "UPDATE ops.er_match_version SET state = 'retired', retired_at = clock_timestamp() "
            "WHERE state = 'published' AND match_version <> %s RETURNING match_version",
            (match_version,),
        ).fetchone()
        published = connection.execute(
            "UPDATE ops.er_match_version SET state = 'published', retired_at = NULL, "
            "published_at = CASE WHEN state = 'published' THEN published_at "
            "ELSE clock_timestamp() END "
            "WHERE match_version = %s RETURNING match_version",
            (match_version,),
        ).fetchone()
        if published is None:
            raise RegistryError(f"no match version {match_version!r} is recorded")
    return None if row is None else str(row[0])


# --- publications ---------------------------------------------------------------------------


def next_bridge_revision(connection: Connection) -> int:
    """The revision of the next publication which changes the readable decisions."""
    row = connection.execute(
        "SELECT coalesce(max(bridge_revision), 0) FROM ops.er_publication"
    ).fetchone()
    return int(row[0]) + 1 if row is not None else 1


def record_publication(connection: Connection, publication: Publication) -> int:
    """Store one publication; returns the identifier of the row.

    The database refuses a publication of a version which is not the published version, a
    revision below the newest revision, and new decisions or another version without a new
    revision.
    """
    unknown = set(publication.decisions) - set(DECISIONS)
    if unknown:
        raise ValueError(f"unknown decisions: {sorted(unknown)}")
    row = connection.execute(
        "INSERT INTO ops.er_publication (match_version, bridge_revision, run_kind, decided_unit, "
        "lake_snapshot_id, read_through_version_id, units_read, strings_added, auto_accept, "
        "accepted_override, rejected_negative, rejected_override, needs_review, unmatched, "
        "detail, run_id, pipeline_version) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "RETURNING publication_id",
        (
            publication.match_version,
            publication.bridge_revision,
            publication.run_kind,
            publication.decided_unit,
            publication.lake_snapshot_id,
            publication.read_through_version_id,
            publication.units_read,
            publication.strings_added,
            *(int(publication.decisions.get(decision, 0)) for decision in DECISIONS),
            Jsonb(dict(publication.detail)),
            publication.run_id,
            publication.pipeline_version,
        ),
    ).fetchone()
    if row is None:
        raise RegistryError("the publication was not stored")
    return int(row[0])


def latest_publication(
    connection: Connection, match_version: str | None = None
) -> Publication | None:
    """The newest publication, of one version or of all; None when no run has published."""
    row = connection.execute(
        "SELECT publication_id, match_version, bridge_revision, run_kind, decided_unit, "
        "lake_snapshot_id, read_through_version_id, units_read, strings_added, auto_accept, "
        "accepted_override, rejected_negative, rejected_override, needs_review, unmatched, "
        "run_id, pipeline_version, published_at, detail FROM ops.er_publication "
        "WHERE %s::text IS NULL OR match_version = %s ORDER BY publication_id DESC LIMIT 1",
        (match_version, match_version),
    ).fetchone()
    if row is None:
        return None
    return Publication(
        publication_id=int(row[0]),
        match_version=str(row[1]),
        bridge_revision=int(row[2]),
        run_kind=str(row[3]),
        decided_unit=None if row[4] is None else str(row[4]),
        lake_snapshot_id=None if row[5] is None else int(row[5]),
        read_through_version_id=int(row[6]),
        units_read=int(row[7]),
        strings_added=int(row[8]),
        decisions={decision: int(row[9 + index]) for index, decision in enumerate(DECISIONS)},
        run_id=None if row[15] is None else str(row[15]),
        pipeline_version=str(row[16]),
        published_at=_utc(row[17]),
        detail=dict(row[18]),
    )


# --- evaluations ----------------------------------------------------------------------------


def record_eval_runs(connection: Connection, runs: Sequence[EvalRun]) -> str:
    """Store the rows of one evaluation: one row for each variant and half.

    The rows are stored in one transaction and share one identifier of the evaluation, which
    the function returns: a reader takes the rows of one evaluation together.
    """
    if not runs:
        raise ValueError("an evaluation has one row or more")
    evaluation_id = uuid.uuid4().hex
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO ops.er_eval_run (evaluation_id, match_version, variant, half, "
            "gold_strings, in_universe, accepted, correct, needs_review, precision_observed, "
            "precision_low, precision_high, recall, review_queue_rate, verdict, detail, "
            "gold_digest, run_id, pipeline_version) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    evaluation_id,
                    run.match_version,
                    run.variant,
                    run.half,
                    run.gold_strings,
                    run.in_universe,
                    run.accepted,
                    run.correct,
                    run.needs_review,
                    run.precision_observed,
                    run.precision_low,
                    run.precision_high,
                    run.recall,
                    run.review_queue_rate,
                    run.verdict,
                    Jsonb(dict(run.detail)),
                    run.gold_digest,
                    run.run_id,
                    run.pipeline_version,
                )
                for run in runs
            ],
        )
    return evaluation_id
