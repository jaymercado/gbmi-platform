"""The log of the mart builds and the watermarks of the mart partitions (blueprint 7.7).

* ``ops.mart_build``: one row for each planned build of a partition of a model. The plan task
  of ``marts_build`` writes the row with the inputs of the build; the record task writes the
  result once. A build which fails keeps the status ``planned``.
* ``ops.mart_watermark``: one row for each partition of a model: the copy of the newest
  recorded build.

The functions here read and write the rows. The rules (which partition is stale, how many
partitions one run takes, when a partition is set aside) belong to ``gbmi.warehouse``
(week 4 plan 3.3 and WP-09). Every time of the two tables is the clock of the database.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from psycopg.types.json import Jsonb

from gbmi.ledger.db import Connection

HOURLY = "hourly"
DAILY = "daily"
PLANNED = "planned"
BUILT = "built"


class WatermarkError(RuntimeError):
    """A build which a step needs is missing, or the result of the build cannot be recorded."""


@dataclass(frozen=True)
class BuildInputs:
    """What a build of a partition reads. Two builds are comparable when the inputs are equal."""

    #: The silver tables of the model, in alphabetical order.
    silver_tables: tuple[str, ...] = ()
    #: The highest partition version of the silver tables for the partition.
    silver_partition_version_id: int | None = None
    match_version: str | None = None
    bridge_revision: int | None = None
    #: Inputs which are no silver data: pairs of a name and a whole number, in the order of
    #: the names. For an aggregate: the newest build of each fact which the partition reads.
    other_inputs: tuple[tuple[str, int], ...] = ()

    def __post_init__(self) -> None:
        if tuple(sorted(self.silver_tables)) != self.silver_tables:
            raise ValueError("the silver tables of a build stand in alphabetical order")
        names = [name for name, _ in self.other_inputs]
        if names != sorted(set(names)):
            raise ValueError("the other inputs of a build stand in the order of the names")


@dataclass(frozen=True)
class PlannedBuild:
    """One build which a run plans."""

    model: str
    partition_id: str
    run_mode: str
    reason: str
    pipeline_version: str
    inputs: BuildInputs = field(default_factory=BuildInputs)
    #: The pinned Iceberg snapshot of each silver table.
    silver_snapshot_ids: Mapping[str, int | None] = field(default_factory=dict)
    run_id: str | None = None


@dataclass(frozen=True)
class Watermark:
    """The newest recorded build of one partition of a model."""

    model: str
    partition_id: str
    inputs: BuildInputs
    row_count: int
    content_digest: str
    built_at: datetime
    mart_build_id: int
    pipeline_version: str
    run_id: str | None = None


@dataclass(frozen=True)
class BuildRow:
    """One row of the log."""

    mart_build_id: int
    model: str
    partition_id: str
    run_mode: str
    reason: str
    inputs: BuildInputs
    status: str
    row_count: int | None
    content_digest: str | None
    run_id: str | None


def _inputs(row: Sequence[Any]) -> BuildInputs:
    """The inputs from five columns: the tables, the three values and the other inputs."""
    tables, version, match, revision, other = row
    text = str(tables or "")
    return BuildInputs(
        silver_tables=tuple(text.split(",")) if text else (),
        silver_partition_version_id=None if version is None else int(version),
        match_version=None if match is None else str(match),
        bridge_revision=None if revision is None else int(revision),
        other_inputs=tuple(sorted((str(name), int(value)) for name, value in dict(other).items())),
    )


def plan_builds(connection: Connection, builds: Sequence[PlannedBuild]) -> list[int]:
    """Store the planned builds of one run; returns the identifiers in the order of ``builds``."""
    identifiers: list[int] = []
    with connection.transaction():
        for build in builds:
            row = connection.execute(
                "INSERT INTO ops.mart_build (model, partition_id, run_mode, reason, "
                "silver_tables, silver_partition_version_id, match_version, bridge_revision, "
                "other_inputs, silver_snapshot_ids, run_id, pipeline_version) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING mart_build_id",
                (
                    build.model,
                    build.partition_id,
                    build.run_mode,
                    build.reason,
                    ",".join(build.inputs.silver_tables),
                    build.inputs.silver_partition_version_id,
                    build.inputs.match_version,
                    build.inputs.bridge_revision,
                    Jsonb(dict(build.inputs.other_inputs)),
                    Jsonb(dict(build.silver_snapshot_ids)),
                    build.run_id,
                    build.pipeline_version,
                ),
            ).fetchone()
            if row is None:
                raise WatermarkError(
                    f"the build of {build.model} {build.partition_id} was not stored"
                )
            identifiers.append(int(row[0]))
    return identifiers


def record_built(
    connection: Connection, mart_build_id: int, *, row_count: int, content_digest: str
) -> Watermark:
    """Write the result of a planned build and the watermark of the partition, in one transaction.

    The watermark moves only with a result: a run which fails before the call leaves the
    partition without a newer watermark, and the next run plans the partition again. The
    watermark never moves back: when a newer build of the partition is recorded, the call
    fails and the build stays planned. A trigger of the table holds the same rule.
    """
    with connection.transaction():
        row = connection.execute(
            "UPDATE ops.mart_build SET status = 'built', row_count = %s, content_digest = %s, "
            "built_at = clock_timestamp() WHERE mart_build_id = %s AND status = 'planned' "
            "RETURNING model, partition_id, run_id, pipeline_version, built_at, silver_tables, "
            "silver_partition_version_id, match_version, bridge_revision, other_inputs",
            (row_count, content_digest, mart_build_id),
        ).fetchone()
        if row is None:
            raise WatermarkError(
                f"the build {mart_build_id} is not planned: no such row, or the result is recorded"
            )
        newer = connection.execute(
            "SELECT max(mart_build_id) FROM ops.mart_build WHERE model = %s AND partition_id = %s "
            "AND status = 'built' AND mart_build_id > %s",
            (row[0], row[1], mart_build_id),
        ).fetchone()
        if newer is not None and newer[0] is not None:
            raise WatermarkError(
                f"a newer build of {row[0]} {row[1]} is recorded, the build {newer[0]}: "
                f"the result of the build {mart_build_id} is not recorded"
            )
        connection.execute(
            "INSERT INTO ops.mart_watermark (model, partition_id, silver_tables, "
            "silver_partition_version_id, match_version, bridge_revision, other_inputs, "
            "silver_snapshot_ids, row_count, content_digest, built_at, mart_build_id, run_id, "
            "pipeline_version) "
            "SELECT model, partition_id, silver_tables, silver_partition_version_id, "
            "match_version, bridge_revision, other_inputs, silver_snapshot_ids, row_count, "
            "content_digest, built_at, mart_build_id, run_id, pipeline_version "
            "FROM ops.mart_build WHERE mart_build_id = %s "
            "ON CONFLICT (model, partition_id) DO UPDATE SET "
            "silver_tables = EXCLUDED.silver_tables, "
            "silver_partition_version_id = EXCLUDED.silver_partition_version_id, "
            "match_version = EXCLUDED.match_version, bridge_revision = EXCLUDED.bridge_revision, "
            "other_inputs = EXCLUDED.other_inputs, "
            "silver_snapshot_ids = EXCLUDED.silver_snapshot_ids, row_count = EXCLUDED.row_count, "
            "content_digest = EXCLUDED.content_digest, built_at = EXCLUDED.built_at, "
            "mart_build_id = EXCLUDED.mart_build_id, run_id = EXCLUDED.run_id, "
            "pipeline_version = EXCLUDED.pipeline_version",
            (mart_build_id,),
        )
    return Watermark(
        model=str(row[0]),
        partition_id=str(row[1]),
        inputs=_inputs(row[5:10]),
        row_count=row_count,
        content_digest=content_digest,
        built_at=row[4].astimezone(UTC),
        mart_build_id=mart_build_id,
        run_id=None if row[2] is None else str(row[2]),
        pipeline_version=str(row[3]),
    )


def watermarks(connection: Connection, model: str) -> dict[str, Watermark]:
    """The watermark of each partition of a model, by partition."""
    rows = connection.execute(
        "SELECT partition_id, row_count, content_digest, built_at, mart_build_id, run_id, "
        "pipeline_version, silver_tables, silver_partition_version_id, match_version, "
        "bridge_revision, other_inputs FROM ops.mart_watermark WHERE model = %s",
        (model,),
    ).fetchall()
    return {
        str(row[0]): Watermark(
            model=model,
            partition_id=str(row[0]),
            inputs=_inputs(row[7:12]),
            row_count=int(row[1]),
            content_digest=str(row[2]),
            built_at=row[3].astimezone(UTC),
            mart_build_id=int(row[4]),
            run_id=None if row[5] is None else str(row[5]),
            pipeline_version=str(row[6]),
        )
        for row in rows
    }


def open_plans(
    connection: Connection, model: str, *, apart_from_run: str | None = None
) -> dict[str, int]:
    """For each partition of a model: the runs which planned a build since the newest result.

    A partition which a run planned and did not build counts 1, whatever the number of tries
    of the plan task was; the count returns to 0 with the next result. The rule for a partition
    which is set aside reads the count. ``apart_from_run`` leaves the plans of one run out:
    the plan task of a run counts the runs before, also in a second try of the task.
    """
    rows = connection.execute(
        "SELECT b.partition_id, count(DISTINCT coalesce(b.run_id, b.mart_build_id::text)) "
        "FROM ops.mart_build b WHERE b.model = %s "
        "AND (%s::text IS NULL OR b.run_id IS DISTINCT FROM %s) "
        "AND b.status = 'planned' AND b.mart_build_id > coalesce(("
        "SELECT max(d.mart_build_id) FROM ops.mart_build d WHERE d.model = b.model "
        "AND d.partition_id = b.partition_id AND d.status = 'built'), 0) "
        "GROUP BY b.partition_id",
        (model, apart_from_run, apart_from_run),
    ).fetchall()
    return {str(row[0]): int(row[1]) for row in rows}


def builds_of_run(connection: Connection, run_id: str | None) -> list[BuildRow]:
    """The builds which one run planned, in the order of the plan.

    None reads the builds which name no run.
    """
    rows = connection.execute(
        "SELECT mart_build_id, model, partition_id, run_mode, reason, status, row_count, "
        "content_digest, run_id, silver_tables, silver_partition_version_id, match_version, "
        "bridge_revision, other_inputs FROM ops.mart_build "
        "WHERE run_id IS NOT DISTINCT FROM %s ORDER BY mart_build_id",
        (run_id,),
    ).fetchall()
    return [
        BuildRow(
            mart_build_id=int(row[0]),
            model=str(row[1]),
            partition_id=str(row[2]),
            run_mode=str(row[3]),
            reason=str(row[4]),
            inputs=_inputs(row[9:14]),
            status=str(row[5]),
            row_count=None if row[6] is None else int(row[6]),
            content_digest=None if row[7] is None else str(row[7]),
            run_id=None if row[8] is None else str(row[8]),
        )
        for row in rows
    ]


def builds_of_partition(
    connection: Connection, model: str, partition_id: str, *, limit: int = 6
) -> list[BuildRow]:
    """The newest builds which were planned for one partition of a model, the oldest first."""
    rows = connection.execute(
        "SELECT mart_build_id, model, partition_id, run_mode, reason, status, row_count, "
        "content_digest, run_id, silver_tables, silver_partition_version_id, match_version, "
        "bridge_revision, other_inputs FROM ops.mart_build "
        "WHERE model = %s AND partition_id = %s ORDER BY mart_build_id DESC LIMIT %s",
        (model, partition_id, limit),
    ).fetchall()
    return [
        BuildRow(
            mart_build_id=int(row[0]),
            model=str(row[1]),
            partition_id=str(row[2]),
            run_mode=str(row[3]),
            reason=str(row[4]),
            inputs=_inputs(row[9:14]),
            status=str(row[5]),
            row_count=None if row[6] is None else int(row[6]),
            content_digest=None if row[7] is None else str(row[7]),
            run_id=None if row[8] is None else str(row[8]),
        )
        for row in reversed(rows)
    ]


def has_daily_build(connection: Connection) -> bool:
    """True when a daily run has recorded one build or more: the stack has its dimensions."""
    row = connection.execute(
        "SELECT EXISTS (SELECT 1 FROM ops.mart_build WHERE run_mode = 'daily' AND status = 'built')"
    ).fetchone()
    return bool(row is not None and row[0])


def comparable_digests(
    connection: Connection, model: str, partition_id: str
) -> dict[BuildInputs, set[str]]:
    """The content digests of the builds of one partition, grouped by the inputs of the build.

    Two builds from equal inputs have to give one digest (blueprint 7.7, item 6).
    """
    rows = connection.execute(
        "SELECT content_digest, silver_tables, silver_partition_version_id, match_version, "
        "bridge_revision, other_inputs FROM ops.mart_build "
        "WHERE model = %s AND partition_id = %s AND status = 'built'",
        (model, partition_id),
    ).fetchall()
    found: dict[BuildInputs, set[str]] = {}
    for row in rows:
        found.setdefault(_inputs(row[1:6]), set()).add(str(row[0]))
    return found
