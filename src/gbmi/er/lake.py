"""One commit of a unit of a table of entity resolution, and its record (week 4 plan, C40).

The tables of entity resolution are derived: a row comes from silver tables and from seed
files, not from one bronze object. A build follows the order of every silver build (blueprint
8.4): the rows, the checks of gate G3, one catalog commit, then one PostgreSQL transaction with
the partition version and the results of the checks. Until the commit nothing is visible.

The partition versions carry the source ``er``: the ledger of GDELT and the object ledger of the
SEC read the rows of their own source only.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from gbmi.config import Settings
from gbmi.core.checksum import ContentChecksum
from gbmi.core.clock import utc_now
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import (
    CommitResult,
    UnitOfWork,
    append_scope,
    commit_with_retry,
    overwrite_scope,
)
from gbmi.lake.tables import create_er_table_if_missing
from gbmi.ledger.db import Connection
from gbmi.ledger.repository import fileset_hash
from gbmi.ops.partitions import PartitionVersion, record_versions
from gbmi.quality.results import CheckResult, record_results

#: The source of the partition versions and of the check results of entity resolution.
SOURCE = "er"
FEED_ALIAS = "alias"
FEED_MATCH = "match"


@dataclass
class ErRun:
    """What every step of one run of entity resolution needs."""

    settings: Settings
    run_id: str | None = None
    ingested_at: datetime = field(default_factory=utc_now)
    started: float = field(default_factory=time.monotonic)

    @cached_property
    def catalog(self) -> Catalog:
        return load_lake_catalog(self.settings)

    @cached_property
    def namespace(self) -> str:
        return ensure_silver_namespace(self.catalog, self.settings)

    def table(self, name: str) -> Table:
        """A table of entity resolution; the table is created on first use."""
        return create_er_table_if_missing(self.catalog, self.namespace, name)

    def silver(self, name: str) -> Table | None:
        """A silver table which the run reads; None when the stack has no such table."""
        try:
            return self.catalog.load_table((self.namespace, name))
        except NoSuchTableError:
            return None

    def provenance(self, rows: int) -> dict[str, list[Any]]:
        """The provenance columns of derived rows: the run, and no source file."""
        return {
            "_source_file": [None] * rows,
            "_source_md5": [None] * rows,
            "_ingested_at": [self.ingested_at] * rows,
            "_run_id": [self.run_id] * rows,
            "_pipeline_version": [self.settings.pipeline_version] * rows,
        }

    def seconds(self) -> float:
        return round(time.monotonic() - self.started, 3)


def commit_unit(run: ErRun, name: str, data: pa.Table, unit: UnitOfWork) -> CommitResult:
    """Replace one unit of one table in one catalog commit; a commit conflict starts again."""
    run.table(name)

    def write(fresh: Table) -> CommitResult:
        return overwrite_scope(
            fresh, data, unit, run_id=run.run_id, pipeline_version=run.settings.pipeline_version
        )

    return commit_with_retry(lambda: run.catalog.load_table((run.namespace, name)), write)


def append_unit(run: ErRun, name: str, data: pa.Table, unit: UnitOfWork) -> CommitResult:
    """Add rows to one unit in one catalog commit, for a unit which no reader can see yet."""
    run.table(name)

    def write(fresh: Table) -> CommitResult:
        return append_scope(
            fresh, data, unit, run_id=run.run_id, pipeline_version=run.settings.pipeline_version
        )

    return commit_with_retry(lambda: run.catalog.load_table((run.namespace, name)), write)


def unit_version(
    run: ErRun,
    *,
    name: str,
    feed: str,
    unit: UnitOfWork,
    checksum: ContentChecksum,
    result: CommitResult,
    inputs: Mapping[str, str],
    started: float,
    detail: Mapping[str, Any] | None = None,
) -> PartitionVersion:
    """The partition version of one build of one unit.

    ``checksum`` is the checksum of the rows which the build wrote. ``inputs`` names what the
    build read, with a digest of the content of each input: equal inputs give an equal
    ``fileset_hash``, as equal source files do for a GDELT unit.
    """
    return PartitionVersion(
        feed=feed,
        table_name=name,
        slot_date=None,
        slot_hour=None,
        committed_rows=checksum.rows,
        file_count=len(inputs),
        fileset_hash=fileset_hash(inputs.items()),
        content_digest=checksum.digest,
        pipeline_version=run.settings.pipeline_version,
        commit_id=result.commit_id,
        snapshot_id=result.snapshot_id,
        previous_snapshot_id=result.previous_snapshot_id,
        run_id=run.run_id,
        duration_ms=round((time.monotonic() - started) * 1000),
        detail={
            "operations": list(result.operations),
            "commit_ms": round(result.seconds * 1000) if result.seconds is not None else None,
            "inputs": dict(inputs),
            **(detail or {}),
        },
        kind=unit.kind,
        unit_label=unit.label,
    )


def record_unit(
    connection: Connection,
    run: ErRun,
    versions: Sequence[PartitionVersion],
    results: Sequence[CheckResult],
) -> None:
    """Store the partition versions and the check results of a build.

    The caller holds the transaction, so the rows of the registry go into the same one.
    """
    record_versions(connection, versions, source=SOURCE)
    record_results(connection, results, source=SOURCE, run_id=run.run_id)
