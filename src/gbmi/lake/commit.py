"""Stage, audit, commit: the only way rows reach a silver table (blueprint 5.6 and 8.4).

A *unit* is what one job replaces as a whole: a slot-hour for the incremental job, a slot-date
for the daily finalisation. A commit replaces exactly one unit, in one catalog commit, with an
overwrite that is filtered on the unit. The unit comes from the task, never from the rows, so an
empty result empties the unit instead of leaving stale rows behind (week 1 plan 3.3).

The SEC tables are replaced by other units (week 3 plan 3.3): one date of a column, a set of
key values, or the whole table. The tables of entity resolution are replaced by a unit of
fixed values (week 4 plan 3.3): one value in each of one or two columns, for example one match
version and one decided unit. ``Scope`` describes such a unit. ``Unit`` and ``Scope`` both
are a ``UnitOfWork``: a label, a row filter and a check that every row belongs to the unit.
``overwrite_scope`` commits any unit of work; ``overwrite_unit`` is the same call for a GDELT
unit.

PyIceberg writes an overwrite as up to two snapshots - a delete and an append - inside that one
catalog commit (week 1 plan, D8). An overwrite of a set of keys which has to rewrite a data
file adds a third snapshot, between the two. Every snapshot of a commit carries the same
``gbmi.commit-id``, which is how maintenance counts commits, not snapshots. The last
snapshot of a commit is the one a mart records as ``_silver_snapshot_id``; the snapshot before
the commit is the rollback target.
"""

from __future__ import annotations

import contextlib
import hashlib
import time
import uuid
import warnings
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from typing import Protocol

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import AlwaysTrue, And, BooleanExpression, EqualTo, In, Reference
from pyiceberg.expressions.literals import literal
from pyiceberg.io import OutputStream
from pyiceberg.table import Table

COMMIT_ID_PROPERTY = "gbmi.commit-id"
UNIT_PROPERTY = "gbmi.unit"
RUN_ID_PROPERTY = "gbmi.run-id"
PIPELINE_VERSION_PROPERTY = "gbmi.pipeline-version"

SLOT_DATE = "slot_date"
SLOT_HOUR = "slot_hour"

#: A commit which loses a conflict is tried again up to three times (blueprint 8.4).
COMMIT_RETRIES = 3

#: The kinds of a unit, as ``ops.silver_partition.unit_kind`` stores them.
KIND_HOUR = "hour"
KIND_DAY = "day"
KIND_KEYS = "keys"
KIND_TABLE = "table"
#: The largest set of key values of one unit. Above 200 values PyIceberg 0.12 no longer uses
#: the values to choose the data files, and reads every file (week 3 plan, change C15).
MAX_SCOPE_KEYS = 200
#: The largest number of columns of a unit of fixed values.
MAX_VALUE_COLUMNS = 2
#: The longest text value of a unit of fixed values. PyIceberg 0.12 keeps the first 16
#: characters of a text value as the lowest and the highest value of a data file; with a longer
#: value a commit can no longer prove which file belongs to the unit, and reads the file.
MAX_TEXT_VALUE = 16

#: A fixed value of a unit: a text, a whole number or a date.
Value = str | int | date

Audit = Callable[[pa.Table], None]


class UnitMismatchError(ValueError):
    """The rows handed to a commit do not all belong to the unit being replaced."""


class UnitOfWork(Protocol):
    """What one commit replaces as a whole: a GDELT ``Unit`` or a ``Scope``."""

    @property
    def label(self) -> str:
        """The name of the unit in a snapshot property, a partition version and a log line."""
        ...

    @property
    def kind(self) -> str:
        """``hour``, ``day``, ``keys`` or ``table``."""
        ...

    @property
    def row_filter(self) -> BooleanExpression:
        """The overwrite filter: everything the unit owns, and nothing else."""
        ...

    def check(self, data: pa.Table) -> None:
        """Raise UnitMismatchError unless every row of ``data`` belongs to the unit."""
        ...


@dataclass(frozen=True)
class Unit:
    """One slot-hour (``slot_hour`` set) or one whole slot-date (``slot_hour`` is None)."""

    slot_date: date
    slot_hour: int | None = None

    def __post_init__(self) -> None:
        if self.slot_hour is not None and not 0 <= self.slot_hour <= 23:
            raise ValueError(f"slot_hour must be 0-23, got {self.slot_hour}")

    @property
    def label(self) -> str:
        day = self.slot_date.isoformat()
        return day if self.slot_hour is None else f"{day}T{self.slot_hour:02d}"

    @property
    def kind(self) -> str:
        return KIND_DAY if self.slot_hour is None else KIND_HOUR

    @property
    def row_filter(self) -> BooleanExpression:
        """The overwrite filter: everything this unit owns, and nothing else."""
        day = _equals(SLOT_DATE, self.slot_date.isoformat())
        if self.slot_hour is None:
            return day
        return And(day, _equals(SLOT_HOUR, self.slot_hour))

    def check(self, data: pa.Table) -> None:
        """Raise unless every row of ``data`` belongs to this unit."""
        if data.num_rows == 0:
            return
        dates = pc.unique(data[SLOT_DATE]).to_pylist()
        if dates != [self.slot_date]:
            raise UnitMismatchError(
                f"unit {self.label} was given rows of slot_date {sorted(dates)}"
            )
        if self.slot_hour is not None:
            hours = pc.unique(data[SLOT_HOUR]).to_pylist()
            if hours != [self.slot_hour]:
                raise UnitMismatchError(
                    f"unit {self.label} was given rows of slot_hour {sorted(hours)}"
                )


@dataclass(frozen=True)
class Scope:
    """A unit of work of a table which has no slots.

    A date, a set of keys, fixed values of one or two columns, or the whole table. Build a
    scope with ``Scope.for_date``, ``Scope.for_keys``, ``Scope.for_values`` or
    ``Scope.for_table``.
    """

    kind: str
    #: The column which decides whether a row belongs to the unit; None for the whole table
    #: and for a unit of fixed values.
    column: str | None = None
    day: date | None = None
    keys: frozenset[int] = frozenset()
    #: The fixed values of a unit of values: pairs of a column and a value, by column name.
    values: tuple[tuple[str, Value], ...] = ()

    def __post_init__(self) -> None:
        # A scope with missing parts would give the filter "every row": an overwrite with
        # such a scope would replace the whole table (review 2 of week 3, finding R2-14).
        parts = (self.column is not None, self.day is not None, bool(self.keys), bool(self.values))
        expected = {
            KIND_DAY: {(True, True, False, False)},
            # A set of keys of one column, or one fixed value in each of one or two columns.
            KIND_KEYS: {(True, False, True, False), (False, False, False, True)},
            KIND_TABLE: {(False, False, False, False)},
        }
        if self.kind not in expected:
            raise ValueError(f"the kind of a scope is day, keys or table, got {self.kind!r}")
        if parts not in expected[self.kind]:
            raise ValueError(
                f"a scope of the kind {self.kind} is built with Scope.for_date, "
                "Scope.for_keys, Scope.for_values or Scope.for_table"
            )

    @classmethod
    def for_date(cls, column: str, day: date) -> Scope:
        """The rows of one date of a date column, for example one snapshot date."""
        return cls(KIND_DAY, column, day=day)

    @classmethod
    def for_keys(cls, column: str, keys: Collection[int]) -> Scope:
        """The rows of a set of key values, for example the facts of the refreshed companies.

        The set holds 1 to 200 values. A job with more values replaces the whole table.
        """
        values = frozenset(keys)
        if not 1 <= len(values) <= MAX_SCOPE_KEYS:
            raise ValueError(
                f"a unit of keys holds 1 to {MAX_SCOPE_KEYS} values of {column}, "
                f"got {len(values)}: use the whole table as the unit"
            )
        return cls(KIND_KEYS, column, keys=values)

    @classmethod
    def for_values(cls, values: Mapping[str, Value]) -> Scope:
        """The rows which hold one fixed value in each of one or two columns.

        For example the decisions of one match version and one decided unit. The unit has the
        kind ``keys``. A value is a text of 1 to 16 characters, a whole number or a date. A
        column of the unit must never hold NULL in the table: PyIceberg drops a data file
        without a read only when every row of the file is known to match the filter.
        """
        pairs = tuple(sorted(values.items()))
        if not 1 <= len(pairs) <= MAX_VALUE_COLUMNS:
            raise ValueError(
                f"a unit of values names 1 to {MAX_VALUE_COLUMNS} columns, got {len(pairs)}"
            )
        for column, value in pairs:
            if isinstance(value, bool) or not isinstance(value, (str, int, date)):
                raise ValueError(
                    f"the value of {column} is a text, a whole number or a date, "
                    f"got {type(value).__name__}"
                )
            if isinstance(value, str) and not 1 <= len(value) <= MAX_TEXT_VALUE:
                raise ValueError(
                    f"a text value of a unit has 1 to {MAX_TEXT_VALUE} characters, "
                    f"got {len(value)} for {column}"
                )
        return cls(KIND_KEYS, values=pairs)

    @classmethod
    def for_table(cls) -> Scope:
        """Every row of the table."""
        return cls(KIND_TABLE)

    @property
    def label(self) -> str:
        if self.kind == KIND_DAY and self.day is not None:
            return self.day.isoformat()
        if self.values:
            # The label names the values, so equal values give an equal label.
            return ",".join(f"{column}={_text(value)}" for column, value in self.values)
        if self.kind == KIND_KEYS:
            # The same set of keys gives the same label; the values stand in the detail of
            # the partition version.
            text = ",".join(str(key) for key in sorted(self.keys))
            digest = hashlib.sha256(text.encode("ascii")).hexdigest()[:8]
            return f"{self.column}:{len(self.keys)}:{digest}"
        return KIND_TABLE

    @property
    def row_filter(self) -> BooleanExpression:
        if self.kind == KIND_DAY and self.column is not None and self.day is not None:
            return _equals(self.column, self.day.isoformat())
        if self.values:
            # One equality for each column: PyIceberg can drop the data file of the unit whole.
            terms = [
                _equals(column, value if isinstance(value, int) else _text(value))
                for column, value in self.values
            ]
            return terms[0] if len(terms) == 1 else And(terms[0], terms[1])
        if self.kind == KIND_KEYS and self.column is not None:
            # In() returns EqualTo for one value, which lets PyIceberg drop whole files.
            values = {literal(key) for key in self.keys}
            return In(term=Reference(self.column), literals=values)
        return AlwaysTrue()

    def check(self, data: pa.Table) -> None:
        """Raise unless every row of ``data`` belongs to this unit."""
        if data.num_rows == 0:
            return
        for column, value in self.values:
            other = [found for found in pc.unique(data[column]).to_pylist() if found != value]
            if other:
                shown = ", ".join(
                    sorted("NULL" if found is None else _text(found) for found in other)[:5]
                )
                more = " ..." if len(other) > 5 else ""
                raise UnitMismatchError(
                    f"unit {self.label} was given rows of {column} {shown}{more}"
                )
        if self.column is None:
            return
        found = set(pc.unique(data[self.column]).to_pylist())
        allowed: Collection[object] = {self.day} if self.kind == KIND_DAY else self.keys
        outside = [value for value in found if value not in allowed]
        if outside:
            foreign = [str(value) for value in sorted(v for v in outside if v is not None)]
            if None in outside:
                foreign.append("NULL")
            shown = ", ".join(foreign[:5]) + (" ..." if len(foreign) > 5 else "")
            raise UnitMismatchError(f"unit {self.label} was given rows of {self.column} {shown}")


@dataclass(frozen=True)
class CommitResult:
    """What one commit did to a table."""

    table: str
    unit: str
    commit_id: str
    #: Snapshots created by this commit, oldest first, with their operations.
    snapshot_ids: tuple[int, ...]
    operations: tuple[str, ...]
    #: The table's current snapshot after the commit (the commit's last snapshot, D8).
    snapshot_id: int | None
    #: The current snapshot before the commit: the rollback target.
    previous_snapshot_id: int | None
    metadata_location: str
    rows: int
    #: How long the commit took, with the load of the table before it; set by
    #: ``commit_with_retry`` for the attempt which landed.
    seconds: float | None = None


def overwrite_unit(
    table: Table,
    data: pa.Table,
    unit: Unit,
    *,
    audit: Audit | None = None,
    run_id: str | None = None,
    pipeline_version: str | None = None,
) -> CommitResult:
    """Replace one GDELT unit with ``data``: ``overwrite_scope`` for a slot-hour or a slot-date."""
    return overwrite_scope(
        table, data, unit, audit=audit, run_id=run_id, pipeline_version=pipeline_version
    )


def overwrite_scope(
    table: Table,
    data: pa.Table,
    unit: UnitOfWork,
    *,
    audit: Audit | None = None,
    run_id: str | None = None,
    pipeline_version: str | None = None,
) -> CommitResult:
    """Replace one unit with ``data``, which is held in memory, in one catalog commit.

    The audit runs first and raises to stop the commit; until the commit, nothing is visible
    and the previous version of the unit stays live (gate G3, blueprint 5.7).
    """
    unit.check(data)
    if audit is not None:
        audit(data)
    commit_id, properties = _commit_properties(unit, run_id, pipeline_version)
    previous = table.current_snapshot()
    with _expected_empty_delete(), table.transaction() as transaction:
        transaction.overwrite(
            data.select([field.name for field in table.schema().fields]),
            overwrite_filter=unit.row_filter,
            snapshot_properties=properties,
        )
    return _result(
        table, unit, commit_id, previous.snapshot_id if previous else None, data.num_rows
    )


def append_scope(
    table: Table,
    data: pa.Table,
    unit: UnitOfWork,
    *,
    audit: Audit | None = None,
    run_id: str | None = None,
    pipeline_version: str | None = None,
) -> CommitResult:
    """Add ``data`` to one unit in one catalog commit; the rows which the unit holds stay.

    For a unit which no reader can see yet. A writer which builds a large unit block by block
    replaces the unit with the first block (``overwrite_scope``) and adds the other blocks, so
    the writer never holds the whole unit in memory. The audit runs first, as for a
    replacement.
    """
    unit.check(data)
    if audit is not None:
        audit(data)
    commit_id, properties = _commit_properties(unit, run_id, pipeline_version)
    previous = table.current_snapshot()
    with table.transaction() as transaction:
        transaction.append(
            data.select([field.name for field in table.schema().fields]),
            snapshot_properties=properties,
        )
    return _result(
        table, unit, commit_id, previous.snapshot_id if previous else None, data.num_rows
    )


class DayFile:
    """One Parquet file with a whole day of a table, written batch by batch, then committed.

    PyIceberg 0.12 cannot stream into a partitioned table. Instead, the batches are written one
    row group at a time into a single Parquet file which carries the table's field ids, and
    the day is then replaced in one catalog commit: delete the day, add the file. Memory is
    bounded by one batch, and the day ends as one file, which also compacts its hourly files
    (blueprint 8.4).

    Staging and committing are two steps, so a caller can stage the files of several tables in
    one pass over the source and audit the totals before anything is committed. Until the
    commit nothing is visible; a staged file which is never committed is an unreferenced file.
    """

    def __init__(self, table: Table, slot_date: date) -> None:
        self.table = table
        self.unit = Unit(slot_date)
        self.commit_id = uuid.uuid4().hex
        directory = f"{table.location()}/data/{SLOT_DATE}={slot_date.isoformat()}"
        self.path = f"{directory}/{self.commit_id}-day.parquet"
        self.rows = 0
        self._schema = table.schema().as_arrow()
        self._codec = table.properties.get("write.parquet.compression-codec", "zstd")
        # The file is created by the first batch with rows: a day without rows leaves no file.
        self._stream: OutputStream | None = None
        self._writer: pq.ParquetWriter | None = None
        self._closed = False
        self._on_storage = False

    def write(self, batch: pa.Table) -> None:
        """Append one batch as one row group. Rows of another day are refused."""
        if self._closed:
            raise RuntimeError("the day file is closed")
        if batch.num_rows == 0:
            return
        self.unit.check(batch)
        if self._writer is None:
            self._stream = self.table.io.new_output(self.path).create(overwrite=True)
            self._writer = pq.ParquetWriter(self._stream, self._schema, compression=self._codec)
            self._on_storage = True
        self._writer.write_table(batch.select(self._schema.names).cast(self._schema))
        self.rows += batch.num_rows

    def close(self) -> None:
        """Finish the file. Calling it twice is harmless."""
        if self._writer is not None and self._stream is not None and not self._closed:
            self._writer.close()
            self._stream.close()
        self._closed = True

    def read(self, columns: Sequence[str]) -> pa.Table:
        """Columns of the staged file, read back: an audit checks what the commit will add."""
        self.close()
        if not self._on_storage:
            return self._schema.empty_table().select(list(columns))
        with self.table.io.new_input(self.path).open() as stream:
            return pq.read_table(stream, columns=list(columns))

    def discard(self) -> None:
        """Remove the staged file: nothing of it was ever visible. Only before a commit."""
        self.close()
        if self._on_storage:
            self.table.io.delete(self.path)
            self._on_storage = False

    def commit(
        self,
        table: Table | None = None,
        *,
        run_id: str | None = None,
        pipeline_version: str | None = None,
    ) -> CommitResult:
        """Replace the day with the staged file in one catalog commit.

        ``table`` is a freshly loaded copy of the table for a further attempt after a commit
        conflict; the staged file stays the same. A day without rows is emptied.
        """
        self.close()
        table = table or self.table
        properties = _properties(self.commit_id, self.unit, run_id, pipeline_version)
        previous = table.current_snapshot()
        with _expected_empty_delete(), table.transaction() as transaction:
            if previous is not None:
                transaction.delete(
                    delete_filter=self.unit.row_filter, snapshot_properties=properties
                )
            if self.rows:
                transaction.add_files([self.path], snapshot_properties=properties)
        return _result(
            table, self.unit, self.commit_id, previous.snapshot_id if previous else None, self.rows
        )


def overwrite_day_streaming(
    table: Table,
    slot_date: date,
    batches: Iterable[pa.Table],
    *,
    audit_totals: Callable[[int], None] | None = None,
    run_id: str | None = None,
    pipeline_version: str | None = None,
) -> CommitResult:
    """Replace one whole day from a stream of batches, with memory bounded by one batch.

    The batches are staged in a ``DayFile`` and committed in one catalog commit. A failure
    before the commit removes the staged file and leaves no visible change.

    ``audit_totals`` receives the number of rows written and raises to stop the commit.
    """
    day = DayFile(table, slot_date)
    try:
        for batch in batches:
            day.write(batch)
        day.close()
        if audit_totals is not None:
            audit_totals(day.rows)
    except BaseException:
        day.discard()
        raise
    return day.commit(run_id=run_id, pipeline_version=pipeline_version)


def unit_rows(table: Table, unit: UnitOfWork) -> int:
    """The rows which the table holds for a unit now."""
    if table.current_snapshot() is None:
        return 0
    return int(table.scan(row_filter=unit.row_filter).count())


def commit_with_retry(
    load: Callable[[], Table],
    commit: Callable[[Table], CommitResult],
    *,
    retries: int = COMMIT_RETRIES,
) -> CommitResult:
    """Run a commit on a freshly loaded table; after a commit conflict, load and commit again.

    PyIceberg 0.12 repeats a commit by itself when another commit came first and touched other
    data. PyIceberg gives up with CommitFailedException after its own attempts, and with
    ValidationException when the other commit changed the same unit. A transaction which failed
    cannot be used again. So each attempt here starts from the catalog: a new copy of the table
    and a new transaction (blueprint 8.4). Both exceptions say: the commit did not land.
    """
    for attempt in range(retries + 1):
        started = time.monotonic()
        try:
            result = commit(load())
        except (CommitFailedException, ValidationException):
            if attempt == retries:
                raise
        else:
            return replace(result, seconds=time.monotonic() - started)
    raise RuntimeError("unreachable: the loop returns or raises")


@contextlib.contextmanager
def _expected_empty_delete() -> Iterator[None]:
    """The first load of a unit deletes nothing; PyIceberg's warning about that is expected."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Delete operation did not match any records")
        yield


def _text(value: object) -> str:
    """A value of a unit as text: a date in the ISO form."""
    return value.isoformat() if isinstance(value, date) else str(value)


def _equals(column: str, value: str | int) -> BooleanExpression:
    # Keyword form: the positional form works at run time but does not type-check, because
    # the predicate classes are pydantic models.
    return EqualTo(term=Reference(column), value=literal(value))


def _properties(
    commit_id: str, unit: UnitOfWork, run_id: str | None, pipeline_version: str | None
) -> dict[str, str]:
    properties = {COMMIT_ID_PROPERTY: commit_id, UNIT_PROPERTY: unit.label}
    if run_id:
        properties[RUN_ID_PROPERTY] = run_id
    if pipeline_version:
        properties[PIPELINE_VERSION_PROPERTY] = pipeline_version
    return properties


def _commit_properties(
    unit: UnitOfWork, run_id: str | None, pipeline_version: str | None
) -> tuple[str, dict[str, str]]:
    commit_id = uuid.uuid4().hex
    return commit_id, _properties(commit_id, unit, run_id, pipeline_version)


def _result(
    table: Table, unit: UnitOfWork, commit_id: str, previous_snapshot_id: int | None, rows: int
) -> CommitResult:
    created = sorted(
        (
            snapshot
            for snapshot in table.metadata.snapshots
            if snapshot.summary is not None and snapshot.summary[COMMIT_ID_PROPERTY] == commit_id
        ),
        key=lambda snapshot: snapshot.sequence_number or 0,
    )
    current = table.current_snapshot()
    # PyIceberg retries a commit which lost a race against another unit, on the refreshed
    # table. The snapshot before the commit is therefore read from the commit itself: the parent
    # of its first snapshot. A commit without a snapshot changed nothing.
    if created:
        previous_snapshot_id = created[0].parent_snapshot_id
    return CommitResult(
        table=".".join(table.name()),
        unit=unit.label,
        commit_id=commit_id,
        snapshot_ids=tuple(snapshot.snapshot_id for snapshot in created),
        operations=tuple(
            snapshot.summary.operation.value for snapshot in created if snapshot.summary
        ),
        snapshot_id=current.snapshot_id if current else None,
        previous_snapshot_id=previous_snapshot_id,
        metadata_location=table.metadata_location,
        rows=rows,
    )
