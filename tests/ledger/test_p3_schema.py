"""The tables and the views of week 4 as the migrations create them (week 4 plan, WP-02).

``0006_entity_resolution.sql`` adds the registry of entity resolution, ``0007_mart_watermark.sql``
the log of the mart builds with the watermarks, and ``0008_reader_views.sql`` the views which
ClickHouse reads. The check constraints, the partial unique indexes and the triggers are the last
line of defence: a bug in the code cannot publish two versions, cannot change the inputs of a
version, cannot rewrite a publication and cannot move a watermark away from the log.

The registry has rules for the whole table (one promoted snapshot, one published version), so
every test works in a database of its own.
"""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate, status

from .conftest import MIGRATIONS

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
SNAPSHOT = "a20261128abc123"
VERSION = "m0123456789ab"
OTHER_VERSION = "mffffffffffff"
NEW_FILES = ["0006_entity_resolution.sql", "0007_mart_watermark.sql", "0008_reader_views.sql"]
VIEWS = {
    "v_pipeline_run",
    "v_dq_result",
    "v_er_alias_snapshot",
    "v_er_match_version",
    "v_er_publication",
    "v_er_eval_run",
    "v_mart_build",
    "v_mart_watermark",
}
#: The columns of a watermark: each one is the copy of a column of the log.
WATERMARK_COLUMNS = (
    "model",
    "partition_id",
    "silver_tables",
    "silver_partition_version_id",
    "match_version",
    "bridge_revision",
    "other_inputs",
    "silver_snapshot_ids",
    "row_count",
    "content_digest",
    "built_at",
    "mart_build_id",
    "run_id",
    "pipeline_version",
)
PUBLISH = "UPDATE ops.er_match_version SET state = 'published', published_at = %s"
RETIRE = "UPDATE ops.er_match_version SET state = 'retired', retired_at = %s"


@pytest.fixture
def db(empty_db: str) -> Iterator[Connection]:
    """An autocommit connection to a new database with every migration applied."""
    migrate(empty_db, MIGRATIONS)
    with connect(empty_db, autocommit=True) as connection:
        yield connection


def insert(connection: Connection, table: str, **values: Any) -> None:
    columns = sql.SQL(", ").join(sql.Identifier(name) for name in values)
    marks = sql.SQL(", ").join(sql.Placeholder() for _ in values)
    connection.execute(
        sql.SQL("INSERT INTO ops.{} ({}) VALUES ({})").format(
            sql.Identifier(table), columns, marks
        ),
        [Jsonb(value) if isinstance(value, dict | list) else value for value in values.values()],
    )


def alias_snapshot(**changes: Any) -> dict[str, Any]:
    return {
        "alias_snapshot_id": SNAPSHOT,
        "sec_snapshot_date": date(2026, 11, 28),
        "alias_rows": 25000,
        "company_count": 7988,
        "ambiguous_rows": 4000,
        "content_digest": "0" * 16,
        "pipeline_version": "test",
        **changes,
    }


def match_version(**changes: Any) -> dict[str, Any]:
    return {
        "match_version": VERSION,
        "alias_snapshot_id": SNAPSHOT,
        "inputs": {"alias_snapshot_id": SNAPSHOT},
        "review_threshold": 92,
        "text_normalisation_version": 1,
        "er_normalisation_version": 1,
        "er_logic_version": 1,
        "pipeline_version": "test",
        **changes,
    }


def publication(**changes: Any) -> dict[str, Any]:
    return {
        "match_version": VERSION,
        "bridge_revision": 1,
        "run_kind": "full",
        "decided_unit": "full",
        "lake_snapshot_id": 77,
        "read_through_version_id": 100,
        "units_read": 30,
        "strings_added": 10,
        "auto_accept": 4,
        "accepted_override": 0,
        "rejected_negative": 1,
        "rejected_override": 0,
        "needs_review": 2,
        "unmatched": 3,
        "pipeline_version": "test",
        **changes,
    }


def nothing_added(**changes: Any) -> dict[str, Any]:
    """A publication of a run which read new units and added no decision."""
    return publication(
        run_kind="incremental",
        decided_unit=None,
        lake_snapshot_id=None,
        strings_added=0,
        **changes,
    )


def eval_run(**changes: Any) -> dict[str, Any]:
    return {
        "evaluation_id": "e1",
        "match_version": VERSION,
        "variant": "automatic",
        "half": "held_out",
        "gold_strings": 200,
        "in_universe": 60,
        "accepted": 40,
        "correct": 38,
        "needs_review": 20,
        "precision_observed": 0.95,
        "precision_low": 0.83,
        "precision_high": 0.99,
        "recall": 38 / 60,
        "review_queue_rate": 0.1,
        "gold_digest": "f" * 16,
        "pipeline_version": "test",
        **changes,
    }


def mart_build(**changes: Any) -> dict[str, Any]:
    return {
        "model": "fct_news_document",
        "partition_id": "2026-11-25",
        "run_mode": "hourly",
        "reason": "stale",
        "silver_tables": "gdelt_gkg_doc",
        "silver_partition_version_id": 100,
        "pipeline_version": "test",
        **changes,
    }


def planned(connection: Connection, **changes: Any) -> int:
    """One planned build; returns the identifier."""
    insert(connection, "mart_build", **mart_build(**changes))
    row = connection.execute("SELECT max(mart_build_id) FROM ops.mart_build").fetchone()
    assert row is not None
    return int(row[0])


def built(connection: Connection, **changes: Any) -> int:
    """One recorded build; returns the identifier."""
    build = planned(connection, **changes)
    connection.execute(
        "UPDATE ops.mart_build SET status = 'built', row_count = 5, content_digest = 'd', "
        "built_at = clock_timestamp() WHERE mart_build_id = %s",
        (build,),
    )
    return build


def copy_of(connection: Connection, build: int, **changes: Any) -> dict[str, Any]:
    """The values of a watermark which copies one build of the log."""
    row = connection.execute(
        sql.SQL("SELECT {} FROM ops.mart_build WHERE mart_build_id = %s").format(
            sql.SQL(", ").join(sql.Identifier(name) for name in WATERMARK_COLUMNS)
        ),
        (build,),
    ).fetchone()
    assert row is not None
    return {**dict(zip(WATERMARK_COLUMNS, row, strict=True)), **changes}


@pytest.fixture
def registry(db: Connection) -> Connection:
    """A database with one alias snapshot and one match version which is not published."""
    insert(db, "er_alias_snapshot", **alias_snapshot())
    insert(db, "er_match_version", **match_version())
    return db


@pytest.fixture
def published(registry: Connection) -> Connection:
    """The registry with the match version published."""
    registry.execute(PUBLISH, (NOW,))
    return registry


# --- the files ------------------------------------------------------------------------------


def test_the_three_files_apply_to_a_database_of_phase_p2(empty_db: str, tmp_path: Path) -> None:
    # A database in the state of phase P2, with rows: the working stack and the host.
    before = tmp_path / "first_five"
    before.mkdir()
    for file in sorted(MIGRATIONS.glob("000[1-5]_*.sql")):
        shutil.copy(file, before / file.name)
    assert len(list(before.iterdir())) == 5
    migrate(empty_db, before)
    with connect(empty_db, autocommit=True) as connection:
        insert(
            connection,
            "pipeline_run",
            entry_point="gdelt.ingest",
            started_at=NOW,
            ended_at=NOW,
            duration_ms=5,
            status="success",
            pipeline_version="p2",
            detail={"files": 3},
        )
        insert(connection, "dq_result", gate="G1", check_name="md5", status="passed", detail={})

    applied = migrate(empty_db, MIGRATIONS)

    assert [entry["file"] for entry in applied] == NEW_FILES
    report = status(empty_db, MIGRATIONS)
    assert len(report) == 8
    assert {entry["state"] for entry in report} == {"applied"}
    # A second run applies nothing.
    assert migrate(empty_db, MIGRATIONS) == []
    with connect(empty_db, autocommit=True) as connection:
        # The rows of phase P2 are readable through the new views, with the detail as text.
        row = connection.execute("SELECT entry_point, detail FROM ops.v_pipeline_run").fetchone()
        assert row == ("gdelt.ingest", '{"files": 3}')
        assert connection.execute("SELECT count(*) FROM ops.v_dq_result").fetchone() == (1,)


def test_a_view_gives_plain_column_types(db: Connection) -> None:
    # ClickHouse reads a view through the function postgresql(): no jsonb and no array.
    views = db.execute(
        "SELECT table_name FROM information_schema.views WHERE table_schema = 'ops'"
    ).fetchall()
    assert {row[0] for row in views} == VIEWS
    columns = db.execute(
        "SELECT table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'ops' AND table_name = ANY(%s)",
        (sorted(VIEWS),),
    ).fetchall()
    assert columns
    allowed = {
        "text",
        "bigint",
        "integer",
        "double precision",
        "timestamp with time zone",
        "date",
        "boolean",
    }
    assert {(row[0], row[1], row[2]) for row in columns if row[2] not in allowed} == set()


def test_a_view_shows_every_column_of_its_table(db: Connection) -> None:
    # A column which a later change adds to a table and not to the view would be lost for
    # ClickHouse without an error.
    tables = {
        "v_pipeline_run": "pipeline_run",
        "v_dq_result": "dq_result",
        "v_er_alias_snapshot": "er_alias_snapshot",
        "v_er_match_version": "er_match_version",
        "v_er_publication": "er_publication",
        "v_er_eval_run": "er_eval_run",
        "v_mart_build": "mart_build",
        "v_mart_watermark": "mart_watermark",
    }
    assert set(tables) == VIEWS
    rows = db.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = 'ops' AND table_name = ANY(%s)",
        (sorted([*tables, *tables.values()]),),
    ).fetchall()
    found: dict[str, set[str]] = {}
    for table, column in rows:
        found.setdefault(table, set()).add(column)

    for view, table in tables.items():
        assert found[view] == found[table], view


def test_the_views_show_the_rows_of_the_registry(published: Connection) -> None:
    insert(published, "er_publication", **publication(detail={"by_method": {"exact": 4}}))
    insert(published, "er_eval_run", **eval_run(detail={"by_stratum": {"random": 3}}))
    build = built(
        published,
        match_version=VERSION,
        bridge_revision=1,
        other_inputs={"fct_news_org_mention": 4},
        silver_snapshot_ids={"gdelt_gkg_doc": 7},
    )
    insert(published, "mart_watermark", **copy_of(published, build))

    assert published.execute(
        "SELECT alias_snapshot_id, state, alias_rows, counts FROM ops.v_er_alias_snapshot"
    ).fetchone() == (SNAPSHOT, "built", 25000, "{}")
    assert published.execute(
        "SELECT match_version, state, inputs FROM ops.v_er_match_version"
    ).fetchone() == (
        VERSION,
        "published",
        '{"alias_snapshot_id": "a20261128abc123"}',
    )
    assert published.execute(
        "SELECT bridge_revision, unmatched, detail FROM ops.v_er_publication"
    ).fetchone() == (1, 3, '{"by_method": {"exact": 4}}')
    assert published.execute(
        "SELECT evaluation_id, variant, half, detail FROM ops.v_er_eval_run"
    ).fetchone() == ("e1", "automatic", "held_out", '{"by_stratum": {"random": 3}}')
    assert published.execute(
        "SELECT mart_build_id, status, row_count, other_inputs FROM ops.v_mart_build"
    ).fetchone() == (build, "built", 5, '{"fct_news_org_mention": 4}')
    assert published.execute(
        "SELECT model, partition_id, silver_snapshot_ids, other_inputs, row_count, "
        "mart_build_id FROM ops.v_mart_watermark"
    ).fetchone() == (
        "fct_news_document",
        "2026-11-25",
        '{"gdelt_gkg_doc": 7}',
        '{"fct_news_org_mention": 4}',
        5,
        build,
    )


# --- alias snapshots ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"alias_snapshot_id": "a20261128abc12"}, "er_alias_snapshot_id"),  # 14 characters
        ({"alias_snapshot_id": "b20261128abc123"}, "er_alias_snapshot_id"),
        ({"alias_snapshot_id": "a20261128ABC123"}, "er_alias_snapshot_id"),
        ({"alias_snapshot_id": "a20261128abc1234"}, "er_alias_snapshot_id"),  # 16 characters
        ({"state": "published"}, "er_alias_snapshot_state"),
        ({"state": "promoted"}, "er_alias_snapshot_state"),  # promoted without the time
        ({"promoted_at": NOW}, "er_alias_snapshot_state"),  # built with a promotion time
        ({"state": "retired", "promoted_at": NOW}, "er_alias_snapshot_state"),
        ({"alias_rows": -1}, "er_alias_snapshot_counts"),
        ({"ambiguous_rows": 25001}, "er_alias_snapshot_counts"),
        ({"curated_left_out": -1}, "er_alias_snapshot_counts"),
        ({"counts": [1]}, "er_alias_snapshot_counts"),  # a list is no document of counts
    ],
)
def test_a_bad_alias_snapshot_is_refused(
    db: Connection, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match=constraint):
        insert(db, "er_alias_snapshot", **alias_snapshot(**changes))


def test_at_most_one_alias_snapshot_is_promoted(db: Connection) -> None:
    insert(db, "er_alias_snapshot", **alias_snapshot(state="promoted", promoted_at=NOW))
    insert(db, "er_alias_snapshot", **alias_snapshot(alias_snapshot_id="a20261129abc123"))

    with pytest.raises(psycopg.errors.UniqueViolation, match="er_alias_snapshot_one_promoted"):
        db.execute(
            "UPDATE ops.er_alias_snapshot SET state = 'promoted', promoted_at = %s "
            "WHERE alias_snapshot_id = 'a20261129abc123'",
            (NOW,),
        )
    # Any number of snapshots can be built or retired.
    insert(db, "er_alias_snapshot", **alias_snapshot(alias_snapshot_id="a20261130abc123"))
    insert(
        db,
        "er_alias_snapshot",
        **alias_snapshot(
            alias_snapshot_id="a20261127abc123", state="retired", promoted_at=NOW, retired_at=NOW
        ),
    )


@pytest.mark.parametrize(
    "change",
    [
        "alias_rows = 25001",
        "company_count = 7989",
        "ambiguous_rows = 3999",
        "curated_left_out = 1",
        "sec_snapshot_date = '2026-11-29'",
        "content_digest = 'other'",
        """counts = '{"by_type": {"curated": 1}}'""",
        "alias_snapshot_id = 'a20261128ffffff'",
    ],
)
def test_the_content_of_an_alias_snapshot_never_changes(db: Connection, change: str) -> None:
    insert(db, "er_alias_snapshot", **alias_snapshot())

    with pytest.raises(psycopg.errors.RaiseException, match="content of a snapshot never changes"):
        db.execute(sql.SQL("UPDATE ops.er_alias_snapshot SET {}").format(sql.SQL(change)))

    # A second build of the same rows brings a new commit: the Iceberg snapshot, the run, the time.
    db.execute(
        "UPDATE ops.er_alias_snapshot SET lake_snapshot_id = 12, run_id = 'run-2', "
        "pipeline_version = 'next', built_at = clock_timestamp()"
    )


def test_an_alias_snapshot_moves_by_three_transitions_and_is_never_deleted(
    db: Connection,
) -> None:
    insert(db, "er_alias_snapshot", **alias_snapshot())
    promote = "UPDATE ops.er_alias_snapshot SET state = 'promoted', promoted_at = %s"
    retire = "UPDATE ops.er_alias_snapshot SET state = 'retired', retired_at = %s"
    rebuild = "UPDATE ops.er_alias_snapshot SET state = 'built', promoted_at = NULL"

    with pytest.raises(psycopg.errors.RaiseException, match="no transition from built to retired"):
        db.execute(retire + ", promoted_at = %s", (NOW, NOW))
    db.execute(promote, (NOW,))
    with pytest.raises(psycopg.errors.RaiseException, match="no transition from promoted to built"):
        db.execute(rebuild)
    db.execute(retire, (NOW,))
    with pytest.raises(psycopg.errors.RaiseException, match="no transition from retired to built"):
        db.execute(rebuild + ", retired_at = NULL")
    # A retired snapshot is promoted again when the newer snapshot is taken back.
    db.execute(promote + ", retired_at = NULL", (NOW,))

    for statement in (
        "DELETE FROM ops.er_alias_snapshot",
        "TRUNCATE ops.er_alias_snapshot CASCADE",
    ):
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            db.execute(statement)
    assert db.execute("SELECT state FROM ops.er_alias_snapshot").fetchall() == [("promoted",)]


# --- match versions -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "error", "constraint"),
    [
        ({"match_version": "m0123456789a"}, psycopg.errors.CheckViolation, "er_match_version_id"),
        ({"match_version": "x0123456789ab"}, psycopg.errors.CheckViolation, "er_match_version_id"),
        ({"match_version": "m0123456789AB"}, psycopg.errors.CheckViolation, "er_match_version_id"),
        ({"state": "promoted"}, psycopg.errors.CheckViolation, "er_match_version_state"),
        ({"state": "published"}, psycopg.errors.CheckViolation, "er_match_version_state"),
        ({"published_at": NOW}, psycopg.errors.CheckViolation, "er_match_version_state"),
        (
            {"state": "retired", "retired_at": NOW},
            psycopg.errors.CheckViolation,
            "er_match_version_state",
        ),
        ({"inputs": [1]}, psycopg.errors.CheckViolation, "er_match_version_inputs"),
        ({"review_threshold": 101}, psycopg.errors.CheckViolation, "er_match_version_threshold"),
        ({"er_logic_version": 0}, psycopg.errors.CheckViolation, "er_match_version_constants"),
        (
            {"alias_snapshot_id": "a20200101ffffff"},
            psycopg.errors.ForeignKeyViolation,
            "alias_snapshot_id",
        ),
    ],
)
def test_a_bad_match_version_is_refused(
    db: Connection, changes: dict[str, Any], error: type[Exception], constraint: str
) -> None:
    insert(db, "er_alias_snapshot", **alias_snapshot())

    with pytest.raises(error, match=constraint):
        insert(db, "er_match_version", **match_version(**changes))


def test_at_most_one_match_version_is_published(registry: Connection) -> None:
    registry.execute(PUBLISH, (NOW,))
    insert(registry, "er_match_version", **match_version(match_version=OTHER_VERSION))

    with pytest.raises(psycopg.errors.UniqueViolation, match="er_match_version_one_published"):
        registry.execute(PUBLISH + " WHERE match_version = %s", (NOW, OTHER_VERSION))
    # The version before is retired first; a retired version can be published again later.
    registry.execute(RETIRE + " WHERE match_version = %s", (NOW, VERSION))
    registry.execute(PUBLISH + " WHERE match_version = %s", (NOW, OTHER_VERSION))


@pytest.mark.parametrize(
    "change",
    [
        """inputs = '{"alias_snapshot_id": "a20261129abc123"}'""",
        "alias_snapshot_id = 'a20261129abc123'",
        "review_threshold = 90",
        "text_normalisation_version = 2",
        "er_normalisation_version = 2",
        "er_logic_version = 2",
        "match_version = 'mffffffffffff'",
        "created_at = clock_timestamp()",
        "run_id = 'rewritten'",
        "pipeline_version = 'rewritten'",
    ],
)
def test_the_inputs_of_a_match_version_never_change(registry: Connection, change: str) -> None:
    insert(registry, "er_alias_snapshot", **alias_snapshot(alias_snapshot_id="a20261129abc123"))

    with pytest.raises(psycopg.errors.RaiseException, match="inputs of a version never change"):
        registry.execute(sql.SQL("UPDATE ops.er_match_version SET {}").format(sql.SQL(change)))


def test_a_match_version_moves_by_three_transitions_and_is_never_deleted(
    registry: Connection,
) -> None:
    rebuild = "UPDATE ops.er_match_version SET state = 'building', published_at = NULL"

    with pytest.raises(
        psycopg.errors.RaiseException, match="no transition from building to retired"
    ):
        registry.execute(RETIRE + ", published_at = %s", (NOW, NOW))
    registry.execute(PUBLISH, (NOW,))
    with pytest.raises(
        psycopg.errors.RaiseException, match="no transition from published to building"
    ):
        registry.execute(rebuild)
    registry.execute(RETIRE, (NOW,))
    with pytest.raises(
        psycopg.errors.RaiseException, match="no transition from retired to building"
    ):
        registry.execute(rebuild + ", retired_at = NULL")
    # The inputs return to an older state: the retired version is published again.
    registry.execute(PUBLISH + ", retired_at = NULL", (NOW,))

    for statement in ("DELETE FROM ops.er_match_version", "TRUNCATE ops.er_match_version CASCADE"):
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            registry.execute(statement)
    assert registry.execute("SELECT state FROM ops.er_match_version").fetchall() == [("published",)]


# --- publications ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"run_kind": "hourly"}, "er_publication_kind"),
        ({"bridge_revision": -1}, "er_publication_counts"),
        ({"unmatched": -1}, "er_publication_counts"),
        ({"units_read": -1}, "er_publication_counts"),
        ({"detail": [1]}, "er_publication_counts"),
        # A run which added a decision names the unit and the Iceberg snapshot of the commit.
        ({"decided_unit": None}, "er_publication_unit"),
        ({"lake_snapshot_id": None}, "er_publication_unit"),
        # The unit 'full' belongs to a full run, a date to an incremental run.
        ({"run_kind": "incremental"}, "er_publication_unit"),
        ({"decided_unit": "2026-12-01"}, "er_publication_unit"),
        # A run cannot add more decisions than the version holds afterwards: 10 in the row.
        ({"strings_added": 11}, "er_publication_unit"),
    ],
)
def test_a_bad_publication_is_refused(
    published: Connection, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match=constraint):
        insert(published, "er_publication", **publication(**changes))


def test_a_publication_belongs_to_the_published_version(registry: Connection) -> None:
    refused = "is not the published match version"
    # A version which is being built has no publication, and a version which is not recorded.
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        insert(registry, "er_publication", **publication())
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        insert(registry, "er_publication", **publication(match_version="m000000000000"))

    registry.execute(PUBLISH, (NOW,))
    insert(registry, "er_publication", **publication())

    registry.execute(RETIRE, (NOW,))
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        insert(registry, "er_publication", **nothing_added())
    assert registry.execute("SELECT count(*) FROM ops.er_publication").fetchone() == (1,)


def test_the_bridge_revision_never_moves_back_and_grows_with_a_change(
    published: Connection,
) -> None:
    insert(published, "er_publication", **publication(bridge_revision=2))

    with pytest.raises(psycopg.errors.RaiseException, match="lies below the revision 2"):
        insert(published, "er_publication", **publication(bridge_revision=1))
    # New decisions change what a reader of the bridge finds: the revision has to grow.
    with pytest.raises(psycopg.errors.RaiseException, match="need a revision above 2"):
        insert(published, "er_publication", **publication(bridge_revision=2))
    # A run which read new units and added no decision keeps the revision.
    insert(published, "er_publication", **nothing_added(bridge_revision=2))
    insert(
        published,
        "er_publication",
        **publication(bridge_revision=3, run_kind="incremental", decided_unit="2026-12-01"),
    )

    # Another version is published: the first publication of the version takes a new revision.
    insert(published, "er_match_version", **match_version(match_version=OTHER_VERSION))
    published.execute(RETIRE + " WHERE match_version = %s", (NOW, VERSION))
    published.execute(PUBLISH + " WHERE match_version = %s", (NOW, OTHER_VERSION))
    with pytest.raises(psycopg.errors.RaiseException, match="need a revision above 3"):
        insert(
            published,
            "er_publication",
            **nothing_added(match_version=OTHER_VERSION, bridge_revision=3),
        )
    insert(
        published,
        "er_publication",
        **publication(match_version=OTHER_VERSION, bridge_revision=4),
    )
    assert published.execute(
        "SELECT bridge_revision FROM ops.er_publication ORDER BY publication_id"
    ).fetchall() == [(2,), (2,), (3,), (4,)]


@pytest.mark.parametrize("table", ["er_publication", "er_eval_run"])
@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE ops.{} SET run_id = 'rewritten'",
        "DELETE FROM ops.{}",
        "TRUNCATE ops.{}",
    ],
)
def test_a_publication_and_an_evaluation_are_append_only(
    published: Connection, table: str, statement: str
) -> None:
    insert(published, "er_publication", **publication())
    insert(published, "er_eval_run", **eval_run())

    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        published.execute(sql.SQL(statement).format(sql.Identifier(table)))

    assert published.execute(
        sql.SQL("SELECT count(*) FROM ops.{} WHERE run_id IS NULL").format(sql.Identifier(table))
    ).fetchone() == (1,)


# --- evaluations ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"evaluation_id": ""}, "er_eval_run_evaluation"),
        ({"variant": "with_lists"}, "er_eval_run_variant"),
        ({"half": "test"}, "er_eval_run_half"),
        ({"in_universe": 201}, "er_eval_run_counts"),
        ({"accepted": 201}, "er_eval_run_counts"),
        ({"correct": 41}, "er_eval_run_counts"),  # more correct strings than accepted strings
        (
            {
                "accepted": 100,
                "correct": 61,
                "precision_observed": 0.61,
                "precision_low": 0.5,
                "precision_high": 0.7,
            },
            "er_eval_run_counts",
        ),  # more correct strings than strings of the universe
        ({"detail": [1]}, "er_eval_run_counts"),
        ({"precision_observed": 1.01, "precision_high": 1.01}, "er_eval_run_ratios"),
        ({"precision_low": -0.1}, "er_eval_run_ratios"),
        ({"recall": 1.5}, "er_eval_run_ratios"),
        ({"review_queue_rate": 2}, "er_eval_run_ratios"),
        (
            {"precision_observed": None},
            "er_eval_run_precision",
        ),  # accepted strings without a precision
        ({"precision_low": 0.97}, "er_eval_run_precision"),  # the interval does not hold the value
        (
            {"accepted": 0, "correct": 0},
            "er_eval_run_precision",
        ),  # a precision without an accepted string
        ({"verdict": "passed"}, "er_eval_run_verdict"),
        # The gate judges the held-out half; the rule for a publication judges the tuning half.
        ({"verdict": "publication_allowed"}, "er_eval_run_verdict"),
        ({"half": "tuning", "verdict": "gate_passed"}, "er_eval_run_verdict"),
    ],
)
def test_a_bad_evaluation_is_refused(
    registry: Connection, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match=constraint):
        insert(registry, "er_eval_run", **eval_run(**changes))


def test_an_evaluation_holds_one_row_for_a_variant_and_a_half(registry: Connection) -> None:
    insert(registry, "er_eval_run", **eval_run())

    with pytest.raises(psycopg.errors.UniqueViolation, match="er_eval_run_once"):
        insert(registry, "er_eval_run", **eval_run())

    insert(registry, "er_eval_run", **eval_run(variant="effective"))
    insert(registry, "er_eval_run", **eval_run(half="tuning"))
    # A second evaluation of the version has rows of its own.
    insert(registry, "er_eval_run", **eval_run(evaluation_id="e2"))
    assert registry.execute(
        "SELECT evaluation_id, count(*) FROM ops.er_eval_run GROUP BY 1 ORDER BY 1"
    ).fetchall() == [("e1", 3), ("e2", 1)]


def test_an_evaluation_without_an_accepted_string_has_no_precision(registry: Connection) -> None:
    insert(
        registry,
        "er_eval_run",
        **eval_run(
            accepted=0,
            correct=0,
            precision_observed=None,
            precision_low=None,
            precision_high=None,
            recall=0.0,
            verdict="gate_advisory",
        ),
    )
    verdicts = [
        ("held_out", "gate_passed"),
        ("held_out", "gate_failed"),
        ("tuning", "publication_allowed"),
        ("tuning", "publication_refused"),
    ]
    for number, (half, verdict) in enumerate(verdicts):
        insert(
            registry,
            "er_eval_run",
            **eval_run(evaluation_id=f"v{number}", half=half, verdict=verdict),
        )


# --- the log of the mart builds and the watermarks ------------------------------------------


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"model": ""}, "mart_build_names"),
        ({"partition_id": ""}, "mart_build_names"),
        ({"reason": ""}, "mart_build_names"),
        ({"run_mode": "manual"}, "mart_build_mode"),
        ({"other_inputs": [1]}, "mart_build_documents"),
        ({"silver_snapshot_ids": [1]}, "mart_build_documents"),
        ({"status": "failed"}, "mart_build_result"),
        ({"status": "built"}, "mart_build_result"),  # built without a result
        ({"row_count": 5}, "mart_build_result"),  # planned with a result
        (
            {"status": "built", "row_count": -1, "content_digest": "d", "built_at": NOW},
            "mart_build_result",
        ),
    ],
)
def test_a_bad_mart_build_is_refused(
    db: Connection, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match=constraint):
        insert(db, "mart_build", **mart_build(**changes))


def test_a_mart_build_names_a_recorded_match_version(registry: Connection) -> None:
    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="match_version"):
        insert(registry, "mart_build", **mart_build(match_version="m000000000000"))

    insert(registry, "mart_build", **mart_build(match_version=VERSION, bridge_revision=1))
    # A model which reads no decision of entity resolution names no version.
    insert(registry, "mart_build", **mart_build(model="fct_gdelt_event_daily"))


def test_the_result_of_a_mart_build_is_written_once(db: Connection) -> None:
    insert(db, "mart_build", **mart_build())
    result = (
        "UPDATE ops.mart_build SET status = 'built', row_count = %s, content_digest = 'd', "
        "built_at = %s"
    )

    # The inputs of a planned build never change.
    with pytest.raises(psycopg.errors.RaiseException, match="only the result can be set"):
        db.execute("UPDATE ops.mart_build SET silver_partition_version_id = 101")
    with pytest.raises(psycopg.errors.RaiseException, match="only the result can be set"):
        db.execute("""UPDATE ops.mart_build SET other_inputs = '{"fct_news_document": 2}'""")
    with pytest.raises(psycopg.errors.RaiseException, match="only the result can be set"):
        db.execute(result + ", reason = 'named'", (5, NOW))
    # A change which leaves the build planned is no result.
    with pytest.raises(psycopg.errors.RaiseException, match="written whole"):
        db.execute("UPDATE ops.mart_build SET status = 'planned'")

    db.execute(result, (5, NOW))

    with pytest.raises(psycopg.errors.RaiseException, match="recorded and cannot change"):
        db.execute(result, (6, NOW))
    for statement in ("DELETE FROM ops.mart_build", "TRUNCATE ops.mart_build CASCADE"):
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            db.execute(statement)
    assert db.execute("SELECT status, row_count FROM ops.mart_build").fetchall() == [("built", 5)]


def test_a_watermark_is_the_copy_of_a_recorded_build(db: Connection) -> None:
    refused = "is not the copy of the recorded build"
    waiting = planned(db, silver_snapshot_ids={"gdelt_gkg_doc": 7})

    # A planned build has no result to copy, and no row of the log has the number 99.
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        insert(db, "mart_watermark", **copy_of(db, waiting, row_count=5, content_digest="d"))
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        insert(db, "mart_watermark", **copy_of(db, waiting, mart_build_id=99))

    build = built(db, other_inputs={"fct_news_org_mention": 4})
    for changes in (
        {"row_count": 6},
        {"content_digest": "other"},
        {"built_at": NOW},
        {"partition_id": "2026-11-26"},
        {"silver_partition_version_id": 101},
        {"other_inputs": {}},
        {"pipeline_version": "other"},
    ):
        with pytest.raises(psycopg.errors.RaiseException, match=refused):
            insert(db, "mart_watermark", **copy_of(db, build, **changes))

    insert(db, "mart_watermark", **copy_of(db, build))

    # One watermark for a partition of a model, and a change of one value alone is no copy.
    with pytest.raises(psycopg.errors.UniqueViolation):
        insert(db, "mart_watermark", **copy_of(db, build))
    with pytest.raises(psycopg.errors.RaiseException, match=refused):
        db.execute("UPDATE ops.mart_watermark SET content_digest = 'other'")
    assert db.execute("SELECT mart_build_id, row_count FROM ops.mart_watermark").fetchall() == [
        (build, 5)
    ]
    # The watermark is state: the row can go when the partition leaves the mart.
    db.execute("DELETE FROM ops.mart_watermark")


def test_a_watermark_never_moves_back_to_an_older_build(db: Connection) -> None:
    older = built(db)
    newer = built(db, silver_partition_version_id=140)
    # A build of another partition does not count.
    built(db, partition_id="2026-11-26")

    with pytest.raises(psycopg.errors.RaiseException, match=f"a newer build than {older}"):
        insert(db, "mart_watermark", **copy_of(db, older))
    insert(db, "mart_watermark", **copy_of(db, newer))

    values = copy_of(db, older)
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = {}").format(sql.Identifier(name), sql.Placeholder()) for name in values
    )
    with pytest.raises(psycopg.errors.RaiseException, match=f"a newer build than {older}"):
        db.execute(
            sql.SQL("UPDATE ops.mart_watermark SET {}").format(assignments),
            [Jsonb(value) if isinstance(value, dict) else value for value in values.values()],
        )
    assert db.execute("SELECT mart_build_id FROM ops.mart_watermark").fetchall() == [(newer,)]
