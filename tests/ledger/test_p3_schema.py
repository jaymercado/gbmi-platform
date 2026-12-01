"""The tables and the views of week 4 as the migrations create them (week 4 plan, WP-02).

``0006_entity_resolution.sql`` adds the registry of entity resolution, ``0007_mart_watermark.sql``
the log of the mart builds with the watermarks, and ``0008_reader_views.sql`` the views which
ClickHouse reads. The check constraints, the partial unique indexes and the triggers are the last
line of defence: a bug in the code cannot publish two versions, cannot rewrite a publication and
cannot change the inputs of a build.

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
NEW_FILES = ["0006_entity_resolution.sql", "0007_mart_watermark.sql", "0008_reader_views.sql"]
VIEWS = {
    "v_pipeline_run",
    "v_dq_result",
    "v_er_match_version",
    "v_er_publication",
    "v_er_eval_run",
    "v_mart_watermark",
}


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
        [Jsonb(value) if isinstance(value, dict) else value for value in values.values()],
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


def eval_run(**changes: Any) -> dict[str, Any]:
    return {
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


@pytest.fixture
def registry(db: Connection) -> Connection:
    """A database with one alias snapshot and one match version."""
    insert(db, "er_alias_snapshot", **alias_snapshot())
    insert(db, "er_match_version", **match_version())
    return db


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


def test_the_views_show_the_rows_of_the_registry(registry: Connection) -> None:
    insert(registry, "er_publication", **publication())
    insert(registry, "er_eval_run", **eval_run(detail={"by_stratum": {"random": 3}}))
    insert(registry, "mart_build", **mart_build(silver_snapshot_ids={"gdelt_gkg_doc": 7}))
    registry.execute(
        "UPDATE ops.mart_build SET status = 'built', row_count = 5, content_digest = 'd', "
        "built_at = %s",
        (NOW,),
    )
    insert(
        registry,
        "mart_watermark",
        model="fct_news_document",
        partition_id="2026-11-25",
        silver_tables="gdelt_gkg_doc",
        silver_partition_version_id=100,
        silver_snapshot_ids={"gdelt_gkg_doc": 7},
        row_count=5,
        content_digest="d",
        built_at=NOW,
        mart_build_id=1,
        pipeline_version="test",
    )

    assert registry.execute(
        "SELECT match_version, state, inputs FROM ops.v_er_match_version"
    ).fetchone() == (
        VERSION,
        "building",
        '{"alias_snapshot_id": "a20261128abc123"}',
    )
    assert registry.execute(
        "SELECT bridge_revision, unmatched FROM ops.v_er_publication"
    ).fetchone() == (1, 3)
    assert registry.execute("SELECT variant, half, detail FROM ops.v_er_eval_run").fetchone() == (
        "automatic",
        "held_out",
        '{"by_stratum": {"random": 3}}',
    )
    assert registry.execute(
        "SELECT model, partition_id, silver_snapshot_ids, row_count FROM ops.v_mart_watermark"
    ).fetchone() == ("fct_news_document", "2026-11-25", '{"gdelt_gkg_doc": 7}', 5)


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
    registry.execute(
        "UPDATE ops.er_match_version SET state = 'published', published_at = %s", (NOW,)
    )
    insert(registry, "er_match_version", **match_version(match_version="mffffffffffff"))

    with pytest.raises(psycopg.errors.UniqueViolation, match="er_match_version_one_published"):
        registry.execute(
            "UPDATE ops.er_match_version SET state = 'published', published_at = %s "
            "WHERE match_version = 'mffffffffffff'",
            (NOW,),
        )
    # The version before is retired first; a retired version can be published again later.
    registry.execute(
        "UPDATE ops.er_match_version SET state = 'retired', retired_at = %s "
        "WHERE match_version = %s",
        (NOW, VERSION),
    )
    registry.execute(
        "UPDATE ops.er_match_version SET state = 'published', published_at = %s "
        "WHERE match_version = 'mffffffffffff'",
        (NOW,),
    )


# --- publications and evaluations -----------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "error", "constraint"),
    [
        ({"run_kind": "hourly"}, psycopg.errors.CheckViolation, "er_publication_kind"),
        ({"bridge_revision": -1}, psycopg.errors.CheckViolation, "er_publication_counts"),
        ({"unmatched": -1}, psycopg.errors.CheckViolation, "er_publication_counts"),
        ({"units_read": -1}, psycopg.errors.CheckViolation, "er_publication_counts"),
        ({"match_version": "m000000000000"}, psycopg.errors.ForeignKeyViolation, "match_version"),
    ],
)
def test_a_bad_publication_is_refused(
    registry: Connection, changes: dict[str, Any], error: type[Exception], constraint: str
) -> None:
    with pytest.raises(error, match=constraint):
        insert(registry, "er_publication", **publication(**changes))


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
    registry: Connection, table: str, statement: str
) -> None:
    insert(registry, "er_publication", **publication())
    insert(registry, "er_eval_run", **eval_run())

    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        registry.execute(sql.SQL(statement).format(sql.Identifier(table)))

    assert registry.execute(
        sql.SQL("SELECT count(*) FROM ops.{} WHERE run_id IS NULL").format(sql.Identifier(table))
    ).fetchone() == (1,)


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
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
    ],
)
def test_a_bad_evaluation_is_refused(
    registry: Connection, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match=constraint):
        insert(registry, "er_eval_run", **eval_run(**changes))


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
    for verdict in ("gate_passed", "gate_failed", "publication_allowed", "publication_refused"):
        insert(registry, "er_eval_run", **eval_run(verdict=verdict))


# --- the log of the mart builds and the watermarks ------------------------------------------


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"model": ""}, "mart_build_names"),
        ({"partition_id": ""}, "mart_build_names"),
        ({"reason": ""}, "mart_build_names"),
        ({"run_mode": "manual"}, "mart_build_mode"),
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


def test_a_watermark_names_one_build_of_the_log(db: Connection) -> None:
    watermark = {
        "model": "fct_news_document",
        "partition_id": "2026-11-25",
        "row_count": 5,
        "content_digest": "d",
        "built_at": NOW,
        "pipeline_version": "test",
    }
    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="mart_build_id"):
        insert(db, "mart_watermark", **watermark, mart_build_id=99)
    insert(db, "mart_build", **mart_build())
    with pytest.raises(psycopg.errors.CheckViolation, match="mart_watermark_rows"):
        insert(db, "mart_watermark", **{**watermark, "row_count": -1}, mart_build_id=1)

    insert(db, "mart_watermark", **watermark, mart_build_id=1)

    # One watermark for a partition of a model.
    with pytest.raises(psycopg.errors.UniqueViolation):
        insert(db, "mart_watermark", **watermark, mart_build_id=1)
