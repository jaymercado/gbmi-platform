"""The registry of entity resolution through ``gbmi.ops.er`` (week 4 plan 3.3 and WP-02)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date

import psycopg
import pytest
from psycopg import sql

from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate
from gbmi.ops import er

from .conftest import MIGRATIONS

FIRST = "a20261128abc123"
SECOND = "a20261129def456"
V1 = "m0123456789ab"
V2 = "mfedcba987654"


@pytest.fixture
def db(empty_db: str) -> Iterator[Connection]:
    migrate(empty_db, MIGRATIONS)
    with connect(empty_db, autocommit=True) as connection:
        yield connection


def snapshot(identifier: str = FIRST, **changes: object) -> er.AliasSnapshot:
    values: dict[str, object] = {
        "alias_snapshot_id": identifier,
        "sec_snapshot_date": date(2026, 11, 28),
        "alias_rows": 25000,
        "company_count": 7988,
        "ambiguous_rows": 4000,
        "content_digest": "0" * 16,
        "pipeline_version": "test",
        "curated_left_out": 2,
        "counts": {"by_type": {"sec_name": 7988}},
        "lake_snapshot_id": 11,
        "run_id": "run-1",
        **changes,
    }
    return er.AliasSnapshot(**values)  # type: ignore[arg-type]


def version(identifier: str = V1, alias: str = FIRST, **changes: object) -> er.MatchVersion:
    values: dict[str, object] = {
        "match_version": identifier,
        "alias_snapshot_id": alias,
        # A tuple is stored as a list: the comparison with the stored inputs has to hold.
        "inputs": {"alias_snapshot_id": alias, "review_threshold": 92, "versions": (1, 1, 1)},
        "review_threshold": 92.0,
        "text_normalisation_version": 1,
        "er_normalisation_version": 1,
        "er_logic_version": 1,
        "pipeline_version": "test",
        "run_id": "run-1",
        **changes,
    }
    return er.MatchVersion(**values)  # type: ignore[arg-type]


def publication(revision: int, **changes: object) -> er.Publication:
    values: dict[str, object] = {
        "match_version": V1,
        "bridge_revision": revision,
        "run_kind": er.INCREMENTAL,
        "read_through_version_id": 100 + revision,
        "units_read": 2,
        "strings_added": 5,
        "decisions": {"auto_accept": 3, "unmatched": 7},
        "pipeline_version": "test",
        "decided_unit": "2026-12-01",
        "lake_snapshot_id": 40 + revision,
        "run_id": "run-1",
        **changes,
    }
    return er.Publication(**values)  # type: ignore[arg-type]


def times(connection: Connection, table: str, column: str) -> dict[str, object]:
    key = "alias_snapshot_id" if table == "er_alias_snapshot" else "match_version"
    rows = connection.execute(
        sql.SQL("SELECT {}, {} FROM ops.{}").format(
            sql.Identifier(key),
            sql.Identifier(column),
            sql.Identifier(table),
        )
    ).fetchall()
    return {str(row[0]): row[1] for row in rows}


def test_a_snapshot_is_recorded_and_a_second_build_keeps_the_row(db: Connection) -> None:
    assert er.alias_snapshot(db, FIRST) is None
    assert er.promoted_alias_snapshot(db) is None

    er.record_alias_snapshot(db, snapshot())

    found = er.alias_snapshot(db, FIRST)
    assert found is not None
    assert (found.state, found.alias_rows, found.curated_left_out) == (er.BUILT, 25000, 2)
    assert found.counts == {"by_type": {"sec_name": 7988}}
    assert found.promoted_at is None
    # Equal inputs give an equal identifier: a second build brings a new commit only.
    er.promote_alias_snapshot(db, FIRST)
    er.record_alias_snapshot(db, snapshot(lake_snapshot_id=12, run_id="run-2"))
    again = er.alias_snapshot(db, FIRST)
    assert again is not None
    assert (again.state, again.lake_snapshot_id, again.run_id) == (er.PROMOTED, 12, "run-2")
    assert db.execute("SELECT count(*) FROM ops.er_alias_snapshot").fetchone() == (1,)


@pytest.mark.parametrize(
    "changes",
    [
        {"content_digest": "1" * 16},
        {"alias_rows": 25001},
        {"counts": {"by_type": {"sec_name": 7987}}},
        {"sec_snapshot_date": date(2026, 11, 29)},
    ],
)
def test_another_content_under_a_recorded_identifier_is_refused(
    db: Connection, changes: dict[str, object]
) -> None:
    er.record_alias_snapshot(db, snapshot())

    with pytest.raises(er.RegistryError, match="recorded with another content"):
        er.record_alias_snapshot(db, snapshot(lake_snapshot_id=12, **changes))

    kept = er.alias_snapshot(db, FIRST)
    assert kept is not None
    assert (kept.content_digest, kept.alias_rows, kept.lake_snapshot_id) == ("0" * 16, 25000, 11)


def test_a_promotion_retires_the_snapshot_before(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot(FIRST))
    er.record_alias_snapshot(db, snapshot(SECOND, sec_snapshot_date=date(2026, 11, 29)))

    assert er.promote_alias_snapshot(db, FIRST) is None
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None
    assert promoted.alias_snapshot_id == FIRST and promoted.promoted_at is not None

    assert er.promote_alias_snapshot(db, SECOND) == FIRST
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None and promoted.alias_snapshot_id == SECOND
    first = er.alias_snapshot(db, FIRST)
    assert first is not None and first.state == er.RETIRED
    # A retired snapshot can be promoted again; the same promotion twice changes one time only.
    assert er.promote_alias_snapshot(db, FIRST) == SECOND
    before = times(db, "er_alias_snapshot", "promoted_at")
    assert er.promote_alias_snapshot(db, FIRST) is None
    assert times(db, "er_alias_snapshot", "promoted_at") == before
    states = dict(
        db.execute("SELECT alias_snapshot_id, state FROM ops.er_alias_snapshot").fetchall()
    )
    assert states == {FIRST: er.PROMOTED, SECOND: er.RETIRED}


def test_a_promotion_of_an_unknown_snapshot_changes_nothing(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot(FIRST))
    er.promote_alias_snapshot(db, FIRST)

    with pytest.raises(er.RegistryError, match="no alias snapshot"):
        er.promote_alias_snapshot(db, SECOND)

    # The transaction was rolled back: the promoted snapshot stays promoted.
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None and promoted.alias_snapshot_id == FIRST


def test_a_match_version_is_stored_once_and_published_one_at_a_time(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    assert er.match_version_state(db, V1) is None
    assert er.published_match_version(db) is None

    assert er.ensure_match_version(db, version(V1)) == er.BUILDING
    # The hash of the inputs is the identifier: a second run finds the row of the first run.
    assert er.ensure_match_version(db, version(V1, run_id="run-2")) == er.BUILDING
    assert db.execute("SELECT count(*), min(run_id) FROM ops.er_match_version").fetchone() == (
        1,
        "run-1",
    )

    assert er.publish_match_version(db, V1) is None
    assert er.published_match_version(db) == V1
    assert er.ensure_match_version(db, version(V1)) == er.PUBLISHED
    # Publishing the published version again keeps the time of the publication.
    before = times(db, "er_match_version", "published_at")
    assert er.publish_match_version(db, V1) is None
    assert times(db, "er_match_version", "published_at") == before

    er.ensure_match_version(db, version(V2))
    assert er.publish_match_version(db, V2) == V1
    assert er.published_match_version(db) == V2
    assert er.match_version_state(db, V1) == er.RETIRED
    # The inputs return to the older state: the retired version is published again.
    assert er.publish_match_version(db, V1) == V2
    assert (er.match_version_state(db, V1), er.match_version_state(db, V2)) == (
        er.PUBLISHED,
        er.RETIRED,
    )

    with pytest.raises(er.RegistryError, match="no match version"):
        er.publish_match_version(db, "m000000000000")
    assert er.published_match_version(db) == V1


@pytest.mark.parametrize(
    "changes",
    [
        {"inputs": {"alias_snapshot_id": FIRST, "review_threshold": 90}},
        {"review_threshold": 90.0},
        {"er_logic_version": 2},
        {"alias_snapshot_id": SECOND},
    ],
)
def test_other_inputs_under_a_recorded_version_are_refused(
    db: Connection, changes: dict[str, object]
) -> None:
    er.record_alias_snapshot(db, snapshot(FIRST))
    er.record_alias_snapshot(db, snapshot(SECOND, sec_snapshot_date=date(2026, 11, 29)))
    er.ensure_match_version(db, version(V1))

    with pytest.raises(er.RegistryError, match="recorded with other inputs"):
        er.ensure_match_version(db, version(V1, **changes))

    assert db.execute(
        "SELECT review_threshold, er_logic_version, alias_snapshot_id FROM ops.er_match_version"
    ).fetchall() == [(92.0, 1, FIRST)]


def test_publications_are_read_newest_first_and_give_the_next_revision(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    er.ensure_match_version(db, version(V1))
    er.ensure_match_version(db, version(V2))
    assert er.latest_publication(db) is None
    assert er.next_bridge_revision(db) == 1
    # A version which is not published has no publication.
    with pytest.raises(psycopg.errors.RaiseException, match="not the published match version"):
        er.record_publication(db, publication(1, run_kind=er.FULL, decided_unit="full"))

    er.publish_match_version(db, V1)
    first = er.record_publication(db, publication(1, run_kind=er.FULL, decided_unit="full"))
    second = er.record_publication(db, publication(2, detail={"by_method": {"exact": 3}}))
    # A run which read new units and added no decision keeps the revision.
    third = er.record_publication(
        db, publication(2, strings_added=0, decided_unit=None, lake_snapshot_id=None)
    )
    # New decisions without a new revision are refused, and a revision never moves back.
    with pytest.raises(psycopg.errors.RaiseException, match="need a revision above 2"):
        er.record_publication(db, publication(2))
    with pytest.raises(psycopg.errors.RaiseException, match="lies below the revision 2"):
        er.record_publication(db, publication(1))
    assert er.next_bridge_revision(db) == 3

    er.publish_match_version(db, V2)
    other = er.record_publication(
        db, publication(3, match_version=V2, run_kind=er.FULL, decided_unit="full")
    )
    assert [first, second, third, other] == sorted([first, second, third, other])

    newest = er.latest_publication(db)
    assert newest is not None
    assert (newest.publication_id, newest.match_version, newest.bridge_revision) == (other, V2, 3)
    assert newest.detail == {}
    of_first = er.latest_publication(db, V1)
    assert of_first is not None
    assert (of_first.publication_id, of_first.bridge_revision, of_first.decided_unit) == (
        third,
        2,
        None,
    )
    assert of_first.read_through_version_id == 102
    assert of_first.decisions == {
        "auto_accept": 3,
        "accepted_override": 0,
        "rejected_negative": 0,
        "rejected_override": 0,
        "needs_review": 0,
        "unmatched": 7,
    }
    assert of_first.published_at is not None
    row = db.execute(
        "SELECT detail FROM ops.er_publication WHERE publication_id = %s", (second,)
    ).fetchone()
    assert row == ({"by_method": {"exact": 3}},)
    assert er.next_bridge_revision(db) == 4

    with pytest.raises(ValueError, match="unknown decisions"):
        er.record_publication(db, publication(4, decisions={"accepted": 1}))


def eval_runs(**changes: object) -> list[er.EvalRun]:
    values: dict[str, object] = {
        "match_version": V1,
        "gold_strings": 200,
        "in_universe": 25,
        "accepted": 20,
        "correct": 19,
        "needs_review": 6,
        "gold_digest": "f" * 16,
        "pipeline_version": "test",
        "precision_observed": 0.95,
        "precision_low": 0.76,
        "precision_high": 0.99,
        "recall": 0.76,
        "review_queue_rate": 0.03,
        "detail": {"by_alias_type": {"curated": {"accepted": 12, "errors": 1}}},
        "run_id": "run-1",
        **changes,
    }
    return [
        er.EvalRun(
            variant=variant,
            half=half,
            verdict="gate_advisory" if (variant, half) == ("automatic", "held_out") else None,
            **values,  # type: ignore[arg-type]
        )
        for variant in ("automatic", "without_lists", "effective")
        for half in ("tuning", "held_out")
    ]


def test_the_rows_of_an_evaluation_are_stored_together(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    er.ensure_match_version(db, version(V1))

    evaluation = er.record_eval_runs(db, eval_runs())

    rows = db.execute(
        "SELECT variant, half, verdict, detail -> 'by_alias_type' -> 'curated' ->> 'accepted', "
        "evaluation_id FROM ops.er_eval_run ORDER BY eval_run_id"
    ).fetchall()
    assert len(rows) == 6
    assert rows[1] == ("automatic", "held_out", "gate_advisory", "12", evaluation)
    assert {row[2] for row in rows} == {None, "gate_advisory"}
    assert {row[4] for row in rows} == {evaluation}
    # A second evaluation of the version has an identifier of its own.
    assert er.record_eval_runs(db, eval_runs()) != evaluation
    assert db.execute(
        "SELECT count(DISTINCT evaluation_id), count(*) FROM ops.er_eval_run"
    ).fetchone() == (2, 12)


def test_an_evaluation_is_stored_whole_or_not_at_all(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    er.ensure_match_version(db, version(V1))
    runs = eval_runs()
    # The last row breaks a rule of the table: more correct strings than accepted strings.
    broken = [*runs[:5], eval_runs(correct=21)[5]]

    with pytest.raises(psycopg.errors.CheckViolation, match="er_eval_run_counts"):
        er.record_eval_runs(db, broken)
    with pytest.raises(ValueError, match="one row or more"):
        er.record_eval_runs(db, [])

    assert db.execute("SELECT count(*) FROM ops.er_eval_run").fetchone() == (0,)
