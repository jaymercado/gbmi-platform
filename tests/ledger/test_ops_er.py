"""The registry of entity resolution through ``gbmi.ops.er`` (week 4 plan 3.3 and WP-02)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import pytest

from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate
from gbmi.ops import er

from .conftest import MIGRATIONS

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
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


def version(identifier: str = V1, alias: str = FIRST) -> er.MatchVersion:
    return er.MatchVersion(
        match_version=identifier,
        alias_snapshot_id=alias,
        inputs={"alias_snapshot_id": alias, "review_threshold": 92},
        review_threshold=92.0,
        text_normalisation_version=1,
        er_normalisation_version=1,
        er_logic_version=1,
        pipeline_version="test",
        run_id="run-1",
    )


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
    er.promote_alias_snapshot(db, FIRST, now=NOW)
    er.record_alias_snapshot(db, snapshot(lake_snapshot_id=12, run_id="run-2"))
    again = er.alias_snapshot(db, FIRST)
    assert again is not None
    assert (again.state, again.lake_snapshot_id, again.run_id) == (er.PROMOTED, 12, "run-2")
    assert db.execute("SELECT count(*) FROM ops.er_alias_snapshot").fetchone() == (1,)


def test_a_promotion_retires_the_snapshot_before(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot(FIRST))
    er.record_alias_snapshot(db, snapshot(SECOND, sec_snapshot_date=date(2026, 11, 29)))

    assert er.promote_alias_snapshot(db, FIRST, now=NOW) is None
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None
    assert (promoted.alias_snapshot_id, promoted.promoted_at) == (FIRST, NOW)

    later = NOW + timedelta(hours=1)
    assert er.promote_alias_snapshot(db, SECOND, now=later) == FIRST
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None and promoted.alias_snapshot_id == SECOND
    first = er.alias_snapshot(db, FIRST)
    assert first is not None and first.state == er.RETIRED
    # A retired snapshot can be promoted again; the same promotion twice changes one time only.
    assert er.promote_alias_snapshot(db, FIRST, now=later) == SECOND
    assert er.promote_alias_snapshot(db, FIRST, now=later) is None
    states = dict(
        db.execute("SELECT alias_snapshot_id, state FROM ops.er_alias_snapshot").fetchall()
    )
    assert states == {FIRST: er.PROMOTED, SECOND: er.RETIRED}


def test_a_promotion_of_an_unknown_snapshot_changes_nothing(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot(FIRST))
    er.promote_alias_snapshot(db, FIRST, now=NOW)

    with pytest.raises(er.RegistryError, match="no alias snapshot"):
        er.promote_alias_snapshot(db, SECOND, now=NOW)

    # The transaction was rolled back: the promoted snapshot stays promoted.
    promoted = er.promoted_alias_snapshot(db)
    assert promoted is not None and promoted.alias_snapshot_id == FIRST


def test_a_match_version_is_stored_once_and_published_one_at_a_time(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    assert er.match_version_state(db, V1) is None
    assert er.published_match_version(db) is None

    assert er.ensure_match_version(db, version(V1)) == er.BUILDING
    # The hash of the inputs is the identifier: a second run finds the row of the first run.
    assert er.ensure_match_version(db, version(V1)) == er.BUILDING
    assert db.execute("SELECT count(*) FROM ops.er_match_version").fetchone() == (1,)

    assert er.publish_match_version(db, V1, now=NOW) is None
    assert er.published_match_version(db) == V1
    assert er.ensure_match_version(db, version(V1)) == er.PUBLISHED
    # Publishing the published version again keeps the time of the publication.
    assert er.publish_match_version(db, V1, now=NOW + timedelta(hours=1)) is None
    assert db.execute("SELECT published_at FROM ops.er_match_version").fetchone() == (NOW,)

    er.ensure_match_version(db, version(V2))
    later = NOW + timedelta(hours=2)
    assert er.publish_match_version(db, V2, now=later) == V1
    assert er.published_match_version(db) == V2
    assert er.match_version_state(db, V1) == er.RETIRED
    # The inputs return to the older state: the retired version is published again.
    assert er.publish_match_version(db, V1, now=later + timedelta(hours=1)) == V2
    assert (er.match_version_state(db, V1), er.match_version_state(db, V2)) == (
        er.PUBLISHED,
        er.RETIRED,
    )

    with pytest.raises(er.RegistryError, match="no match version"):
        er.publish_match_version(db, "m000000000000", now=later)
    assert er.published_match_version(db) == V1


def test_publications_are_read_newest_first_and_give_the_next_revision(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    er.ensure_match_version(db, version(V1))
    er.ensure_match_version(db, version(V2))
    assert er.latest_publication(db) is None
    assert er.next_bridge_revision(db) == 1

    first = er.record_publication(db, publication(1, run_kind=er.FULL, decided_unit="full"))
    second = er.record_publication(db, publication(2))
    # A run which read new units and added no decision keeps the revision.
    third = er.record_publication(
        db, publication(2, strings_added=0, decided_unit=None, lake_snapshot_id=None)
    )
    other = er.record_publication(db, publication(3, match_version=V2, run_kind=er.FULL))
    assert [first, second, third, other] == sorted([first, second, third, other])

    newest = er.latest_publication(db)
    assert newest is not None
    assert (newest.publication_id, newest.match_version, newest.bridge_revision) == (other, V2, 3)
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
    assert er.next_bridge_revision(db) == 4

    with pytest.raises(ValueError, match="unknown decisions"):
        er.record_publication(db, publication(4, decisions={"accepted": 1}))


def test_the_rows_of_an_evaluation_are_stored_together(db: Connection) -> None:
    er.record_alias_snapshot(db, snapshot())
    er.ensure_match_version(db, version(V1))
    runs = [
        er.EvalRun(
            match_version=V1,
            variant=variant,
            half=half,
            gold_strings=200,
            in_universe=25,
            accepted=20,
            correct=19,
            needs_review=6,
            gold_digest="f" * 16,
            pipeline_version="test",
            precision_observed=0.95,
            precision_low=0.76,
            precision_high=0.99,
            recall=0.76,
            review_queue_rate=0.03,
            verdict="gate_advisory" if (variant, half) == ("automatic", "held_out") else None,
            detail={"by_alias_type": {"curated": {"accepted": 12, "errors": 1}}},
            run_id="run-1",
        )
        for variant in ("automatic", "without_lists", "effective")
        for half in ("tuning", "held_out")
    ]

    er.record_eval_runs(db, runs)

    rows = db.execute(
        "SELECT variant, half, verdict, detail -> 'by_alias_type' -> 'curated' ->> 'accepted' "
        "FROM ops.er_eval_run ORDER BY eval_run_id"
    ).fetchall()
    assert len(rows) == 6
    assert rows[1] == ("automatic", "held_out", "gate_advisory", "12")
    assert {row[2] for row in rows} == {None, "gate_advisory"}
