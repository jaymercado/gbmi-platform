"""The log of the mart builds and the watermarks through ``gbmi.ops.watermarks`` (week 4 plan)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime

import pytest

from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate
from gbmi.ops import er
from gbmi.ops import watermarks as wm

from .conftest import MIGRATIONS

FACT = "fct_news_org_mention"
DAY = "2026-11-25"
VERSION = "m0123456789ab"
ALIASES = "a20261128abc123"


@pytest.fixture
def db(empty_db: str) -> Iterator[Connection]:
    """A database with the match version which the builds of the tests name."""
    migrate(empty_db, MIGRATIONS)
    with connect(empty_db, autocommit=True) as connection:
        er.record_alias_snapshot(
            connection,
            er.AliasSnapshot(
                alias_snapshot_id=ALIASES,
                sec_snapshot_date=date(2026, 11, 28),
                alias_rows=10,
                company_count=5,
                ambiguous_rows=0,
                content_digest="0" * 16,
                pipeline_version="test",
            ),
        )
        er.ensure_match_version(
            connection,
            er.MatchVersion(
                match_version=VERSION,
                alias_snapshot_id=ALIASES,
                inputs={"alias_snapshot_id": ALIASES},
                review_threshold=92.0,
                text_normalisation_version=1,
                er_normalisation_version=1,
                er_logic_version=1,
                pipeline_version="test",
            ),
        )
        yield connection


def inputs(
    version: int = 100, revision: int | None = 3, other: tuple[tuple[str, int], ...] = ()
) -> wm.BuildInputs:
    return wm.BuildInputs(
        silver_tables=("gdelt_gkg_doc", "gdelt_gkg_org"),
        silver_partition_version_id=version,
        match_version=VERSION,
        bridge_revision=revision,
        other_inputs=other,
    )


def planned(
    partition_id: str = DAY, *, model: str = FACT, mode: str = wm.HOURLY, **changes: object
) -> wm.PlannedBuild:
    values: dict[str, object] = {
        "model": model,
        "partition_id": partition_id,
        "run_mode": mode,
        "reason": "stale",
        "pipeline_version": "test",
        "inputs": inputs(),
        "silver_snapshot_ids": {"gdelt_gkg_doc": 7, "gdelt_gkg_org": 8},
        "run_id": "run-1",
        **changes,
    }
    return wm.PlannedBuild(**values)  # type: ignore[arg-type]


def test_the_inputs_of_a_build_stand_in_a_fixed_order() -> None:
    with pytest.raises(ValueError, match="alphabetical order"):
        wm.BuildInputs(silver_tables=("gdelt_gkg_org", "gdelt_gkg_doc"))
    with pytest.raises(ValueError, match="order of the names"):
        wm.BuildInputs(other_inputs=(("fct_b", 1), ("fct_a", 2)))
    with pytest.raises(ValueError, match="order of the names"):
        wm.BuildInputs(other_inputs=(("fct_a", 1), ("fct_a", 2)))

    assert wm.BuildInputs() == wm.BuildInputs(silver_tables=(), other_inputs=())


def test_a_plan_is_stored_and_a_result_moves_the_watermark(db: Connection) -> None:
    assert wm.watermarks(db, FACT) == {}
    assert wm.has_daily_build(db) is False

    first, second = wm.plan_builds(db, [planned(DAY), planned("2026-11-26")])

    rows = wm.builds_of_run(db, "run-1")
    assert [(row.mart_build_id, row.partition_id, row.status) for row in rows] == [
        (first, DAY, wm.PLANNED),
        (second, "2026-11-26", wm.PLANNED),
    ]
    assert rows[0].inputs == inputs()
    assert wm.builds_of_run(db, None) == []
    # A plan alone moves no watermark.
    assert wm.watermarks(db, FACT) == {}

    before = datetime.now(UTC)
    mark = wm.record_built(db, first, row_count=12, content_digest="d1")

    assert (mark.model, mark.partition_id, mark.row_count, mark.content_digest) == (
        FACT,
        DAY,
        12,
        "d1",
    )
    assert mark.inputs == inputs()
    # The time of a result is the clock of the database.
    assert abs((mark.built_at - before).total_seconds()) < 300
    found = wm.watermarks(db, FACT)
    assert set(found) == {DAY}
    assert found[DAY] == mark
    assert db.execute(
        "SELECT w.silver_snapshot_ids ->> 'gdelt_gkg_org', w.built_at = b.built_at "
        "FROM ops.mart_watermark w JOIN ops.mart_build b USING (mart_build_id)"
    ).fetchone() == ("8", True)
    assert [row.status for row in wm.builds_of_run(db, "run-1")] == [wm.BUILT, wm.PLANNED]
    # An hourly build is no daily build.
    assert wm.has_daily_build(db) is False


def test_a_build_without_a_run_and_with_other_inputs_is_read_back(db: Connection) -> None:
    month = inputs(other=(("fct_news_document", 12), ("fct_news_org_mention", 15)))
    (build,) = wm.plan_builds(
        db,
        [planned("202611", model="agg_company_news_monthly", inputs=month, run_id=None)],
    )

    (row,) = wm.builds_of_run(db, None)
    assert (row.mart_build_id, row.run_id, row.inputs) == (build, None, month)
    assert db.execute("SELECT other_inputs FROM ops.mart_build").fetchone() == (
        {"fct_news_document": 12, "fct_news_org_mention": 15},
    )

    mark = wm.record_built(db, build, row_count=3, content_digest="d")

    assert mark.inputs == month and mark.run_id is None
    assert wm.watermarks(db, "agg_company_news_monthly")["202611"] == mark


def test_a_result_is_recorded_once(db: Connection) -> None:
    (build,) = wm.plan_builds(db, [planned()])
    wm.record_built(db, build, row_count=12, content_digest="d1")

    with pytest.raises(wm.WatermarkError, match="is not planned"):
        wm.record_built(db, build, row_count=13, content_digest="d2")
    with pytest.raises(wm.WatermarkError, match="is not planned"):
        wm.record_built(db, build + 100, row_count=1, content_digest="d")

    assert wm.watermarks(db, FACT)[DAY].content_digest == "d1"


def test_a_newer_build_replaces_the_watermark_of_the_partition(db: Connection) -> None:
    (first,) = wm.plan_builds(db, [planned()])
    wm.record_built(db, first, row_count=12, content_digest="d1")
    newer = inputs(version=140, revision=4)
    (second,) = wm.plan_builds(db, [planned(inputs=newer, run_id="run-2")])

    wm.record_built(db, second, row_count=15, content_digest="d2")

    mark = wm.watermarks(db, FACT)[DAY]
    assert (mark.mart_build_id, mark.row_count, mark.content_digest, mark.run_id) == (
        second,
        15,
        "d2",
        "run-2",
    )
    assert mark.inputs == newer
    assert db.execute("SELECT count(*) FROM ops.mart_watermark").fetchone() == (1,)


def test_the_result_of_an_older_build_does_not_move_the_watermark_back(db: Connection) -> None:
    (older,) = wm.plan_builds(db, [planned()])
    (newer,) = wm.plan_builds(db, [planned(inputs=inputs(version=140), run_id="run-2")])
    wm.record_built(db, newer, row_count=15, content_digest="d2")

    with pytest.raises(wm.WatermarkError, match="a newer build of fct_news_org_mention"):
        wm.record_built(db, older, row_count=12, content_digest="d1")

    # The transaction was rolled back: the older build stays planned, and the watermark stays.
    assert [(row.mart_build_id, row.status) for row in wm.builds_of_run(db, "run-1")] == [
        (older, wm.PLANNED)
    ]
    assert wm.watermarks(db, FACT)[DAY].mart_build_id == newer


def test_the_open_plans_of_a_partition_count_the_runs_since_the_newest_result(
    db: Connection,
) -> None:
    assert wm.open_plans(db, FACT) == {}

    wm.plan_builds(db, [planned(DAY), planned("2026-11-26")])
    # A second try of the plan task of the same run is no second run.
    wm.plan_builds(db, [planned(DAY)])
    wm.plan_builds(db, [planned(DAY, run_id="run-2")])
    (third,) = wm.plan_builds(db, [planned(DAY, run_id="run-3")])
    # Another model does not count.
    wm.plan_builds(db, [planned(DAY, model="fct_news_document")])

    assert wm.open_plans(db, FACT) == {DAY: 3, "2026-11-26": 1}
    # The plan task of a run counts the runs before the run, also in a second try.
    assert wm.open_plans(db, FACT, apart_from_run="run-1") == {DAY: 2}
    assert wm.open_plans(db, FACT, apart_from_run="run-3") == {DAY: 2, "2026-11-26": 1}
    assert wm.open_plans(db, FACT, apart_from_run="run-9") == {DAY: 3, "2026-11-26": 1}

    # A result ends the count of the partition: the older plans stay planned in the log.
    wm.record_built(db, third, row_count=1, content_digest="d")
    assert wm.open_plans(db, FACT) == {"2026-11-26": 1}
    wm.plan_builds(db, [planned(DAY, run_id="run-4")])
    # A build which names no run counts for itself.
    wm.plan_builds(db, [planned(DAY, run_id=None), planned(DAY, run_id=None)])
    assert wm.open_plans(db, FACT) == {DAY: 3, "2026-11-26": 1}
    assert wm.open_plans(db, FACT, apart_from_run="run-4") == {DAY: 2, "2026-11-26": 1}


def test_a_daily_build_is_known_after_its_first_result(db: Connection) -> None:
    (build,) = wm.plan_builds(
        db, [planned("202611", model="fct_company_news_daily", mode=wm.DAILY)]
    )
    assert wm.has_daily_build(db) is False

    wm.record_built(db, build, row_count=3, content_digest="d")

    assert wm.has_daily_build(db) is True


def test_builds_from_equal_inputs_are_comparable(db: Connection) -> None:
    older = inputs(version=90)
    builds = wm.plan_builds(
        db,
        [planned(inputs=older), planned(), planned(run_id="run-2"), planned(run_id="run-3")],
    )
    for build, digest in zip(builds[:3], ("d0", "d1", "d1"), strict=True):
        wm.record_built(db, build, row_count=1, content_digest=digest)

    # The build without a result is no part of the comparison.
    assert wm.comparable_digests(db, FACT, DAY) == {older: {"d0"}, inputs(): {"d1"}}
    assert wm.comparable_digests(db, FACT, "2026-11-26") == {}


def test_builds_which_read_other_builds_of_a_fact_are_not_comparable(db: Connection) -> None:
    month, model = "202611", "agg_company_news_monthly"
    first = inputs(other=(("fct_news_org_mention", 15),))
    second = inputs(other=(("fct_news_org_mention", 16),))
    builds = wm.plan_builds(
        db,
        [planned(month, model=model, inputs=first), planned(month, model=model, inputs=second)],
    )
    for build, digest in zip(builds, ("d1", "d2"), strict=True):
        wm.record_built(db, build, row_count=1, content_digest=digest)

    assert wm.comparable_digests(db, model, month) == {first: {"d1"}, second: {"d2"}}
