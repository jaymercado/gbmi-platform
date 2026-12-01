"""The log of the mart builds and the watermarks through ``gbmi.ops.watermarks`` (week 4 plan)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest

from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate
from gbmi.ops import watermarks as wm

from .conftest import MIGRATIONS

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
FACT = "fct_news_org_mention"
DAY = "2026-11-25"


@pytest.fixture
def db(empty_db: str) -> Iterator[Connection]:
    migrate(empty_db, MIGRATIONS)
    with connect(empty_db, autocommit=True) as connection:
        yield connection


def inputs(version: int = 100, revision: int | None = 3) -> wm.BuildInputs:
    return wm.BuildInputs(
        silver_tables=("gdelt_gkg_doc", "gdelt_gkg_org"),
        silver_partition_version_id=version,
        match_version="m0123456789ab",
        bridge_revision=revision,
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


def test_the_silver_tables_of_a_build_stand_in_alphabetical_order() -> None:
    with pytest.raises(ValueError, match="alphabetical order"):
        wm.BuildInputs(silver_tables=("gdelt_gkg_org", "gdelt_gkg_doc"))

    assert wm.BuildInputs() == wm.BuildInputs(silver_tables=())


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
    # A plan alone moves no watermark.
    assert wm.watermarks(db, FACT) == {}

    mark = wm.record_built(db, first, row_count=12, content_digest="d1", built_at=NOW)

    assert (mark.model, mark.partition_id, mark.row_count, mark.content_digest) == (
        FACT,
        DAY,
        12,
        "d1",
    )
    assert mark.inputs == inputs()
    found = wm.watermarks(db, FACT)
    assert set(found) == {DAY}
    assert found[DAY] == mark
    assert db.execute(
        "SELECT silver_snapshot_ids ->> 'gdelt_gkg_org' FROM ops.mart_watermark"
    ).fetchone() == ("8",)
    assert [row.status for row in wm.builds_of_run(db, "run-1")] == [wm.BUILT, wm.PLANNED]
    # An hourly build is no daily build.
    assert wm.has_daily_build(db) is False


def test_a_result_is_recorded_once(db: Connection) -> None:
    (build,) = wm.plan_builds(db, [planned()])
    wm.record_built(db, build, row_count=12, content_digest="d1", built_at=NOW)

    with pytest.raises(wm.WatermarkError, match="is not planned"):
        wm.record_built(db, build, row_count=13, content_digest="d2", built_at=NOW)
    with pytest.raises(wm.WatermarkError, match="is not planned"):
        wm.record_built(db, build + 100, row_count=1, content_digest="d", built_at=NOW)

    assert wm.watermarks(db, FACT)[DAY].content_digest == "d1"


def test_a_newer_build_replaces_the_watermark_of_the_partition(db: Connection) -> None:
    (first,) = wm.plan_builds(db, [planned()])
    wm.record_built(db, first, row_count=12, content_digest="d1", built_at=NOW)
    newer = inputs(version=140, revision=4)
    (second,) = wm.plan_builds(db, [planned(inputs=newer, run_id="run-2")])

    wm.record_built(
        db, second, row_count=15, content_digest="d2", built_at=NOW + timedelta(hours=1)
    )

    mark = wm.watermarks(db, FACT)[DAY]
    assert (mark.mart_build_id, mark.row_count, mark.content_digest, mark.run_id) == (
        second,
        15,
        "d2",
        "run-2",
    )
    assert mark.inputs == newer
    assert db.execute("SELECT count(*) FROM ops.mart_watermark").fetchone() == (1,)


def test_the_open_plans_of_a_partition_count_since_the_newest_result(db: Connection) -> None:
    assert wm.open_plans(db, FACT) == {}

    wm.plan_builds(db, [planned(DAY), planned("2026-11-26")])
    wm.plan_builds(db, [planned(DAY, run_id="run-2")])
    (third,) = wm.plan_builds(db, [planned(DAY, run_id="run-3")])
    # Another model does not count.
    wm.plan_builds(db, [planned(DAY, model="fct_news_document")])

    assert wm.open_plans(db, FACT) == {DAY: 3, "2026-11-26": 1}

    # A result ends the count of the partition: the older plans stay planned in the log.
    wm.record_built(db, third, row_count=1, content_digest="d", built_at=NOW)
    assert wm.open_plans(db, FACT) == {"2026-11-26": 1}
    wm.plan_builds(db, [planned(DAY, run_id="run-4")])
    assert wm.open_plans(db, FACT) == {DAY: 1, "2026-11-26": 1}


def test_a_daily_build_is_known_after_its_first_result(db: Connection) -> None:
    (build,) = wm.plan_builds(
        db, [planned("202611", model="fct_company_news_daily", mode=wm.DAILY)]
    )
    assert wm.has_daily_build(db) is False

    wm.record_built(db, build, row_count=3, content_digest="d", built_at=NOW)

    assert wm.has_daily_build(db) is True


def test_builds_from_equal_inputs_are_comparable(db: Connection) -> None:
    older = inputs(version=90)
    builds = wm.plan_builds(
        db,
        [planned(inputs=older), planned(), planned(run_id="run-2"), planned(run_id="run-3")],
    )
    for build, digest in zip(builds[:3], ("d0", "d1", "d1"), strict=True):
        wm.record_built(db, build, row_count=1, content_digest=digest, built_at=NOW)

    # The build without a result is no part of the comparison.
    assert wm.comparable_digests(db, FACT, DAY) == {older: {"d0"}, inputs(): {"d1"}}
    assert wm.comparable_digests(db, FACT, "2026-11-26") == {}
