"""The rules which the mart halves of the drills DR2 and DR8 share (week 4 plan 3.3, change
C37): which day a mart half takes, and when two builds are compared."""

from __future__ import annotations

from datetime import date

import pytest

from drills.marts import (
    RECORDED_DAY,
    RefusedError,
    clock_of,
    demo_stack,
    partition_of,
    same_inputs,
    target_day,
)
from gbmi.ops.watermarks import BuildInputs, BuildRow

DEMO = {"GBMI_DAG_SCHEDULES": "off"}
WORKING = {"GBMI_DAG_SCHEDULES": "on"}


def build(**inputs: object) -> BuildRow:
    values: dict[str, object] = {
        "silver_tables": ("gdelt_gkg_doc", "gdelt_gkg_org"),
        "silver_partition_version_id": 7,
        "match_version": "m0123456789ab",
        "bridge_revision": 2,
        "other_inputs": (("fct_news_document", 11),),
        **inputs,
    }
    return BuildRow(
        mart_build_id=1,
        model="fct_company_news_daily",
        partition_id="202611",
        run_mode="hourly",
        reason="named",
        inputs=BuildInputs(**values),  # type: ignore[arg-type]
        status="built",
        row_count=5,
        content_digest="d",
        run_id="run-1",
    )


def test_the_demo_stack_is_the_stack_without_schedules() -> None:
    assert demo_stack(DEMO) is True
    assert demo_stack(WORKING) is False
    # A stack which says nothing runs its DAGs by the clock.
    assert demo_stack({}) is False


def test_a_mart_half_takes_the_recorded_day_on_the_demo_stack_only() -> None:
    assert target_day(None, DEMO) == RECORDED_DAY == date(2026, 11, 25)
    # A named day is a real day of the stack: the drill runs on any stack.
    assert target_day("2026-11-04", WORKING) == date(2026, 11, 4)
    assert target_day("2026-11-04", DEMO) == date(2026, 11, 4)
    with pytest.raises(RefusedError, match="On another stack name a real day"):
        target_day(None, WORKING)
    with pytest.raises(ValueError, match="2026-13-01"):
        target_day("2026-13-01", DEMO)


def test_the_clock_of_a_drill_is_noon_of_the_day_after() -> None:
    assert clock_of(date(2026, 11, 25)) == "2026-11-26T12:00:00+00:00"
    assert clock_of(date(2026, 11, 30)) == "2026-12-01T12:00:00+00:00"


def test_a_fact_has_the_day_and_an_aggregate_has_the_month_as_its_partition() -> None:
    day = date(2026, 11, 4)
    assert partition_of("fct_news_org_mention", day) == "2026-11-04"
    assert partition_of("fct_gdelt_event_daily", day) == "202611"
    assert partition_of("fct_industry_news_daily", day) == "202611"


def test_two_builds_are_compared_when_they_read_the_same_silver_version_and_revision() -> None:
    assert same_inputs(build(), build()) is True
    # An aggregate names the builds of the facts which the month reads: a second run names
    # other builds of the same content, and the drill compares the facts themselves.
    assert same_inputs(build(), build(other_inputs=(("fct_news_document", 12),))) is True
    assert same_inputs(build(), build(silver_partition_version_id=8)) is False
    assert same_inputs(build(), build(bridge_revision=3)) is False
    assert same_inputs(build(), build(match_version="mfedcba987654")) is False
