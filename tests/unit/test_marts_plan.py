"""The rules of a plan of the mart build, without a database (week 4 plan 3.3 and WP-09 step 1):
the mode of a run, the stale days, the limit of days, the partition which is set aside, the
months of the aggregates."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from gbmi.ops.watermarks import DAILY, HOURLY, BuildInputs, Watermark
from gbmi.warehouse import build
from gbmi.warehouse.build import Draft, State, Step
from gbmi.warehouse.marts import AGGREGATES, ALL, EVENTS, FACTS, MART, MARTS

DOC, ORG, EVENT = "gdelt_gkg_doc", "gdelt_gkg_org", "gdelt_event"
NOV_29, NOV_30, DEC_01, DEC_02 = (
    date(2026, 11, 29),
    date(2026, 11, 30),
    date(2026, 12, 1),
    date(2026, 12, 2),
)
CLOCK = date(2026, 12, 2)


def mark(model: str, partition: str, version: int | None, build_id: int = 1) -> Watermark:
    return Watermark(
        model=model,
        partition_id=partition,
        inputs=BuildInputs(silver_partition_version_id=version),
        row_count=1,
        content_digest="1",
        built_at=datetime(2026, 12, 1, tzinfo=UTC),
        mart_build_id=build_id,
        pipeline_version="test",
    )


def marks(**by_model: dict[str, int | None]) -> dict[str, dict[str, Watermark]]:
    return {
        model: {partition: mark(model, partition, version) for partition, version in found.items()}
        for model, found in by_model.items()
    }


def silver(
    days: dict[date, int], *, events: dict[date, int] | None = None
) -> dict[str, dict[date, int]]:
    """Both GKG tables with one version for each day, and the events table."""
    return {DOC: dict(days), ORG: dict(days), EVENT: dict(events or {})}


# --- the mode of a run ----------------------------------------------------------------------


def test_a_run_which_names_a_mode_takes_the_mode() -> None:
    assert build.decide_mode("hourly", "2026-12-02T07:00:00+00:00", daily_built=False) == HOURLY
    assert build.decide_mode("daily", "2026-12-01T16:40:00+00:00", daily_built=True) == DAILY


def test_the_run_of_0700_takes_the_daily_path_and_every_other_run_the_hourly_path() -> None:
    assert build.decide_mode("auto", "2026-12-02T07:00:00+00:00", daily_built=True) == DAILY
    assert build.decide_mode("auto", "2026-12-01T16:40:00+00:00", daily_built=True) == HOURLY
    assert build.decide_mode("auto", "2026-12-02T04:40:00+00:00", daily_built=True) == HOURLY
    # The time zone of the text does not matter: 15:00 at +08:00 is 07:00 UTC.
    assert build.decide_mode("auto", "2026-12-02T15:00:00+08:00", daily_built=True) == DAILY
    # A run by hand has no logical date.
    assert build.decide_mode("auto", None, daily_built=True) == HOURLY


def test_the_first_run_of_a_stack_takes_the_daily_path_whatever_the_clock_says() -> None:
    # An hourly run reads dimensions which only a daily run builds (week 4 plan, change C41).
    assert build.decide_mode("auto", "2026-12-01T16:40:00+00:00", daily_built=False) == DAILY
    assert build.decide_mode("auto", None, daily_built=False) == DAILY


def test_an_unknown_mode_is_refused() -> None:
    with pytest.raises(build.PlanError, match="the mode of a run is one of auto, hourly, daily"):
        build.decide_mode("weekly", None, daily_built=True)


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (None, []),
        ("", []),
        ([], []),
        (["2026-12-01", "2026-11-30", "2026-12-01"], [NOV_30, DEC_01]),
        ("2026-12-01", [DEC_01]),
    ],
)
def test_the_days_which_a_run_names(given: object, expected: list[date]) -> None:
    assert build.named_days(given) == expected


@pytest.mark.parametrize("given", [["2026-13-01"], ["yesterday"], 20261201])
def test_a_named_day_which_is_no_day_is_refused(given: object) -> None:
    with pytest.raises(build.PlanError, match="partitions"):
        build.named_days(given)


# --- stale partitions -----------------------------------------------------------------------


def test_a_partition_is_stale_without_a_watermark_or_with_a_newer_silver_version() -> None:
    versions = {"2026-11-29": 5, "2026-11-30": 7, "2026-12-01": 9}
    found = marks(f={"2026-11-29": 5, "2026-11-30": 6})["f"]

    assert build.stale(versions, found) == ["2026-11-30", "2026-12-01"]
    assert build.stale(versions, {}) == sorted(versions)
    assert build.stale({}, found) == []
    # A watermark without a version (a day which a run named before silver held the day).
    assert build.stale({"2026-12-01": 1}, marks(f={"2026-12-01": None})["f"]) == ["2026-12-01"]


def test_the_version_of_a_day_is_the_highest_over_the_tables_of_a_fact() -> None:
    by_table = {DOC: {NOV_30: 4, DEC_01: 8}, ORG: {NOV_30: 6}}

    assert build.day_versions(by_table, (DOC,)) == {NOV_30: 4, DEC_01: 8}
    assert build.day_versions(by_table, (DOC, ORG)) == {NOV_30: 6, DEC_01: 8}
    assert build.month_versions({NOV_29: 3, NOV_30: 6, DEC_01: 8}) == {202611: 6, 202612: 8}


def test_one_run_takes_the_oldest_stale_days_up_to_the_limit() -> None:
    days = {date(2026, 11, day): day for day in range(1, 26)}
    state = State(silver=silver(days))

    taken, stuck = build.fact_days(state, named=[], limit=10)

    assert taken == [date(2026, 11, day) for day in range(1, 11)]
    assert stuck == []


def test_a_day_is_stale_when_one_of_the_two_facts_is_stale() -> None:
    # The organisation table has a newer version of 30 November: the mention fact is stale,
    # and the document fact is not.
    state = State(
        silver={DOC: {NOV_30: 4, DEC_01: 8}, ORG: {NOV_30: 6, DEC_01: 8}},
        marks=marks(
            fct_news_document={"2026-11-30": 4, "2026-12-01": 8},
            fct_news_org_mention={"2026-11-30": 4, "2026-12-01": 8},
        ),
    )

    taken, _ = build.fact_days(state, named=[], limit=10)
    plan = build.draft(state, mode=HOURLY, clock=CLOCK, days=taken, named=False)

    assert taken == [NOV_30]
    assert plan.partitions("fct_news_org_mention") == ["2026-11-30"]
    assert plan.partitions("fct_news_document") == []


def test_a_run_with_named_days_builds_the_days_and_reads_no_watermark() -> None:
    state = State(
        silver=silver({NOV_30: 4, DEC_01: 8}),
        marks=marks(
            fct_news_document={"2026-11-30": 4, "2026-12-01": 8},
            fct_news_org_mention={"2026-11-30": 4, "2026-12-01": 8},
        ),
    )

    taken, stuck = build.fact_days(state, named=[DEC_01, NOV_30, DEC_01], limit=1)
    plan = build.draft(state, mode=HOURLY, clock=CLOCK, days=taken, named=True)

    # The limit of the stale days does not apply to the days which a run names.
    assert (taken, stuck) == ([NOV_30, DEC_01], [])
    for fact in FACTS:
        assert plan.partitions(fact) == ["2026-11-30", "2026-12-01"]
        assert {step.reason for step in plan.steps if step.model == fact} == {build.NAMED}


# --- a partition which is set aside ---------------------------------------------------------


def test_a_day_which_three_runs_planned_without_a_result_is_set_aside_for_both_facts() -> None:
    state = State(
        silver=silver({NOV_29: 3, NOV_30: 4, DEC_01: 8}),
        open_plans={"fct_news_org_mention": {"2026-11-29": 3, "2026-11-30": 2}},
    )

    taken, stuck = build.fact_days(state, named=[], limit=10)

    # The day of 29 November is left out for the document fact too: the facts keep the same
    # days. Two open plans are not yet three.
    assert taken == [NOV_30, DEC_01]
    assert stuck == [Step("fct_news_org_mention", "2026-11-29", build.PARTITION_STUCK, 3)]


def test_a_run_which_names_the_day_builds_a_partition_which_is_set_aside() -> None:
    state = State(
        silver=silver({NOV_29: 3}),
        open_plans={fact: {"2026-11-29": 5} for fact in FACTS},
    )

    taken, stuck = build.fact_days(state, named=[NOV_29], limit=10)

    assert (taken, stuck) == ([NOV_29], [])


def test_a_month_of_an_aggregate_which_is_set_aside_is_left_out_of_the_plan() -> None:
    state = State(
        silver=silver({NOV_30: 4, DEC_01: 8}),
        open_plans={"fct_company_news_daily": {"202611": 3}, EVENTS: {"202612": 4}},
    )

    plan = build.draft(state, mode=DAILY, clock=CLOCK, days=[NOV_30, DEC_01], named=False)

    assert plan.partitions("fct_company_news_daily") == ["202612"]
    assert plan.partitions("fct_industry_news_daily") == ["202611", "202612"]
    assert plan.set_aside == (("fct_company_news_daily", "202611"),)


def test_a_run_which_names_a_day_builds_the_month_of_the_events_mart_and_of_the_aggregates() -> (
    None
):
    state = State(
        silver=silver({NOV_30: 4, DEC_01: 8}, events={NOV_30: 5}),
        marks=marks(fct_gdelt_event_daily={"202611": 5}),
        open_plans={EVENTS: {"202611": 3}, AGGREGATES[0]: {"202611": 3, "202612": 3}},
    )

    plan = build.draft(state, mode=HOURLY, clock=CLOCK, days=[NOV_30], named=True)

    # The month of the named day is built, also a month which is set aside or is not stale.
    assert plan.partitions(EVENTS) == ["202611"]
    assert {step.reason for step in plan.steps if step.model == EVENTS} == {build.NAMED}
    assert plan.partitions(AGGREGATES[0]) == ["202611"]
    # The month of the trailing days holds no named day and stays set aside.
    assert plan.set_aside == ((AGGREGATES[0], "202612"),)


# --- the partitions of a run ----------------------------------------------------------------


def test_a_daily_run_builds_the_core_marts_and_every_month_with_data() -> None:
    state = State(
        silver=silver(
            {date(2026, 10, 26): 1, NOV_30: 4, DEC_01: 8}, events={date(2026, 10, 26): 2, DEC_01: 9}
        ),
        marks=marks(
            fct_news_document={"2026-10-26": 1, "2026-11-30": 4},
            fct_news_org_mention={"2026-10-26": 1, "2026-11-30": 4},
            fct_gdelt_event_daily={"202610": 2},
        ),
    )
    taken, _ = build.fact_days(state, named=[], limit=10)

    plan = build.draft(state, mode=DAILY, clock=CLOCK, days=taken, named=False)

    assert taken == [DEC_01]
    core = [mart.name for mart in MARTS if mart.group == "core"]
    assert [step.partition for step in plan.steps if step.model in core] == [ALL] * len(core)
    assert {step.reason for step in plan.steps if step.model in core} == {build.DAILY_RUN}
    for fact in FACTS:
        assert plan.partitions(fact) == ["2026-12-01"]
    # The events mart: the month with a stale day of the events, and no other month.
    assert plan.partitions(EVENTS) == ["202612"]
    reasons = {step.partition: step.reason for step in plan.steps if step.model == AGGREGATES[0]}
    assert reasons == {
        "202610": build.MONTH_WITH_DATA,
        "202611": build.MONTH_WITH_DATA,
        "202612": build.BUILT_DAY,
    }
    assert plan.partitions("bridge_org_company") == [ALL]
    assert plan.partitions("dim_news_source") == [ALL]
    assert plan.set_aside == ()


def test_an_hourly_run_builds_no_core_mart_and_the_months_of_its_days_and_of_the_clock() -> None:
    old = date(2026, 9, 14)
    state = State(silver=silver({old: 2, NOV_30: 4, DEC_01: 8}))

    plan = build.draft(state, mode=HOURLY, clock=CLOCK, days=[old], named=False)

    assert [step for step in plan.steps if MART[step.model].group == "core"] == []
    reasons = {step.partition: step.reason for step in plan.steps if step.model == AGGREGATES[1]}
    # The month of the built day, and the months of 2 December, 1 December and 30 November:
    # a late file of the last day of a month reaches the aggregate within the hour.
    assert reasons == {
        "202609": build.BUILT_DAY,
        "202611": build.TRAILING,
        "202612": build.TRAILING,
    }


def test_a_run_without_a_stale_day_replaces_no_partition_of_a_fact() -> None:
    state = State(
        silver=silver({NOV_30: 4, DEC_01: 8}, events={DEC_01: 9}),
        marks=marks(
            fct_news_document={"2026-11-30": 4, "2026-12-01": 8},
            fct_news_org_mention={"2026-11-30": 4, "2026-12-01": 8},
            fct_gdelt_event_daily={"202612": 9},
        ),
    )
    taken, stuck = build.fact_days(state, named=[], limit=10)

    plan = build.draft(state, mode=HOURLY, clock=date(2026, 12, 20), days=taken, named=False)

    assert (taken, stuck) == ([], [])
    listed = build.model_partitions(plan)
    # One entry for every partition-replaced model, an empty list included (change C33).
    assert listed == {
        "fct_news_document": [],
        "fct_news_org_mention": [],
        "fct_gdelt_event_daily": [],
        "fct_company_news_daily": [202612],
        "fct_company_news_story_daily": [202612],
        "fct_industry_news_daily": [202612],
    }


def test_a_day_is_a_text_and_a_month_a_number_in_the_variable_of_dbt() -> None:
    plan = Draft(
        days=(DEC_01,),
        steps=(
            Step("fct_news_document", "2026-12-01", build.STALE, 8),
            Step("fct_company_news_daily", "202612", build.BUILT_DAY, 8),
            Step("dim_company", ALL, build.DAILY_RUN),
        ),
        set_aside=(),
    )

    listed = build.model_partitions(plan)

    assert listed["fct_news_document"] == ["2026-12-01"]
    assert listed["fct_company_news_daily"] == [202612]
    # A mart which is rebuilt in full has no entry: dbt replaces no partition of the mart.
    assert "dim_company" not in listed and "bridge_org_company" not in listed
