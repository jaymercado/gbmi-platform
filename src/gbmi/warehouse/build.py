"""The plan and the record of one run of the DAG marts_build (blueprint 7.7 and 8.9; week 4
plan 3.3).

    plan -> choose_path -> dbt_core (a daily run only) -> join -> dbt_news -> record

``plan`` decides the work of a run while no silver build and no run of entity resolution
commits: the task holds the pool silver_writer. The task pins the lake tables of the run, reads
the published match version, finds the stale partitions and writes one row to
``ops.mart_build`` for each planned partition. dbt then builds exactly the planned partitions.
``record`` reads each built partition back from ClickHouse and writes the result and the
watermark. A run which fails before writes no watermark, and the next run plans the same
partitions again.

The rules of a plan:

* A day of a news fact is stale when silver holds a newer version of the day than the watermark
  of the partition, or when the partition has no watermark. One run takes at most
  ``GBMI_MARTS_MAX_PARTITIONS`` days, the oldest first, and the same days for both facts.
* A day whose two pinned GKG tables do not agree is left out: the sum of org_count of the
  documents has to equal the rows of the organisation table (check pin_consistency, gate G4).
* A partition which three runs planned without a recorded build is set aside (check
  mart_partition_stuck). A run records nothing when one task fails, so the count rises for
  every partition of the run. A run which names a day by hand builds each partition which
  holds the day again: the day of the two facts, and the month of the events mart and of the
  three aggregates.
* The events mart is built for the months with a stale day of gdelt_event. The three aggregates
  are built for every month with data in a daily run, and in an hourly run for the months which
  hold a day of the run or one of the trailing three days of the clock of the run.
* A mart which is rebuilt in full has the one partition "all". The SEC marts and the
  dimensions are built in a daily run only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

from clickhouse_connect.driver.client import Client

from gbmi.config import Settings, get_settings
from gbmi.core.clock import parse_day, parse_instant, resolve_as_of
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.tables import GDELT_EVENT, GDELT_GKG_DOC, GDELT_GKG_ORG
from gbmi.ledger.db import Connection
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops import er as registry
from gbmi.ops.partitions import newest_versions_by_day
from gbmi.ops.runs import recorded_run
from gbmi.ops.watermarks import (
    DAILY,
    HOURLY,
    BuildInputs,
    PlannedBuild,
    Watermark,
    builds_of_partition,
    has_daily_build,
    open_plans,
    plan_builds,
    record_built,
    watermarks,
)
from gbmi.quality.results import FAILED, G4, PASSED, CheckResult, record_results
from gbmi.warehouse.client import connect, quote_identifier, quote_string
from gbmi.warehouse.digest import PartitionContent, PartitionValue, partition_contents
from gbmi.warehouse.marts import (
    AGGREGATES,
    ALL,
    CORE,
    CORE_TABLES,
    EVENTS,
    FACTS,
    MART,
    MARTS,
    MARTS_DATABASE,
    MONTH,
    NEWS,
    NEWS_TABLES,
    Mart,
    MartBuildError,
    build_problems,
    mart_state,
    partition_values,
)
from gbmi.warehouse.pin import lake_grant, pin_silver_tables

AUTO = "auto"
MODES = (AUTO, HOURLY, DAILY)
#: The names of the two steps in ops.pipeline_run.
PLAN_ENTRY_POINT = "marts.plan"
ENTRY_POINT = "marts.build"
#: The source of the silver tables whose versions make a news partition stale.
GDELT = "gdelt"
#: Runs which may plan a partition without a recorded build; then the partition is set aside.
MAX_OPEN_PLANS = 3
#: An hourly run builds the aggregates of the months which hold one of the last days of the clock.
TRAILING_DAYS = 3
#: The hour and the minute (UTC) of the scheduled run which takes the daily path.
DAILY_SLOT = (7, 0)

STALE = "stale"
NAMED = "named"
DAILY_RUN = "daily_run"
EVERY_RUN = "every_run"
BUILT_DAY = "holds_a_day_of_the_run"
TRAILING = "trailing_days"
MONTH_WITH_DATA = "month_with_data"
PIN_CONSISTENCY = "pin_consistency"
PARTITION_STUCK = "mart_partition_stuck"


class PlanError(ValueError):
    """A parameter of a run is no mode, or no day."""


# --- the rules: pure functions ------------------------------------------------------------------


def decide_mode(mode: str, logical_date: str | None, daily_built: bool) -> str:
    """The path of a run: the mode which the run names, or the mode which the clock gives.

    In the mode auto a run takes the daily path at the slot of 07:00 UTC, and also while no
    daily run has recorded a build: the first run of a stack has to build the dimensions
    before an hourly run can read them.
    """
    if mode in (HOURLY, DAILY):
        return mode
    if mode != AUTO:
        raise PlanError(f"the mode of a run is one of {', '.join(MODES)}, not {mode!r}")
    if not daily_built:
        return DAILY
    if logical_date:
        moment = parse_instant(logical_date)
        if (moment.hour, moment.minute) == DAILY_SLOT:
            return DAILY
    return HOURLY


def named_days(partitions: object) -> list[date]:
    """The days which a run names by hand, in order; an empty list for a run which names none."""
    if partitions is None or partitions == "":
        return []
    values = [partitions] if isinstance(partitions, str) else partitions
    if not isinstance(values, Sequence):
        raise PlanError("the parameter partitions is a list of days, YYYY-MM-DD")
    try:
        return sorted({parse_day(str(value)) for value in values})
    except ValueError as error:
        raise PlanError(f"the parameter partitions: {error}") from error


def month_of(day: date) -> int:
    return day.year * 100 + day.month


def day_versions(
    silver: Mapping[str, Mapping[date, int]], tables: Sequence[str]
) -> dict[date, int]:
    """For each day the highest partition version over some silver tables."""
    days: dict[date, int] = {}
    for table in tables:
        for day, version in silver.get(table, {}).items():
            days[day] = max(days.get(day, 0), version)
    return days


def month_versions(days: Mapping[date, int]) -> dict[int, int]:
    """For each month the highest partition version of a day of the month."""
    months: dict[int, int] = {}
    for day, version in days.items():
        months[month_of(day)] = max(months.get(month_of(day), 0), version)
    return months


def stale(versions: Mapping[str, int], marks: Mapping[str, Watermark]) -> list[str]:
    """The partitions without a watermark, or with a silver version above the watermark."""
    return sorted(
        partition
        for partition, version in versions.items()
        if partition not in marks
        or (marks[partition].inputs.silver_partition_version_id or 0) < version
    )


@dataclass(frozen=True)
class State:
    """What a plan reads of the operational database before the plan decides."""

    #: For each silver table and day the highest partition version.
    silver: Mapping[str, Mapping[date, int]]
    #: For each partition-replaced mart the watermark of each partition.
    marks: Mapping[str, Mapping[str, Watermark]] = field(default_factory=dict)
    #: For each partition-replaced mart the runs which planned a partition without a result.
    open_plans: Mapping[str, Mapping[str, int]] = field(default_factory=dict)

    def stuck(self, model: str, partition: str) -> bool:
        return self.open_plans.get(model, {}).get(partition, 0) >= MAX_OPEN_PLANS


@dataclass(frozen=True)
class Step:
    """One planned partition of a mart, before the row in ops.mart_build exists."""

    model: str
    partition: str
    reason: str
    silver_version: int | None = None


@dataclass(frozen=True)
class Draft:
    """The work of a run as the rules give the work."""

    #: The days of the two facts, the oldest first.
    days: tuple[date, ...]
    steps: tuple[Step, ...]
    #: The partitions which are set aside, as pairs of a mart and a partition.
    set_aside: tuple[tuple[str, str], ...]

    def partitions(self, model: str) -> list[str]:
        return [step.partition for step in self.steps if step.model == model]


def fact_days(state: State, *, named: Sequence[date], limit: int) -> tuple[list[date], list[Step]]:
    """The days of the two facts for a run, and the stale partitions which are set aside.

    A run which names days builds the named days and reads no watermark. Otherwise the run
    takes the stale days of either fact, the oldest first, up to the limit. A day which is set
    aside for one fact is left out for both: the facts keep the same days.
    """
    if named:
        return sorted(set(named)), []
    candidates: set[date] = set()
    stuck: list[Step] = []
    for fact in FACTS:
        versions = {
            day.isoformat(): version
            for day, version in day_versions(state.silver, MART[fact].stale_by).items()
        }
        for partition in stale(versions, state.marks.get(fact, {})):
            if state.stuck(fact, partition):
                stuck.append(Step(fact, partition, PARTITION_STUCK, versions[partition]))
            else:
                candidates.add(date.fromisoformat(partition))
    left_out = {date.fromisoformat(step.partition) for step in stuck}
    return sorted(candidates - left_out)[:limit], stuck


def draft(
    state: State,
    *,
    mode: str,
    clock: date,
    days: Sequence[date],
    named: bool,
) -> Draft:
    """The partitions of a run, from the days of the facts which passed the pin check.

    ``days`` are the days of the two facts; ``named`` says that the run named the days by hand.
    """
    steps: list[Step] = []
    set_aside: list[tuple[str, str]] = []

    def take(model: str, partition: str, reason: str, version: int | None) -> None:
        if reason != NAMED and state.stuck(model, partition):
            set_aside.append((model, partition))
        else:
            steps.append(Step(model, partition, reason, version))

    if mode == DAILY:
        for mart in MARTS:
            if mart.group == CORE:
                steps.append(Step(mart.name, ALL, DAILY_RUN))
    # The two facts: a named day is built for both; a stale day for the fact which is stale.
    for fact in FACTS:
        versions = day_versions(state.silver, MART[fact].stale_by)
        fresh = (
            set()
            if named
            else set(
                stale(
                    {day.isoformat(): version for day, version in versions.items()},
                    state.marks.get(fact, {}),
                )
            )
        )
        for day in days:
            if named or day.isoformat() in fresh:
                steps.append(
                    Step(fact, day.isoformat(), NAMED if named else STALE, versions.get(day))
                )
    # The events mart: the months with a stale day of gdelt_event. A run which names days also
    # builds the month of each named day: the parameter then reaches a month which is set aside.
    months = month_versions(day_versions(state.silver, MART[EVENTS].stale_by))
    by_month = {str(month): version for month, version in months.items()}
    named_months = {str(month_of(day)) for day in days} if named else set()
    for partition in sorted({*stale(by_month, state.marks.get(EVENTS, {})), *named_months}):
        reason = NAMED if partition in named_months else STALE
        take(EVENTS, partition, reason, by_month.get(partition))
    steps.append(Step("bridge_org_company", ALL, EVERY_RUN))
    # The aggregates: every month with data in a daily run; in an hourly run the months of the
    # days of the run and of the trailing days of the clock.
    gkg = month_versions(day_versions(state.silver, MART[AGGREGATES[0]].stale_by))
    wanted: dict[int, str] = {}
    if mode == DAILY:
        wanted.update(dict.fromkeys(gkg, MONTH_WITH_DATA))
    for offset in range(TRAILING_DAYS):
        wanted.setdefault(month_of(clock - timedelta(days=offset)), TRAILING)
    for day in days:
        wanted[month_of(day)] = NAMED if named else BUILT_DAY
    for aggregate in AGGREGATES:
        for month in sorted(wanted):
            take(aggregate, str(month), wanted[month], gkg.get(month))
    steps.append(Step("dim_news_source", ALL, EVERY_RUN))
    return Draft(tuple(days), tuple(steps), tuple(set_aside))


def model_partitions(plan: Draft) -> dict[str, list[PartitionValue]]:
    """The variable model_partitions of dbt: one entry for every partition-replaced news mart,
    an empty list for a mart without a partition in the run."""
    return {
        mart.name: partition_values(mart, plan.partitions(mart.name))
        for mart in MARTS
        if mart.group == NEWS and mart.replaced
    }


# --- plan ---------------------------------------------------------------------------------------


def read_state(connection: Connection, *, run_id: str | None = None) -> State:
    """The silver versions, the watermarks and the open plans, as one reading.

    ``run_id`` names the run which plans: the open plans count the runs before the run.
    """
    replaced = [mart.name for mart in MARTS if mart.replaced]
    return State(
        silver=newest_versions_by_day(
            connection, source=GDELT, tables=(GDELT_EVENT, GDELT_GKG_DOC, GDELT_GKG_ORG)
        ),
        marks={name: watermarks(connection, name) for name in replaced},
        open_plans={name: open_plans(connection, name, apart_from_run=run_id) for name in replaced},
    )


def _relation(qualified: str) -> str:
    return ".".join(quote_identifier(part) for part in qualified.split("."))


def pin_counts(
    client: Client, pinned: Mapping[str, Mapping[str, Any]], days: Sequence[date]
) -> dict[date, tuple[int, int]]:
    """For each day two numbers of the pinned tables: the sum of org_count of the documents,
    and the rows of the organisation table. A silver build commits the two tables one after
    the other; a crash between the two commits leaves two different numbers (finding F9)."""
    if not days:
        return {}
    listed = ", ".join(quote_string(day.isoformat()) for day in days)
    counted = {day: [0, 0] for day in days}
    for position, (name, measure) in enumerate(
        ((GDELT_GKG_DOC, "sum(org_count)"), (GDELT_GKG_ORG, "count()"))
    ):
        rows = client.query(
            f"SELECT toString(slot_date), {measure} FROM {_relation(pinned[name]['table'])} "  # noqa: S608
            f"WHERE slot_date IN ({listed}) GROUP BY slot_date"
        ).result_rows
        for day, number in rows:
            counted[date.fromisoformat(str(day))][position] = int(number)
    return {day: (numbers[0], numbers[1]) for day, numbers in counted.items()}


def _builds(
    plan: Draft,
    state: State,
    *,
    mode: str,
    match_version: str | None,
    bridge_revision: int | None,
    snapshot_ids: Mapping[str, int],
    pipeline_version: str,
    run_id: str | None,
    fact_builds: Mapping[str, Mapping[str, int]],
    only: Sequence[str] | None = None,
) -> list[PlannedBuild]:
    """The rows of ops.mart_build for the steps of some marts, with the inputs of each build.

    ``fact_builds`` gives, for an aggregate, the newest build of each fact by day: the builds
    of the run and the watermarks before the run.
    """
    planned = []
    for step in plan.steps:
        if only is not None and step.model not in only:
            continue
        mart = MART[step.model]
        other: tuple[tuple[str, int], ...] = ()
        if step.model in AGGREGATES:
            other = tuple(
                (
                    fact,
                    max(
                        (
                            build
                            for day, build in fact_builds.get(fact, {}).items()
                            if day[:7].replace("-", "") == step.partition
                        ),
                        default=0,
                    ),
                )
                for fact in FACTS
            )
        tables = mart.stale_by or ((mart.silver,) if mart.silver else ())
        planned.append(
            PlannedBuild(
                model=step.model,
                partition_id=step.partition,
                run_mode=mode,
                reason=step.reason,
                pipeline_version=pipeline_version,
                inputs=BuildInputs(
                    silver_tables=tuple(sorted(tables)),
                    silver_partition_version_id=step.silver_version,
                    match_version=match_version if mart.reads_bridge else None,
                    bridge_revision=bridge_revision if mart.reads_bridge else None,
                    other_inputs=other,
                ),
                silver_snapshot_ids={table: snapshot_ids.get(table) for table in sorted(tables)},
                run_id=run_id,
            )
        )
    return planned


def plan_run(
    connection: Connection,
    client: Client,
    *,
    mode: str,
    clock: date,
    named: Sequence[date],
    pinned: Mapping[str, Mapping[str, Any]],
    limit: int,
    pipeline_version: str,
    run_id: str | None,
) -> dict[str, Any]:
    """Decide the partitions of a run and write the rows of ops.mart_build.

    ``pinned`` is what the pin of the lake tables returned. The result holds built-in types
    only: the DAG hands the result to dbt and to the record task.
    """
    state = read_state(connection, run_id=run_id)
    days, stuck = fact_days(state, named=named, limit=limit)
    counts = pin_counts(client, pinned, days)
    agreeing = [day for day in days if counts[day][0] == counts[day][1]]
    plan = draft(state, mode=mode, clock=clock, days=agreeing, named=bool(named))
    version = registry.published_match_version(connection)
    publication = registry.latest_publication(connection, version) if version else None
    revision = publication.bridge_revision if publication else None
    snapshot_ids = {name: int(entry["snapshot_id"] or 0) for name, entry in pinned.items()}
    common: dict[str, Any] = {
        "mode": mode,
        "match_version": version,
        "bridge_revision": revision,
        "snapshot_ids": snapshot_ids,
        "pipeline_version": pipeline_version,
        "run_id": run_id,
    }
    # The facts first: an aggregate names the newest build of each fact which the month reads.
    first = [step.model for step in plan.steps if step.model not in AGGREGATES]
    builds = _builds(plan, state, fact_builds={}, only=first, **common)
    identifiers = plan_builds(connection, builds)
    fact_builds: dict[str, dict[str, int]] = {
        fact: {
            partition: mark.mart_build_id for partition, mark in state.marks.get(fact, {}).items()
        }
        for fact in FACTS
    }
    for build, identifier in zip(builds, identifiers, strict=True):
        if build.model in FACTS:
            fact_builds[build.model][build.partition_id] = identifier
    later = _builds(plan, state, fact_builds=fact_builds, only=AGGREGATES, **common)
    builds += later
    identifiers += plan_builds(connection, later)

    results = [
        CheckResult(
            gate=G4,
            check_name=PIN_CONSISTENCY,
            status=PASSED if day in agreeing else FAILED,
            observed_value=float(abs(counts[day][0] - counts[day][1])),
            threshold="the sum of org_count of gdelt_gkg_doc equals the rows of gdelt_gkg_org",
            feed="gkg",
            table_name=GDELT_GKG_ORG,
            unit=day.isoformat(),
            detail={"sum_of_org_count": counts[day][0], "rows": counts[day][1]},
        )
        for day in days
    ]
    set_aside = [(step.model, step.partition) for step in stuck] + list(plan.set_aside)
    results += [
        CheckResult(
            gate=G4,
            check_name=PARTITION_STUCK,
            status=FAILED,
            observed_value=float(state.open_plans.get(model, {}).get(partition, 0)),
            threshold=f"fewer than {MAX_OPEN_PLANS} runs planned the partition without a result",
            table_name=model,
            unit=partition,
        )
        for model, partition in set_aside
    ]
    record_results(connection, results, source="marts", run_id=run_id)
    return {
        "run_id": run_id,
        "mode": mode,
        "as_of": clock.isoformat(),
        "pipeline_version": pipeline_version,
        "tables": {name: dict(entry) for name, entry in pinned.items()},
        "snapshot_ids": snapshot_ids,
        "match_version": version or "",
        "bridge_revision": revision or 0,
        "model_partitions": model_partitions(plan),
        "days": [day.isoformat() for day in agreeing],
        "builds": [
            {"mart_build_id": identifier, "model": build.model, "partition": build.partition_id}
            for build, identifier in zip(builds, identifiers, strict=True)
        ],
        "left_out": {
            PIN_CONSISTENCY: [day.isoformat() for day in days if day not in agreeing],
            PARTITION_STUCK: [f"{model} {partition}" for model, partition in set_aside],
        },
    }


def plan_task(
    mode: str = AUTO,
    partitions: object = None,
    as_of: str | None = None,
    logical_date: str | None = None,
    run_id: str | None = None,
    settings: Settings | None = None,
    pinned_names: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Task entry point: pin the lake tables of a run and plan the partitions of the run.

    The task holds the pool silver_writer in the DAG. ``partitions`` names days of the two
    facts by hand; ``pinned_names`` gives a lake table another name in ClickHouse, for a test.
    """
    settings = settings or get_settings()
    named = named_days(partitions)
    moment = resolve_as_of(as_of)
    with (
        connect_ledger(autocommit=True) as connection,
        recorded_run(connection, PLAN_ENTRY_POINT, as_of=moment, run_id=run_id) as run,
    ):
        chosen = decide_mode(mode, logical_date, has_daily_build(connection))
        names = [*NEWS_TABLES, *(CORE_TABLES if chosen == DAILY else ())]
        catalog = load_lake_catalog(settings)
        namespace = ensure_silver_namespace(catalog, settings)
        client = connect(settings=settings)
        try:
            pinned = pin_silver_tables(
                client,
                catalog,
                namespace,
                names,
                pinned_names=pinned_names,
                grant=lake_grant(settings),
            )
            planned = plan_run(
                connection,
                client,
                mode=chosen,
                clock=moment.date(),
                named=named,
                pinned=pinned,
                limit=settings.marts_max_partitions,
                pipeline_version=settings.pipeline_version,
                run_id=run_id,
            )
        finally:
            client.close()
        run.row_count = len(planned["builds"])
        run.detail = {
            name: planned[name]
            for name in ("mode", "as_of", "days", "left_out", "match_version", "bridge_revision")
        } | {"planned": len(planned["builds"])}
        return planned


# --- record -------------------------------------------------------------------------------------


def _expression(mart: Mart) -> str:
    """The partition expression of a mart; one constant partition for a full rebuild."""
    return mart.partition_expression or quote_string(ALL)


def record_run(
    connection: Connection, client: Client, planned: Mapping[str, Any]
) -> dict[str, Any]:
    """Read the built partitions of a run back and write each result and each watermark.

    Raises MartBuildError when a mart does not come from the pinned tables of the run: no
    watermark is written then. A build whose result is recorded already is left as the build
    is, so the task can run a second time.
    """
    by_model: dict[str, list[tuple[int, str]]] = {}
    for entry in planned["builds"]:
        by_model.setdefault(entry["model"], []).append(
            (int(entry["mart_build_id"]), str(entry["partition"]))
        )
    contents: dict[str, dict[str, PartitionContent]] = {}
    states: dict[str, dict[str, Any]] = {}
    for model, entries in by_model.items():
        mart = MART[model]
        partitions = [partition for _, partition in entries]
        values: list[PartitionValue] = (
            partition_values(mart, partitions) if mart.replaced else [ALL]
        )
        contents[model] = partition_contents(
            client, MARTS_DATABASE, model, _expression(mart), partitions=values
        )
        states[model] = mart_state(client, mart, partitions)
    problems = build_problems(states, planned["snapshot_ids"], planned["pipeline_version"])
    if problems:
        raise MartBuildError("; ".join(problems))
    identifiers = [identifier for entries in by_model.values() for identifier, _ in entries]
    done = {
        int(row[0])
        for row in connection.execute(
            "SELECT mart_build_id FROM ops.mart_build "
            "WHERE mart_build_id = ANY(%s) AND status = 'built'",
            (identifiers,),
        ).fetchall()
    }
    recorded = 0
    for model, entries in by_model.items():
        for identifier, partition in entries:
            if identifier in done:
                continue
            content = contents[model][partition]
            record_built(
                connection, identifier, row_count=content.rows, content_digest=content.digest
            )
            recorded += 1
    return {
        "recorded": recorded,
        "already_recorded": len(done),
        "marts": {
            model: {
                "rows": states[model]["rows"],
                "silver_snapshot_ids": states[model]["silver_snapshot_ids"],
                "pipeline_versions": states[model]["pipeline_versions"],
                "partitions": {
                    partition: {"rows": content.rows, "digest": content.digest}
                    for partition, content in contents[model].items()
                },
            }
            for model in by_model
        },
    }


def record_task(
    planned: Mapping[str, Any], run_id: str | None = None, settings: Settings | None = None
) -> dict[str, Any]:
    """Task entry point: check the built marts of a run and record each built partition.

    The last task of marts_build. The record of the run says failed when a mart does not come
    from the pinned tables of the run.
    """
    settings = settings or get_settings()
    with (
        connect_ledger(autocommit=True) as connection,
        recorded_run(
            connection, ENTRY_POINT, run_id=run_id, pipeline_version=settings.pipeline_version
        ) as run,
    ):
        client = connect(settings=settings)
        try:
            result = record_run(connection, client, planned)
        finally:
            client.close()
        silver = {name: int(entry["rows"]) for name, entry in planned["tables"].items()}
        run.row_count = sum(state["rows"] for state in result["marts"].values())
        run.detail = {
            "mode": planned["mode"],
            "marts": {mart: state["rows"] for mart, state in result["marts"].items()},
            "silver": silver,
            "snapshot_ids": dict(planned["snapshot_ids"]),
            "recorded": result["recorded"],
        }
    return {
        "run_id": run_id,
        "status": "success",
        "mode": planned["mode"],
        "pipeline_version": planned["pipeline_version"],
        "match_version": planned["match_version"],
        "silver": silver,
        "created": sorted(name for name, entry in planned["tables"].items() if entry["created"]),
        **result,
    }


# --- status -------------------------------------------------------------------------------------


def status(connection: Connection, *, limit: int) -> dict[str, Any]:
    """What the next run would find, read-only: the stale partitions, the partitions which are
    set aside, and the newest watermark of each mart."""
    state = read_state(connection)
    days, stuck = fact_days(state, named=[], limit=limit)
    marts: dict[str, Any] = {}
    for mart in MARTS:
        marks = watermarks(connection, mart.name)
        newest = max(marks.values(), key=lambda mark: mark.built_at, default=None)
        entry: dict[str, Any] = {
            "group": mart.group,
            "partitions": len(marks),
            "newest_partition": max(marks, default=None),
            "last_built_at": newest.built_at if newest else None,
            "last_built_partition": newest.partition_id if newest else None,
        }
        if mart.stale_by and mart.name not in AGGREGATES:
            by_day = day_versions(state.silver, mart.stale_by)
            versions = (
                {str(month): version for month, version in month_versions(by_day).items()}
                if mart.grain == MONTH
                else {day.isoformat(): version for day, version in by_day.items()}
            )
            entry["stale"] = stale(versions, state.marks.get(mart.name, {}))
        if mart.replaced:
            entry["set_aside"] = sorted(
                partition
                for partition, count in state.open_plans.get(mart.name, {}).items()
                if count >= MAX_OPEN_PLANS
            )
        marts[mart.name] = entry
    with_build = has_daily_build(connection)
    return {
        "daily_build_recorded": with_build,
        "next_run_in_the_mode_auto": DAILY if not with_build else "by the clock of the run",
        "max_partitions": limit,
        "days_of_the_next_run": [day.isoformat() for day in days],
        "set_aside": [f"{step.model} {step.partition}" for step in stuck],
        "published_match_version": registry.published_match_version(connection),
        "marts": marts,
    }


def status_task(settings: Settings | None = None) -> dict[str, Any]:
    """Command entry point: the state of the mart build, read from the operational database."""
    settings = settings or get_settings()
    with connect_ledger(autocommit=True) as connection:
        return status(connection, limit=settings.marts_max_partitions)


# --- the builds of a range of days --------------------------------------------------------------


def builds_of_range(
    connection: Connection, first: date, last: date, *, limit: int = 6
) -> dict[str, Any]:
    """The newest builds of each partition of a partition-replaced mart which holds a day of a
    range: the days of the two facts, and the months of the events mart and of the aggregates.

    The backfill drill compares the two newest builds of each partition: equal inputs have to
    give an equal content digest (blueprint 7.7, item 6).
    """
    if first > last:
        raise ValueError(f"the range ends before it starts: {first} to {last}")
    days = [first + timedelta(days=offset) for offset in range((last - first).days + 1)]
    months = sorted({month_of(day) for day in days})
    partitions = []
    for mart in MARTS:
        if not mart.replaced:
            continue
        values = (
            [str(month) for month in months]
            if mart.grain == MONTH
            else [day.isoformat() for day in days]
        )
        for value in values:
            rows = builds_of_partition(connection, mart.name, value, limit=limit)
            partitions.append(
                {
                    "model": mart.name,
                    "partition": value,
                    "builds": [
                        {
                            "mart_build_id": row.mart_build_id,
                            "status": row.status,
                            "run_id": row.run_id,
                            "run_mode": row.run_mode,
                            "reason": row.reason,
                            "row_count": row.row_count,
                            "content_digest": row.content_digest,
                            "silver_tables": list(row.inputs.silver_tables),
                            "silver_partition_version_id": row.inputs.silver_partition_version_id,
                            "match_version": row.inputs.match_version,
                            "bridge_revision": row.inputs.bridge_revision,
                        }
                        for row in rows
                    ],
                }
            )
    return {"from": first.isoformat(), "to": last.isoformat(), "partitions": partitions}


def builds_task(first: str, last: str, limit: int = 6) -> dict[str, Any]:
    """Command entry point: the newest builds of the mart partitions of a range of days."""
    with connect_ledger(autocommit=True) as connection:
        return builds_of_range(connection, parse_day(first), parse_day(last), limit=limit)
