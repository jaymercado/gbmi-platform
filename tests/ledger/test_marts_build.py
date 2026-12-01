"""The plan and the record of a run of marts_build against the operational database (week 4
plan 3.3 and WP-09 steps 1 and 2).

ClickHouse is a stand-in here: an object which answers the statements of the two steps from
dictionaries. The end-to-end tests run the same steps with dbt and ClickHouse on the demo
stack.
"""

from __future__ import annotations

import json
import re
import zlib
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

import pytest
from typer.testing import CliRunner

from gbmi.cli import app
from gbmi.config import get_settings
from gbmi.ledger.db import Connection, connect
from gbmi.ledger.migrate import migrate
from gbmi.ops import er
from gbmi.ops import watermarks as wm
from gbmi.ops.partitions import PartitionVersion, record_versions
from gbmi.ops.watermarks import DAILY, HOURLY
from gbmi.warehouse import build
from gbmi.warehouse.marts import (
    AGGREGATES,
    ALL,
    CORE,
    CORE_TABLES,
    EVENTS,
    FACTS,
    MART,
    MARTS,
    NEWS_TABLES,
    MartBuildError,
)

from .conftest import MIGRATIONS

DOC, ORG, EVENT = "gdelt_gkg_doc", "gdelt_gkg_org", "gdelt_event"
NOV_30, DEC_01 = date(2026, 11, 30), date(2026, 12, 1)
#: The clock of the runs: the trailing three days reach both months.
CLOCK = date(2026, 12, 2)
VERSION = "test-version"
MATCH = "m0123456789ab"
ALIASES = "a20261128abc123"
BOTH_MONTHS = [202611, 202612]


@dataclass(frozen=True)
class Built:
    """One partition of a mart as a build left the partition."""

    rows: int
    snapshot: int
    version: str


@dataclass(frozen=True)
class Answer:
    result_rows: list[tuple[Any, ...]]


class Warehouse:
    """A stand-in for the ClickHouse client of the two steps."""

    def __init__(self) -> None:
        #: For each day: the sum of org_count of the pinned documents, and the rows of the
        #: pinned organisation table.
        self.documents: dict[str, int] = {}
        self.organisations: dict[str, int] = {}
        #: For each mart the built partitions.
        self.marts: dict[str, dict[str, Built]] = {}
        self.closed = 0

    def hold(self, day: date, organisations: int = 5, *, documents: int | None = None) -> None:
        """The two pinned GKG tables hold a day; the two numbers agree unless a test says more."""
        self.organisations[day.isoformat()] = organisations
        self.documents[day.isoformat()] = organisations if documents is None else documents

    def build(self, planned: Mapping[str, Any], *, rows: int = 4) -> None:
        """What dbt does: each planned partition gets rows with the provenance of the run."""
        for entry in planned["builds"]:
            mart = MART[entry["model"]]
            snapshot = int(planned["snapshot_ids"].get(mart.silver, 0)) if mart.silver else 0
            partitions = self.marts.setdefault(mart.name, {})
            if not mart.replaced:
                partitions.clear()
            partitions[entry["partition"]] = Built(rows, snapshot, planned["pipeline_version"])

    def query(self, statement: str, parameters: Mapping[str, Any] | None = None) -> Answer:
        if "system.columns" in statement:
            return Answer([("business_value",), ("_pipeline_version",)])
        relation = re.search(r"FROM `(\w+)`\.`(\w+)`", statement)
        assert relation is not None, statement
        listed = re.search(r" IN \((.*?)\)", statement)
        values = (
            None if listed is None else [value.strip(" '") for value in listed.group(1).split(",")]
        )
        if relation.group(1) == "lake":
            counted = self.documents if "sum(org_count)" in statement else self.organisations
            return Answer([(day, counted[day]) for day in values or [] if day in counted])
        table = relation.group(2)
        chosen = {
            partition: built
            for partition, built in sorted(self.marts.get(table, {}).items())
            if built.rows and (values is None or partition in values)
        }
        if " AS digest " in statement:
            return Answer(
                [
                    (partition, built.rows, digest(table, partition, built))
                    for partition, built in chosen.items()
                ]
            )
        return Answer(
            [
                (
                    sum(built.rows for built in chosen.values()),
                    sorted({built.snapshot for built in chosen.values()}),
                    sorted({built.version for built in chosen.values()}),
                )
            ]
        )

    def close(self) -> None:
        self.closed += 1


def digest(table: str, partition: str, built: Built) -> str:
    return str(zlib.crc32(f"{table} {partition} {built.rows}".encode()))


@pytest.fixture
def db(empty_db: str) -> Iterator[Connection]:
    """A database of the test alone: a plan reads every row of the source gdelt."""
    migrate(empty_db, MIGRATIONS)
    with connect(empty_db, autocommit=True) as connection:
        yield connection


@pytest.fixture
def warehouse() -> Warehouse:
    return Warehouse()


def silver(db: Connection, day: date, *tables: str) -> int:
    """A new partition version of a day for some silver tables (without a name: all three).

    Returns the highest identifier of the new versions.
    """
    record_versions(
        db,
        [
            PartitionVersion(
                feed="export" if table == EVENT else "gkg",
                table_name=table,
                slot_date=day,
                slot_hour=None,
                committed_rows=5,
                file_count=1,
                fileset_hash="f" * 32,
                content_digest="c" * 32,
                pipeline_version="test",
            )
            for table in tables or (DOC, ORG, EVENT)
        ],
        source="gdelt",
    )
    row = db.execute("SELECT max(partition_version_id) FROM ops.silver_partition").fetchone()
    assert row is not None
    return int(row[0])


def pinned(daily: bool, first: int = 100) -> dict[str, dict[str, Any]]:
    """What the pin of the lake tables of a run returns."""
    names = [*NEWS_TABLES, *(CORE_TABLES if daily else ())]
    return {
        name: {
            "table": f"lake.{name}",
            "metadata_file": f"file:///lake/{name}/metadata/{first + position}.json",
            "snapshot_id": first + position,
            "rows": 7,
            "created": False,
        }
        for position, name in enumerate(names)
    }


def plan(
    db: Connection,
    warehouse: Warehouse,
    run_id: str,
    *,
    mode: str = HOURLY,
    named: Sequence[date] = (),
    limit: int = 10,
) -> dict[str, Any]:
    return build.plan_run(
        db,
        warehouse,  # type: ignore[arg-type]
        mode=mode,
        clock=CLOCK,
        named=list(named),
        pinned=pinned(mode == DAILY),
        limit=limit,
        pipeline_version=VERSION,
        run_id=run_id,
    )


def record(db: Connection, warehouse: Warehouse, planned: Mapping[str, Any]) -> dict[str, Any]:
    return build.record_run(db, warehouse, planned)  # type: ignore[arg-type]


def models(planned: Mapping[str, Any]) -> Counter[str]:
    return Counter(entry["model"] for entry in planned["builds"])


def checks(db: Connection, check: str, run_id: str) -> list[tuple[Any, ...]]:
    return db.execute(
        "SELECT table_name, unit, status, observed_value FROM ops.dq_result "
        "WHERE gate = 'G4' AND source = 'marts' AND check_name = %s AND run_id = %s "
        "ORDER BY dq_result_id",
        (check, run_id),
    ).fetchall()


def test_a_day_is_built_once_and_a_new_silver_version_makes_exactly_the_day_stale(
    db: Connection, warehouse: Warehouse
) -> None:
    for day in (NOV_30, DEC_01):
        silver(db, day)
        warehouse.hold(day)
    newest = silver(db, DEC_01, DOC, ORG)
    before = build.status(db, limit=10)
    assert before["days_of_the_next_run"] == ["2026-11-30", "2026-12-01"]
    assert (before["daily_build_recorded"], before["next_run_in_the_mode_auto"]) == (False, DAILY)

    first = plan(db, warehouse, "run-1", mode=DAILY)

    assert first["days"] == ["2026-11-30", "2026-12-01"]
    assert first["model_partitions"] == {
        "fct_news_document": ["2026-11-30", "2026-12-01"],
        "fct_news_org_mention": ["2026-11-30", "2026-12-01"],
        EVENTS: BOTH_MONTHS,
        **dict.fromkeys(AGGREGATES, BOTH_MONTHS),
    }
    # One row for each planned partition: a mart which is rebuilt in full has the partition all.
    core = [mart.name for mart in MARTS if mart.group == CORE]
    assert models(first) == Counter(
        {
            **dict.fromkeys(core, 1),
            **dict.fromkeys(FACTS, 2),
            EVENTS: 2,
            **dict.fromkeys(AGGREGATES, 2),
            "bridge_org_company": 1,
            "dim_news_source": 1,
        }
    )
    assert first["left_out"] == {build.PIN_CONSISTENCY: [], build.PARTITION_STUCK: []}
    assert (first["match_version"], first["bridge_revision"]) == ("", 0)
    # A plan alone moves no watermark.
    assert wm.watermarks(db, FACTS[0]) == {}

    warehouse.build(first)
    recorded = record(db, warehouse, first)

    assert (recorded["recorded"], recorded["already_recorded"]) == (len(first["builds"]), 0)
    marks = wm.watermarks(db, "fct_news_org_mention")
    assert sorted(marks) == ["2026-11-30", "2026-12-01"]
    assert marks["2026-12-01"].inputs.silver_partition_version_id == newest
    assert (marks["2026-12-01"].row_count, marks["2026-12-01"].content_digest) == (
        4,
        digest("fct_news_org_mention", "2026-12-01", Built(4, 0, VERSION)),
    )
    assert set(wm.watermarks(db, "dim_company")) == {ALL}
    after = build.status(db, limit=10)
    assert (after["days_of_the_next_run"], after["daily_build_recorded"]) == ([], True)
    assert after["marts"]["fct_news_document"]["stale"] == []
    assert after["marts"]["dim_company"]["partitions"] == 1

    # Nothing is stale: the next run lists no day of a fact and no month of the events mart.
    second = plan(db, warehouse, "run-2")

    assert second["days"] == []
    assert second["model_partitions"] == {
        **{name: [] for name in FACTS},
        EVENTS: [],
        **dict.fromkeys(AGGREGATES, BOTH_MONTHS),
    }
    assert models(second) == Counter(
        {**dict.fromkeys(AGGREGATES, 2), "bridge_org_company": 1, "dim_news_source": 1}
    )
    warehouse.build(second)
    assert record(db, warehouse, second)["recorded"] == 8

    # A late file of 1 December: both GKG tables get a new version of the day.
    silver(db, DEC_01, DOC, ORG)
    third = plan(db, warehouse, "run-3")

    assert third["days"] == ["2026-12-01"]
    assert third["model_partitions"] == {
        **{name: ["2026-12-01"] for name in FACTS},
        EVENTS: [],
        **dict.fromkeys(AGGREGATES, BOTH_MONTHS),
    }


def test_one_run_takes_the_oldest_days_up_to_the_limit_and_the_next_run_the_rest(
    db: Connection, warehouse: Warehouse
) -> None:
    days = [date(2026, 11, number) for number in (30, 27, 29, 28)]
    for day in days:
        silver(db, day)
        warehouse.hold(day)

    first = plan(db, warehouse, "run-1", limit=3)
    warehouse.build(first)
    record(db, warehouse, first)
    second = plan(db, warehouse, "run-2", limit=3)

    assert first["days"] == ["2026-11-27", "2026-11-28", "2026-11-29"]
    assert second["days"] == ["2026-11-30"]


def test_an_aggregate_names_the_newest_build_of_each_fact_of_the_month(
    db: Connection, warehouse: Warehouse
) -> None:
    for day in (NOV_30, DEC_01):
        silver(db, day)
        warehouse.hold(day)
    first = plan(db, warehouse, "run-1", mode=DAILY)
    built = {
        (entry["model"], entry["partition"]): entry["mart_build_id"] for entry in first["builds"]
    }
    warehouse.build(first)
    record(db, warehouse, first)

    def other_inputs(run_id: str) -> dict[tuple[str, str], tuple[tuple[str, int], ...]]:
        return {
            (row.model, row.partition_id): row.inputs.other_inputs
            for row in wm.builds_of_run(db, run_id)
        }

    november = tuple((fact, built[(fact, "2026-11-30")]) for fact in FACTS)
    december = tuple((fact, built[(fact, "2026-12-01")]) for fact in FACTS)
    found = other_inputs("run-1")
    for aggregate in AGGREGATES:
        assert found[(aggregate, "202611")] == november
        assert found[(aggregate, "202612")] == december
    # Only an aggregate names builds of the facts.
    assert {inputs for key, inputs in found.items() if key[0] not in AGGREGATES} == {()}

    # A run without a stale day: an aggregate names the builds which the watermarks hold.
    second = plan(db, warehouse, "run-2")

    assert second["days"] == []
    assert other_inputs("run-2")[(AGGREGATES[0], "202612")] == december


def test_the_builds_which_read_the_bridge_carry_the_match_version_and_the_revision(
    db: Connection, warehouse: Warehouse
) -> None:
    er.record_alias_snapshot(
        db,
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
        db,
        er.MatchVersion(
            match_version=MATCH,
            alias_snapshot_id=ALIASES,
            inputs={"alias_snapshot_id": ALIASES},
            review_threshold=92.0,
            text_normalisation_version=1,
            er_normalisation_version=1,
            er_logic_version=1,
            pipeline_version="test",
        ),
    )
    er.publish_match_version(db, MATCH)
    er.record_publication(
        db,
        er.Publication(
            match_version=MATCH,
            bridge_revision=3,
            run_kind=er.FULL,
            read_through_version_id=0,
            units_read=1,
            strings_added=2,
            decisions={"auto_accept": 2},
            pipeline_version="test",
            decided_unit="full",
            lake_snapshot_id=41,
        ),
    )
    silver(db, DEC_01)
    warehouse.hold(DEC_01)

    planned = plan(db, warehouse, "run-1", mode=DAILY)

    assert (planned["match_version"], planned["bridge_revision"]) == (MATCH, 3)
    rows = wm.builds_of_run(db, "run-1")
    assert len(rows) == len(planned["builds"])
    for row in rows:
        expected = (MATCH, 3) if MART[row.model].reads_bridge else (None, None)
        assert (row.inputs.match_version, row.inputs.bridge_revision) == expected, row.model
        assert row.run_mode == DAILY


def test_a_partition_which_three_runs_planned_without_a_result_is_set_aside(
    db: Connection, warehouse: Warehouse
) -> None:
    silver(db, NOV_30)
    warehouse.hold(NOV_30)
    for number in (1, 2, 3):
        # A task of dbt fails: the run records nothing, for no partition of the run.
        planned = plan(db, warehouse, f"run-{number}")
        assert planned["days"] == ["2026-11-30"]
        assert planned["left_out"][build.PARTITION_STUCK] == []
    # A second try of the plan task of the third run: the task counts the two runs before.
    assert plan(db, warehouse, "run-3")["days"] == ["2026-11-30"]

    fourth = plan(db, warehouse, "run-4")

    months = [f"{aggregate} {month}" for aggregate in AGGREGATES for month in BOTH_MONTHS]
    assert fourth["days"] == []
    assert fourth["left_out"][build.PARTITION_STUCK] == [
        "fct_news_document 2026-11-30",
        "fct_news_org_mention 2026-11-30",
        f"{EVENTS} 202611",
        *months,
    ]
    # The marts which are rebuilt in full are never set aside.
    assert models(fourth) == Counter({"bridge_org_company": 1, "dim_news_source": 1})
    assert all(partitions == [] for partitions in fourth["model_partitions"].values())
    found = checks(db, build.PARTITION_STUCK, "run-4")
    assert [f"{row[0]} {row[1]}" for row in found] == fourth["left_out"][build.PARTITION_STUCK]
    assert {row[2:] for row in found} == {("failed", 3.0)}
    assert checks(db, build.PARTITION_STUCK, "run-3") == []
    status = build.status(db, limit=10)
    assert status["set_aside"] == [
        "fct_news_document 2026-11-30",
        "fct_news_org_mention 2026-11-30",
    ]
    assert status["days_of_the_next_run"] == []
    assert status["marts"][EVENTS]["set_aside"] == ["202611"]
    assert status["marts"][AGGREGATES[0]]["set_aside"] == ["202611", "202612"]

    # A run which names the day builds each partition which holds the day: the day of the two
    # facts, and the month of the events mart and of the aggregates.
    fifth = plan(db, warehouse, "run-5", named=[NOV_30])

    assert fifth["days"] == ["2026-11-30"]
    assert fifth["model_partitions"] == {
        **{name: ["2026-11-30"] for name in FACTS},
        EVENTS: [202611],
        **{name: [202611] for name in AGGREGATES},
    }
    # The other month was planned by the three runs too, and holds no named day.
    december = [f"{aggregate} 202612" for aggregate in AGGREGATES]
    assert fifth["left_out"][build.PARTITION_STUCK] == december
    reasons = {(row.model, row.partition_id): row.reason for row in wm.builds_of_run(db, "run-5")}
    assert reasons[("fct_news_document", "2026-11-30")] == build.NAMED
    assert reasons[(EVENTS, "202611")] == build.NAMED
    assert reasons[(AGGREGATES[0], "202611")] == build.NAMED
    warehouse.build(fifth)
    record(db, warehouse, fifth)

    # With a result the count starts again: the next run plans the month by itself.
    sixth = plan(db, warehouse, "run-6")

    assert sixth["left_out"][build.PARTITION_STUCK] == december
    assert sixth["model_partitions"][AGGREGATES[0]] == [202611]
    # A run which names a day of the other month ends the rest.
    seventh = plan(db, warehouse, "run-7", named=[DEC_01])
    warehouse.build(seventh)
    record(db, warehouse, seventh)

    assert seventh["left_out"][build.PARTITION_STUCK] == []
    assert plan(db, warehouse, "run-8")["left_out"][build.PARTITION_STUCK] == []
    assert build.status(db, limit=10)["marts"][AGGREGATES[0]]["set_aside"] == []


def test_a_day_whose_two_pinned_tables_do_not_agree_is_left_out_until_the_tables_agree(
    db: Connection, warehouse: Warehouse
) -> None:
    silver(db, NOV_30)
    warehouse.hold(NOV_30)
    # A silver build stopped between the two commits of 1 December (finding F9 of the week 4
    # plan): the documents count 9 organisations, and the organisation table holds 5 rows.
    silver(db, DEC_01, DOC, EVENT)
    warehouse.hold(DEC_01, 5, documents=9)

    first = plan(db, warehouse, "run-1")

    assert first["days"] == ["2026-11-30"]
    assert first["left_out"][build.PIN_CONSISTENCY] == ["2026-12-01"]
    assert first["model_partitions"]["fct_news_document"] == ["2026-11-30"]
    assert first["model_partitions"]["fct_news_org_mention"] == ["2026-11-30"]
    assert checks(db, build.PIN_CONSISTENCY, "run-1") == [
        (ORG, "2026-11-30", "passed", 0.0),
        (ORG, "2026-12-01", "failed", 4.0),
    ]
    detail = db.execute(
        "SELECT detail FROM ops.dq_result WHERE check_name = %s AND unit = '2026-12-01'",
        (build.PIN_CONSISTENCY,),
    ).fetchone()
    assert detail == ({"sum_of_org_count": 9, "rows": 5},)
    warehouse.build(first)
    record(db, warehouse, first)
    # A day which is left out has no planned row: the day is not counted as a failed build.
    assert wm.open_plans(db, "fct_news_document") == {}

    # The second commit arrives: the next plan takes the day.
    silver(db, DEC_01, ORG)
    warehouse.hold(DEC_01, 9)
    second = plan(db, warehouse, "run-2")

    assert second["days"] == ["2026-12-01"]
    assert second["left_out"][build.PIN_CONSISTENCY] == []
    assert checks(db, build.PIN_CONSISTENCY, "run-2") == [(ORG, "2026-12-01", "passed", 0.0)]


def test_a_mart_from_another_snapshot_fails_the_record_and_moves_no_watermark(
    db: Connection, warehouse: Warehouse
) -> None:
    silver(db, DEC_01)
    warehouse.hold(DEC_01)
    planned = plan(db, warehouse, "run-1", mode=DAILY)
    warehouse.build(planned)
    warehouse.marts["dim_company"][ALL] = Built(4, 999, VERSION)

    with pytest.raises(MartBuildError, match=r"dim_company was built from the snapshots \[999\]"):
        record(db, warehouse, planned)

    assert {row.status for row in wm.builds_of_run(db, "run-1")} == {wm.PLANNED}
    assert wm.watermarks(db, "fct_news_document") == {}
    assert wm.has_daily_build(db) is False

    # The build is repaired: the same plan is recorded.
    warehouse.build(planned)
    assert record(db, warehouse, planned)["recorded"] == len(planned["builds"])
    assert wm.has_daily_build(db) is True


def test_a_second_record_of_a_run_adds_nothing(db: Connection, warehouse: Warehouse) -> None:
    silver(db, DEC_01)
    warehouse.hold(DEC_01)
    planned = plan(db, warehouse, "run-1", mode=DAILY)
    warehouse.build(planned)

    first = record(db, warehouse, planned)
    marks = wm.watermarks(db, "fct_news_document")
    second = record(db, warehouse, planned)

    assert (second["recorded"], second["already_recorded"]) == (0, first["recorded"])
    assert second["marts"] == first["marts"]
    assert wm.watermarks(db, "fct_news_document") == marks


def test_a_built_partition_without_a_row_is_recorded_with_the_digest_of_an_empty_partition(
    db: Connection, warehouse: Warehouse
) -> None:
    # A run names a day which silver does not hold: both pinned tables count zero.
    planned = plan(db, warehouse, "run-1", named=[DEC_01])
    warehouse.build(planned, rows=0)

    recorded = record(db, warehouse, planned)

    assert planned["days"] == ["2026-12-01"]
    assert recorded["marts"]["fct_news_document"] == {
        "rows": 0,
        "silver_snapshot_ids": [],
        "pipeline_versions": [],
        "partitions": {"2026-12-01": {"rows": 0, "digest": "0"}},
    }
    mark = wm.watermarks(db, "fct_news_document")["2026-12-01"]
    assert (mark.row_count, mark.content_digest) == (0, "0")
    assert mark.inputs.silver_partition_version_id is None
    # Silver gets the day later: the day is stale then.
    silver(db, DEC_01)
    warehouse.hold(DEC_01)
    assert plan(db, warehouse, "run-2")["days"] == ["2026-12-01"]


def test_the_two_task_entry_points_choose_the_path_and_write_a_run_record(
    stack: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = Warehouse()
    pins: list[list[str]] = []

    def pin(
        client: object, catalog: object, namespace: str, names: Sequence[str], **options: object
    ) -> dict[str, dict[str, Any]]:
        pins.append(list(names))
        return pinned(len(names) > len(NEWS_TABLES))

    monkeypatch.setattr(build, "connect", lambda settings: warehouse)
    monkeypatch.setattr(build, "pin_silver_tables", pin)
    clock = "2026-12-02T00:00:00+00:00"

    # No daily build is recorded: the run of 16:40 takes the daily path (change C41).
    first = build.plan_task(logical_date="2026-12-01T16:40:00+00:00", as_of=clock, run_id="run-1")

    assert (first["mode"], first["as_of"]) == (DAILY, "2026-12-02")
    assert pins == [[*NEWS_TABLES, *CORE_TABLES]]
    assert build.status_task()["daily_build_recorded"] is False
    warehouse.build(first)
    result = build.record_task(first, run_id="run-1")

    assert (result["status"], result["mode"], result["recorded"]) == (
        "success",
        DAILY,
        len(first["builds"]),
    )
    assert result["silver"] == dict.fromkeys([*NEWS_TABLES, *CORE_TABLES], 7)
    assert result["created"] == []
    # With a daily build the run of 17:40 takes the hourly path, and the run of 07:00 the daily.
    second = build.plan_task(logical_date="2026-12-01T17:40:00+00:00", as_of=clock, run_id="run-2")
    third = build.plan_task(
        partitions=["2026-12-01"], logical_date="2026-12-02T07:00:00+00:00", run_id="run-3"
    )

    assert (second["mode"], third["mode"]) == (HOURLY, DAILY)
    assert pins[1:] == [list(NEWS_TABLES), [*NEWS_TABLES, *CORE_TABLES]]
    assert third["days"] == ["2026-12-01"]
    warehouse.build(third)
    warehouse.marts["fct_filing"][ALL] = Built(4, 1, "another-version")
    with pytest.raises(MartBuildError, match="fct_filing"):
        build.record_task(third, run_id="run-3")
    with pytest.raises(build.PlanError, match="the mode of a run"):
        build.plan_task(mode="weekly", run_id="run-4")

    with connect(stack, autocommit=True) as connection:
        runs = connection.execute(
            "SELECT entry_point, run_id, status, detail ->> 'mode' FROM ops.pipeline_run "
            "WHERE entry_point LIKE 'marts.%' ORDER BY started_at"
        ).fetchall()
    assert runs == [
        (build.PLAN_ENTRY_POINT, "run-1", "success", DAILY),
        (build.ENTRY_POINT, "run-1", "success", DAILY),
        (build.PLAN_ENTRY_POINT, "run-2", "success", HOURLY),
        (build.PLAN_ENTRY_POINT, "run-3", "success", DAILY),
        (build.ENTRY_POINT, "run-3", "failed", None),
        (build.PLAN_ENTRY_POINT, "run-4", "failed", None),
    ]
    # Each step closes its connection to ClickHouse, also after a failure.
    assert warehouse.closed == 5


def test_the_command_marts_status_prints_the_state_and_changes_nothing(stack: str) -> None:
    result = CliRunner().invoke(app, ["marts", "status"])

    assert result.exit_code == 0, result.output
    status = json.loads(result.stdout)
    assert (status["daily_build_recorded"], status["next_run_in_the_mode_auto"]) == (False, DAILY)
    assert (status["days_of_the_next_run"], status["set_aside"]) == ([], [])
    assert status["max_partitions"] == 10
    assert sorted(status["marts"]) == sorted(mart.name for mart in MARTS)
    assert status["marts"]["fct_news_document"] == {
        "group": "news",
        "partitions": 0,
        "newest_partition": None,
        "last_built_at": None,
        "last_built_partition": None,
        "stale": [],
        "set_aside": [],
    }
    with connect(stack, autocommit=True) as connection:
        written = connection.execute(
            "SELECT (SELECT count(*) FROM ops.mart_build), (SELECT count(*) FROM ops.pipeline_run)"
        ).fetchone()
    assert written == (0, 0)


def test_the_command_marts_status_names_a_missing_connection(
    stack: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GBMI_PG_DSN")
    get_settings.cache_clear()

    result = CliRunner().invoke(app, ["marts", "status"])

    assert result.exit_code != 0
    assert "gbmi marts status: GBMI_PG_DSN is not set" in result.output
