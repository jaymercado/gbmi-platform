"""Spike SK3, part A - the incremental contract (week 1 plan, WP-08; risk R2).

Can a partition-replaced mart be rebuilt idempotently, one partition at a time? Six tests,
T1 to T6, run against a real ClickHouse for a model partitioned by day and one partitioned by
month, over a source of three days in two months.

Two strategies are exercised:

* ``custom`` - the ``partition_replace`` materialisation in ``dbt/macros/materializations``.
  All six tests must pass; this is the permanent build-twice test of blueprint 7.7, item 6.
* ``stock`` - the adapter's own ``insert_overwrite`` strategy. It replaces only the partitions
  present in the new data, so T4 is a strict expected failure: if a later adapter release
  empties a partition whose rebuild returns no rows, that test passes and the suite fails.

A second part holds the rules of the week 4 plan (3.3): one list of partitions for each model
in the variable ``model_partitions``, a first build which takes the list, and a data test which
reads the partitions of the run.

The tests need ClickHouse and the dbt environment: ``make integration`` locally, the ``dbt``
workflow in CI.
"""

from __future__ import annotations

import json
import os
import subprocess
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[3]
PROJECT_DIR = Path(__file__).resolve().parent / "project"
PROFILES_DIR = REPO_ROOT / "dbt" / "profiles"

OCT_30 = date(2026, 10, 30)
OCT_31 = date(2026, 10, 31)
NOV_01 = date(2026, 11, 1)

#: The privileges of the dbt_rw role (db/clickhouse/init/02_roles.sql), on one database.
DBT_RW = (
    "SELECT, INSERT, ALTER, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY, DROP TABLE, DROP VIEW, "
    "DROP DICTIONARY, TRUNCATE, OPTIMIZE, SHOW, CREATE DATABASE"
)
#: The same without ALTER: REPLACE PARTITION needs ALTER DELETE, so the swap step fails.
NO_ALTER = (
    "SELECT, INSERT, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY, DROP TABLE, DROP VIEW, "
    "DROP DICTIONARY, TRUNCATE, SHOW, CREATE DATABASE"
)


@dataclass(frozen=True)
class Grain:
    """How a model is partitioned and how its partitions are named for dbt and ClickHouse."""

    name: str

    def value(self, day: date) -> str | int:
        """The partition value passed to dbt in the ``partitions`` variable."""
        return day.isoformat() if self.name == "day" else day.year * 100 + day.month

    def partition_id(self, day: date) -> str:
        """The ClickHouse partition id of the partition that holds ``day``.

        ``slot_date`` is a Date32, as Iceberg dates are in ClickHouse, and the partition id of a
        Date32 is its day number since 1970 (20756 for 2026-10-30), not YYYYMMDD as for a Date.
        """
        if self.name == "day":
            return str((day - date(1970, 1, 1)).days)
        return day.strftime("%Y%m")

    def predicate(self, days: Sequence[date]) -> str:
        """A condition on the source rows which is true for the partitions of the days."""
        if self.name == "day":
            return "slot_date IN (" + ", ".join(f"'{day.isoformat()}'" for day in days) + ")"
        months = sorted({day.year * 100 + day.month for day in days})
        return "toYYYYMM(slot_date) IN (" + ", ".join(str(month) for month in months) + ")"


def dbt_executable() -> str:
    for candidate in (
        os.environ.get("DBT_EXECUTABLE"),
        "/opt/venvs/dbt/bin/dbt",
        str(REPO_ROOT / "dbt" / ".venv" / "bin" / "dbt"),
    ):
        if candidate and Path(candidate).exists():
            return candidate
    pytest.skip("no dbt executable: run make setup, or use make integration")


@dataclass
class Sk3:
    """One test case: a database, a source table, a model and the means to run dbt on it."""

    admin: Client
    database: str
    model: str
    grain: Grain
    host: str
    port: str
    users: dict[str, str]
    work_dir: Path

    # --- source -------------------------------------------------------------------------

    def load_source(self, rows: list[tuple[date, int, str, float]]) -> None:
        self.admin.command(f"TRUNCATE TABLE {self.database}.source_events")
        if rows:
            self.admin.insert(
                f"{self.database}.source_events",
                rows,
                column_names=["slot_date", "id", "category", "amount"],
            )

    def expected(self, where: str = "1 = 1") -> list[tuple[Any, ...]]:
        """What the model should hold, computed straight from the source."""
        return self.admin.query(
            f"SELECT slot_date, category, count(), round(sum(amount), 6), max(id) "
            f"FROM {self.database}.source_events WHERE {where} GROUP BY slot_date, category "
            f"ORDER BY slot_date, category"
        ).result_rows

    # --- model --------------------------------------------------------------------------

    def rows(self, where: str = "1 = 1") -> list[tuple[Any, ...]]:
        return self.admin.query(
            f"SELECT slot_date, category, events, round(amount, 6), max_id "
            f"FROM {self.database}.{self.model} WHERE {where} ORDER BY slot_date, category"
        ).result_rows

    def partitions(self) -> dict[str, tuple[int, int]]:
        """Row count and checksum of every partition of the model."""
        result = self.admin.query(
            f"SELECT _partition_id, count(), "
            f"sum(cityHash64(slot_date, category, events, round(amount, 6), max_id)) "
            f"FROM {self.database}.{self.model} GROUP BY _partition_id ORDER BY _partition_id"
        ).result_rows
        return {row[0]: (row[1], row[2]) for row in result}

    def exists(self) -> bool:
        result = self.admin.query(
            "SELECT count() FROM system.tables WHERE database = %(database)s AND name = %(name)s",
            parameters={"database": self.database, "name": self.model},
        ).result_rows
        return bool(result[0][0])

    def entry(self, days: Sequence[date]) -> dict[str, Any]:
        """The variable model_partitions with one entry: the partitions of the days."""
        return {"model_partitions": {self.model: self.values(days)}}

    def values(self, days: Sequence[date]) -> list[str | int]:
        return sorted({self.grain.value(day) for day in days}, key=str)

    def inserts(self, table_prefix: str) -> int:
        """The finished inserts into the tables of the case whose names start with the prefix."""
        self.admin.command("SYSTEM FLUSH LOGS")
        result = self.admin.query(
            "SELECT count() FROM system.query_log "
            "WHERE type = 'QueryFinish' AND query_kind = 'Insert' "
            "AND arrayExists(name -> startsWith(name, %(prefix)s), tables)",
            parameters={"prefix": f"{self.database}.{table_prefix}"},
        ).result_rows
        return int(result[0][0])

    def staging_tables(self) -> list[str]:
        result = self.admin.query(
            "SELECT name FROM system.tables "
            "WHERE database = %(database)s AND name LIKE %(pattern)s",
            parameters={"database": self.database, "pattern": f"{self.model}__dbt_new_data%"},
        ).result_rows
        return [row[0] for row in result]

    # --- dbt ----------------------------------------------------------------------------

    def run(
        self,
        partitions: list[date] | None = None,
        *,
        full_refresh: bool = False,
        user: str = "rw",
        check: bool = True,
        extra: dict[str, Any] | None = None,
        select: Sequence[str] | None = None,
        verb: str = "run",
    ) -> subprocess.CompletedProcess[str]:
        """Run dbt for the model. ``partitions`` becomes the variable of the same name;
        ``extra`` holds more variables, ``select`` other nodes than the model."""
        variables: dict[str, Any] = {"sk3_database": self.database, **(extra or {})}
        if partitions is not None:
            variables["partitions"] = self.values(partitions)
        command = [
            dbt_executable(), verb,
            "--project-dir", str(PROJECT_DIR),
            "--profiles-dir", str(PROFILES_DIR),
            "--select", *(select or [self.model]),
            "--vars", json.dumps(variables),
        ]  # fmt: skip
        if full_refresh:
            command.append("--full-refresh")
        environment = {
            **os.environ,
            "DBT_CH_HOST": self.host,
            "DBT_CH_PORT": self.port,
            "DBT_CH_USER": f"{self.database}_{user}",
            "DBT_CH_PASSWORD": self.users[user],
            "DBT_CH_SCHEMA": self.database,
            "DBT_TARGET_PATH": str(self.work_dir / "target"),
            "DBT_LOG_PATH": str(self.work_dir / "logs"),
        }
        result = subprocess.run(
            command, env=environment, capture_output=True, text=True, check=False
        )
        if check and result.returncode != 0:
            pytest.fail(f"dbt run failed:\n{result.stdout[-3000:]}\n{result.stderr[-1000:]}")
        return result


SOURCE_ROWS: list[tuple[date, int, str, float]] = [
    (OCT_30, 1, "a", 1.5), (OCT_30, 2, "a", 2.5), (OCT_30, 3, "b", 4.0),
    (OCT_31, 4, "a", 8.0), (OCT_31, 5, "c", 16.25),
    (NOV_01, 6, "b", 32.0), (NOV_01, 7, "b", 64.5), (NOV_01, 8, "c", 128.0),
]  # fmt: skip


@pytest.fixture(params=["day", "month"])
def grain(request: pytest.FixtureRequest) -> Grain:
    return Grain(request.param)


@pytest.fixture
def make_case(clickhouse_admin: Client, grain: Grain, tmp_path: Path) -> Iterator[Any]:
    """Factory for a test case with its own database and two users (with and without ALTER)."""
    host = os.environ.get("DBT_CH_HOST", "localhost")
    port = os.environ.get("DBT_CH_PORT", "8123")
    created: list[str] = []

    def build(strategy: str) -> Sk3:
        database = f"sk3_{uuid.uuid4().hex[:10]}"
        created.append(database)
        users = {"rw": uuid.uuid4().hex, "noalter": uuid.uuid4().hex}
        clickhouse_admin.command(f"CREATE DATABASE {database}")
        clickhouse_admin.command(
            f"CREATE TABLE {database}.source_events "
            f"(slot_date Date32, id UInt64, category String, amount Float64) "
            f"ENGINE = MergeTree ORDER BY (slot_date, id)"
        )
        for user, privileges in (("rw", DBT_RW), ("noalter", NO_ALTER)):
            name = f"{database}_{user}"
            clickhouse_admin.command(
                f"CREATE USER {name} IDENTIFIED WITH sha256_password BY %(password)s",
                parameters={"password": users[user]},
            )
            clickhouse_admin.command(f"GRANT {privileges} ON {database}.* TO {name}")
        case = Sk3(
            admin=clickhouse_admin,
            database=database,
            model=f"sk3_{strategy}_by_{grain.name}",
            grain=grain,
            host=host,
            port=port,
            users=users,
            work_dir=tmp_path,
        )
        case.load_source(SOURCE_ROWS)
        return case

    try:
        yield build
    finally:
        for database in created:
            clickhouse_admin.command(f"DROP DATABASE IF EXISTS {database}")
            for user in ("rw", "noalter"):
                clickhouse_admin.command(f"DROP USER IF EXISTS {database}_{user}")


@pytest.fixture
def custom(make_case: Any) -> Sk3:
    return make_case("custom")


@pytest.fixture
def stock(make_case: Any) -> Sk3:
    return make_case("stock")


@pytest.fixture
def two_filters(make_case: Any) -> Sk3:
    return make_case("twofilters")


# --- The partition_replace materialisation: all six must pass ---------------------------------


def test_t1_first_build_creates_every_partition(custom: Sk3) -> None:
    custom.run()

    assert custom.rows() == custom.expected()
    assert set(custom.partitions()) == {
        custom.grain.partition_id(day) for day in (OCT_30, OCT_31, NOV_01)
    }


def test_t2_identical_rebuild_changes_nothing(custom: Sk3) -> None:
    custom.run()
    first = custom.partitions()

    custom.run([OCT_30, OCT_31, NOV_01])
    second = custom.partitions()
    custom.run([NOV_01])

    # Same count and checksum per partition, and no duplicated grain.
    assert second == first
    assert custom.partitions() == first
    rows = custom.rows()
    assert rows == custom.expected()
    assert len({(row[0], row[1]) for row in rows}) == len(rows)


def test_t3_only_the_requested_partition_changes(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    requested = custom.grain.partition_id(NOV_01)
    not_requested = custom.grain.partition_id(OCT_30)

    # The input changes in two partitions; only one of them is requested.
    changed = [
        (day, i, cat, amount * 3 if day in (NOV_01, OCT_30) else amount)
        for day, i, cat, amount in SOURCE_ROWS
    ]
    custom.load_source([*changed, (NOV_01, 9, "z", 1.0)])
    custom.run([NOV_01])
    after = custom.partitions()

    assert after[requested] != before[requested]
    assert custom.rows("slot_date = '2026-11-01'") == custom.expected("slot_date = '2026-11-01'")
    # The partition nobody asked for keeps its old rows, although its input changed too.
    assert after[not_requested] == before[not_requested]
    assert {key: value for key, value in after.items() if key != requested} == {
        key: value for key, value in before.items() if key != requested
    }


def test_t4_partition_whose_input_became_empty_ends_empty(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    emptied = custom.grain.partition_id(NOV_01)

    custom.load_source([row for row in SOURCE_ROWS if row[0] != NOV_01])
    custom.run([NOV_01])
    after = custom.partitions()

    assert emptied not in after
    assert custom.rows("slot_date = '2026-11-01'") == []
    assert after == {key: value for key, value in before.items() if key != emptied}
    assert custom.staging_tables() == []


def test_t5_failed_replace_leaves_the_target_unchanged(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    custom.load_source([(day, i, cat, amount + 100) for day, i, cat, amount in SOURCE_ROWS])

    # A user without ALTER can build the staging table but cannot replace the partition.
    failed = custom.run([NOV_01], user="noalter", check=False)

    assert failed.returncode != 0
    assert "ACCESS_DENIED" in failed.stdout or "Not enough privileges" in failed.stdout
    assert custom.partitions() == before
    # The staging table of the failed run is left behind, under a name with its invocation id.
    left_over = custom.staging_tables()
    assert len(left_over) == 1

    # The next normal run is not disturbed by it and gives the correct result.
    custom.run([NOV_01])
    assert custom.rows("slot_date = '2026-11-01'") == custom.expected("slot_date = '2026-11-01'")
    assert custom.staging_tables() == left_over


def test_t6_full_refresh_equals_the_incremental_result(custom: Sk3) -> None:
    custom.run()
    custom.load_source([(day, i, cat, amount * 2) for day, i, cat, amount in SOURCE_ROWS])
    custom.run([OCT_30, OCT_31, NOV_01])
    incremental = (custom.rows(), custom.partitions())

    custom.run(full_refresh=True)

    assert (custom.rows(), custom.partitions()) == incremental
    assert custom.rows() == custom.expected()


def test_model_that_ignores_the_requested_partitions_is_refused(make_case: Any) -> None:
    """Without this guard, a model with no partition filter would replace every partition."""
    unfiltered: Sk3 = make_case("unfiltered")
    unfiltered.run()
    before = unfiltered.partitions()
    unfiltered.load_source([(day, i, cat, amount + 1) for day, i, cat, amount in SOURCE_ROWS])

    result = unfiltered.run([OCT_30], check=False)

    assert result.returncode != 0
    assert "outside the requested" in result.stdout
    assert unfiltered.partitions() == before
    assert unfiltered.staging_tables() == []


def test_partition_run_without_partitions_is_an_error(custom: Sk3) -> None:
    custom.run()

    result = custom.run(check=False)

    assert result.returncode != 0
    assert "needs the partitions to replace" in result.stdout


def test_empty_partition_list_is_a_no_op(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    custom.load_source([(day, i, cat, amount + 1) for day, i, cat, amount in SOURCE_ROWS])

    custom.run([])

    assert custom.partitions() == before


# --- One list for each model, and the first build with a list (week 4 plan 3.3) ---------------


def tripled() -> list[tuple[date, int, str, float]]:
    """The source rows with another amount in every partition."""
    return [(day, i, cat, amount * 3) for day, i, cat, amount in SOURCE_ROWS]


def test_first_build_with_a_list_holds_the_listed_partitions_only(custom: Sk3) -> None:
    custom.run([OCT_30])

    assert set(custom.partitions()) == {custom.grain.partition_id(OCT_30)}
    assert custom.rows() == custom.expected(custom.grain.predicate([OCT_30]))
    assert custom.rows()

    # The next run builds the other partitions, and the table is complete.
    custom.run([OCT_31, NOV_01])
    assert custom.rows() == custom.expected()


def test_first_build_with_an_empty_list_creates_an_empty_table(custom: Sk3) -> None:
    custom.run([])

    assert custom.exists()
    assert custom.rows() == []

    custom.run([OCT_30, OCT_31, NOV_01])
    assert custom.rows() == custom.expected()


def test_first_build_with_a_list_and_a_full_refresh_builds_every_partition(custom: Sk3) -> None:
    custom.run([NOV_01], full_refresh=True)

    assert custom.rows() == custom.expected()


def test_first_build_of_a_model_that_ignores_the_list_is_refused(make_case: Any) -> None:
    unfiltered: Sk3 = make_case("unfiltered")

    result = unfiltered.run([OCT_30], check=False)

    assert result.returncode != 0
    assert "outside the requested" in result.stdout
    # No table stays: the next run is a first build again.
    assert not unfiltered.exists()


def test_the_entry_of_a_model_comes_before_the_list_of_the_run(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    in_entry, in_list = (custom.grain.partition_id(day) for day in (NOV_01, OCT_30))
    custom.load_source(tripled())

    custom.run([OCT_30], extra=custom.entry([NOV_01]))
    after = custom.partitions()

    assert after[in_entry] != before[in_entry]
    assert custom.rows(custom.grain.predicate([NOV_01])) == custom.expected(
        custom.grain.predicate([NOV_01])
    )
    assert {key: value for key, value in after.items() if key != in_entry} == {
        key: value for key, value in before.items() if key != in_entry
    }
    assert after[in_list] == before[in_list]


def test_a_model_without_an_entry_takes_the_list_of_the_run(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    in_list = custom.grain.partition_id(OCT_30)
    custom.load_source(tripled())

    # The mapping names another model only: the variable partitions decides.
    custom.run([OCT_30], extra={"model_partitions": {"another_model": custom.values([NOV_01])}})
    after = custom.partitions()

    assert after[in_list] != before[in_list]
    assert {key: value for key, value in after.items() if key != in_list} == {
        key: value for key, value in before.items() if key != in_list
    }


def test_a_model_without_an_entry_and_without_a_list_is_an_error(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    custom.load_source(tripled())

    result = custom.run(
        extra={"model_partitions": {"another_model": custom.values([NOV_01])}}, check=False
    )

    assert result.returncode != 0
    assert "needs the partitions to replace" in result.stdout
    assert custom.partitions() == before


def test_the_mapping_may_arrive_as_a_json_text(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    requested = custom.grain.partition_id(NOV_01)
    custom.load_source(tripled())

    custom.run(extra={"model_partitions": json.dumps(custom.entry([NOV_01])["model_partitions"])})
    after = custom.partitions()

    assert after[requested] != before[requested]
    assert {key: value for key, value in after.items() if key != requested} == {
        key: value for key, value in before.items() if key != requested
    }


def test_an_entry_which_is_no_list_stops_the_build(custom: Sk3) -> None:
    custom.run()
    before = custom.partitions()
    custom.load_source(tripled())

    # One value in place of a list of values.
    result = custom.run(
        extra={"model_partitions": {custom.model: custom.grain.value(NOV_01)}}, check=False
    )

    assert result.returncode != 0
    assert f"model_partitions.{custom.model}" in result.stdout
    assert custom.partitions() == before


def test_each_model_takes_its_own_list_in_one_run(make_case: Any) -> None:
    first: Sk3 = make_case("custom")
    other = Grain("month" if first.grain.name == "day" else "day")
    second = replace(first, model=f"sk3_custom_by_{other.name}", grain=other)
    both = [first.model, second.model]
    first.run(select=both)
    before = (first.partitions(), second.partitions())
    first.load_source(tripled())

    # One dbt run, two models, two lists.
    lists = {first.model: first.values([OCT_30]), second.model: second.values([NOV_01])}
    first.run(select=both, extra={"model_partitions": lists})

    for case, day, old in ((first, OCT_30, before[0]), (second, NOV_01, before[1])):
        requested = case.grain.partition_id(day)
        new = case.partitions()
        assert new[requested] != old[requested], case.model
        assert case.rows(case.grain.predicate([day])) == case.expected(
            case.grain.predicate([day])
        ), case.model
        assert {key: value for key, value in new.items() if key != requested} == {
            key: value for key, value in old.items() if key != requested
        }, case.model


def test_a_data_test_reads_the_partitions_of_the_run(custom: Sk3) -> None:
    custom.load_source([*SOURCE_ROWS, (OCT_30, 9, "marked", 1.0)])
    custom.run()
    data_test = [f"{custom.model}_holds_no_marked_row"]

    def passes(partitions: list[date] | None = None, extra: dict[str, Any] | None = None) -> bool:
        result = custom.run(partitions, extra=extra, select=data_test, verb="test", check=False)
        assert "1 of 1" in result.stdout, result.stdout[-2000:]
        return result.returncode == 0

    # The marked row lies outside the partitions of the run, then inside.
    assert passes(extra=custom.entry([NOV_01]))
    assert not passes(extra=custom.entry([OCT_30]))
    # The variable partitions is read in the same way.
    assert passes([NOV_01])
    assert not passes([OCT_30])
    # A run without a list tests the whole model.
    assert not passes()


# --- The adapter's insert_overwrite: why it was not adopted -----------------------------------


# --- One statement builds one partition (week 4 plan 3.5, change C67) --------------------------


def test_a_run_builds_each_listed_partition_with_one_statement(custom: Sk3) -> None:
    custom.run()
    custom.load_source([*SOURCE_ROWS, (OCT_30, 9, "d", 256.0), (NOV_01, 10, "d", 512.0)])
    staging = f"{custom.model}__dbt_new_data"
    before = custom.inserts(staging)

    custom.run([OCT_30, NOV_01])

    # Two partitions for both grains: two days, and the two months of the days.
    assert custom.inserts(staging) - before == 2
    assert custom.rows() == custom.expected()
    assert custom.staging_tables() == []


def test_a_run_of_one_partition_is_one_statement(custom: Sk3) -> None:
    custom.run()
    staging = f"{custom.model}__dbt_new_data"
    before = custom.inserts(staging)

    custom.run([NOV_01])

    assert custom.inserts(staging) - before == 1
    assert custom.rows() == custom.expected()


def test_a_partition_which_the_list_names_twice_is_built_once(custom: Sk3) -> None:
    # Found by the second review of week 4: two inserts of one partition doubled its rows.
    custom.run()
    staging = f"{custom.model}__dbt_new_data"
    before = custom.inserts(staging)
    first, second = custom.grain.value(OCT_30), custom.grain.value(NOV_01)

    custom.run(extra={"model_partitions": {custom.model: [first, second, first]}})

    assert custom.inserts(staging) - before == 2
    assert custom.rows() == custom.expected()


def test_a_first_build_with_a_list_builds_each_partition_with_one_statement(custom: Sk3) -> None:
    listed = [OCT_30, NOV_01]

    custom.run(extra=custom.entry(listed))

    # A first build writes into the table of the model: no staging table exists.
    assert custom.inserts(custom.model) == 2
    assert custom.rows() == custom.expected(custom.grain.predicate(listed))


def test_a_model_with_two_filters_builds_one_partition_with_one_statement(two_filters: Sk3) -> None:
    two_filters.run()
    two_filters.load_source([*SOURCE_ROWS, (OCT_30, 9, "d", 256.0), (NOV_01, 10, "d", 512.0)])
    staging = f"{two_filters.model}__dbt_new_data"
    before = two_filters.inserts(staging)

    two_filters.run([OCT_30, NOV_01])

    # Both filters of a statement name the same partition: a statement with the list in one
    # filter and one partition in the other would lose the rows of the other partition.
    assert two_filters.inserts(staging) - before == 2
    assert two_filters.rows() == two_filters.expected()


def test_stock_t1_to_t3_pass(stock: Sk3) -> None:
    stock.run()
    first = stock.partitions()
    assert stock.rows() == stock.expected()

    stock.run([OCT_30, OCT_31, NOV_01])
    assert stock.partitions() == first

    stock.load_source([*SOURCE_ROWS, (NOV_01, 9, "z", 1.0)])
    stock.run([NOV_01])
    assert stock.rows() == stock.expected()


@pytest.mark.xfail(
    strict=True,
    reason="dbt-clickhouse 1.10.4 insert_overwrite replaces only the partitions present in the new "
    "data, so a partition whose rebuild returns no rows keeps its old rows (finding F4)",
)
def test_stock_t4_partition_whose_input_became_empty_ends_empty(stock: Sk3) -> None:
    stock.run()
    stock.load_source([row for row in SOURCE_ROWS if row[0] != NOV_01])

    stock.run([NOV_01])

    assert stock.rows("slot_date = '2026-11-01'") == []
