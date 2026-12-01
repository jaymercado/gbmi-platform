"""One build of the alias dictionary on a lake and a database (week 4 plan, WP-03 step 7).

The fixture ``stack`` gives a database of its own and a lake in a temporary directory. A test
writes the two SEC tables which the build reads, and a folder with the curated seed.
"""

from __future__ import annotations

import csv
import functools
import json
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from typer.testing import CliRunner

from gbmi.cli import app
from gbmi.config import get_settings
from gbmi.er import seeds
from gbmi.er.aliases import AliasError, build_snapshot
from gbmi.er.lake import ErRun
from gbmi.er.tasks import build_aliases_task, status_task
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import Scope, overwrite_scope
from gbmi.lake.tables import (
    REF_COMPANY_ALIAS,
    SEC_COMPANY_FORMER_NAME,
    SEC_COMPANY_SNAPSHOT,
    SEC_SCHEMAS,
    create_sec_table_if_missing,
)
from gbmi.ledger.db import Connection, connect
from gbmi.ops import er as registry
from gbmi.sources.sec import tasks as sec_tasks
from gbmi.sources.sec.client import SecClient

from .sec_server import FakeTime

REPO = Path(__file__).resolve().parents[2]

FRIDAY, SATURDAY = date(2026, 11, 27), date(2026, 11, 28)
MATTEL, NVIDIA, REUTERS = 63276, 1045810, 1075124
COMPANIES = {
    MATTEL: "MATTEL INC /DE/",
    NVIDIA: "NVIDIA CORP",
    REUTERS: "THOMSON REUTERS CORP /CAN/",
}
CURATED = [
    "alias,cik,alias_kind,is_ambiguous,valid_from,note,added_on",
    "Nvidia,1045810,short_name,false,,the short name of the news,2026-12-01",
    "Reuters,1075124,short_name,true,,the name stands in a text as its source,2026-12-01",
    "Apple,320193,short_name,false,,a company outside the snapshot,2026-12-01",
]
runner = CliRunner()


def write_table(name: str, rows: list[dict[str, Any]], unit: Scope) -> None:
    settings = get_settings()
    catalog = load_lake_catalog(settings)
    table = create_sec_table_if_missing(catalog, ensure_silver_namespace(catalog, settings), name)
    overwrite_scope(table, pa.Table.from_pylist(rows, schema=SEC_SCHEMAS[name].as_arrow()), unit)


def write_companies(day: date, companies: dict[int, str]) -> None:
    rows = [
        {
            "snapshot_date": day,
            "cik": cik,
            "name": name,
            "tickers": [],
            "exchanges": [],
            "attr_hash": "x",
            "is_stale": False,
            "is_inactive": False,
        }
        for cik, name in companies.items()
    ]
    write_table(SEC_COMPANY_SNAPSHOT, rows, Scope.for_date("snapshot_date", day))


def write_seed(directory: Path, lines: list[str]) -> None:
    (directory / seeds.CURATED_FILE).write_text("\n".join(lines) + "\n", encoding="utf-8")


def alias_rows() -> list[dict[str, Any]]:
    settings = get_settings()
    table = load_lake_catalog(settings).load_table((settings.silver_namespace, REF_COMPANY_ALIAS))
    rows: list[dict[str, Any]] = table.scan().to_arrow().to_pylist()
    return rows


@pytest.fixture
def world(stack: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A stack with three companies, one former name and a curated seed; yields the seed folder."""
    folder = tmp_path / "seeds"
    folder.mkdir()
    write_seed(folder, CURATED)
    monkeypatch.setenv("GBMI_ER_SEEDS_DIR", str(folder))
    get_settings.cache_clear()
    write_companies(SATURDAY, COMPANIES)
    write_table(
        SEC_COMPANY_FORMER_NAME,
        [
            {
                "cik": NVIDIA,
                "former_name": "NVIDIA CORP/CA",
                "valid_from": date(1998, 5, 1),
                "valid_to": date(2002, 6, 30),
            },
            {
                "cik": 320193,
                "former_name": "APPLE COMPUTER INC",
                "valid_from": date(1977, 1, 3),
                "valid_to": date(2007, 1, 9),
            },
        ],
        Scope.for_table(),
    )
    yield folder
    get_settings.cache_clear()


@pytest.fixture
def database(world: Path, stack: str) -> Iterator[Connection]:
    with connect(stack, autocommit=True) as connection:
        yield connection


def test_a_build_commits_the_snapshot_as_one_unit_and_records_the_build(
    database: Connection,
) -> None:
    summary = build_aliases_task(run_id="run-1")

    identifier = summary["alias_snapshot_id"]
    assert identifier.startswith("a20261128") and len(identifier) == 15
    assert (summary["sec_snapshot_date"], summary["state"]) == ("2026-11-28", registry.BUILT)
    assert (summary["rows"], summary["companies"], summary["companies_of_the_snapshot"]) == (
        10,
        3,
        3,
    )
    assert summary["by_type"] == {
        "curated": 2,
        "sec_name": 3,
        "sec_name_base": 3,
        "former_name": 1,
        "former_name_base": 1,
    }
    assert (summary["curated_rows"], summary["curated_left_out"]) == (3, 1)
    assert summary["left_out"] == [{"alias": "Apple", "cik": 320193}]
    assert summary["unit"] == f"alias_snapshot_id={identifier}"

    rows = alias_rows()
    assert len(rows) == 10
    assert {row["alias_snapshot_id"] for row in rows} == {identifier}
    # A former name of a company outside the snapshot gives no row.
    assert {row["cik"] for row in rows} == {MATTEL, NVIDIA, REUTERS}
    reuters = next(row for row in rows if (row["alias_norm"], row["cik"]) == ("reuters", REUTERS))
    assert (reuters["alias_type"], reuters["is_ambiguous"], reuters["ambiguity_reasons"]) == (
        "curated",
        True,
        "marked_in_seed",
    )
    former = next(row for row in rows if row["alias_type"] == "former_name_base")
    assert (former["alias_norm"], former["ambiguity_reasons"], former["valid_to"]) == (
        "nvidia",
        "one_word,former_name",
        date(2002, 6, 30),
    )
    # A derived row names the run, and no source file.
    assert {(row["_source_file"], row["_source_md5"], row["_run_id"]) for row in rows} == {
        (None, None, "run-1")
    }
    assert {row["_pipeline_version"] for row in rows} == {"test-version"}

    stored = registry.alias_snapshot(database, identifier)
    assert stored is not None
    assert (stored.state, stored.alias_rows, stored.company_count, stored.ambiguous_rows) == (
        registry.BUILT,
        10,
        3,
        summary["ambiguous_rows"],
    )
    assert (stored.curated_left_out, stored.lake_snapshot_id) == (1, summary["snapshot_id"])
    assert stored.counts["by_type"] == summary["by_type"]
    assert registry.promoted_alias_snapshot(database) is None
    version = database.execute(
        "SELECT source, feed, table_name, unit_kind, unit_label, committed_rows, file_count, "
        "snapshot_id, run_id, detail ->> 'sec_snapshot_date' FROM ops.silver_partition"
    ).fetchall()
    assert version == [
        (
            "er",
            "alias",
            REF_COMPANY_ALIAS,
            "keys",
            f"alias_snapshot_id={identifier}",
            10,
            3,
            summary["snapshot_id"],
            "run-1",
            "2026-11-28",
        )
    ]
    checks = database.execute(
        "SELECT check_name, status, source, gate FROM ops.dq_result ORDER BY dq_result_id"
    ).fetchall()
    assert checks == [
        ("key_not_null", "passed", "er", "G3"),
        ("key_unique", "passed", "er", "G3"),
        ("unit_membership", "passed", "er", "G3"),
        ("alias_normal_form", "passed", "er", "G3"),
    ]
    run = database.execute(
        "SELECT entry_point, status, row_count, detail ->> 'alias_snapshot_id' "
        "FROM ops.pipeline_run"
    ).fetchall()
    assert run == [("er.build_aliases", "success", 10, identifier)]


def test_a_second_build_of_equal_inputs_keeps_the_identifier_and_the_state(
    database: Connection,
) -> None:
    first = build_aliases_task(promote=True, run_id="run-1")
    assert (first["state"], first["promoted_before"]) == (registry.PROMOTED, None)

    second = build_aliases_task(run_id="run-2")

    assert second["alias_snapshot_id"] == first["alias_snapshot_id"]
    assert second["content_digest"] == first["content_digest"]
    # The unit is replaced with equal rows: a new commit, and the row of the registry stays.
    assert second["snapshot_id"] != first["snapshot_id"]
    assert len(alias_rows()) == 10
    assert second["state"] == registry.PROMOTED
    stored = database.execute(
        "SELECT alias_snapshot_id, state, lake_snapshot_id, run_id FROM ops.er_alias_snapshot"
    ).fetchall()
    assert stored == [
        (first["alias_snapshot_id"], registry.PROMOTED, second["snapshot_id"], "run-2")
    ]
    versions = database.execute(
        "SELECT count(*), count(DISTINCT fileset_hash), count(DISTINCT content_digest) "
        "FROM ops.silver_partition WHERE source = 'er'"
    ).fetchone()
    assert versions == (2, 1, 1)


def test_a_changed_seed_gives_a_new_snapshot_and_a_promotion_retires_the_one_before(
    database: Connection, world: Path
) -> None:
    first = build_aliases_task(promote=True)["alias_snapshot_id"]
    write_seed(world, [*CURATED, "Hot Wheels,63276,brand,false,,a brand of the company,2026-12-01"])

    built = build_aliases_task()

    # Without the option the new snapshot is built, and matching keeps the promoted snapshot.
    second = built["alias_snapshot_id"]
    assert second != first and built["state"] == registry.BUILT
    promoted = registry.promoted_alias_snapshot(database)
    assert promoted is not None and promoted.alias_snapshot_id == first
    # The table holds both snapshots, each as a partition of its own.
    counts: dict[str, int] = {}
    for row in alias_rows():
        counts[row["alias_snapshot_id"]] = counts.get(row["alias_snapshot_id"], 0) + 1
    assert counts == {first: 10, second: 11}

    again = build_aliases_task(promote=True)

    assert (again["alias_snapshot_id"], again["state"], again["promoted_before"]) == (
        second,
        registry.PROMOTED,
        first,
    )
    states = dict(
        database.execute("SELECT alias_snapshot_id, state FROM ops.er_alias_snapshot").fetchall()
    )
    assert states == {first: registry.RETIRED, second: registry.PROMOTED}
    status = status_task()
    assert status["alias_snapshot"]["alias_snapshot_id"] == second
    assert (status["alias_snapshot"]["rows"], status["match_version"]) == (11, None)
    assert status["publication"] is None


def test_a_build_reads_the_newest_snapshot_unless_a_date_is_named(database: Connection) -> None:
    write_companies(FRIDAY, {MATTEL: "MATTEL INC /DE/"})
    write_companies(date(2026, 11, 29), {**COMPANIES, 46080: "HASBRO, INC."})

    newest = build_aliases_task()
    named = build_aliases_task(snapshot_date="2026-11-27")

    assert (newest["sec_snapshot_date"], newest["companies"]) == ("2026-11-29", 4)
    assert newest["alias_snapshot_id"].startswith("a20261129")
    assert (named["sec_snapshot_date"], named["companies"]) == ("2026-11-27", 1)
    # Two curated rows name a company which the older snapshot does not hold.
    assert (named["rows"], named["curated_left_out"]) == (2, 3)
    with pytest.raises(AliasError, match="holds no company for 2026-11-01"):
        build_aliases_task(snapshot_date="2026-11-01")


def test_a_stack_without_a_snapshot_and_a_broken_seed_are_refused(
    stack: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GBMI_ER_SEEDS_DIR", str(tmp_path))
    get_settings.cache_clear()
    with connect(stack, autocommit=True) as connection:
        with pytest.raises(AliasError, match="holds no snapshot"):
            build_snapshot(ErRun(settings=get_settings()), connection, tmp_path)

        failed = runner.invoke(app, ["er", "build-aliases"])
        assert failed.exit_code == 1
        assert "gbmi er build-aliases: sec_company_snapshot holds no snapshot" in failed.output
        # The run record says what failed.
        assert connection.execute(
            "SELECT entry_point, status FROM ops.pipeline_run"
        ).fetchall() == [("er.build_aliases", "failed")]

        write_companies(SATURDAY, COMPANIES)
        write_seed(tmp_path, [CURATED[0], "Nvidia,1045810,nickname,false,,,2026-12-01"])
        broken = runner.invoke(app, ["er", "build-aliases"])
        assert broken.exit_code == 1
        assert "er_curated_alias.csv:2: alias_kind is one of" in broken.output
        assert connection.execute("SELECT count(*) FROM ops.er_alias_snapshot").fetchone() == (0,)


def test_the_commands_print_the_build_and_the_state(database: Connection) -> None:
    built = runner.invoke(app, ["er", "build-aliases", "--promote", "--run-id", "run-7"])

    assert built.exit_code == 0, built.output
    summary = json.loads(built.stdout)
    assert (summary["state"], summary["rows"]) == (registry.PROMOTED, 10)
    shown = runner.invoke(app, ["er", "status"])
    assert shown.exit_code == 0, shown.output
    status = json.loads(shown.stdout)
    assert status["alias_snapshot"]["alias_snapshot_id"] == summary["alias_snapshot_id"]
    assert status["alias_snapshot"]["sec_snapshot_date"] == "2026-11-28"
    assert status["alias_snapshot"]["promoted_at"] is not None
    assert (status["match_version"], status["publication"]) == (None, None)


def test_the_recorded_sec_files_give_ten_companies_and_leave_out_the_other_curated_rows(
    stack: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The demo stack and CI hold the ten companies of the recorded SEC files, and the curated
    # seed names the 50 watchlist companies (week 4 plan, WP-03 step 9).
    clock = FakeTime()
    monkeypatch.setenv("GBMI_SEC_SOURCE", "fixture")
    monkeypatch.setenv("GBMI_SEC_FIXTURES_DIR", str(REPO / "tests" / "fixtures" / "sec"))
    monkeypatch.setenv("GBMI_WATCHLIST_FILE", str(REPO / "dbt" / "seeds" / "watchlist.csv"))
    monkeypatch.setenv("GBMI_WATCHLIST_SIZE", "5")
    monkeypatch.setenv("GBMI_ER_SEEDS_DIR", str(REPO / "dbt" / "seeds"))
    get_settings.cache_clear()
    monkeypatch.setattr(
        sec_tasks,
        "SecClient",
        functools.partial(SecClient, clock=clock.clock, sleep=clock.sleep, now=clock.now),
    )
    reference = sec_tasks.reference_task("2026-11-26T12:00:00+00:00")
    assert reference["snapshot"]["rows"] == 10

    summary = build_aliases_task(promote=True)

    with (REPO / "dbt" / "seeds" / seeds.CURATED_FILE).open(encoding="utf-8", newline="") as file:
        curated = [int(row["cik"]) for row in csv.DictReader(file)]
    companies = {row["cik"] for row in alias_rows()}
    assert (summary["sec_snapshot_date"], summary["companies"], len(companies)) == (
        "2026-11-26",
        10,
        10,
    )
    assert summary["curated_rows"] == len(curated)
    assert summary["curated_left_out"] == sum(cik not in companies for cik in curated)
    # The number is fixed on purpose: a new row of the seed changes the number here.
    assert (summary["curated_left_out"], summary["by_type"]["curated"]) == (52, 18)
    assert summary["state"] == registry.PROMOTED
    # Each company of the recorded files has its name of the SEC as an alias.
    names = {row["cik"] for row in alias_rows() if row["alias_type"] == "sec_name"}
    assert names == companies
