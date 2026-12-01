"""One run of entity resolution on a lake and a database (week 4 plan 3.3 and WP-05 step 5).

The fixture ``world`` gives a stack with six companies, a promoted alias snapshot, the seed
lists, a small gold seed and one hour of news strings with its partition version.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from typer.testing import CliRunner

from gbmi.cli import app
from gbmi.config import get_settings
from gbmi.core.text import normalise_text, org_string_id
from gbmi.er import resolve as module
from gbmi.er import seeds
from gbmi.er.lake import ErRun
from gbmi.er.tasks import build_aliases_task, evaluate_task, resolve_task, status_task
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import Scope, Unit, overwrite_scope
from gbmi.lake.tables import (
    ALL_SCHEMAS,
    ER_ORG_MATCH,
    GDELT_GKG_ORG,
    PARTITIONS,
    SEC_COMPANY_SNAPSHOT,
    create_table_if_missing,
)
from gbmi.ledger.db import Connection, connect
from gbmi.ops import er as registry
from gbmi.ops.partitions import PartitionVersion, record_versions

DAY = date(2026, 11, 24)
MONDAY = "2026-12-01T05:00:00+00:00"
TUESDAY = "2026-12-02T05:00:00+00:00"
NVIDIA, MATTEL, REUTERS, DELTA, SHELL, GOLDMAN = 1045810, 63276, 1075124, 27904, 1306965, 886982
COMPANIES = {
    NVIDIA: "NVIDIA CORP",
    MATTEL: "MATTEL INC /DE/",
    REUTERS: "THOMSON REUTERS CORP /CAN/",
    DELTA: "DELTA AIR LINES, INC.",
    SHELL: "Shell plc",
    GOLDMAN: "GOLDMAN SACHS GROUP INC",
}
CURATED = [
    ",".join(seeds.CURATED_COLUMNS),
    "Nvidia,1045810,short_name,false,,,2026-12-01",
    "Reuters,1075124,brand,true,,the source of the text,2026-12-01",
    "Goldman Sachs,886982,short_name,false,,,2026-12-01",
]
NEGATIVE = [",".join(seeds.NEGATIVE_COLUMNS), "united states,place,,2026-12-01"]
AMBIGUOUS = [",".join(seeds.AMBIGUOUS_COLUMNS), "shell,a common word,2026-12-01"]
OVERRIDES = [",".join(seeds.OVERRIDE_COLUMNS)]
GOLD_HEADER = (
    "org_string_id,org_string_norm,org_string,sheet,stratum,doc_count,doc_count_basis,"
    "label,cik,note_marker,half"
)
GOLD = [
    GOLD_HEADER,
    "x,nvidia,Nvidia,v0,top,9,8_slots,company_in_universe,1045810,,tuning",
    "x,mattel,Mattel,v0,top,9,8_slots,company_in_universe,63276,,tuning",
    "x,united states,United States,v0,top,9,8_slots,not_a_company,,,tuning",
    "x,thomson reuters,TR,v1_draw2,random,9,30_days,company_in_universe,1075124,,held_out",
    "x,shell,Shell,v1_draw2,short_name,9,30_days,ambiguous,1306965,,held_out",
]
#: The strings of the first hour, as GDELT writes the strings.
FIRST_HOUR = [
    "Nvidia",
    "NVIDIA",
    "Mattel",
    "Reuters",
    "United States",
    "Goldman Sach",
    "Shell",
    "Thomson Reuters",
    "Parish Council",
]
runner = CliRunner()


def write_table(name: str, rows: list[dict[str, Any]], unit: Any) -> None:
    settings = get_settings()
    catalog = load_lake_catalog(settings)
    table = create_table_if_missing(
        catalog,
        ensure_silver_namespace(catalog, settings),
        name,
        ALL_SCHEMAS[name],
        partition_column=PARTITIONS[name],
    )
    overwrite_scope(table, pa.Table.from_pylist(rows, schema=ALL_SCHEMAS[name].as_arrow()), unit)


def write_hour(connection: Connection, hour: int, strings: list[str], day: date = DAY) -> None:
    """One slot-hour of gdelt_gkg_org with its partition version, as a silver build leaves both."""
    rows = [
        {
            "gkg_record_id": f"{day:%Y%m%d}{hour:02d}0000-{number}",
            "org_string_id": org_string_id(normalise_text(raw)),
            "slot_date": day,
            "slot_hour": hour,
            "slot_ts": datetime(day.year, day.month, day.day, hour, tzinfo=UTC),
            "org_string_raw": raw,
            "org_string_norm": normalise_text(raw),
            "mention_count": 1,
        }
        for number, raw in enumerate(strings)
    ]
    write_table(GDELT_GKG_ORG, rows, Unit(day, hour))
    record_versions(
        connection,
        [
            PartitionVersion(
                feed="gkg",
                table_name=GDELT_GKG_ORG,
                slot_date=day,
                slot_hour=hour,
                committed_rows=len(rows),
                file_count=1,
                fileset_hash="h",
                content_digest="d",
                pipeline_version="test",
            )
        ],
        source="gdelt",
    )


def write_seed(folder: Path, name: str, lines: list[str]) -> None:
    (folder / name).write_text("\n".join(lines) + "\n", encoding="utf-8")


@pytest.fixture
def world(stack: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    folder = tmp_path / "seeds"
    folder.mkdir()
    write_seed(folder, seeds.CURATED_FILE, CURATED)
    write_seed(folder, seeds.NEGATIVE_FILE, NEGATIVE)
    write_seed(folder, seeds.AMBIGUOUS_FILE, AMBIGUOUS)
    write_seed(folder, seeds.OVERRIDE_FILE, OVERRIDES)
    write_seed(folder, "er_gold_label.csv", GOLD)
    monkeypatch.setenv("GBMI_ER_SEEDS_DIR", str(folder))
    get_settings.cache_clear()
    write_table(
        SEC_COMPANY_SNAPSHOT,
        [
            {
                "snapshot_date": date(2026, 11, 28),
                "cik": cik,
                "name": name,
                "tickers": [],
                "exchanges": [],
                "attr_hash": "x",
                "is_stale": False,
                "is_inactive": False,
            }
            for cik, name in COMPANIES.items()
        ],
        Scope.for_date("snapshot_date", date(2026, 11, 28)),
    )
    with connect(stack, autocommit=True) as connection:
        write_hour(connection, 8, FIRST_HOUR)
        yield {"folder": folder, "connection": connection}
    get_settings.cache_clear()


def rows_of(version: str | None = None) -> list[dict[str, Any]]:
    settings = get_settings()
    table = load_lake_catalog(settings).load_table((settings.silver_namespace, ER_ORG_MATCH))
    rows: list[dict[str, Any]] = table.scan().to_arrow().to_pylist()
    return [row for row in rows if version is None or row["match_version"] == version]


def by_string(version: str) -> dict[str, dict[str, Any]]:
    return {row["org_string_norm"]: row for row in rows_of(version)}


def test_a_stack_without_a_promoted_snapshot_has_nothing_to_do(world: dict[str, Any]) -> None:
    summary = resolve_task(MONDAY)

    assert summary == {"status": "nothing to do", "note": "no alias snapshot is promoted"}
    run = world["connection"].execute("SELECT entry_point, status FROM ops.pipeline_run").fetchall()
    assert run == [("er.resolve", "success")]


def test_the_first_run_decides_every_string_and_publishes_the_version(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)

    summary = resolve_task(MONDAY, run_id="run-1")

    version = summary["match_version"]
    assert len(version) == 13 and version.startswith("m")
    assert (summary["status"], summary["run_kind"], summary["decided_unit"]) == (
        "published",
        "full",
        "full",
    )
    assert (summary["strings_read"], summary["strings_added"], summary["bridge_revision"]) == (
        8,
        8,
        1,
    )
    assert summary["decisions"] == {
        "auto_accept": 2,
        "accepted_override": 0,
        "rejected_negative": 1,
        "rejected_override": 0,
        "needs_review": 4,
        "unmatched": 1,
    }
    assert summary["by_method"] == {
        "negative_list": 1,
        "override": 0,
        "exact": 5,
        "fuzzy": 1,
        "none": 1,
    }
    found = by_string(version)
    assert len(found) == 8
    # Two written forms of one string: the smallest form is stored.
    assert found["nvidia"]["org_string_raw"] == "NVIDIA"
    assert (found["nvidia"]["decision"], found["nvidia"]["cik"], found["nvidia"]["alias_type"]) == (
        "auto_accept",
        NVIDIA,
        "curated",
    )
    assert (found["thomson reuters"]["decision"], found["thomson reuters"]["cik"]) == (
        "auto_accept",
        REUTERS,
    )
    # A base form of one word, a marked alias and an alias of the ambiguity list wait.
    for text in ("mattel", "reuters", "shell"):
        assert (found[text]["decision"], found[text]["method"], found[text]["cik"]) == (
            "needs_review",
            "exact",
            None,
        ), text
    fuzzy = found["goldman sach"]
    assert (fuzzy["decision"], fuzzy["method"], fuzzy["alias_norm"]) == (
        "needs_review",
        "fuzzy",
        "goldman sachs",
    )
    assert 98 < fuzzy["score"] < 100
    assert json.loads(fuzzy["evidence"])[0]["cik"] == GOLDMAN
    assert (found["united states"]["decision"], found["united states"]["method"]) == (
        "rejected_negative",
        "negative_list",
    )
    assert (found["parish council"]["decision"], found["parish council"]["evidence"]) == (
        "unmatched",
        None,
    )
    assert {row["decided_unit"] for row in found.values()} == {"full"}
    assert {row["bridge_revision"] for row in found.values()} == {1}
    assert {row["org_string_id"] for row in found.values()} == {
        org_string_id(text) for text in found
    }
    assert {(row["_source_file"], row["_run_id"]) for row in found.values()} == {(None, "run-1")}

    # The registry: one published version, one publication, six evaluation rows.
    assert registry.published_match_version(connection) == version
    publication = registry.latest_publication(connection)
    assert publication is not None
    assert (publication.run_kind, publication.decided_unit, publication.bridge_revision) == (
        "full",
        "full",
        1,
    )
    assert (publication.strings_added, publication.lake_snapshot_id) == (8, summary["snapshot_id"])
    assert publication.read_through_version_id == summary["read_through_version_id"] > 0
    assert publication.detail["by_method"]["fuzzy"] == 1
    evaluations = connection.execute(
        "SELECT variant, half, accepted, correct, verdict FROM ops.er_eval_run ORDER BY eval_run_id"
    ).fetchall()
    assert evaluations == [
        ("automatic", "tuning", 1, 1, "publication_allowed"),
        ("automatic", "held_out", 1, 1, "gate_advisory"),
        ("without_lists", "tuning", 1, 1, None),
        ("without_lists", "held_out", 1, 1, None),
        ("effective", "tuning", 1, 1, None),
        ("effective", "held_out", 1, 1, None),
    ]
    assert summary["evaluation"][0]["error_strings"] == []
    # The evidence of the build: one partition version of the source er, and the checks.
    assert connection.execute(
        "SELECT feed, unit_kind, unit_label, committed_rows FROM ops.silver_partition "
        "WHERE source = 'er' AND table_name = 'er_org_match'"
    ).fetchall() == [("match", "keys", f"decided_unit=full,match_version={version}", 8)]
    checks = connection.execute(
        "SELECT check_name, status FROM ops.dq_result WHERE table_name = 'er_org_match' "
        "ORDER BY dq_result_id"
    ).fetchall()
    assert checks == [
        ("key_not_null", "passed"),
        ("key_unique", "passed"),
        ("unit_membership", "passed"),
        ("one_decision_for_a_string", "passed"),
        ("accepted_company_in_snapshot", "passed"),
        ("decision_counts", "passed"),
    ]
    run = connection.execute(
        "SELECT status, row_count, detail ->> 'match_version' FROM ops.pipeline_run "
        "WHERE entry_point = 'er.resolve'"
    ).fetchall()
    assert run == [("success", 8, version)]


def test_a_run_without_a_new_unit_adds_no_decision_and_keeps_the_revision(
    world: dict[str, Any],
) -> None:
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)

    second = resolve_task(MONDAY)

    assert (second["status"], second["run_kind"], second["strings_added"]) == (
        "decided",
        "incremental",
        0,
    )
    assert (second["decided_unit"], second["bridge_revision"], second["snapshot_id"]) == (
        None,
        1,
        None,
    )
    assert second["units_read"] == 0
    assert second["read_through_version_id"] == first["read_through_version_id"]
    assert len(rows_of()) == 8
    publications = (
        world["connection"]
        .execute(
            "SELECT run_kind, strings_added, bridge_revision, decided_unit FROM ops.er_publication "
            "ORDER BY publication_id"
        )
        .fetchall()
    )
    assert publications == [("full", 8, 1, "full"), ("incremental", 0, 1, None)]


def test_an_incremental_run_decides_the_new_strings_into_the_unit_of_its_date(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)
    version = first["match_version"]
    write_hour(connection, 9, ["Nvidia", "Delta Air Lines", "Town Hall"])

    second = resolve_task(MONDAY, run_id="run-2")

    assert (second["run_kind"], second["decided_unit"], second["bridge_revision"]) == (
        "incremental",
        "2026-12-01",
        2,
    )
    # "Nvidia" has a decision: the run decides the two new strings only.
    assert (second["strings_read"], second["strings_added"], second["units_read"]) == (3, 2, 1)
    assert second["added_by_decision"]["auto_accept"] == 1
    assert second["read_through_version_id"] > first["read_through_version_id"]
    found = by_string(version)
    assert len(found) == 10
    assert (found["delta air lines"]["decided_unit"], found["delta air lines"]["cik"]) == (
        "2026-12-01",
        DELTA,
    )
    assert (found["nvidia"]["decided_unit"], found["nvidia"]["bridge_revision"]) == ("full", 1)

    # A second run of the same date adds to the same unit; a run of the next date opens a unit.
    write_hour(connection, 10, ["Village Board"])
    third = resolve_task(MONDAY)
    write_hour(connection, 11, ["Mattel Inc"])
    fourth = resolve_task(TUESDAY)

    assert (third["decided_unit"], third["bridge_revision"]) == ("2026-12-01", 3)
    assert (fourth["decided_unit"], fourth["bridge_revision"]) == ("2026-12-02", 4)
    found = by_string(version)
    units: dict[str, int] = {}
    for row in found.values():
        units[row["decided_unit"]] = units.get(row["decided_unit"], 0) + 1
    assert units == {"full": 8, "2026-12-01": 3, "2026-12-02": 1}
    assert found["village board"]["bridge_revision"] == 3
    assert found["town hall"]["bridge_revision"] == 2
    assert (found["mattel inc"]["decision"], found["mattel inc"]["cik"]) == ("auto_accept", MATTEL)
    # One file for the full run and one for each date: three units, three data files.
    assert fourth["decisions"]["auto_accept"] == 4
    assert module.check_published(ErRun(settings=get_settings()), connection) == {
        "match_version": version,
        "strings_of_the_news": 12,
        "decisions": 12,
        "strings_with_two_decisions": 0,
        "strings_without_a_decision": 0,
        "units_not_read_yet": 0,
    }


def test_one_run_reads_at_most_the_units_of_the_limit_the_oldest_first(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    resolve_task(MONDAY)
    write_hour(connection, 9, ["Town Hall"])
    write_hour(connection, 10, ["Village Board"])
    # The hour 9 is built a second time: its newer version stands behind the hour 10.
    write_hour(connection, 9, ["Town Hall", "County Court"])

    first = resolve_task(MONDAY, max_units=1)

    assert (first["units_read"], first["strings_added"]) == (1, 2)
    state = module.check_published(ErRun(settings=get_settings()), connection)
    assert (state["strings_without_a_decision"], state["units_not_read_yet"]) == (1, 2)

    second = resolve_task(MONDAY, max_units=1)
    third = resolve_task(MONDAY, max_units=1)

    assert (second["units_read"], second["strings_added"]) == (1, 1)
    # The newer version of the hour 9 is read again and holds no new string.
    assert (third["units_read"], third["strings_added"]) == (1, 0)
    assert third["read_through_version_id"] > second["read_through_version_id"]
    state = module.check_published(ErRun(settings=get_settings()), connection)
    assert (state["strings_without_a_decision"], state["units_not_read_yet"]) == (0, 0)


def test_a_change_of_a_seed_gives_a_new_version_which_decides_every_string(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)
    write_hour(connection, 9, ["Town Hall"])
    resolve_task(MONDAY)
    write_hour(connection, 10, ["Village Board"])
    # A review round accepts "mattel" and names a company outside the snapshot for another.
    write_seed(
        world["folder"],
        seeds.OVERRIDE_FILE,
        [
            *OVERRIDES,
            "mattel,accept,63276,2026-12-02,queue.csv,",
            "parish council,accept,999,2026-12-02,queue.csv,",
        ],
    )

    second = resolve_task(TUESDAY)

    assert second["match_version"] != first["match_version"]
    assert (second["status"], second["version_before"]) == ("published", first["match_version"])
    assert (second["run_kind"], second["decided_unit"], second["bridge_revision"]) == (
        "full",
        "full",
        3,
    )
    # The 9 strings of the version before and the string of the new unit.
    assert (second["strings_read"], second["strings_added"], second["commits"]) == (1, 10, 1)
    assert second["overrides_left_out"] == 1
    found = by_string(second["match_version"])
    assert (found["mattel"]["decision"], found["mattel"]["method"], found["mattel"]["cik"]) == (
        "accepted_override",
        "override",
        MATTEL,
    )
    assert found["parish council"]["decision"] == "unmatched"
    assert {row["decided_unit"] for row in found.values()} == {"full"}
    # The rows of the version before stay in the table, in their own partition.
    assert len(rows_of(first["match_version"])) == 9
    states = dict(
        connection.execute("SELECT match_version, state FROM ops.er_match_version").fetchall()
    )
    assert states == {first["match_version"]: "retired", second["match_version"]: "published"}
    # The evaluation of the new version: the override counts in the variant effective only.
    rows = connection.execute(
        "SELECT variant, accepted FROM ops.er_eval_run "
        "WHERE match_version = %s AND half = 'tuning' ORDER BY eval_run_id",
        (second["match_version"],),
    ).fetchall()
    assert rows == [("automatic", 1), ("without_lists", 1), ("effective", 2)]


def test_a_seed_row_which_is_taken_back_publishes_the_older_version_again(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)
    override = "mattel,accept,63276,2026-12-02,queue.csv,"
    write_seed(world["folder"], seeds.OVERRIDE_FILE, [*OVERRIDES, override])
    write_hour(connection, 9, ["Town Hall"])
    second = resolve_task(MONDAY)
    write_hour(connection, 10, ["Village Board"])
    # The override is taken back by a newer row: the decision in force is as before... the
    # file without the row gives the hash of the first version.
    write_seed(world["folder"], seeds.OVERRIDE_FILE, OVERRIDES)

    third = resolve_task(TUESDAY)

    assert third["match_version"] == first["match_version"]
    assert (third["status"], third["version_before"]) == ("published", second["match_version"])
    # The version holds its 8 strings: the run decides the two strings which are new for it.
    assert (third["run_kind"], third["strings_added"], third["decided_unit"]) == (
        "incremental",
        2,
        "2026-12-02",
    )
    assert third["bridge_revision"] == 3
    found = rows_of(first["match_version"])
    assert len(found) == 10 == len({row["org_string_id"] for row in found})
    states = dict(
        connection.execute("SELECT match_version, state FROM ops.er_match_version").fetchall()
    )
    assert states == {first["match_version"]: "published", second["match_version"]: "retired"}
    assert by_string(first["match_version"])["mattel"]["decision"] == "needs_review"


def test_a_version_with_a_broken_seed_is_refused_and_the_version_before_stays(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)
    # 20 strings of the tuning half are no company, and a broken override seed accepts each.
    towns = [f"town {number}" for number in range(20)]
    write_seed(
        world["folder"],
        "er_gold_label.csv",
        [*GOLD, *(f"x,{town},{town},v0,random,1,8_slots,not_a_company,,,tuning" for town in towns)],
    )
    write_seed(
        world["folder"],
        seeds.CURATED_FILE,
        [*CURATED, *(f"{town},1045810,brand,false,,,2026-12-01" for town in towns)],
    )
    build_aliases_task(promote=True)

    refused = runner.invoke(app, ["er", "resolve", "--as-of", TUESDAY])

    assert refused.exit_code == 1
    assert "is refused: the precision on the tuning half is 0.048 on 21 accepted strings" in (
        refused.output
    )
    assert registry.published_match_version(connection) == first["match_version"]
    states = sorted(row[0] for row in connection.execute("SELECT state FROM ops.er_match_version"))
    assert states == ["building", "published"]
    verdicts = connection.execute(
        "SELECT verdict, accepted, correct FROM ops.er_eval_run WHERE variant = 'automatic' "
        "AND half = 'tuning' ORDER BY eval_run_id DESC LIMIT 1"
    ).fetchall()
    assert verdicts == [("publication_refused", 21, 1)]
    assert connection.execute("SELECT count(*) FROM ops.er_publication").fetchone() == (1,)
    run = connection.execute(
        "SELECT status FROM ops.pipeline_run WHERE entry_point = 'er.resolve' "
        "ORDER BY pipeline_run_id DESC LIMIT 1"
    ).fetchone()
    assert run == ("failed",)


def test_a_commit_which_a_stopped_run_left_without_a_record_is_recorded_by_the_next_run(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    first = resolve_task(MONDAY)
    write_hour(connection, 9, ["Town Hall", "Delta Air Lines"])

    def stop(*_: object, **__: object) -> int:
        raise RuntimeError("the host stopped")

    with monkeypatch.context() as patch:
        patch.setattr(registry, "record_publication", stop)
        with pytest.raises(RuntimeError, match="the host stopped"):
            resolve_task(MONDAY)
    # The lake holds the two decisions with the revision 2; the registry knows the revision 1.
    assert len(rows_of()) == 10
    last = registry.latest_publication(connection)
    assert last is not None and last.bridge_revision == 1

    recovered = resolve_task(MONDAY)

    assert recovered["recovered_commit"] is True
    assert (
        recovered["strings_added"],
        recovered["bridge_revision"],
        recovered["decided_unit"],
    ) == (
        2,
        2,
        "2026-12-01",
    )
    assert recovered["read_through_version_id"] > first["read_through_version_id"]
    publication = registry.latest_publication(connection)
    assert publication is not None
    assert (publication.bridge_revision, publication.strings_added) == (2, 2)
    assert publication.detail["recovered_commit"] is True
    assert publication.lake_snapshot_id is not None
    # The run after the recovery has nothing to record.
    after = resolve_task(MONDAY)
    assert (after["recovered_commit"], after["strings_added"], after["bridge_revision"]) == (
        False,
        0,
        2,
    )


def test_a_version_which_is_not_published_is_written_block_by_block(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    monkeypatch.setattr(module, "BLOCK_ROWS", 3)

    summary = resolve_task(MONDAY)

    # 8 strings in blocks of 3: the first commit replaces the unit, two commits add to the unit.
    assert (summary["strings_added"], summary["commits"], summary["decided_unit"]) == (8, 3, "full")
    found = rows_of(summary["match_version"])
    assert len(found) == 8 == len({row["org_string_id"] for row in found})
    version = connection.execute(
        "SELECT committed_rows, detail ->> 'commits', detail -> 'operations' "
        "FROM ops.silver_partition WHERE source = 'er' AND table_name = 'er_org_match'"
    ).fetchall()
    assert version == [(8, "3", ["append"])]
    # Each block has its checks: 6 results for each of the 3 commits.
    count = connection.execute(
        "SELECT count(*), count(*) FILTER (WHERE status = 'passed') FROM ops.dq_result "
        "WHERE table_name = 'er_org_match'"
    ).fetchone()
    assert count == (18, 18)


def test_a_stopped_block_wise_run_leaves_nothing_which_the_next_run_keeps_twice(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    build_aliases_task(promote=True)
    monkeypatch.setattr(module, "BLOCK_ROWS", 3)
    real = module.append_unit
    calls: list[int] = []

    def stop_at_the_second_addition(*arguments: Any, **named: Any) -> Any:
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("the host stopped")
        return real(*arguments, **named)

    with monkeypatch.context() as patch:
        patch.setattr(module, "append_unit", stop_at_the_second_addition)
        with pytest.raises(RuntimeError, match="the host stopped"):
            resolve_task(MONDAY)
    # Two blocks of the unit are in the lake, and no version is published.
    assert len(rows_of()) == 6
    assert registry.published_match_version(world["connection"]) is None

    summary = resolve_task(MONDAY)

    # The first block of the second run replaces the unit: no string has two rows.
    assert (summary["status"], summary["strings_added"]) == ("published", 8)
    found = rows_of(summary["match_version"])
    assert len(found) == 8 == len({row["org_string_id"] for row in found})


def test_a_run_takes_no_further_unit_when_the_new_strings_reach_the_cap(
    world: dict[str, Any],
) -> None:
    connection = world["connection"]
    build_aliases_task(promote=True)
    resolve_task(MONDAY)
    write_hour(connection, 9, ["Town Hall", "Village Board"])
    write_hour(connection, 10, ["County Court"])
    write_hour(connection, 11, ["Fire Brigade"])

    first = resolve_task(MONDAY, max_strings=2)

    # The first unit brings two new strings: the cap is reached, and the run stops there.
    assert (first["units_read"], first["strings_added"]) == (1, 2)
    second = resolve_task(MONDAY, max_strings=2)
    # A unit is read whole: the next two units bring one string each.
    assert (second["units_read"], second["strings_added"]) == (2, 2)
    assert second["read_through_version_id"] > first["read_through_version_id"]
    state = module.check_published(ErRun(settings=get_settings()), connection)
    assert (state["strings_without_a_decision"], state["units_not_read_yet"]) == (0, 0)


def test_the_blocks_of_a_run_give_the_decisions_of_one_block(world: dict[str, Any]) -> None:
    build_aliases_task(promote=True)
    with connect(get_settings().pg_dsn.get_secret_value(), autocommit=True) as connection:  # type: ignore[union-attr]
        promoted = registry.promoted_alias_snapshot(connection)
    assert promoted is not None
    inputs = module.load_inputs(
        ErRun(settings=get_settings()), promoted.alias_snapshot_id, world["folder"], 92.0
    )
    strings = sorted({normalise_text(raw) for raw in FIRST_HOUR})

    whole = list(module.decide_all(strings, inputs))

    assert [item.org_string_norm for item in whole] == strings
    assert list(module.decide_all(strings, inputs, block=2)) == whole
    assert list(module.decide_all([], inputs)) == []


def test_the_commands_run_evaluate_and_check(world: dict[str, Any]) -> None:
    build_aliases_task(promote=True)

    resolved = runner.invoke(app, ["er", "resolve", "--as-of", MONDAY, "--run-id", "run-9"])

    assert resolved.exit_code == 0, resolved.output
    summary = json.loads(resolved.stdout)
    assert (summary["status"], summary["strings_added"]) == ("published", 8)
    assert summary["peak_memory_mib"] > 0 and summary["seconds"]["total"] > 0

    evaluated = runner.invoke(app, ["er", "evaluate"])
    assert evaluated.exit_code == 0, evaluated.output
    result = json.loads(evaluated.stdout)
    assert (result["match_version"], result["state"]) == (summary["match_version"], "published")
    assert [(row["variant"], row["half"]) for row in result["evaluation"]][:2] == [
        ("automatic", "tuning"),
        ("automatic", "held_out"),
    ]
    assert evaluate_task()["match_version"] == summary["match_version"]
    count = world["connection"].execute("SELECT count(*) FROM ops.er_eval_run").fetchone()
    assert count == (18,)

    checked = runner.invoke(app, ["er", "status", "--check"])
    assert checked.exit_code == 0, checked.output
    status = json.loads(checked.stdout)
    assert status["match_version"] == summary["match_version"]
    assert status["publication"]["bridge_revision"] == 1
    assert status["check"]["strings_without_a_decision"] == 0
    assert status["check"]["strings_with_two_decisions"] == 0
    assert "check" not in status_task()
