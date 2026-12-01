"""The draw of the second sheet on a lake and a database (week 4 plan, WP-04 step 1)."""

from __future__ import annotations

import csv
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
from gbmi.core.text import org_string_id
from gbmi.er import gold, seeds
from gbmi.er.tasks import build_aliases_task
from gbmi.lake.catalog import ensure_silver_namespace, load_lake_catalog
from gbmi.lake.commit import Scope, Unit, overwrite_scope
from gbmi.lake.tables import (
    ALL_SCHEMAS,
    GDELT_GKG_DOC,
    GDELT_GKG_ORG,
    PARTITIONS,
    SEC_COMPANY_SNAPSHOT,
    create_table_if_missing,
)

DAY = date(2026, 11, 24)
SLOT = datetime(2026, 11, 24, 8, 0, tzinfo=UTC)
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


def slot() -> dict[str, Any]:
    return {"slot_date": DAY, "slot_hour": 8, "slot_ts": SLOT}


def names(count: int, held_out: bool, form: str = "maker {} corp") -> list[str]:
    """Normal forms of one side."""
    found: list[str] = []
    number = 0
    while len(found) < count:
        text = form.format(number)
        if seeds.is_open_side(text) != held_out:
            found.append(text)
        number += 1
    return found


@pytest.fixture
def world(stack: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    """A stack with one day of news strings, a promoted alias snapshot and a first sheet."""
    folder = tmp_path / "seeds"
    folder.mkdir()
    (folder / seeds.CURATED_FILE).write_text(",".join(seeds.CURATED_COLUMNS) + "\n")
    monkeypatch.setenv("GBMI_ER_SEEDS_DIR", str(folder))
    get_settings.cache_clear()
    held_out = names(260, held_out=True)
    open_side = names(40, held_out=False)
    short = names(12, held_out=True, form="n{}")
    # The first 60 strings of the held-out side are names of companies of the snapshot.
    companies = [
        {
            "snapshot_date": date(2026, 11, 28),
            "cik": 1000 + number,
            "name": text.upper(),
            "tickers": [f"T{number}"],
            "exchanges": ["NYSE"],
            "attr_hash": "x",
            "is_stale": False,
            "is_inactive": False,
        }
        for number, text in enumerate(held_out[:60])
    ]
    write_table(
        SEC_COMPANY_SNAPSHOT, companies, Scope.for_date("snapshot_date", date(2026, 11, 28))
    )
    org_rows: list[dict[str, Any]] = []
    doc_rows: list[dict[str, Any]] = []
    for number, text in enumerate([*held_out, *open_side, *short]):
        # The first strings have the most documents; each document has a title of its own.
        for copy in range(max(1, 8 - number // 20)):
            record = f"20261124080000-{number * 10 + copy}"
            org_rows.append(
                {
                    "gkg_record_id": record,
                    "org_string_id": org_string_id(text),
                    **slot(),
                    "org_string_raw": text.title() if copy else text.upper(),
                    "org_string_norm": text,
                    "mention_count": 1,
                }
            )
            doc_rows.append(
                {
                    "gkg_record_id": record,
                    **slot(),
                    "doc_date": SLOT,
                    "document_url": f"https://example.org/{record}",
                    "page_title": f"Title {copy} about {text}" if copy != 3 else None,
                    "story_id": record,
                    "themes": [],
                    "countries": [],
                    "org_count": 1,
                    "is_translated": False,
                }
            )
    write_table(GDELT_GKG_ORG, org_rows, Unit(DAY))
    write_table(GDELT_GKG_DOC, doc_rows, Unit(DAY))
    first_sheet = tmp_path / "gold_sheet_v0.csv"
    first_sheet.write_text(f"org_string,label\n{held_out[0].upper()},not_a_company\n")
    build_aliases_task(promote=True)
    yield {
        "held_out": held_out,
        "open_side": open_side,
        "short": short,
        "first_sheet": first_sheet,
        "folder": tmp_path,
    }
    get_settings.cache_clear()


def draw(world: dict[str, Any], *more: str) -> Any:
    folder = world["folder"]
    return runner.invoke(
        app,
        [
            "er",
            "sample-gold",
            "--from",
            "2026-11-24",
            "--to",
            "2026-11-24",
            "--sheet",
            str(folder / "sheet.csv"),
            "--key",
            str(folder / "sheet.key.csv"),
            "--first-sheet",
            str(world["first_sheet"]),
            *more,
        ],
    )


def read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def test_the_command_writes_the_sheet_and_the_key_file_and_prints_no_string(
    world: dict[str, Any],
) -> None:
    result = draw(world, "--lookup", str(world["folder"] / "lookup.csv"))

    assert result.exit_code == 0, result.output
    summary = json.loads(result.stdout)
    assert summary["rows"] == 200
    # The 30 strings with the most documents are names of companies too: a string joins one
    # stratum only, so 29 of the 59 names are left for the stratum alias_equal.
    assert summary["by_stratum"] == {
        "alias_equal": 29,
        "high_volume": 30,
        "random": 129,
        "short_name": 12,
    }
    # 272 strings of the held-out side; the one string of the first sheet is left out.
    assert summary["strings_of_the_held_out_side"] == 272
    assert summary["strings_of_the_first_sheet_left_out"] == 1
    assert summary["strings_which_equal_an_alias"] == 59
    assert summary["seed"] == gold.SEED
    printed = result.stdout.lower()
    assert not [text for text in world["held_out"] if text in printed]

    sheet = read(world["folder"] / "sheet.csv")
    key = read(world["folder"] / "sheet.key.csv")
    assert list(sheet[0]) == list(gold.SHEET_COLUMNS)
    assert list(key[0]) == list(gold.KEY_COLUMNS)
    assert len(sheet) == len(key) == 200
    # The two files have the same order, and the sheet names no stratum.
    assert [row["org_string"] for row in sheet] == [row["org_string"] for row in key]
    assert {row["label"] for row in sheet} == {""}
    drawn = {row["org_string_norm"] for row in key}
    assert drawn <= {*world["held_out"], *world["short"]}
    assert world["held_out"][0] not in drawn
    assert not drawn & set(world["open_side"])
    assert all(row["org_string_id"] == org_string_id(row["org_string_norm"]) for row in key)


def test_a_row_shows_one_written_form_the_documents_and_distinct_titles(
    world: dict[str, Any],
) -> None:
    assert draw(world).exit_code == 0
    sheet = {row["org_string"]: row for row in read(world["folder"] / "sheet.csv")}
    key = {row["org_string_norm"]: row for row in read(world["folder"] / "sheet.key.csv")}

    # The second string of the held-out side has 8 documents; one of them has no title.
    text = world["held_out"][1]
    row = sheet[key[text]["org_string"]]
    # The smallest written form: the form in capital letters.
    assert row["org_string"] == text.upper()
    assert row["doc_count"] == "8"
    titles = [row[name] for name in gold.TITLE_COLUMNS]
    assert len(set(titles)) == 5 and all(title.endswith(f"about {text}") for title in titles)
    # A string with one document has one title.
    last = sheet[key[world["held_out"][-1]]["org_string"]]
    assert [last[name] for name in gold.TITLE_COLUMNS].count("") == 4


def test_the_lookup_file_lists_the_companies_of_the_snapshot(world: dict[str, Any]) -> None:
    lookup = world["folder"] / "lookup.csv"

    assert draw(world, "--lookup", str(lookup)).exit_code == 0

    rows = read(lookup)
    assert list(rows[0]) == list(gold.LOOKUP_COLUMNS)
    assert len(rows) == 60
    assert rows[0] == {
        "cik": "1000",
        "name": world["held_out"][0].upper(),
        "tickers": "T0",
        "exchanges": "NYSE",
        "former_names": "",
    }


def test_a_second_draw_repeats_the_sheet_and_a_sheet_with_labels_is_kept(
    world: dict[str, Any],
) -> None:
    sheet = world["folder"] / "sheet.csv"
    assert draw(world).exit_code == 0
    first = sheet.read_text(encoding="utf-8")
    key = (world["folder"] / "sheet.key.csv").read_text(encoding="utf-8")

    assert draw(world).exit_code == 0
    assert sheet.read_text(encoding="utf-8") == first
    assert (world["folder"] / "sheet.key.csv").read_text(encoding="utf-8") == key

    rows = read(sheet)
    rows[0]["label"] = "not_a_company"
    with sheet.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(gold.SHEET_COLUMNS), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    labelled = sheet.read_text(encoding="utf-8")
    refused = draw(world)
    assert refused.exit_code == 1
    assert "holds labels and is not overwritten" in refused.output
    assert sheet.read_text(encoding="utf-8") == labelled


def test_a_stack_without_a_promoted_snapshot_is_refused(stack: str, tmp_path: Path) -> None:
    result = runner.invoke(
        app, ["er", "sample-gold", "--sheet", str(tmp_path / "s.csv"), "--key", str(tmp_path / "k")]
    )

    assert result.exit_code == 1
    assert "no alias snapshot is promoted" in result.output
