"""The gold set v1 as the repository holds it (week 4 plan 3.3 and WP-04).

The second sheet is the held-out half: 200 strings of the held-out side, drawn in four strata
and labelled in two passes with a third pass for the rows on which the two passes differ
(change C29). The key file holds the stratum of each row and the labels of each pass. The seed
``er_gold_label.csv`` is built from the two sheets.
"""

from __future__ import annotations

import csv
import importlib.util
import re
import sys
from collections import Counter
from pathlib import Path

import pytest

from gbmi.core.text import normalise_text, org_string_id
from gbmi.er import gold
from gbmi.er.seeds import is_open_side

REPO = Path(__file__).resolve().parents[2]
LABELLING = REPO / "config" / "labelling"
SHEET = LABELLING / "gold_sheet_v1_draw2.csv"
KEY = LABELLING / "gold_sheet_v1_draw2.key.csv"
FIRST_SHEET = LABELLING / "gold_sheet_v0.csv"
SEED = REPO / "dbt" / "seeds" / "er_gold_label.csv"
LABELS = {"company_in_universe", "company_not_in_universe", "not_a_company", "ambiguous"}
CIK = re.compile(r"[1-9][0-9]{0,9}")
PASS_COLUMNS = [
    "label_pass_1",
    "cik_pass_1",
    "label_pass_2",
    "cik_pass_2",
    "label_pass_3",
    "cik_pass_3",
]

_SPEC = importlib.util.spec_from_file_location(
    "build_gold_seed", REPO / "tools" / "build_gold_seed.py"
)
assert _SPEC is not None and _SPEC.loader is not None
build_gold_seed = importlib.util.module_from_spec(_SPEC)
sys.modules["build_gold_seed"] = build_gold_seed
_SPEC.loader.exec_module(build_gold_seed)


def read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        return list(reader.fieldnames or []), list(reader)


@pytest.fixture(scope="module")
def sheet() -> list[dict[str, str]]:
    columns, rows = read(SHEET)
    assert columns == list(gold.SHEET_COLUMNS)
    return rows


@pytest.fixture(scope="module")
def key() -> list[dict[str, str]]:
    columns, rows = read(KEY)
    assert columns == [*gold.KEY_COLUMNS, *PASS_COLUMNS]
    return rows


@pytest.fixture(scope="module")
def seed() -> list[dict[str, str]]:
    columns, rows = read(SEED)
    assert columns == list(build_gold_seed.COLUMNS)
    return rows


def test_the_second_sheet_has_200_labelled_rows(sheet: list[dict[str, str]]) -> None:
    assert len(sheet) == 200
    assert all(None not in row and None not in row.values() for row in sheet)
    assert len({row["org_string"] for row in sheet}) == 200
    assert all(row["doc_count"].isdigit() and int(row["doc_count"]) > 0 for row in sheet)
    assert all(row["title_1"] for row in sheet)
    assert {row["label"] for row in sheet} <= LABELS


def test_a_cik_goes_with_a_universe_label(sheet: list[dict[str, str]]) -> None:
    for number, row in enumerate(sheet, start=1):
        label, cik = row["label"], row["cik"]
        if label == "company_in_universe":
            assert CIK.fullmatch(cik), f"row {number} needs a CIK, digits only"
        elif label == "ambiguous":
            assert cik == "" or CIK.fullmatch(cik), f"row {number}: the CIK is not digits only"
        else:
            assert cik == "", f"row {number} has a CIK but the label {label}"


def test_the_key_file_gives_the_four_strata_in_the_order_of_the_sheet(
    sheet: list[dict[str, str]], key: list[dict[str, str]]
) -> None:
    assert [row["org_string"] for row in key] == [row["org_string"] for row in sheet]
    assert Counter(row["stratum"] for row in key) == gold.SIZES
    bands = Counter(row["band"] for row in key if row["stratum"] == gold.ALIAS_EQUAL)
    assert bands == {name: size for name, _, size in gold.BANDS}
    assert {row["band"] for row in key if row["stratum"] != gold.ALIAS_EQUAL} == {""}
    # The sheet stands in the order of the identifiers: the order shows no stratum.
    identifiers = [row["org_string_id"] for row in key]
    assert identifiers == sorted(identifiers)
    for row in key:
        assert row["org_string_norm"] == normalise_text(row["org_string"])
        assert row["org_string_id"] == org_string_id(row["org_string_norm"])


def test_every_string_of_the_second_sheet_lies_on_the_held_out_side(
    key: list[dict[str, str]],
) -> None:
    first = gold.first_sheet_strings(FIRST_SHEET)

    assert [row["org_string"] for row in key if is_open_side(row["org_string_norm"])] == []
    assert [row["org_string"] for row in key if row["org_string_norm"] in first] == []


def test_the_label_of_a_row_follows_the_passes(
    sheet: list[dict[str, str]], key: list[dict[str, str]]
) -> None:
    decided = 0
    for number, (row, passes) in enumerate(zip(sheet, key, strict=True), start=1):
        first = (passes["label_pass_1"], passes["cik_pass_1"])
        second = (passes["label_pass_2"], passes["cik_pass_2"])
        third = (passes["label_pass_3"], passes["cik_pass_3"])
        assert first[0] in LABELS and second[0] in LABELS, number
        if first == second:
            # The two passes agree: no third pass, and the label is the label of the passes.
            assert third == ("", ""), number
            assert (row["label"], row["cik"]) == first, number
        else:
            decided += 1
            assert third[0] in LABELS, number
            assert (row["label"], row["cik"]) == third, number
    assert decided < len(sheet)


def test_the_seed_equals_the_two_sheets(seed: list[dict[str, str]]) -> None:
    built = build_gold_seed.build(FIRST_SHEET, SHEET, KEY)

    assert SEED.read_text(encoding="utf-8") == build_gold_seed.render(built)
    assert len(seed) >= 400
    assert Counter(row["half"] for row in seed) == {"tuning": 200, "held_out": 200}
    assert Counter(row["doc_count_basis"] for row in seed) == {"8_slots": 200, "30_days": 200}


def test_no_string_stands_in_the_seed_twice(seed: list[dict[str, str]]) -> None:
    assert len({row["org_string_norm"] for row in seed}) == len(seed)
    assert len({row["org_string_id"] for row in seed}) == len(seed)
    for row in seed:
        assert row["org_string_id"] == org_string_id(row["org_string_norm"])
        assert row["label"] in LABELS
        # The held-out half lies on the held-out side; the tuning half is the first sheet.
        if row["half"] == "held_out":
            assert not is_open_side(row["org_string_norm"])
            assert row["sheet"] == "v1_draw2" and row["stratum"] in gold.SIZES
        else:
            assert row["sheet"] == "v0" and row["stratum"] in ("top", "random")
