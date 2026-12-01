"""The draw of the second sheet of the gold set (week 4 plan 3.3 and WP-04)."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pytest

from gbmi.core.text import org_string_id
from gbmi.er import gold
from gbmi.er.gold import ALIAS_EQUAL, HIGH_VOLUME, RANDOM, SHORT_NAME, draw_sheet
from gbmi.er.seeds import is_open_side


def population(size: int = 9000) -> dict[str, int]:
    """Strings of both sides in three bands of the document count; every third is one word."""
    found: dict[str, int] = {}
    for number in range(size):
        text = f"n{number:04d}" if number % 3 == 0 else f"company {number:04d} group"
        if number < size // 3:
            found[text] = 100 + size - number
        elif number < 2 * size // 3:
            found[text] = 10 + number % 90
        else:
            found[text] = 1 + number % 9
    return found


def aliases(documents: dict[str, int]) -> set[str]:
    """Every fifth string of several words is an alias, in each band of the document count."""
    names = [text for text in documents if " " in text]
    return set(names[::5])


def test_the_draw_has_four_strata_from_the_held_out_side() -> None:
    documents = population()
    known = aliases(documents)

    drawn = draw_sheet(documents, known)

    assert len(drawn) == 200
    assert Counter(row.stratum for row in drawn) == gold.SIZES
    assert len({row.org_string_norm for row in drawn}) == 200
    assert not [row for row in drawn if is_open_side(row.org_string_norm)]
    # The sheet stands in the order of the identifiers, which shows no stratum.
    identifiers = [org_string_id(row.org_string_norm) for row in drawn]
    assert identifiers == sorted(identifiers)
    assert all(row.documents == documents[row.org_string_norm] for row in drawn)


def test_each_stratum_follows_its_rule() -> None:
    documents = population()
    known = aliases(documents)
    held_out = sorted(
        (text for text in documents if not is_open_side(text)),
        key=lambda text: (-documents[text], text),
    )

    drawn = {row.org_string_norm: row for row in draw_sheet(documents, known)}
    by_stratum: dict[str, list[gold.Drawn]] = {}
    for row in drawn.values():
        by_stratum.setdefault(row.stratum, []).append(row)

    assert {row.org_string_norm for row in by_stratum[HIGH_VOLUME]} == set(held_out[:30])
    for row in by_stratum[SHORT_NAME]:
        assert " " not in row.org_string_norm and len(row.org_string_norm) <= 6
        assert row.org_string_norm in held_out[:2000]
    assert Counter(row.band for row in by_stratum[ALIAS_EQUAL]) == {
        "100_or_more": 34,
        "10_to_99": 33,
        "1_to_9": 33,
    }
    for row in by_stratum[ALIAS_EQUAL]:
        assert row.org_string_norm in known
        lowest = {"100_or_more": 100, "10_to_99": 10, "1_to_9": 1}[row.band]
        highest = {"100_or_more": 10**9, "10_to_99": 99, "1_to_9": 9}[row.band]
        assert lowest <= row.documents <= highest
    assert all(row.band == "" for row in drawn.values() if row.stratum != ALIAS_EQUAL)
    assert len(by_stratum[RANDOM]) == 30


def test_a_second_draw_with_the_seed_repeats_the_sheet_and_another_seed_does_not() -> None:
    documents = population()
    known = aliases(documents)

    first = draw_sheet(documents, known)

    assert draw_sheet(dict(reversed(list(documents.items()))), known) == first
    assert draw_sheet(documents, known, seed=1) != first


def test_the_strings_of_the_first_sheet_and_of_the_open_side_are_never_drawn() -> None:
    documents = population()
    first = draw_sheet(documents, aliases(documents))
    excluded = {row.org_string_norm for row in first[:150]}

    again = draw_sheet(documents, aliases(documents), exclude=excluded)

    assert len(again) == 200
    assert not {row.org_string_norm for row in again} & excluded


def test_a_base_form_which_equals_an_alias_counts_for_the_stratum() -> None:
    names = [f"maker {number} corp" for number in range(400)]
    documents = {text: 5 for text in names if not is_open_side(text)}

    drawn = draw_sheet(documents, {text.removesuffix(" corp") for text in documents})

    # No string is one word, and 5 documents are the lowest band: the band takes the 100.
    assert Counter(row.stratum for row in drawn) == {
        HIGH_VOLUME: 30,
        ALIAS_EQUAL: 100,
        RANDOM: 70,
    }
    assert {row.band for row in drawn if row.stratum == ALIAS_EQUAL} == {"1_to_9"}


def test_a_small_population_gives_every_string_once() -> None:
    documents = dict.fromkeys((f"tiny {number}" for number in range(200)), 2)
    held_out = {text for text in documents if not is_open_side(text)}
    assert 60 < len(held_out) < 140

    drawn = draw_sheet(documents, set())

    assert {row.org_string_norm for row in drawn} == held_out
    assert Counter(row.stratum for row in drawn) == {
        HIGH_VOLUME: 30,
        RANDOM: len(held_out) - 30,
    }


def test_a_sheet_with_a_label_is_recognised(tmp_path: Path) -> None:
    sheet = tmp_path / "sheet.csv"
    header = ",".join(gold.SHEET_COLUMNS)

    assert gold.holds_labels(sheet) is False
    sheet.write_text(f"{header}\nAcme,3,,,,,,,,\n", encoding="utf-8")
    assert gold.holds_labels(sheet) is False
    sheet.write_text(f"{header}\nAcme,3,,,,,,not_a_company,,\n", encoding="utf-8")
    assert gold.holds_labels(sheet) is True


def test_the_strings_of_the_first_sheet_are_read_in_the_normal_form(tmp_path: Path) -> None:
    sheet = tmp_path / "first.csv"
    sheet.write_text("org_string,label\nWells Fargo & Company,\nNVIDIA,\n", encoding="utf-8")

    assert gold.first_sheet_strings(sheet) == {"wells fargo company", "nvidia"}


@pytest.mark.parametrize("stratum", [HIGH_VOLUME, SHORT_NAME, ALIAS_EQUAL, RANDOM])
def test_the_planned_sizes_add_up_to_200(stratum: str) -> None:
    assert sum(gold.SIZES.values()) == 200 and gold.SIZES[stratum] > 0
    assert sum(size for _, _, size in gold.BANDS) == gold.SIZES[ALIAS_EQUAL]
