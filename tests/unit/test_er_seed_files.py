"""The seed files of entity resolution as the repository holds them (week 4 plan 3.3, WP-03).

The readers of ``gbmi.er.seeds`` accept the files. The tests here hold the rules which the
content has to follow: the open side for the negative list, a short name for each watchlist
company, a confirming page for each brand and each subsidiary, and the form of the rows of a
review round.
"""

from __future__ import annotations

import csv
import re
from pathlib import Path

from gbmi.core.text import normalise_text
from gbmi.er import seeds
from gbmi.er.review import QUEUE_DECISIONS

REPO = Path(__file__).resolve().parents[2]
SEEDS = REPO / "dbt" / "seeds"
GOLD_SHEET = REPO / "config" / "labelling" / "gold_sheet_v0.csv"
PROFILE_COMMON_WORDS = {"shell", "visa", "oracle", "intel"}


def watchlist() -> set[int]:
    with (SEEDS / "watchlist.csv").open(encoding="utf-8", newline="") as stream:
        return {int(row["cik"]) for row in csv.DictReader(stream)}


def first_gold_sheet() -> set[str]:
    with GOLD_SHEET.open(encoding="utf-8", newline="") as stream:
        return {normalise_text(row["org_string"]) for row in csv.DictReader(stream)}


def test_the_readers_accept_the_four_files() -> None:
    counts = seeds.check_seeds(SEEDS)

    assert set(counts) == {
        seeds.CURATED_FILE,
        seeds.NEGATIVE_FILE,
        seeds.AMBIGUOUS_FILE,
        seeds.OVERRIDE_FILE,
    }
    assert counts[seeds.CURATED_FILE] >= 50
    assert counts[seeds.NEGATIVE_FILE] > 0 and counts[seeds.AMBIGUOUS_FILE] >= 4


def test_the_negative_list_holds_only_the_open_side_and_the_first_gold_sheet() -> None:
    # The held-out half of the gold set is drawn from the held-out side: a list which was
    # written with a string of that side in view would make the measured precision too good.
    sheet = first_gold_sheet()
    entries = seeds.read_negative_list(SEEDS)

    outside = [
        entry.org_string_norm
        for entry in entries
        if not seeds.is_open_side(entry.org_string_norm) and entry.org_string_norm not in sheet
    ]

    assert outside == []
    # Both sources are in use: the test would pass on an empty list as well.
    assert any(seeds.is_open_side(entry.org_string_norm) for entry in entries)
    assert any(not seeds.is_open_side(entry.org_string_norm) for entry in entries)


def test_the_two_lists_do_not_name_a_curated_alias() -> None:
    curated = {row.alias_norm for row in seeds.read_curated_aliases(SEEDS)}
    negative = {entry.org_string_norm for entry in seeds.read_negative_list(SEEDS)}
    ambiguous = {alias.alias_norm for alias in seeds.read_ambiguity_list(SEEDS)}

    # A string of the negative list is rejected before any alias is read, and a mark of a
    # curated alias stands in the curated seed: an alias in two files would hide one rule.
    assert curated & negative == set()
    assert curated & ambiguous == set()
    assert negative & ambiguous == set()
    assert ambiguous >= PROFILE_COMMON_WORDS


def test_each_watchlist_company_has_a_short_name_and_no_other_company_has_an_alias() -> None:
    curated = seeds.read_curated_aliases(SEEDS)
    companies = watchlist()

    assert {row.cik for row in curated} == companies
    assert {row.cik for row in curated if row.alias_kind == seeds.SHORT_NAME} == companies
    assert len(companies) == 50


def test_a_brand_and_a_subsidiary_name_the_page_which_confirms_the_owner() -> None:
    owned = [
        row
        for row in seeds.read_curated_aliases(SEEDS)
        if row.alias_kind in (seeds.BRAND, seeds.SUBSIDIARY)
    ]

    assert owned
    for row in owned:
        pages = re.findall(r"https://([^/\s]+)/", row.note)
        assert pages, row.alias
        # The owner is confirmed by a page outside sec.gov (week 4 plan 3.3).
        assert not any(page.endswith("sec.gov") for page in pages), row.alias
        assert re.search(r"read on \d{4}-\d{2}-\d{2}", row.note), row.alias


def test_an_override_row_names_its_queue_file_and_a_file_decides_a_string_once() -> None:
    overrides = seeds.read_overrides(SEEDS)
    kinds = "|".join(sorted(QUEUE_DECISIONS))
    # The name of a queue file: the kind, the day of the export and the match version.
    queue_file = re.compile(rf"({kinds})_\d{{4}}-\d{{2}}-\d{{2}}_m[0-9a-f]{{12}}\.csv")

    assert overrides
    assert [row.queue_file for row in overrides if not queue_file.fullmatch(row.queue_file)] == []
    # The import refuses a file with two decisions for one string. Across files the latest
    # row of a string wins, so a later round may decide a string again.
    decided = [(row.queue_file, row.org_string_norm) for row in overrides]
    assert len(decided) == len(set(decided))


def test_no_override_decides_a_string_of_the_negative_list() -> None:
    # The cascade rejects a string of the negative list before the cascade reads an override:
    # an override of such a string would never come into force.
    negative = {entry.org_string_norm for entry in seeds.read_negative_list(SEEDS)}
    overridden = {row.org_string_norm for row in seeds.read_overrides(SEEDS)}

    assert negative & overridden == set()
