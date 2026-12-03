"""The lookup seeds of the news marts as the repository holds them (week 4 plan 3.3, WP-07)."""

from __future__ import annotations

import csv
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parents[2]
SEEDS = REPO / "dbt" / "seeds"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, REPO / "tools" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


tool = load("build_lookup_seeds")


def rows(name: str) -> list[dict[str, str]]:
    with (SEEDS / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def test_the_four_seeds_follow_their_rules() -> None:
    counts = tool.check(SEEDS)

    # The numbers of the two lookup files of GDELT (week 4 plan, finding F24).
    assert (counts[tool.CAMEO_FILE], counts[tool.FIPS_FILE]) == (310, 274)
    assert counts[tool.DIVISION_FILE] == 10
    assert counts[tool.SIC_FILE] >= 400


def test_the_sic_seed_is_the_code_list_of_the_sec_with_an_office_for_each_code() -> None:
    codes = rows(tool.SIC_FILE)

    # The SIC code list page of the SEC, recorded on 2026-12-03: 444 codes.
    assert len(codes) == 444
    assert all(row["office"].strip() for row in codes)
    by_code = {row["sic"]: row for row in codes}
    assert by_code["0100"]["industry_title"] == "AGRICULTURAL PRODUCTION-CROPS"
    assert by_code["7372"]["office"] == "Office of Technology"


def test_the_event_codes_have_twenty_root_codes() -> None:
    codes = [row["event_code"] for row in rows(tool.CAMEO_FILE)]

    assert sorted(code for code in codes if len(code) == 2) == [f"{n:02d}" for n in range(1, 21)]


def test_the_country_codes_are_fips_codes_and_not_iso_codes() -> None:
    names = {row["country_code"]: row["country_name"] for row in rows(tool.FIPS_FILE)}

    # In ISO 3166 the code CH is Switzerland (week 4 plan, difference D55).
    assert (names["CH"], names["SZ"]) == ("China", "Switzerland")
    assert names["US"] == "United States"


def test_the_ten_divisions_cover_the_major_groups_of_the_manual() -> None:
    divisions = {row["division"]: row for row in rows(tool.DIVISION_FILE)}
    by_group = tool.divisions(SEEDS)

    assert sorted(divisions) == list("ABCDEFGHIJ")
    assert (divisions["D"]["division_title"], by_group[20], by_group[39]) == (
        "Manufacturing",
        "D",
        "D",
    )
    assert (by_group[1], by_group[67], by_group[70], by_group[99]) == ("A", "H", "I", "J")
    # No major group has the numbers between two divisions.
    assert sorted(set(range(1, 100)) - set(by_group)) == [18, 19, 68, 69, 90]


def test_every_seed_has_an_entry_in_the_attribution_file() -> None:
    text = (SEEDS / "ATTRIBUTION.md").read_text(encoding="utf-8")

    for name in (tool.CAMEO_FILE, tool.FIPS_FILE, tool.SIC_FILE, tool.DIVISION_FILE):
        assert f"`{name}`" in text, name
    assert "The GDELT Project" in text and "https://www.gdeltproject.org/" in text
    assert "U.S. Securities and Exchange Commission" in text
    assert "https://www.osha.gov/data/sic-manual" in text
