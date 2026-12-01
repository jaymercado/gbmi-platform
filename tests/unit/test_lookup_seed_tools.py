"""The tool which builds the lookup seeds of the news marts (week 4 plan, WP-07 step 1).

The tests work on small texts. ``test_lookup_seed_files.py`` holds the rules of the files of the
repository.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

TOOLS = Path(__file__).resolve().parents[2] / "tools"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, TOOLS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


tool = load("build_lookup_seeds")

CAMEO = (
    "CAMEOEVENTCODE\tEVENTDESCRIPTION\r\n"
    "01\tMAKE PUBLIC STATEMENT\r\n"
    "010\tMake statement, not specified below\r\n"
    "0211\tAppeal for economic cooperation\r\n"
    "02\tAPPEAL\r\n"
)
FIPS = "CH\tChina\r\nSZ\tSwitzerland\r\nBF\tBahamas, The\r\n"


def test_the_cameo_file_gives_one_row_for_each_code_without_the_header() -> None:
    assert tool.cameo_rows(CAMEO) == [
        ("01", "MAKE PUBLIC STATEMENT"),
        ("010", "Make statement, not specified below"),
        ("0211", "Appeal for economic cooperation"),
        ("02", "APPEAL"),
    ]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("01\tMAKE PUBLIC STATEMENT\n", "header line"),
        ("CAMEOEVENTCODE\tEVENTDESCRIPTION\n1\tToo short\n", "two to four digits"),
        ("CAMEOEVENTCODE\tEVENTDESCRIPTION\n01\tA\n01\tB\n", "stand in two lines"),
        ("CAMEOEVENTCODE\tEVENTDESCRIPTION\n010\tNo root above\n", "no root code"),
        ("CAMEOEVENTCODE\tEVENTDESCRIPTION\n01 A\n", "not two cells"),
        ("CAMEOEVENTCODE\tEVENTDESCRIPTION\n01\tNA\n", "reads as a missing value"),
    ],
)
def test_a_cameo_file_which_breaks_a_rule_is_refused(text: str, message: str) -> None:
    with pytest.raises(tool.SeedError, match=message):
        tool.cameo_rows(text)


def test_the_fips_file_has_no_header_and_keeps_the_names() -> None:
    assert tool.fips_rows(FIPS) == [
        ("CH", "China"),
        ("SZ", "Switzerland"),
        ("BF", "Bahamas, The"),
    ]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("CHN\tChina\n", "two capital letters"),
        ("ch\tChina\n", "two capital letters"),
        ("CH\tChina\nCH\tChina again\n", "stand in two lines"),
        ("CH\t\n", "empty or reads as a missing value"),
    ],
)
def test_a_fips_file_which_breaks_a_rule_is_refused(text: str, message: str) -> None:
    with pytest.raises(tool.SeedError, match=message):
        tool.fips_rows(text)


def test_a_sic_code_takes_the_description_of_the_most_companies() -> None:
    companies = [
        ("7372", "Services-Prepackaged Software"),
        ("7372", "Services-Prepackaged  Software"),
        ("7372", "Prepackaged Software"),
        ("1000", "Metal Mining"),
        ("2000", "Food B"),
        ("2000", "Food A"),
        (None, None),
        ("", "No code"),
        ("3990", None),
        ("0000", "Not a code"),
    ]

    # Two spellings with different spaces are one description; a tie takes the smaller text.
    assert tool.sic_rows(companies) == [
        ("1000", "", "Metal Mining"),
        ("2000", "", "Food A"),
        ("7372", "", "Services-Prepackaged Software"),
    ]


def test_a_sic_code_which_is_no_code_of_four_digits_is_refused() -> None:
    with pytest.raises(tool.SeedError, match="four digits"):
        tool.sic_rows([("737", "Too short")])


def test_a_seed_is_written_as_csv_with_quotes_where_a_cell_holds_a_comma() -> None:
    text = tool.seed_text(tool.FIPS_HEADER, tool.fips_rows(FIPS))

    assert text == 'country_code,country_name\nCH,China\nSZ,Switzerland\nBF,"Bahamas, The"\n'


def seeds(folder: Path, **changes: str) -> Path:
    files = {
        tool.CAMEO_FILE: "event_code,description\n01,STATEMENT\n010,Make statement\n",
        tool.FIPS_FILE: "country_code,country_name\nCH,China\n",
        tool.SIC_FILE: "sic,office,industry_title\n1000,,Metal Mining\n7372,,Software\n",
        tool.DIVISION_FILE: (
            "division,division_title,first_major_group,last_major_group\n"
            "B,Mining,10,14\nI,Services,70,89\n"
        ),
    }
    for name, text in {**files, **changes}.items():
        (folder / name).write_text(text, encoding="utf-8")
    return folder


def test_the_check_reads_the_four_seeds(tmp_path: Path) -> None:
    assert tool.check(seeds(tmp_path)) == {
        tool.CAMEO_FILE: 2,
        tool.FIPS_FILE: 1,
        tool.SIC_FILE: 2,
        tool.DIVISION_FILE: 2,
    }
    assert tool.main(["check", "--seeds", str(tmp_path)]) == 0


@pytest.mark.parametrize(
    ("name", "text", "message"),
    [
        ("sic_code.csv", "sic,office,industry_title\n1500,,Building\n", "lies in no division"),
        ("sic_code.csv", "sic,office,industry_title\n7372,,B\n1000,,A\n", "not in order"),
        ("sic_code.csv", "sic,office,industry_title\n1000,,\n", "with a title"),
        ("sic_code.csv", "sic,industry_title\n1000,Metal\n", "the header is not"),
        (
            "sic_division.csv",
            "division,division_title,first_major_group,last_major_group\n"
            "B,Mining,10,14\nI,Services,14,89\n",
            "lies in two divisions",
        ),
        (
            "sic_division.csv",
            "division,division_title,first_major_group,last_major_group\n"
            "I,Services,70,89\nB,Mining,10,14\n",
            "single letters in order",
        ),
        ("cameo_event_code.csv", "event_code,description\n010,Make statement\n", "no root code"),
        ("fips_country.csv", "country_code,country_name\nCH,China\nCH,China\n", "two lines"),
    ],
)
def test_a_seed_which_breaks_a_rule_fails_the_check(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], name: str, text: str, message: str
) -> None:
    folder = seeds(tmp_path, **{name: text})

    with pytest.raises(tool.SeedError, match=message):
        tool.check(folder)
    assert tool.main(["check", "--seeds", str(folder)]) == 1
    assert message in capsys.readouterr().err


def test_the_command_gdelt_writes_the_two_seeds(tmp_path: Path) -> None:
    cameo, fips = tmp_path / "cameo.txt", tmp_path / "fips.txt"
    cameo.write_text(CAMEO, encoding="utf-8", newline="")
    fips.write_text(FIPS, encoding="utf-8", newline="")

    code = tool.main(
        ["gdelt", "--cameo", str(cameo), "--fips", str(fips), "--seeds", str(tmp_path)]
    )

    assert code == 0
    assert (tmp_path / tool.CAMEO_FILE).read_text(encoding="utf-8").splitlines()[:2] == [
        "event_code,description",
        "01,MAKE PUBLIC STATEMENT",
    ]
    assert (tmp_path / tool.FIPS_FILE).read_text(encoding="utf-8").splitlines()[1] == "CH,China"
