"""The two tools of the gold set: the merge of the labelling passes and the seed builder.

The tests work on small sheets in a temporary folder. ``test_gold_seed_file.py`` holds the
rules of the files of the repository.
"""

from __future__ import annotations

import csv
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

from gbmi.core.text import org_string_id

TOOLS = Path(__file__).resolve().parents[2] / "tools"
SHEET_HEADER = "org_string,doc_count,title_1,title_2,title_3,title_4,title_5,label,cik,note"
KEY_HEADER = "org_string_id,org_string_norm,org_string,stratum,band"
PASS_HEADER = "row,org_string,label,cik,note"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, TOOLS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


merge = load("merge_label_passes")
seed = load("build_gold_seed")

STRINGS = ["Acme Corp", "Springfield", "Globex", "Initech, Inc."]


def write(path: Path, header: str, lines: list[str]) -> Path:
    path.write_text("\n".join([header, *lines]) + "\n", encoding="utf-8")
    return path


def read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


@pytest.fixture
def files(tmp_path: Path) -> dict[str, Path]:
    """A sheet of four rows, its key file, and two passes which differ on rows 3 and 4."""
    sheet = write(
        tmp_path / "sheet.csv",
        SHEET_HEADER,
        [
            "Acme Corp,9,t,,,,,,,",
            "Springfield,5,t,,,,,,,",
            "Globex,3,t,,,,,,,",
            '"Initech, Inc.",1,t,,,,,,,',
        ],
    )
    key = write(
        tmp_path / "sheet.key.csv",
        KEY_HEADER,
        [
            "id1,acme corp,Acme Corp,alias_equal,1_to_9",
            "id2,springfield,Springfield,random,",
            "id3,globex,Globex,short_name,",
            'id4,initech inc,"Initech, Inc.",high_volume,',
        ],
    )
    first = write(
        tmp_path / "pass_1.csv",
        PASS_HEADER,
        [
            "1,Acme Corp,company_in_universe,11,",
            "2,Springfield,not_a_company,,a place",
            "3,Globex,company_in_universe,33,",
            '4,"Initech, Inc.",company_not_in_universe,,private',
        ],
    )
    second = write(
        tmp_path / "pass_2.csv",
        PASS_HEADER,
        [
            "1,Acme Corp,company_in_universe,11,another note",
            "2,Springfield,not_a_company,,",
            "3,Globex,company_in_universe,34,",
            '4,"Initech, Inc.",not_a_company,,',
        ],
    )
    return {"sheet": sheet, "key": key, "first": first, "second": second, "folder": tmp_path}


def run(module: ModuleType, monkeypatch: pytest.MonkeyPatch, *arguments: object) -> int:
    monkeypatch.setattr(sys, "argv", ["tool", *(str(argument) for argument in arguments)])
    return int(module.main())


def test_the_rows_which_differ_go_to_the_third_pass_without_a_label(
    files: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    out = files["folder"] / "differ.csv"

    code = run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--pass-1", files["first"], "--pass-2", files["second"],
        "--differ-out", out,
    )  # fmt: skip

    assert code == 0
    rows = read(out)
    # Row 3 differs in the CIK alone, row 4 in the label.
    assert [(row["row"], row["org_string"]) for row in rows] == [
        ("3", "Globex"),
        ("4", "Initech, Inc."),
    ]
    assert {(row["label"], row["cik"], row["note"]) for row in rows} == {("", "", "")}
    printed = capsys.readouterr().out
    assert '"rows_on_which_the_passes_agree": 2' in printed
    assert '"rows_which_differ_in_the_label": 1' in printed
    assert '"rows_which_differ_in_the_cik_alone": 1' in printed
    # The summary names counts and no string.
    assert "Globex" not in printed
    # The sheet itself is unchanged.
    assert {row["label"] for row in read(files["sheet"])} == {""}


def test_the_merge_takes_the_agreed_label_or_the_label_of_the_third_pass(
    files: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    third = write(
        files["folder"] / "pass_3.csv",
        PASS_HEADER,
        ["3,Globex,company_in_universe,34,the newer company", '4,"Initech, Inc.",ambiguous,,'],
    )

    code = run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", files["first"],
        "--pass-2", files["second"], "--pass-3", third,
    )  # fmt: skip

    assert code == 0
    sheet = read(files["sheet"])
    assert [(row["label"], row["cik"], row["note"]) for row in sheet] == [
        ("company_in_universe", "11", ""),
        ("not_a_company", "", "a place"),
        ("company_in_universe", "34", "the newer company"),
        ("ambiguous", "", ""),
    ]
    # The other columns of the sheet stay.
    assert [row["doc_count"] for row in sheet] == ["9", "5", "3", "1"]
    key = read(files["key"])
    assert list(key[0]) == [*KEY_HEADER.split(","), *merge.KEY_PASS_COLUMNS]
    assert [row["stratum"] for row in key] == ["alias_equal", "random", "short_name", "high_volume"]
    assert (key[0]["label_pass_1"], key[0]["label_pass_2"], key[0]["label_pass_3"]) == (
        "company_in_universe",
        "company_in_universe",
        "",
    )
    assert (key[2]["cik_pass_1"], key[2]["cik_pass_2"], key[2]["cik_pass_3"]) == ("33", "34", "34")
    assert (key[3]["label_pass_1"], key[3]["label_pass_2"], key[3]["label_pass_3"]) == (
        "company_not_in_universe",
        "not_a_company",
        "ambiguous",
    )
    printed = capsys.readouterr().out
    assert '"third_pass_equals_pass_2": 1' in printed
    assert '"third_pass_equals_neither": 1' in printed
    # A second merge gives the same two files.
    before = (files["sheet"].read_text(), files["key"].read_text())
    assert run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", files["first"],
        "--pass-2", files["second"], "--pass-3", third,
    ) == 0  # fmt: skip
    assert (files["sheet"].read_text(), files["key"].read_text()) == before


@pytest.mark.parametrize(
    ("lines", "problem"),
    [
        (["1,Acme Corp,company_in_universe,11,"], "does not hold every row"),
        (
            [
                "1,Acme,company_in_universe,11,",
                "2,Springfield,not_a_company,,",
                "3,Globex,not_a_company,,",
                '4,"Initech, Inc.",not_a_company,,',
            ],
            "row 1 does not name the string of the sheet",
        ),
        (
            [
                "1,Acme Corp,company,11,",
                "2,Springfield,not_a_company,,",
                "3,Globex,not_a_company,,",
                '4,"Initech, Inc.",not_a_company,,',
            ],
            "row 1 has no label of the four",
        ),
        (
            [
                "1,Acme Corp,company_in_universe,,",
                "2,Springfield,not_a_company,,",
                "3,Globex,not_a_company,,",
                '4,"Initech, Inc.",not_a_company,,',
            ],
            "row 1 needs a CIK",
        ),
        (
            [
                "1,Acme Corp,not_a_company,11,",
                "2,Springfield,not_a_company,,",
                "3,Globex,not_a_company,,",
                '4,"Initech, Inc.",not_a_company,,',
            ],
            "row 1 has a CIK but the label not_a_company",
        ),
        (
            [
                "1,Acme Corp,company_in_universe,11,",
                "1,Acme Corp,company_in_universe,11,",
            ],
            "the row number 1 is unknown or stands twice",
        ),
    ],
)
def test_a_pass_which_does_not_fit_the_sheet_is_refused(
    files: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lines: list[str],
    problem: str,
) -> None:
    broken = write(files["folder"] / "broken.csv", PASS_HEADER, lines)
    third = write(files["folder"] / "pass_3.csv", PASS_HEADER, [])

    code = run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", broken,
        "--pass-2", files["second"], "--pass-3", third,
    )  # fmt: skip

    assert code == 1
    assert problem in capsys.readouterr().out
    assert {row["label"] for row in read(files["sheet"])} == {""}


def test_the_third_pass_holds_exactly_the_rows_which_differ(
    files: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    third = write(files["folder"] / "pass_3.csv", PASS_HEADER, ["3,Globex,not_a_company,,"])

    code = run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", files["first"],
        "--pass-2", files["second"], "--pass-3", third,
    )  # fmt: skip

    assert code == 1
    assert "does not hold exactly the rows which differ" in capsys.readouterr().out


# --- the seed builder ----------------------------------------------------------------------------


def test_the_markers_of_a_note_are_read_at_the_start_of_each_clause() -> None:
    assert seed.note_markers("") == ""
    assert seed.note_markers("a hotel in Jamaica") == ""
    assert seed.note_markers("brand: a service of the company") == "brand"
    assert seed.note_markers("subsidiary: an airline of the group; otc: no US listing") == (
        "subsidiary+otc"
    )
    assert seed.note_markers("brand: truncated: the name of a newspaper") == "brand+truncated"
    assert seed.note_markers("parsing error: a picture credit") == "parsing_error"
    assert seed.note_markers("generic: the common word; not the brand: of a company") == "generic"


def first_sheet(tmp_path: Path, *lines: str) -> Path:
    header = "org_string,stratum,doc_count,title_1,title_2,title_3,title_4,title_5,label,cik,note"
    return write(tmp_path / "first.csv", header, list(lines))


def test_the_seed_holds_both_halves_with_the_stratum_of_each_row(
    files: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    third = write(
        files["folder"] / "pass_3.csv",
        PASS_HEADER,
        ["3,Globex,company_in_universe,34,", '4,"Initech, Inc.",ambiguous,,'],
    )
    assert run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", files["first"],
        "--pass-2", files["second"], "--pass-3", third,
    ) == 0  # fmt: skip
    first = first_sheet(
        files["folder"],
        "Instagram,top,213,t,,,,,company_in_universe,1326801,brand: a service of the company",
        "United States,top,461,t,,,,,not_a_company,,",
    )

    rows = seed.build(first, files["sheet"], files["key"])

    assert list(rows[0]) == list(seed.COLUMNS)
    assert [(row["org_string"], row["sheet"], row["half"], row["stratum"]) for row in rows] == [
        ("Instagram", "v0", "tuning", "top"),
        ("United States", "v0", "tuning", "top"),
        ("Acme Corp", "v1_draw2", "held_out", "alias_equal"),
        ("Springfield", "v1_draw2", "held_out", "random"),
        ("Globex", "v1_draw2", "held_out", "short_name"),
        ("Initech, Inc.", "v1_draw2", "held_out", "high_volume"),
    ]
    assert [row["doc_count_basis"] for row in rows] == ["8_slots"] * 2 + ["30_days"] * 4
    instagram = rows[0]
    assert (instagram["org_string_norm"], instagram["org_string_id"]) == (
        "instagram",
        org_string_id("instagram"),
    )
    assert (instagram["label"], instagram["cik"], instagram["note_marker"]) == (
        "company_in_universe",
        "1326801",
        "brand",
    )
    assert rows[5]["org_string_norm"] == "initech inc"
    text = seed.render(rows)
    assert text.splitlines()[0] == ",".join(seed.COLUMNS)
    assert len(text.splitlines()) == 7


@pytest.mark.parametrize(
    ("line", "problem"),
    [
        ("Acme,top,3,t,,,,,,,", "has no label of the four"),
        ("Acme,top,3,t,,,,,company_in_universe,,", "needs a CIK"),
        ("Acme,top,3,t,,,,,company_in_universe,007,", "needs a CIK"),
        ("Acme,top,3,t,,,,,not_a_company,11,", "has a CIK but the label"),
        ("Acme,top,3,t,,,,,ambiguous,x1,", "the CIK is not digits only"),
        ("---,top,3,t,,,,,not_a_company,,", "has no letter and no digit"),
        ("ACME CORP,top,3,t,,,,,not_a_company,,", "has the normal form of"),
    ],
)
def test_a_sheet_which_breaks_a_rule_is_refused(
    files: dict[str, Path], monkeypatch: pytest.MonkeyPatch, line: str, problem: str
) -> None:
    third = write(
        files["folder"] / "pass_3.csv",
        PASS_HEADER,
        ["3,Globex,company_in_universe,34,", '4,"Initech, Inc.",ambiguous,,'],
    )
    assert run(
        merge,
        monkeypatch,
        "--sheet", files["sheet"], "--key", files["key"], "--pass-1", files["first"],
        "--pass-2", files["second"], "--pass-3", third,
    ) == 0  # fmt: skip
    first = first_sheet(files["folder"], line)

    with pytest.raises(seed.SheetError, match=problem):
        seed.build(first, files["sheet"], files["key"])
