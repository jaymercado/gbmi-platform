"""The readers of the seed files of entity resolution (week 4 plan 3.3 and WP-03)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from gbmi.core.text import org_string_id
from gbmi.er import seeds

CURATED_HEADER = "alias,cik,alias_kind,is_ambiguous,valid_from,note,added_on"
NEGATIVE_HEADER = "org_string_norm,reason,note,added_on"
AMBIGUOUS_HEADER = "alias_norm,reason,added_on"
OVERRIDE_HEADER = "org_string_norm,decision,cik,reviewed_on,queue_file,note"


def write(directory: Path, name: str, *lines: str) -> Path:
    path = directory / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def folder(tmp_path: Path) -> Path:
    """A seed folder with one valid row or more in each file."""
    write(
        tmp_path,
        seeds.CURATED_FILE,
        CURATED_HEADER,
        "Nvidia,1045810,short_name,false,,the short name of the news,2026-12-01",
        'CNN,1437107,brand,false,2026-10-06,"owner since the date, by a public page",2026-12-01',
        "Reuters,1075124,short_name,true,,the name stands in a text as its source,2026-12-01",
    )
    write(
        tmp_path,
        seeds.NEGATIVE_FILE,
        NEGATIVE_HEADER,
        "united states,place,,2026-12-01",
        "white house,public_body,,2026-12-01",
    )
    write(tmp_path, seeds.AMBIGUOUS_FILE, AMBIGUOUS_HEADER, "shell,a common word,2026-12-01")
    write(
        tmp_path,
        seeds.OVERRIDE_FILE,
        OVERRIDE_HEADER,
        "apple,accept,320193,2026-12-02,queue-2026-12-02-m0123456789ab.csv,",
        "amazon,reject,,2026-12-02,queue-2026-12-02-m0123456789ab.csv,the river",
        "apple,reject,,2026-12-03,queue-2026-12-03-m0123456789ab.csv,taken back",
    )
    return tmp_path


def test_the_four_files_are_read_in_file_order(tmp_path: Path) -> None:
    directory = folder(tmp_path)

    curated = seeds.read_curated_aliases(directory)
    assert [(row.alias, row.alias_norm, row.cik, row.alias_kind) for row in curated] == [
        ("Nvidia", "nvidia", 1045810, seeds.SHORT_NAME),
        ("CNN", "cnn", 1437107, seeds.BRAND),
        ("Reuters", "reuters", 1075124, seeds.SHORT_NAME),
    ]
    assert [row.is_ambiguous for row in curated] == [False, False, True]
    assert [row.valid_from for row in curated] == [None, date(2026, 10, 6), None]
    assert curated[1].note == "owner since the date, by a public page"
    assert curated[0].added_on == date(2026, 12, 1)

    negative = seeds.read_negative_list(directory)
    assert [(row.org_string_norm, row.reason) for row in negative] == [
        ("united states", "place"),
        ("white house", "public_body"),
    ]
    assert [row.alias_norm for row in seeds.read_ambiguity_list(directory)] == ["shell"]
    overrides = seeds.read_overrides(directory)
    assert [(row.org_string_norm, row.decision, row.cik) for row in overrides] == [
        ("apple", seeds.ACCEPT, 320193),
        ("amazon", seeds.REJECT, None),
        ("apple", seeds.REJECT, None),
    ]
    assert seeds.check_seeds(directory) == {
        seeds.CURATED_FILE: 3,
        seeds.NEGATIVE_FILE: 2,
        seeds.AMBIGUOUS_FILE: 1,
        seeds.OVERRIDE_FILE: 3,
    }


def test_the_latest_row_of_a_string_is_the_decision_in_force(tmp_path: Path) -> None:
    overrides = seeds.read_overrides(folder(tmp_path))

    in_force = seeds.latest_overrides(overrides)

    assert {name: row.decision for name, row in in_force.items()} == {
        "apple": seeds.REJECT,
        "amazon": seeds.REJECT,
    }
    assert in_force["apple"].reviewed_on == date(2026, 12, 3)


def test_a_file_with_a_header_and_no_row_is_an_empty_list(tmp_path: Path) -> None:
    write(tmp_path, seeds.OVERRIDE_FILE, OVERRIDE_HEADER)

    assert seeds.read_overrides(tmp_path) == []
    assert seeds.override_digest([]) == seeds.content_digest([])


@pytest.mark.parametrize(
    ("name", "lines", "reader", "problem"),
    [
        (seeds.CURATED_FILE, [], seeds.read_curated_aliases, "the header has to be alias,cik"),
        (
            seeds.CURATED_FILE,
            ["alias,cik"],
            seeds.read_curated_aliases,
            "the header has to be alias,cik,alias_kind",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,short_name,false,,note"],
            seeds.read_curated_aliases,
            "er_curated_alias.csv:2: the row does not have 7 values",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,short_name,false,,note,2026-12-01,more"],
            seeds.read_curated_aliases,
            "er_curated_alias.csv:2: the row does not have 7 values",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "---,1045810,short_name,false,,,2026-12-01"],
            seeds.read_curated_aliases,
            "alias has no letter and no digit",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,nickname,false,,,2026-12-01"],
            seeds.read_curated_aliases,
            "alias_kind is one of brand, short_name, subsidiary",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,short_name,no,,,2026-12-01"],
            seeds.read_curated_aliases,
            "is_ambiguous is true or false",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,0,short_name,false,,,2026-12-01"],
            seeds.read_curated_aliases,
            "cik is a positive whole number",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,10-45,short_name,false,,,2026-12-01"],
            seeds.read_curated_aliases,
            "cik is a positive whole number",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,short_name,false,06.10.2026,,2026-12-01"],
            seeds.read_curated_aliases,
            "valid_from is no date of the form YYYY-MM-DD",
        ),
        (
            seeds.CURATED_FILE,
            [CURATED_HEADER, "Nvidia,1045810,short_name,false,,,"],
            seeds.read_curated_aliases,
            "added_on is no date",
        ),
        (
            seeds.CURATED_FILE,
            [
                CURATED_HEADER,
                "Nvidia,1045810,short_name,false,,,2026-12-01",
                "NVIDIA,1045810,short_name,false,,,2026-12-01",
            ],
            seeds.read_curated_aliases,
            "er_curated_alias.csv:3: the alias 'nvidia' of the company 1045810 stands in the file",
        ),
        (
            seeds.NEGATIVE_FILE,
            [NEGATIVE_HEADER, "United States,place,,2026-12-01"],
            seeds.read_negative_list,
            "org_string_norm has to be a text in the normal form",
        ),
        (
            seeds.NEGATIVE_FILE,
            [NEGATIVE_HEADER, ",place,,2026-12-01"],
            seeds.read_negative_list,
            "org_string_norm has to be a text in the normal form",
        ),
        (
            seeds.NEGATIVE_FILE,
            [NEGATIVE_HEADER, "united states,country,,2026-12-01"],
            seeds.read_negative_list,
            "reason is one of generic_word, parsing_error, place, public_body",
        ),
        (
            seeds.NEGATIVE_FILE,
            [
                NEGATIVE_HEADER,
                "united states,place,,2026-12-01",
                "united states,place,,2026-12-01",
            ],
            seeds.read_negative_list,
            "er_negative_list.csv:3: the string 'united states' stands in the file twice",
        ),
        (
            seeds.AMBIGUOUS_FILE,
            [AMBIGUOUS_HEADER, "shell,,2026-12-01"],
            seeds.read_ambiguity_list,
            "reason is empty",
        ),
        (
            seeds.AMBIGUOUS_FILE,
            [AMBIGUOUS_HEADER, "shell,a word,2026-12-01", "shell,a word,2026-12-01"],
            seeds.read_ambiguity_list,
            "the alias 'shell' stands in the file twice",
        ),
        (
            seeds.OVERRIDE_FILE,
            [OVERRIDE_HEADER, "apple,maybe,320193,2026-12-02,queue.csv,"],
            seeds.read_overrides,
            "decision is one of accept, reject",
        ),
        (
            seeds.OVERRIDE_FILE,
            [OVERRIDE_HEADER, "apple,accept,,2026-12-02,queue.csv,"],
            seeds.read_overrides,
            "an accepted string names a cik, and a rejected string names none",
        ),
        (
            seeds.OVERRIDE_FILE,
            [OVERRIDE_HEADER, "apple,reject,320193,2026-12-02,queue.csv,"],
            seeds.read_overrides,
            "an accepted string names a cik, and a rejected string names none",
        ),
        (
            seeds.OVERRIDE_FILE,
            [OVERRIDE_HEADER, "apple,accept,320193,yesterday,queue.csv,"],
            seeds.read_overrides,
            "reviewed_on is no date",
        ),
    ],
)
def test_a_file_which_breaks_a_rule_is_refused_with_the_line(
    tmp_path: Path, name: str, lines: list[str], reader: seeds.Reader, problem: str
) -> None:
    write(tmp_path, name, *lines)

    with pytest.raises(seeds.SeedError, match=problem):
        reader(tmp_path)


def test_a_missing_file_is_named(tmp_path: Path) -> None:
    with pytest.raises(seeds.SeedError, match=r"er_negative_list\.csv: the seed file is missing"):
        seeds.read_negative_list(tmp_path)
    with pytest.raises(seeds.SeedError, match=r"er_curated_alias\.csv"):
        seeds.check_seeds(tmp_path)


def test_a_digest_follows_what_the_cascade_reads(tmp_path: Path) -> None:
    directory = folder(tmp_path)
    negative = seeds.read_negative_list(directory)
    overrides = seeds.read_overrides(directory)

    # The order of the rows and the notes change no digest.
    assert seeds.negative_digest(negative) == seeds.negative_digest(reversed(negative))
    assert seeds.negative_digest(negative) != seeds.negative_digest(negative[:1])
    assert len(seeds.negative_digest(negative)) == 64
    assert seeds.ambiguity_digest(seeds.read_ambiguity_list(directory)) == seeds.content_digest(
        ["shell"]
    )
    # A row which is taken back gives the digest of the older state: the latest row wins.
    again = [*overrides, seeds.Override("apple", seeds.ACCEPT, 320193, date(2026, 12, 4), "", "")]
    assert seeds.override_digest(again) == seeds.override_digest(overrides[:2])
    assert seeds.override_digest(overrides) != seeds.override_digest(overrides[:2])


def test_the_last_character_of_the_identifier_splits_the_strings_into_two_sides() -> None:
    strings = [f"company {number}" for number in range(400)]

    open_side = [text for text in strings if seeds.is_open_side(text)]

    assert {org_string_id(text)[-1] for text in open_side} <= set("01234567")
    assert {org_string_id(text)[-1] for text in strings if text not in open_side} <= set("89abcdef")
    # A hash splits the strings about in half.
    assert 150 < len(open_side) < 250
