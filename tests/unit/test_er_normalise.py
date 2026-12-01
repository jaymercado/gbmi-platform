"""The normal form for matching (week 4 plan 3.3 and WP-03 step 1)."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gbmi.core.text import normalise_text, org_string_id
from gbmi.er.normalise import (
    ER_NORMALISATION_VERSION,
    LEGAL_FORMS,
    base_form,
    sec_name_norm,
    split_legal_form,
    strip_place_marker,
    word_count,
)

#: Text which normalises to words: letters, digits, spaces and the signs of company names.
NAMES = st.text(alphabet=st.sampled_from("abcdeINCorp co&./-ÄÖé 0123456789"), max_size=40)


def test_the_version_and_the_words_of_a_legal_form_are_the_ones_of_the_plan() -> None:
    assert ER_NORMALISATION_VERSION == 1
    assert sorted(LEGAL_FORMS) == sorted(
        [
            "inc",
            "incorporated",
            "corp",
            "corporation",
            "co",
            "company",
            "ltd",
            "limited",
            "plc",
            "llc",
            "lp",
            "sa",
            "ag",
            "nv",
            "se",
        ]
    )


@pytest.mark.parametrize(
    ("name", "without_marker", "normal", "base", "legal"),
    [
        # The three names of finding F6 of the week 4 plan.
        ("MATTEL INC /DE/", "MATTEL INC", "mattel inc", "mattel", "inc"),
        (
            "THOMSON REUTERS CORP /CAN/",
            "THOMSON REUTERS CORP",
            "thomson reuters corp",
            "thomson reuters",
            "corp",
        ),
        (
            "WELLS FARGO & COMPANY/MN",
            "WELLS FARGO & COMPANY",
            "wells fargo company",
            "wells fargo",
            "company",
        ),
        ("QUALCOMM INC/DE", "QUALCOMM INC", "qualcomm inc", "qualcomm", "inc"),
        (
            "Meta Platforms, Inc.",
            "Meta Platforms, Inc.",
            "meta platforms inc",
            "meta platforms",
            "inc",
        ),
        ("AMAZON COM INC", "AMAZON COM INC", "amazon com inc", "amazon com", "inc"),
        ("ELI LILLY & Co", "ELI LILLY & Co", "eli lilly co", "eli lilly", "co"),
        # Two words of a legal form at the end are both cut.
        (
            "Example Holdings Co Ltd",
            "Example Holdings Co Ltd",
            "example holdings co ltd",
            "example holdings",
            "co ltd",
        ),
        # A marker with a backslash and a marker which is no place.
        ("EXAMPLE CORP \\NY\\", "EXAMPLE CORP", "example corp", "example", "corp"),
        ("EXAMPLE BANK /NEW/", "EXAMPLE BANK", "example bank", "example bank", ""),
        # No marker: one letter after the slash, and a slash inside the name.
        ("EXAMPLE A/S", "EXAMPLE A/S", "example a s", "example a s", ""),
        ("ABC/DEF TRUST", "ABC/DEF TRUST", "abc def trust", "abc def trust", ""),
    ],
)
def test_a_name_of_the_sec_gives_its_normal_form_and_its_base_form(
    name: str, without_marker: str, normal: str, base: str, legal: str
) -> None:
    assert strip_place_marker(name) == without_marker
    assert sec_name_norm(name) == normal
    assert split_legal_form(normal) == (base, legal)
    assert base_form(normal) == base


def test_the_marker_goes_before_the_normalisation() -> None:
    # The frozen normal form turns a slash into a space: the place would stay as a word.
    assert normalise_text("MATTEL INC /DE/") == "mattel inc de"
    assert sec_name_norm("MATTEL INC /DE/") == "mattel inc"


@pytest.mark.parametrize("word", ["company", "inc", "se", "apple"])
def test_one_word_stays_one_word(word: str) -> None:
    # A name which is only a legal form keeps the word: a base form is never empty.
    assert split_legal_form(word) == (word, "")


def test_only_words_at_the_end_are_cut() -> None:
    assert split_legal_form("co operative bank plc") == ("co operative bank", "plc")
    assert split_legal_form("inc inc") == ("inc", "inc")
    assert split_legal_form("") == ("", "")
    assert (word_count(""), word_count("apple"), word_count("wells fargo company")) == (0, 1, 3)


def test_the_split_changes_no_identifier() -> None:
    # The identifier of a string is the hash of the frozen normal form, with the legal form.
    assert org_string_id("apple inc") != org_string_id(base_form("apple inc"))
    assert normalise_text("Apple Inc.") == "apple inc"


@given(NAMES)
def test_the_base_form_is_never_empty_and_a_second_split_changes_nothing(name: str) -> None:
    normal = sec_name_norm(name)
    base, legal = split_legal_form(normal)

    assert (base == "") == (normal == "")
    assert " ".join(part for part in (base, legal) if part) == normal
    assert all(word in LEGAL_FORMS for word in legal.split())
    # The words which stay are the base form of the base form.
    assert split_legal_form(base) == (base, "")
    if word_count(normal) == 1:
        assert base == normal
