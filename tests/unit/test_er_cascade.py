"""The cascade: one decision for one string, by four stages in a fixed order (week 4 plan 3.3)."""

from __future__ import annotations

import json
from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gbmi.core.text import normalise_text
from gbmi.er import cascade
from gbmi.er.cascade import (
    ACCEPTED_OVERRIDE,
    AUTO_ACCEPT,
    EXACT,
    FUZZY,
    NEEDS_REVIEW,
    NEGATIVE_LIST,
    NONE,
    OVERRIDE,
    REJECTED_NEGATIVE,
    REJECTED_OVERRIDE,
    UNMATCHED,
    AliasEntry,
    Candidate,
    Dictionary,
    Lists,
    Variant,
    decide,
)
from gbmi.er.seeds import ACCEPT, REJECT, Override

NVIDIA, MATTEL, DELTA_AIR, DELTA_CORP, REUTERS, SHELL, APPLE_REIT = 1, 2, 3, 4, 5, 6, 7
THRESHOLD = 92.0


def entry(alias: str, cik: int, kind: str, *reasons: str) -> AliasEntry:
    return AliasEntry(
        alias, cik, kind, "legal_name" if kind != "curated" else "short_name", reasons
    )


DICTIONARY = Dictionary(
    [
        entry("nvidia corp", NVIDIA, "sec_name"),
        entry("nvidia", NVIDIA, "sec_name_base", "one_word"),
        entry("nvidia", NVIDIA, "curated"),
        entry("nvidia", NVIDIA, "former_name_base", "one_word", "former_name"),
        entry("mattel inc", MATTEL, "sec_name"),
        entry("mattel", MATTEL, "sec_name_base", "one_word"),
        entry("mattel toys", MATTEL, "former_name_base", "former_name"),
        entry("delta air lines inc", DELTA_AIR, "sec_name"),
        entry("delta air lines", DELTA_AIR, "sec_name_base"),
        entry("delta", DELTA_AIR, "curated", "shared_by_companies", "marked_in_seed"),
        entry("delta corp", DELTA_CORP, "sec_name"),
        entry("delta", DELTA_CORP, "sec_name_base", "shared_by_companies", "one_word"),
        entry("thomson reuters corp", REUTERS, "sec_name"),
        entry("thomson reuters", REUTERS, "sec_name_base"),
        entry("reuters", REUTERS, "curated", "marked_in_seed"),
        entry("shell plc", SHELL, "sec_name"),
        entry("shell", SHELL, "sec_name_base", "one_word"),
        entry("apple hospitality reit", APPLE_REIT, "sec_name"),
        entry("first national", 8, "sec_name_base", "shared_by_companies"),
        entry("first national", 9, "sec_name_base", "shared_by_companies"),
    ]
)


def override(text: str, decision: str, cik: int | None = None) -> Override:
    return Override(text, decision, cik, date(2026, 12, 2), "queue.csv", "")


LISTS = Lists(
    negative=frozenset({"united states", "delta air lines"}),
    ambiguous=frozenset({"shell", "apple hospitality reit"}),
    overrides={
        "mattel": override("mattel", ACCEPT, MATTEL),
        "reuters": override("reuters", REJECT),
        "old name": override("old name", ACCEPT, 999),
        "united states": override("united states", ACCEPT, NVIDIA),
    },
)


def run(
    text: str, *candidates: Candidate, variant: Variant = cascade.EFFECTIVE
) -> cascade.Decision:
    return decide(text, DICTIONARY, LISTS, candidates, threshold=THRESHOLD, variant=variant)


def test_stage_1_a_string_of_the_negative_list_is_rejected_before_every_other_stage() -> None:
    # The string has an override and equals an alias: the negative list comes first.
    for text in ("united states", "delta air lines"):
        decision = run(text)
        assert (decision.decision, decision.method, decision.cik) == (
            REJECTED_NEGATIVE,
            NEGATIVE_LIST,
            None,
        )
        assert decision.evidence is None


def test_stage_2_an_override_decides_before_the_aliases() -> None:
    accepted = run("mattel")
    assert (accepted.decision, accepted.method, accepted.cik) == (
        ACCEPTED_OVERRIDE,
        OVERRIDE,
        MATTEL,
    )
    assert accepted.accepted
    rejected = run("reuters")
    assert (rejected.decision, rejected.method, rejected.cik) == (REJECTED_OVERRIDE, OVERRIDE, None)
    assert not rejected.accepted


def test_an_override_with_a_company_outside_the_snapshot_is_left_out() -> None:
    decision = run("old name")

    # The string takes the later stages, and the decision says that an override was left out.
    assert (decision.decision, decision.method) == (UNMATCHED, NONE)
    assert decision.override_left_out is True
    assert run("nvidia").override_left_out is False


def test_stage_3_accepts_an_alias_without_a_reason() -> None:
    for text, alias, kind in (
        ("nvidia", "nvidia", "curated"),
        ("nvidia corp", "nvidia corp", "sec_name"),
        ("delta air lines inc", "delta air lines inc", "sec_name"),
        ("thomson reuters", "thomson reuters", "sec_name_base"),
    ):
        decision = run(text)
        assert (decision.decision, decision.method, decision.score) == (
            AUTO_ACCEPT,
            EXACT,
            100.0,
        ), text
        assert (decision.alias_norm, decision.alias_type) == (alias, kind), text
        assert decision.cik is not None


def test_stage_3_takes_the_first_alias_type_of_the_order() -> None:
    # "nvidia" is a curated alias, a base form of one word and a former name: the curated
    # alias stands first, so the reasons of the other types do not count.
    decision = run("nvidia")

    assert (decision.alias_type, decision.cik) == ("curated", NVIDIA)
    evidence = json.loads(decision.evidence or "[]")
    assert [item["alias_type"] for item in evidence] == [
        "curated",
        "sec_name_base",
        "former_name_base",
    ]
    assert {item["cik"] for item in evidence} == {NVIDIA}


def test_stage_3_reads_the_whole_string_before_its_base_form() -> None:
    # "delta corp" is the name of one company. The base form "delta" is a marked curated alias
    # of another company: the alias which equals the whole string decides.
    decision = run("delta corp")
    assert (decision.decision, decision.cik, decision.alias_norm) == (
        AUTO_ACCEPT,
        DELTA_CORP,
        "delta corp",
    )
    # A string which equals no alias as a whole is compared in its base form.
    other = run("delta corporation")
    assert (other.decision, other.alias_norm, other.alias_type) == (
        NEEDS_REVIEW,
        "delta",
        "curated",
    )


def test_stage_3_reads_the_base_form_of_the_string_too() -> None:
    # "nvidia corporation" is no alias; its base form "nvidia" is a curated alias.
    decision = run("nvidia corporation")
    assert (decision.decision, decision.cik, decision.alias_norm) == (AUTO_ACCEPT, NVIDIA, "nvidia")
    # "thomson reuters corporation" has the base form of the name of the SEC.
    other = run("thomson reuters corporation")
    assert (other.decision, other.cik, other.alias_type) == (AUTO_ACCEPT, REUTERS, "sec_name_base")


@pytest.mark.parametrize(
    ("text", "alias_type", "why"),
    [
        ("mattel toys", "former_name_base", "a former name"),
        ("shell", "sec_name_base", "a base form of one word, and the ambiguity list"),
        ("shell plc", "sec_name", "the base form of the string is on no list, the alias has none"),
        ("first national", "sec_name_base", "two companies hold the alias"),
        ("delta", "curated", "the seed marks the alias, and two companies hold the alias"),
        ("apple hospitality reit", "sec_name", "reason (b): the ambiguity list"),
    ],
)
def test_stage_3_sends_an_ambiguous_alias_to_the_review(
    text: str, alias_type: str, why: str
) -> None:
    decision = run(text)

    if text == "shell plc":
        # The full name is an alias of one company without a reason: accepted.
        assert (decision.decision, decision.cik) == (AUTO_ACCEPT, SHELL), why
        return
    assert (decision.decision, decision.method, decision.cik) == (NEEDS_REVIEW, EXACT, None), why
    assert decision.alias_type == alias_type
    assert decision.evidence is not None


def test_a_string_with_an_override_which_is_switched_off_takes_the_aliases() -> None:
    automatic = Variant(overrides=False)

    # Without the override, "mattel" is a base form of one word, and "reuters" a marked alias.
    assert run("mattel", variant=automatic).decision == NEEDS_REVIEW
    assert run("reuters", variant=automatic).decision == NEEDS_REVIEW
    assert run("old name", variant=automatic).override_left_out is False


def test_the_variant_without_the_two_lists_reads_neither_list() -> None:
    plain = Variant(overrides=False, lists=False)

    # The negative list is off: the string equals an alias and is accepted.
    assert run("delta air lines", variant=plain).decision == AUTO_ACCEPT
    assert run("united states", variant=plain).decision == UNMATCHED
    # Reason (b) is off; the stored reasons of the snapshot stay.
    assert run("apple hospitality reit", variant=plain).decision == AUTO_ACCEPT
    assert run("shell", variant=plain).decision == NEEDS_REVIEW


def test_stage_4_never_accepts_and_keeps_three_candidates() -> None:
    found = [
        Candidate("goldman sachs group", "sec_name_base", 11, 95.5),
        Candidate("goldman sachs", "curated", 11, 98.46),
        Candidate("goldman group", "sec_name_base", 12, 93.0),
        Candidate("gold man", "sec_name_base", 13, 60.0),
    ]

    decision = run("goldman sach", *found)

    assert (decision.decision, decision.method, decision.cik) == (NEEDS_REVIEW, FUZZY, None)
    assert (decision.alias_norm, decision.alias_type, decision.score) == (
        "goldman sachs",
        "curated",
        98.46,
    )
    evidence = json.loads(decision.evidence or "[]")
    assert [item["score"] for item in evidence] == [98.46, 95.5, 93.0]
    assert evidence[0] == {
        "alias": "goldman sachs",
        "alias_type": "curated",
        "cik": 11,
        "score": 98.46,
    }
    # Even a candidate with the score 100 waits for a review.
    perfect = run("goldman sachs international", Candidate("goldman sachs", "curated", 11, 100.0))
    assert (perfect.decision, perfect.cik) == (NEEDS_REVIEW, None)


def test_stage_4_below_the_threshold_is_unmatched() -> None:
    below = run("gold mine", Candidate("goldman sachs", "curated", 11, 91.99))
    assert (below.decision, below.method, below.alias_norm) == (UNMATCHED, NONE, None)
    # The candidates stay as evidence for the review of the unmatched strings.
    assert json.loads(below.evidence or "[]")[0]["score"] == 91.99
    at = run("gold mine", Candidate("goldman sachs", "curated", 11, 92.0))
    assert at.decision == NEEDS_REVIEW
    nothing = run("a string without a candidate")
    assert (nothing.decision, nothing.evidence) == (UNMATCHED, None)


def test_the_order_of_the_dictionary_and_of_the_candidates_changes_no_decision() -> None:
    entries = [item for norm in DICTIONARY.norms() for item in DICTIONARY.get(norm)]
    turned = Dictionary(reversed(entries))
    found = [
        Candidate("goldman sachs", "curated", 11, 95.0),
        Candidate("goldman group", "sec_name_base", 12, 95.0),
    ]

    for text in ("nvidia", "delta", "first national", "mattel toys", "goldman sach"):
        first = decide(text, DICTIONARY, LISTS, found, threshold=THRESHOLD)
        second = decide(text, turned, LISTS, list(reversed(found)), threshold=THRESHOLD)
        assert first == second, text


@given(st.text(max_size=40))
def test_every_text_receives_exactly_one_decision_and_the_same_inputs_give_the_same(
    raw: str,
) -> None:
    text = normalise_text(raw)

    decision = run(text)

    assert decision.decision in cascade.DECISIONS
    assert decision.method in cascade.METHODS
    assert decision.org_string_norm == text
    assert decision == run(text)
    # Only an accepted string names a company, and the company is one of the snapshot.
    assert (decision.cik is not None) == decision.accepted
    assert decision.cik is None or decision.cik in DICTIONARY.ciks


def test_the_dictionary_knows_its_companies_and_its_normal_forms() -> None:
    assert len(DICTIONARY) == 16
    assert {NVIDIA, MATTEL, SHELL} <= DICTIONARY.ciks
    assert DICTIONARY.get("no alias") == ()
    assert [item.alias_type for item in DICTIONARY.get("nvidia")] == [
        "curated",
        "sec_name_base",
        "former_name_base",
    ]
