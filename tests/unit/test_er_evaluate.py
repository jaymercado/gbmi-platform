"""The evaluation on the gold set: three variants, the Wilson interval, the gate and the rule."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from gbmi.er import evaluate as module
from gbmi.er.cascade import AliasEntry, Candidate, Dictionary, Lists
from gbmi.er.evaluate import (
    AUTOMATIC,
    EFFECTIVE,
    HELD_OUT,
    TUNING,
    WITHOUT_LISTS,
    GoldRow,
    evaluate,
    gate_verdict,
    publication_verdict,
    result_of,
    wilson_interval,
)
from gbmi.er.seeds import ACCEPT, REJECT, Override

NVIDIA, MATTEL, SHELL, REIT, OTHER = 1, 2, 3, 4, 5
DICTIONARY = Dictionary(
    [
        AliasEntry("nvidia", NVIDIA, "curated", "short_name"),
        AliasEntry("mattel", MATTEL, "sec_name_base", "legal_name", ("one_word",)),
        AliasEntry("mattel inc", MATTEL, "sec_name", "legal_name"),
        AliasEntry("shell plc", SHELL, "sec_name", "legal_name"),
        AliasEntry("apple hospitality reit", REIT, "sec_name", "legal_name"),
        AliasEntry("union city", OTHER, "sec_name", "legal_name"),
    ]
)
DAY = date(2026, 12, 2)
LISTS = Lists(
    negative=frozenset({"union city"}),
    ambiguous=frozenset({"apple hospitality reit"}),
    overrides={
        "mattel": Override("mattel", ACCEPT, MATTEL, DAY, "queue.csv", ""),
        "shell plc": Override("shell plc", REJECT, None, DAY, "queue.csv", ""),
    },
)


def gold(text: str, label: str, cik: int | None, half: str, stratum: str = "top") -> GoldRow:
    return GoldRow(text, label, cik, half, stratum)


GOLD = [
    # tuning half
    gold("nvidia", "company_in_universe", NVIDIA, TUNING),
    gold("mattel", "company_in_universe", MATTEL, TUNING),
    gold("mattel inc", "company_in_universe", MATTEL, TUNING, "random"),
    gold("united states", "not_a_company", None, TUNING),
    gold("union city", "not_a_company", None, TUNING, "random"),
    # held-out half
    gold("shell plc", "company_in_universe", SHELL, HELD_OUT, "alias_equal"),
    gold("apple hospitality reit", "ambiguous", REIT, HELD_OUT, "alias_equal"),
    gold("nvidia corporation", "company_in_universe", OTHER, HELD_OUT, "random"),
    gold("goldman sach", "company_not_in_universe", None, HELD_OUT, "random"),
]
CANDIDATES = {"goldman sach": [Candidate("goldman sachs", "curated", 9, 98.4)]}


@pytest.fixture(scope="module")
def results() -> list[module.Metrics]:
    return evaluate(GOLD, DICTIONARY, LISTS, CANDIDATES, threshold=92.0)


def test_each_variant_has_one_result_for_each_half(results: list[module.Metrics]) -> None:
    assert [(item.variant, item.half) for item in results] == [
        (AUTOMATIC, TUNING),
        (AUTOMATIC, HELD_OUT),
        (WITHOUT_LISTS, TUNING),
        (WITHOUT_LISTS, HELD_OUT),
        (EFFECTIVE, TUNING),
        (EFFECTIVE, HELD_OUT),
    ]
    assert {item.gold_strings for item in results if item.half == TUNING} == {5}
    assert {item.gold_strings for item in results if item.half == HELD_OUT} == {4}
    assert {item.in_universe for item in results if item.half == TUNING} == {3}


def test_the_automatic_variant_reads_no_override(results: list[module.Metrics]) -> None:
    tuning = result_of(results, AUTOMATIC, TUNING)

    # "nvidia" and "mattel inc" are accepted and correct. "mattel" is a base form of one
    # word and waits; the override which accepts the string is off.
    assert (tuning.accepted, tuning.correct, tuning.needs_review) == (2, 2, 1)
    assert tuning.precision_observed == 1.0
    assert tuning.recall == pytest.approx(2 / 3)
    assert tuning.review_queue_rate == pytest.approx(1 / 5)
    assert tuning.errors == ()

    held_out = result_of(results, AUTOMATIC, HELD_OUT)
    # "shell plc" is correct. "nvidia corporation" is accepted with another CIK than the
    # label: an error. The ambiguity list holds back "apple hospitality reit", and the
    # fuzzy candidate of "goldman sach" waits for a review.
    assert (held_out.accepted, held_out.correct, held_out.needs_review) == (2, 1, 2)
    assert held_out.precision_observed == 0.5
    assert held_out.recall == pytest.approx(1 / 2)
    assert held_out.errors == ("nvidia corporation",)


def test_the_variant_without_the_lists_shows_what_the_lists_carry(
    results: list[module.Metrics],
) -> None:
    tuning = result_of(results, WITHOUT_LISTS, TUNING)
    # Without the negative list "union city" equals a name of a company: an error.
    assert (tuning.accepted, tuning.correct) == (3, 2)
    assert tuning.errors == ("union city",)

    held_out = result_of(results, WITHOUT_LISTS, HELD_OUT)
    # Without reason (b) the string with the label ambiguous is accepted: an error too.
    assert (held_out.accepted, held_out.correct) == (3, 1)
    assert held_out.errors == ("apple hospitality reit", "nvidia corporation")


def test_the_effective_variant_reads_the_overrides(results: list[module.Metrics]) -> None:
    tuning = result_of(results, EFFECTIVE, TUNING)
    assert (tuning.accepted, tuning.correct, tuning.recall) == (3, 3, 1.0)

    held_out = result_of(results, EFFECTIVE, HELD_OUT)
    # The override rejects "shell plc": the one correct string of the half is gone.
    assert (held_out.accepted, held_out.correct) == (1, 0)
    assert held_out.precision_observed == 0.0
    assert held_out.precision_low == 0.0


def test_the_detail_counts_by_stratum_and_by_alias_type(results: list[module.Metrics]) -> None:
    tuning = result_of(results, AUTOMATIC, TUNING)
    assert tuning.detail["by_stratum"] == {
        "random": {"gold_strings": 2, "in_universe": 1, "accepted": 1, "correct": 1},
        "top": {"gold_strings": 3, "in_universe": 2, "accepted": 1, "correct": 1},
    }
    assert tuning.detail["by_alias_type"] == {
        "curated": {"accepted": 1, "errors": 0},
        "sec_name": {"accepted": 1, "errors": 0},
    }
    effective = result_of(results, EFFECTIVE, TUNING)
    # An accepted override has no alias type: the method stands in its place.
    assert effective.detail["by_alias_type"]["override"] == {"accepted": 1, "errors": 0}
    held_out = result_of(results, AUTOMATIC, HELD_OUT)
    assert held_out.detail["by_alias_type"] == {
        "curated": {"accepted": 1, "errors": 1},
        "sec_name": {"accepted": 1, "errors": 0},
    }


def test_only_the_automatic_variant_carries_a_verdict(results: list[module.Metrics]) -> None:
    assert result_of(results, AUTOMATIC, HELD_OUT).verdict == module.GATE_ADVISORY
    assert result_of(results, AUTOMATIC, TUNING).verdict == module.PUBLICATION_ALLOWED
    others = [item.verdict for item in results if item.variant != AUTOMATIC]
    assert others == [None, None, None, None]
    assert module.publication_refused(results) is False


def test_the_summary_lists_the_errors_of_the_tuning_half_only(
    results: list[module.Metrics],
) -> None:
    rows = module.summary(results)

    assert len(rows) == 6
    without = next(row for row in rows if (row["variant"], row["half"]) == (WITHOUT_LISTS, TUNING))
    assert without["error_strings"] == ["union city"]
    assert (without["errors"], without["accepted"]) == (1, 3)
    for row in rows:
        if row["half"] == HELD_OUT:
            # The errors of the held-out half are counted and never listed.
            assert "error_strings" not in row
            assert row["errors"] == row["accepted"] - row["correct"]


@pytest.mark.parametrize(
    ("correct", "accepted", "low", "high"),
    [
        (19, 20, 0.7639, 0.9911),
        (38, 40, 0.8350, 0.9862),
        (142, 150, 0.8983, 0.9727),
        (8, 10, 0.4902, 0.9433),
        (1, 1, 0.2065, 1.0),
    ],
)
def test_the_wilson_interval_against_known_values(
    correct: int, accepted: int, low: float, high: float
) -> None:
    found = wilson_interval(correct, accepted)

    assert found == pytest.approx((low, high), abs=0.0001)


@pytest.mark.parametrize(
    ("correct", "accepted"), [(10, 10), (11, 11), (150, 150), (0, 10), (0, 37)]
)
def test_the_ends_of_the_interval_stay_inside_0_to_1_and_around_the_share(
    correct: int, accepted: int
) -> None:
    # The plain formula gives 0.9999999999999999 for 10 of 10 and 1.0000000000000002 for 11
    # of 11: the registry would refuse both rows.
    low, high = wilson_interval(correct, accepted)

    assert 0.0 <= low <= correct / accepted <= high <= 1.0
    assert (high == 1.0) == (correct == accepted)
    assert (low == 0.0) == (correct == 0)


def test_every_share_of_small_samples_gives_a_valid_interval() -> None:
    for accepted in range(1, 401):
        for correct in {0, 1, accepted // 2, accepted - 1, accepted}:
            if not 0 <= correct <= accepted:
                continue
            low, high = wilson_interval(correct, accepted)
            assert 0.0 <= low <= correct / accepted <= high <= 1.0, (correct, accepted)
    with pytest.raises(ValueError, match="one accepted string or more"):
        wilson_interval(0, 0)


def test_the_gate_is_advisory_below_150_accepted_strings() -> None:
    assert gate_verdict(149, 1.0, 0.97) == module.GATE_ADVISORY
    assert gate_verdict(0, None, None) == module.GATE_ADVISORY
    assert gate_verdict(150, 0.96, 0.915) == module.GATE_PASSED
    assert gate_verdict(150, 0.95, 0.90) == module.GATE_PASSED
    # The observed precision or the lower bound misses the gate.
    assert gate_verdict(150, 0.949, 0.93) == module.GATE_FAILED
    assert gate_verdict(200, 0.96, 0.899) == module.GATE_FAILED


def test_the_rule_at_080_refuses_a_broken_version_and_not_a_small_sample() -> None:
    assert publication_verdict(20, 0.79) == module.PUBLICATION_REFUSED
    assert publication_verdict(20, 0.80) == module.PUBLICATION_ALLOWED
    # Fewer than 20 accepted strings say too little.
    assert publication_verdict(19, 0.10) == module.PUBLICATION_ALLOWED
    assert publication_verdict(0, None) == module.PUBLICATION_ALLOWED


def test_a_version_with_a_broken_rule_is_refused() -> None:
    # 25 strings of the tuning half equal a name of a company and are no company.
    names = [f"town {number} city" for number in range(25)]
    dictionary = Dictionary(
        [
            AliasEntry(name, 100 + number, "sec_name", "legal_name")
            for number, name in enumerate(names)
        ]
    )
    rows = [gold(name, "not_a_company", None, TUNING) for name in names]

    results = evaluate(rows, dictionary, Lists(), {}, threshold=92.0)

    tuning = result_of(results, AUTOMATIC, TUNING)
    assert (tuning.accepted, tuning.correct, tuning.verdict) == (25, 0, module.PUBLICATION_REFUSED)
    assert module.publication_refused(results) is True
    # The held-out half has no string: no precision, and the gate is advisory.
    held_out = result_of(results, AUTOMATIC, HELD_OUT)
    assert (held_out.gold_strings, held_out.precision_observed, held_out.recall) == (0, None, None)
    assert held_out.verdict == module.GATE_ADVISORY


def write_gold(directory: Path, *lines: str) -> None:
    header = (
        "org_string_id,org_string_norm,org_string,sheet,stratum,doc_count,doc_count_basis,"
        "label,cik,note_marker,half"
    )
    (directory / module.GOLD_FILE).write_text("\n".join([header, *lines]) + "\n", encoding="utf-8")


def test_the_gold_seed_is_read_with_its_halves(tmp_path: Path) -> None:
    write_gold(
        tmp_path,
        "id1,instagram,Instagram,v0,top,213,8_slots,company_in_universe,1326801,brand,tuning",
        "id2,high court,High Court,v1_draw2,random,57,30_days,not_a_company,,generic,held_out",
    )

    rows = module.read_gold(tmp_path)

    assert rows == [
        GoldRow("instagram", "company_in_universe", 1326801, TUNING, "top"),
        GoldRow("high court", "not_a_company", None, HELD_OUT, "random"),
    ]
    assert module.gold_digest(rows) == module.gold_digest(list(reversed(rows)))
    assert module.gold_digest(rows) != module.gold_digest(rows[:1])
    assert len(module.gold_digest(rows)) == 64


def test_a_missing_or_broken_gold_seed_is_refused(tmp_path: Path) -> None:
    with pytest.raises(module.GoldError, match="the gold seed is missing"):
        module.read_gold(tmp_path)
    write_gold(
        tmp_path, "id1,instagram,Instagram,v0,top,213,8_slots,company_in_universe,x,brand,tuning"
    )
    with pytest.raises(module.GoldError, match=r"er_gold_label\.csv:2: the row does not fit"):
        module.read_gold(tmp_path)
    write_gold(
        tmp_path, "id1,instagram,Instagram,v0,top,213,8_slots,company_in_universe,1,brand,test"
    )
    with pytest.raises(module.GoldError, match="half is tuning or held_out"):
        module.read_gold(tmp_path)
