"""The match version: a hash of every input of the decisions (week 4 plan 3.3)."""

from __future__ import annotations

from datetime import date

import pytest

from gbmi.er import version
from gbmi.er.seeds import ACCEPT, REJECT, AmbiguousAlias, NegativeEntry, Override
from gbmi.er.version import MatchInputs, match_inputs

DAY = date(2026, 12, 1)
NEGATIVE = [
    NegativeEntry("united states", "place", "", DAY),
    NegativeEntry("young", "generic_word", "", DAY),
]
AMBIGUOUS = [AmbiguousAlias("shell", "a common word", DAY)]
OVERRIDES = [
    Override("mattel", ACCEPT, 63276, DAY, "queue.csv", ""),
    Override("reuters", REJECT, None, DAY, "queue.csv", ""),
]


def inputs(**changes: object) -> MatchInputs:
    found = match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, OVERRIDES, 92.0)
    return MatchInputs(**{**found.__dict__, **changes})  # type: ignore[arg-type]


def test_a_version_is_the_letter_m_and_twelve_characters_of_the_hash() -> None:
    found = inputs().match_version

    assert len(found) == 13 and found[0] == "m"
    assert set(found[1:]) <= set("0123456789abcdef")
    assert found == inputs().match_version
    document = inputs().document()
    assert document["alias_snapshot_id"] == "a20261128c782b1"
    assert (document["review_threshold"], document["er_logic_version"]) == (92.0, 1)
    assert set(document) == {
        "alias_snapshot_id",
        "negative_list",
        "ambiguity_list",
        "overrides",
        "review_threshold",
        "text_normalisation_version",
        "er_normalisation_version",
        "er_logic_version",
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"alias_snapshot_id": "a20261129c782b1"},
        {"negative_list": "other"},
        {"ambiguity_list": "other"},
        {"overrides": "other"},
        {"review_threshold": 90.0},
        {"text_normalisation_version": 2},
        {"er_normalisation_version": 2},
        {"er_logic_version": 2},
    ],
)
def test_a_change_of_each_input_changes_the_version(changes: dict[str, object]) -> None:
    assert inputs(**changes).match_version != inputs().match_version


def test_the_content_of_each_seed_is_an_input() -> None:
    base = match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, OVERRIDES, 92.0).match_version

    assert (
        match_inputs("a20261128c782b1", NEGATIVE[:1], AMBIGUOUS, OVERRIDES, 92.0).match_version
        != base
    )
    assert match_inputs("a20261128c782b1", NEGATIVE, [], OVERRIDES, 92.0).match_version != base
    assert (
        match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, OVERRIDES[:1], 92.0).match_version
        != base
    )


def test_the_order_of_the_rows_and_the_notes_of_a_seed_change_nothing() -> None:
    base = match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, OVERRIDES, 92.0).match_version
    noted = [NegativeEntry(row.org_string_norm, row.reason, "a new note", DAY) for row in NEGATIVE]

    turned = match_inputs(
        "a20261128c782b1", list(reversed(noted)), AMBIGUOUS, list(reversed(OVERRIDES)), 92
    )

    assert turned.match_version == base


def test_a_row_which_is_taken_back_gives_the_older_version() -> None:
    base = match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, OVERRIDES, 92.0).match_version
    later = [*OVERRIDES, Override("mattel", REJECT, None, DAY, "queue-2.csv", "")]
    back = [*later, Override("mattel", ACCEPT, 63276, DAY, "queue-3.csv", "")]

    assert match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, later, 92.0).match_version != base
    # The latest row of a string is the decision in force: the hash of the older state returns.
    assert match_inputs("a20261128c782b1", NEGATIVE, AMBIGUOUS, back, 92.0).match_version == base


def test_the_constants_of_the_three_versions_start_at_one() -> None:
    assert (
        version.TEXT_NORMALISATION_VERSION,
        version.ER_NORMALISATION_VERSION,
        version.ER_LOGIC_VERSION,
    ) == (1, 1, 1)
