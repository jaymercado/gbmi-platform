"""The fuzzy stage: the length guard of the scoring and the blocking (week 4 plan 3.3)."""

from __future__ import annotations

import duckdb
import pytest
from rapidfuzz import fuzz
from rapidfuzz.distance import JaroWinkler

from gbmi.er import fuzzy
from gbmi.er.cascade import AliasEntry, Dictionary
from gbmi.er.fuzzy import block, candidates, fuzzy_index, score


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("apple", "apple hospitality reit"),
        ("target", "target hospitality"),
        ("express", "american express"),
        ("meta", "meta platforms"),
    ],
)
def test_a_word_scores_nothing_against_a_longer_name_which_holds_the_word(
    first: str, second: str
) -> None:
    # Without the guard the token-set ratio is 100: one text is a part of the other
    # (week 4 plan, finding F16). The guard holds in both directions.
    assert score(first, second) is None
    assert score(second, first) is None


def test_the_token_set_ratio_counts_for_two_names_of_several_words() -> None:
    assert score("apple hospitality", "apple hospitality reit") == 100.0
    assert score("apple hospitality reit", "apple hospitality") == 100.0
    assert score("bank of america", "america bank of") == 100.0
    low = score("royal bank of canada", "bank of montreal")
    assert low is not None and low < 92


def test_the_jaro_winkler_similarity_needs_two_texts_of_similar_length() -> None:
    # 12 and 13 characters: the shorter text has 92% of the length of the longer text.
    near = score("goldman sach", "goldman sachs")
    assert near is not None and 98 < near < 100
    assert score("nvidia", "nvidea") == pytest.approx(93.33, abs=0.01)
    # Fewer than 5 characters: the similarity does not count.
    assert score("visa", "vida") is None
    # 6 and 9 characters: 67% of the length.
    assert score("micron", "microsoft") is None
    # Exactly 80% of the length counts.
    assert score("abcdefgh", "abcdefghij") is not None
    assert score("abcdefg", "abcdefghij") is None


def test_the_score_is_the_larger_of_the_two_values_which_count() -> None:
    # Two names of several words and similar length: both values count.
    first, second = "goldman sachs grp", "goldman sachs group"
    ratio = float(fuzz.token_set_ratio(first, second))
    similarity = 100.0 * JaroWinkler.similarity(first, second, prefix_weight=0.1)

    assert ratio != similarity
    assert score(first, second) == max(ratio, similarity)
    assert score("morgan stanly", "morgan stanley") == pytest.approx(98.57, abs=0.01)
    # The ratio alone counts when the lengths differ too much for the similarity.
    assert score("morgan stanley group", "morgan stanley") == 100.0


ALIASES = [
    "goldman sachs group",
    "goldman sachs",
    "apple",
    "apple hospitality reit",
    "microsoft",
    "micron technology",
    *[f"first bank of town {number}" for number in range(30)],
]


def test_the_blocking_finds_the_same_first_word_and_the_rare_grams() -> None:
    found = block(["goldman sach", "apple", "xq", "soft micro", "first bank"], ALIASES)

    # The same first word.
    assert found["goldman sach"] == ["goldman sachs", "goldman sachs group"]
    assert found["apple"] == ["apple", "apple hospitality reit"]
    # No first word in common: the rare 3-grams of "soft micro" lead to two aliases.
    assert set(found["soft micro"]) == {"microsoft", "micron technology"}
    # A string of two characters has no 3-gram and no alias with its first word.
    assert "xq" not in found
    # At most ten candidates for one string, in a fixed order.
    assert len(found["first bank"]) == fuzzy.MAX_CANDIDATES
    assert found["first bank"] == sorted(found["first bank"], key=lambda text: (len(text), text))


def test_the_blocking_gives_the_same_pairs_for_any_chunk_and_any_order() -> None:
    strings = ["goldman sach", "apple", "soft micro", "first bank", "micron tech"]

    whole = block(strings, ALIASES)

    assert block(list(reversed(strings)), list(reversed(ALIASES)), chunk=2) == whole
    assert block([*strings, *strings], ALIASES, chunk=1) == whole


def test_a_block_which_does_not_fit_the_memory_is_split_and_tried_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strings = [f"goldman sach {number}" for number in range(40)]
    whole = block(strings, ALIASES)
    monkeypatch.setattr(fuzzy, "MIN_CHUNK", 5)
    blocker = fuzzy.Blocker(ALIASES)
    database = blocker._database
    sizes: list[int] = []

    class Tight:
        """A database which runs out of memory for a block of more than 10 strings."""

        def register(self, *arguments: object) -> object:
            return database.register(*arguments)  # type: ignore[arg-type]

        def unregister(self, name: str) -> object:
            return database.unregister(name)

        def execute(self, statement: str) -> object:
            if statement == fuzzy._BLOCKING:
                # fetchall finishes the result: DuckDB refuses other work on the connection
                # while a result is open.
                count = int(database.execute("SELECT count(*) FROM strings").fetchall()[0][0])
                sizes.append(count)
                if count > 10:
                    raise duckdb.OutOfMemoryException("failed to pin block")
            return database.execute(statement)

        def close(self) -> None:
            database.close()

    monkeypatch.setattr(blocker, "_database", Tight())

    found = blocker.pairs(strings)

    assert found == whole
    # 40 strings are halved twice: 40, 20, 10, 10, 20, 10, 10.
    assert sizes == [40, 20, 10, 10, 20, 10, 10]
    blocker.close()


def entry(alias: str, cik: int, kind: str) -> AliasEntry:
    return AliasEntry(alias, cik, kind, "legal_name")


def test_the_candidates_of_a_string_are_scored_on_the_base_forms() -> None:
    dictionary = Dictionary(
        [
            entry("goldman sachs group inc", 11, "sec_name"),
            entry("goldman sachs group", 11, "sec_name_base"),
            entry("goldman sachs", 11, "curated"),
            entry("goldman sachs", 12, "former_name_base"),
            entry("apple hospitality reit", 13, "sec_name"),
            entry("micron technology inc", 14, "sec_name"),
            entry("micron technology", 14, "sec_name_base"),
        ]
    )
    index = fuzzy_index(dictionary)
    # A company has one entry for a base form: the first alias type in the order.
    assert [(item.cik, item.alias_type) for item in index.by_base["goldman sachs group"]] == [
        (11, "sec_name")
    ]
    assert [(item.cik, item.alias_type) for item in index.by_base["goldman sachs"]] == [
        (11, "curated"),
        (12, "former_name_base"),
    ]

    found = candidates(["goldman sach", "goldman sach inc", "apple", "micron tech"], index)

    best = found["goldman sach"][0]
    assert (best.alias_norm, best.cik, best.alias_type) == ("goldman sachs", 11, "curated")
    assert 98 < best.score < 100
    assert len(found["goldman sach"]) == 3
    # A string and its form with a legal form share the base form and the candidates.
    assert found["goldman sach inc"] == found["goldman sach"]
    # The guard leaves the one word "apple" without a scored candidate.
    assert "apple" not in found
    # 11 and 17 characters: below 80% of the length; two words each: the token-set ratio counts.
    assert found["micron tech"][0].alias_norm == "micron technology inc"
    assert found["micron tech"][0].score < 92
