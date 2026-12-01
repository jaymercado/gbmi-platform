"""The fuzzy stage of the cascade (blueprint 8.8; week 4 plan 3.3).

A string which no alias equals is compared with a few aliases, in two steps:

* **blocking** in DuckDB: the candidates of a string are the aliases with the same first word,
  and the aliases which share the rarest character 3-grams of the string; at most 10
  candidates for one string. A pair of every string with every alias would be too much work:
  one day has tens of thousands of distinct strings, and the dictionary has tens of thousands
  of aliases;
* **scoring** with RapidFuzz on the base forms. The token-set ratio counts only when the string
  and the alias each have two words or more: the ratio is 100 when one text is a part of the
  other, so the one word "apple" would score 100 against "apple hospitality reit". 100 times
  the Jaro-Winkler similarity counts only when both texts have 5 characters or more and the
  shorter text has at least 80% of the length of the longer text. The score is the larger of
  the two values which count.

No fuzzy candidate is accepted without a review: the stage only fills the review queue.
"""

from __future__ import annotations

import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

import duckdb
import pyarrow as pa
from rapidfuzz import fuzz
from rapidfuzz.distance import JaroWinkler

from gbmi.er.cascade import MAX_EVIDENCE, AliasEntry, Candidate, Dictionary
from gbmi.er.normalise import base_form
from gbmi.transforms.duckdb.runner import connect

#: The candidates which the blocking keeps for one string.
MAX_CANDIDATES = 10
#: The rarest 3-grams of a string which the blocking follows.
RARE_GRAMS = 3
#: A 3-gram which more aliases hold than this says too little about a string to be followed.
MAX_GRAM_ALIASES = 200
#: The length guard of the Jaro-Winkler similarity.
MIN_CHARACTERS = 5
MIN_LENGTH_SHARE = 0.8
#: The strings of one blocking query.
CHUNK = 20_000
#: A block which DuckDB cannot hold in its memory is split; below this size the run fails.
MIN_CHUNK = 500
#: The memory of DuckDB for the blocking. A query of one block of strings needs far less; the
#: limit keeps a run of many blocks inside the memory of a task (blueprint 9.1).
BLOCKING_MEMORY = "512MB"

_BLOCKING = f"""
WITH string_gram AS (
    SELECT DISTINCT s.text, substr(s.text, i, 3) AS gram
    FROM strings AS s, generate_series(1, s.characters - 2) AS positions(i)
),
rare AS (
    SELECT g.text, g.gram
    FROM string_gram AS g
    JOIN gram_count AS c USING (gram)
    WHERE c.aliases <= {MAX_GRAM_ALIASES}
    QUALIFY row_number() OVER (PARTITION BY g.text ORDER BY c.aliases, g.gram) <= {RARE_GRAMS}
),
pairs AS (
    SELECT s.text AS string, a.text AS alias, 0 AS shared, true AS same_first_word
    FROM strings AS s
    JOIN aliases AS a USING (first_word)
    UNION ALL
    SELECT r.text, g.text, count(*), false
    FROM rare AS r
    JOIN alias_gram AS g USING (gram)
    GROUP BY 1, 2
),
merged AS (
    SELECT string, alias, sum(shared) AS shared, bool_or(same_first_word) AS same_first_word
    FROM pairs
    GROUP BY 1, 2
)
SELECT m.string, m.alias
FROM merged AS m
JOIN strings AS s ON s.text = m.string
JOIN aliases AS a ON a.text = m.alias
QUALIFY row_number() OVER (
    PARTITION BY m.string
    ORDER BY m.shared DESC, m.same_first_word DESC, abs(s.characters - a.characters), m.alias
) <= {MAX_CANDIDATES}
"""  # noqa: S608 - the three numbers are constants of the module


def score(string_base: str, alias_base: str) -> float | None:
    """The score of a string and an alias, 0 to 100; None when no value counts."""
    values: list[float] = []
    if " " in string_base and " " in alias_base:
        values.append(float(fuzz.token_set_ratio(string_base, alias_base)))
    shorter, longer = sorted((len(string_base), len(alias_base)))
    if shorter >= MIN_CHARACTERS and shorter >= MIN_LENGTH_SHARE * longer:
        values.append(100.0 * JaroWinkler.similarity(string_base, alias_base, prefix_weight=0.1))
    return max(values) if values else None


def _texts(connection: duckdb.DuckDBPyConnection, name: str, texts: Sequence[str]) -> None:
    connection.register("incoming", pa.table({"text": pa.array(texts, pa.string())}))
    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE {name} AS "  # noqa: S608 - a fixed table name
        "SELECT text, split_part(text, ' ', 1) AS first_word, length(text) AS characters "
        "FROM incoming"
    )
    connection.unregister("incoming")


class Blocker:
    """The aliases of one snapshot in DuckDB, ready for the blocking of many strings."""

    def __init__(
        self,
        aliases: Sequence[str],
        *,
        connection: duckdb.DuckDBPyConnection | None = None,
        memory_limit: str = BLOCKING_MEMORY,
    ) -> None:
        self._own = connection is None
        # With a spill directory DuckDB writes to disk at the limit and does not fail.
        self._spill = tempfile.TemporaryDirectory(prefix="gbmi-er-") if self._own else None
        self._database = (
            connection
            if connection is not None
            else connect(
                memory_limit=memory_limit,
                temp_directory=self._spill.name if self._spill is not None else None,
            )
        )
        _texts(self._database, "aliases", sorted(set(aliases)))
        self._database.execute(
            "CREATE OR REPLACE TEMP TABLE alias_gram AS "
            "SELECT DISTINCT a.text, substr(a.text, i, 3) AS gram "
            "FROM aliases AS a, generate_series(1, a.characters - 2) AS positions(i)"
        )
        self._database.execute(
            "CREATE OR REPLACE TEMP TABLE gram_count AS "
            "SELECT gram, count(*) AS aliases FROM alias_gram GROUP BY gram"
        )

    def pairs(self, strings: Sequence[str], *, chunk: int = CHUNK) -> dict[str, list[str]]:
        """Each string with at most 10 aliases to score; a string without one has no entry."""
        found: dict[str, list[str]] = {}
        distinct = sorted(set(strings))
        for start in range(0, len(distinct), chunk):
            self._block(distinct[start : start + chunk], found)
        return found

    def _block(self, strings: Sequence[str], found: dict[str, list[str]]) -> None:
        """One blocking query; a block which does not fit the memory of DuckDB is split."""
        _texts(self._database, "strings", strings)
        try:
            rows = self._database.execute(_BLOCKING).fetchall()
        except duckdb.OutOfMemoryException:
            if len(strings) <= MIN_CHUNK:
                raise
            half = len(strings) // 2
            self._block(strings[:half], found)
            self._block(strings[half:], found)
            return
        for string, alias in rows:
            found.setdefault(string, []).append(alias)

    def close(self) -> None:
        if self._own:
            self._database.close()
        if self._spill is not None:
            self._spill.cleanup()

    def __enter__(self) -> Blocker:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def block(
    strings: Sequence[str],
    aliases: Sequence[str],
    *,
    connection: duckdb.DuckDBPyConnection | None = None,
    chunk: int = CHUNK,
) -> dict[str, list[str]]:
    """Each string with at most 10 aliases to score; both sides are base forms.

    A string without a candidate has no entry. The order of the candidates of a string is
    fixed: the shared rare 3-grams, the same first word, the difference of the lengths, the
    alias.
    """
    with Blocker(aliases, connection=connection) as blocker:
        return blocker.pairs(strings, chunk=chunk)


@dataclass(frozen=True)
class FuzzyIndex:
    """The aliases of a snapshot as the fuzzy stage reads the aliases: by base form."""

    by_base: Mapping[str, tuple[AliasEntry, ...]]

    @property
    def bases(self) -> list[str]:
        return sorted(self.by_base)


def fuzzy_index(dictionary: Dictionary) -> FuzzyIndex:
    """The entries of a dictionary by the base form of the alias.

    A company has one entry for a base form: the entry of the first alias type in the order
    of the cascade.
    """
    by_base: dict[str, dict[int, AliasEntry]] = {}
    for norm in dictionary.norms():
        for entry in dictionary.get(norm):
            kept = by_base.setdefault(base_form(norm), {})
            if entry.cik not in kept or entry.rank < kept[entry.cik].rank:
                kept[entry.cik] = entry
    return FuzzyIndex(
        {
            base: tuple(sorted(entries.values(), key=lambda entry: (entry.rank, entry.cik)))
            for base, entries in by_base.items()
        }
    )


def candidates(
    strings: Iterable[str],
    index: FuzzyIndex,
    *,
    blocker: Blocker | None = None,
    chunk: int = CHUNK,
) -> dict[str, tuple[Candidate, ...]]:
    """The scored candidates of each string, the best first, at most three.

    ``strings`` are normal forms. A string without a candidate which the guards let through
    has no entry. A caller with many blocks of strings passes one ``blocker`` of the index.
    """
    by_base: dict[str, list[str]] = {}
    for text in strings:
        by_base.setdefault(base_form(text), []).append(text)
    if blocker is not None:
        blocked = blocker.pairs(sorted(by_base), chunk=chunk)
    else:
        blocked = block(sorted(by_base), index.bases, chunk=chunk)
    found: dict[str, tuple[Candidate, ...]] = {}
    for string_base, alias_bases in blocked.items():
        scored: list[Candidate] = []
        for alias_base in alias_bases:
            value = score(string_base, alias_base)
            if value is None:
                continue
            scored += [
                Candidate(entry.alias_norm, entry.alias_type, entry.cik, value, entry.alias_kind)
                for entry in index.by_base[alias_base]
            ]
        if not scored:
            continue
        scored.sort(key=lambda item: (-item.score, item.alias_norm, item.cik))
        best = tuple(scored[:MAX_EVIDENCE])
        for text in by_base[string_base]:
            found[text] = best
    return found
