"""The matching cascade: one decision for one organisation string (blueprint 8.8).

Four stages in a fixed order (week 4 plan 3.3):

1. a string on the negative list is rejected;
2. a string with an override takes the decision of the review;
3. a string which equals an alias is accepted when the alias is not ambiguous, and waits for
   a review otherwise. The aliases which equal the normal form of the string are read first;
   only a string which equals no alias in its normal form is compared in its base form;
4. every other string goes through the fuzzy stage: a candidate at the review threshold or
   above waits for a review, and no fuzzy candidate is ever accepted without one.

The module holds pure functions: no database and no lake. The same inputs give the same
decision. A change of a rule raises ``ER_LOGIC_VERSION``, which is an input of the match version.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace

from gbmi.er.aliases import ALIAS_TYPES
from gbmi.er.normalise import base_form
from gbmi.er.seeds import ACCEPT, Override

#: Version of the rules of the cascade and of the fuzzy stage. Raised by hand in the pull
#: request which changes a rule.
ER_LOGIC_VERSION = 1

AUTO_ACCEPT = "auto_accept"
ACCEPTED_OVERRIDE = "accepted_override"
REJECTED_NEGATIVE = "rejected_negative"
REJECTED_OVERRIDE = "rejected_override"
NEEDS_REVIEW = "needs_review"
UNMATCHED = "unmatched"
#: The six decisions, in the order of the counts of a publication.
DECISIONS = (
    AUTO_ACCEPT,
    ACCEPTED_OVERRIDE,
    REJECTED_NEGATIVE,
    REJECTED_OVERRIDE,
    NEEDS_REVIEW,
    UNMATCHED,
)
#: The decisions which link a string to a company: the bridge holds these.
ACCEPTED = frozenset({AUTO_ACCEPT, ACCEPTED_OVERRIDE})

NEGATIVE_LIST = "negative_list"
OVERRIDE = "override"
EXACT = "exact"
FUZZY = "fuzzy"
NONE = "none"
METHODS = (NEGATIVE_LIST, OVERRIDE, EXACT, FUZZY, NONE)

#: The candidates which a decision keeps as evidence.
MAX_EVIDENCE = 3
EXACT_SCORE = 100.0


@dataclass(frozen=True)
class AliasEntry:
    """One alias of the promoted snapshot, as the cascade reads the alias."""

    alias_norm: str
    cik: int
    alias_type: str
    alias_kind: str
    #: The reasons which the snapshot stores for the alias.
    reasons: tuple[str, ...] = ()

    @property
    def rank(self) -> int:
        return ALIAS_TYPES.index(self.alias_type)


class Dictionary:
    """The aliases of one snapshot, by normal form."""

    def __init__(self, entries: Iterable[AliasEntry]) -> None:
        by_norm: dict[str, list[AliasEntry]] = {}
        for entry in entries:
            by_norm.setdefault(entry.alias_norm, []).append(entry)
        self._by_norm = {
            norm: tuple(sorted(found, key=lambda entry: (entry.rank, entry.cik)))
            for norm, found in by_norm.items()
        }
        self.ciks = frozenset(entry.cik for found in self._by_norm.values() for entry in found)

    def get(self, alias_norm: str) -> tuple[AliasEntry, ...]:
        """The aliases with one normal form, in the order of the alias types."""
        return self._by_norm.get(alias_norm, ())

    def __len__(self) -> int:
        return len(self._by_norm)

    def norms(self) -> list[str]:
        """Every normal form of the snapshot, in order."""
        return sorted(self._by_norm)


@dataclass(frozen=True)
class Lists:
    """What the cascade reads of the seed lists."""

    negative: frozenset[str] = frozenset()
    #: Reason (b): an alias of the list is never accepted without a review.
    ambiguous: frozenset[str] = frozenset()
    #: The decision in force for each string: the latest row of the override seed.
    overrides: Mapping[str, Override] = field(default_factory=dict)


@dataclass(frozen=True)
class Variant:
    """What a run of the cascade switches off; the evaluation uses the two switches."""

    #: Stage 2. Off for the number of the gate: an override must not raise the result.
    overrides: bool = True
    #: Stage 1 and reason (b): the two curated lists.
    lists: bool = True


#: The cascade as the pipeline runs the cascade.
EFFECTIVE = Variant()


@dataclass(frozen=True)
class Candidate:
    """One alias which a string was compared with."""

    alias_norm: str
    alias_type: str
    cik: int
    score: float
    alias_kind: str = ""


@dataclass(frozen=True)
class Decision:
    """What the cascade decided for one string."""

    org_string_norm: str
    decision: str
    method: str
    #: The company of an accepted string; None for every other decision.
    cik: int | None = None
    #: The alias which carried the decision, or the best candidate of a string which waits.
    alias_norm: str | None = None
    alias_type: str | None = None
    alias_kind: str | None = None
    score: float | None = None
    candidates: tuple[Candidate, ...] = ()
    #: An override named a company which the promoted snapshot does not hold, and was left out.
    override_left_out: bool = False

    @property
    def accepted(self) -> bool:
        return self.decision in ACCEPTED

    @property
    def evidence(self) -> str | None:
        """At most three candidates as one JSON text; None for a string without a candidate."""
        if not self.candidates:
            return None
        return json.dumps(
            [
                {
                    "alias": candidate.alias_norm,
                    "alias_type": candidate.alias_type,
                    "cik": candidate.cik,
                    "score": round(candidate.score, 2),
                }
                for candidate in self.candidates[:MAX_EVIDENCE]
            ],
            separators=(",", ":"),
        )


def _exact(text: str, dictionary: Dictionary, lists: Lists, variant: Variant) -> Decision | None:
    """Stage 3: the string equals an alias, as a normal form or else as a base form.

    An alias which equals the whole string says more than an alias which equals the string
    without its legal form: "delta corp" is the company with that name, whatever other
    company uses the short name "delta".
    """
    entries = list(dictionary.get(text)) or list(dictionary.get(base_form(text)))
    if not entries:
        return None
    entries.sort(key=lambda entry: (entry.rank, entry.cik, entry.alias_norm))
    first = entries[0]
    # A string which equals aliases of several types takes the first type of the order.
    of_type = [entry for entry in entries if entry.alias_type == first.alias_type]
    ambiguous = (
        len({entry.cik for entry in of_type}) > 1
        or any(entry.reasons for entry in of_type)
        or (variant.lists and any(entry.alias_norm in lists.ambiguous for entry in of_type))
    )
    candidates = tuple(
        Candidate(entry.alias_norm, entry.alias_type, entry.cik, EXACT_SCORE, entry.alias_kind)
        for entry in entries
    )
    return Decision(
        org_string_norm=text,
        decision=NEEDS_REVIEW if ambiguous else AUTO_ACCEPT,
        method=EXACT,
        cik=None if ambiguous else first.cik,
        alias_norm=first.alias_norm,
        alias_type=first.alias_type,
        alias_kind=first.alias_kind,
        score=EXACT_SCORE,
        candidates=candidates[:MAX_EVIDENCE],
    )


def decide_exact(
    text: str, dictionary: Dictionary, lists: Lists, variant: Variant = EFFECTIVE
) -> Decision | None:
    """Stages 1 to 3. None: no stage decided, and the string goes to the fuzzy stage.

    An override which names a company outside the snapshot is left out; the string then
    takes the later stages, and ``override_left_out`` says so.
    """
    if variant.lists and text in lists.negative:
        return Decision(text, REJECTED_NEGATIVE, NEGATIVE_LIST)
    left_out = False
    override = lists.overrides.get(text) if variant.overrides else None
    if override is not None:
        if override.decision != ACCEPT:
            return Decision(text, REJECTED_OVERRIDE, OVERRIDE)
        if override.cik in dictionary.ciks:
            return Decision(text, ACCEPTED_OVERRIDE, OVERRIDE, cik=override.cik)
        left_out = True
    decision = _exact(text, dictionary, lists, variant)
    if decision is None or not left_out:
        return decision
    return replace(decision, override_left_out=True)


def has_left_out_override(text: str, dictionary: Dictionary, lists: Lists) -> bool:
    """True when the override of a string names a company which the snapshot does not hold."""
    override = lists.overrides.get(text)
    return (
        override is not None and override.decision == ACCEPT and override.cik not in dictionary.ciks
    )


def decide_fuzzy(
    text: str, candidates: Sequence[Candidate], threshold: float, *, override_left_out: bool = False
) -> Decision:
    """Stage 4: the best candidate at the threshold or above waits for a review."""
    ranked = tuple(sorted(candidates, key=lambda item: (-item.score, item.alias_norm, item.cik)))[
        :MAX_EVIDENCE
    ]
    if not ranked or ranked[0].score < threshold:
        return Decision(
            text, UNMATCHED, NONE, candidates=ranked, override_left_out=override_left_out
        )
    best = ranked[0]
    return Decision(
        org_string_norm=text,
        decision=NEEDS_REVIEW,
        method=FUZZY,
        alias_norm=best.alias_norm,
        alias_type=best.alias_type,
        alias_kind=best.alias_kind,
        score=best.score,
        candidates=ranked,
        override_left_out=override_left_out,
    )


def decide(
    text: str,
    dictionary: Dictionary,
    lists: Lists,
    candidates: Sequence[Candidate] = (),
    *,
    threshold: float,
    variant: Variant = EFFECTIVE,
) -> Decision:
    """The decision of the cascade for one string, with the fuzzy candidates of the string."""
    decision = decide_exact(text, dictionary, lists, variant)
    if decision is not None:
        return decision
    left_out = variant.overrides and has_left_out_override(text, dictionary, lists)
    return decide_fuzzy(text, candidates, threshold, override_left_out=left_out)
