"""The evaluation of a match version on the gold set (blueprint 3.4 and 8.8; week 4 plan 3.3).

The gold set has a tuning half and a held-out half (``dbt/seeds/er_gold_label.csv``). The
cascade decides every string of the set in three variants:

* ``automatic``: the overrides are off. The number of the gate: a review decision must not
  raise the result;
* ``without_lists``: the negative list and reason (b) of the ambiguity rule are off too. The
  variant shows how much of the precision the two curated lists carry;
* ``effective``: the cascade as the pipeline runs the cascade, with the overrides.

A string with the label ``company_in_universe`` is correct when the cascade accepts the string
with the CIK of the label. An accepted string with any other label, the label ``ambiguous``
included, or with another CIK, is an error. The number over the strata of one half is a
precision on the gold sample: the strata have different sampling rates, so the number
describes the sample and not every string of the news.

The gate of blueprint 3.4 reads the held-out half of the variant ``automatic``. With fewer than
150 accepted strings the gate is advisory. One rule refuses a publication: an observed
precision below 0.80 on 20 or more accepted strings of the tuning half.
"""

from __future__ import annotations

import csv
import hashlib
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from gbmi.er.cascade import (
    NEEDS_REVIEW,
    Candidate,
    Decision,
    Dictionary,
    Lists,
    Variant,
    decide,
)

GOLD_FILE = "er_gold_label.csv"
TUNING = "tuning"
HELD_OUT = "held_out"
HALVES = (TUNING, HELD_OUT)
IN_UNIVERSE = "company_in_universe"

AUTOMATIC = "automatic"
WITHOUT_LISTS = "without_lists"
EFFECTIVE = "effective"
#: The three variants with what each switches off.
VARIANTS: Mapping[str, Variant] = {
    AUTOMATIC: Variant(overrides=False),
    WITHOUT_LISTS: Variant(overrides=False, lists=False),
    EFFECTIVE: Variant(),
}

#: The gate of blueprint 3.4 on the held-out half.
GATE_PRECISION = 0.95
GATE_LOWER_BOUND = 0.90
GATE_ACCEPTED = 150
GATE_PASSED = "gate_passed"
GATE_FAILED = "gate_failed"
GATE_ADVISORY = "gate_advisory"
#: The rule which refuses a publication, on the tuning half.
REFUSE_BELOW = 0.80
REFUSE_FROM_ACCEPTED = 20
PUBLICATION_ALLOWED = "publication_allowed"
PUBLICATION_REFUSED = "publication_refused"

#: The 97.5% point of the normal distribution: a 95% interval.
_Z = 1.959963984540054


class GoldError(ValueError):
    """The gold seed is missing or breaks its format."""


@dataclass(frozen=True)
class GoldRow:
    """One labelled string of the gold set."""

    org_string_norm: str
    label: str
    cik: int | None
    half: str
    stratum: str


def read_gold(directory: Path) -> list[GoldRow]:
    """The rows of the gold seed, in file order."""
    path = directory / GOLD_FILE
    try:
        with path.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
    except FileNotFoundError as error:
        raise GoldError(f"{GOLD_FILE}: the gold seed is missing in {directory}") from error
    found: list[GoldRow] = []
    for number, row in enumerate(rows, start=2):
        try:
            half, cik = row["half"], row["cik"].strip()
            if half not in HALVES:
                raise GoldError(f"{GOLD_FILE}:{number}: half is tuning or held_out")
            found.append(
                GoldRow(
                    org_string_norm=row["org_string_norm"],
                    label=row["label"],
                    cik=int(cik) if cik else None,
                    half=half,
                    stratum=row["stratum"],
                )
            )
        except (KeyError, ValueError) as error:
            if isinstance(error, GoldError):
                raise
            raise GoldError(f"{GOLD_FILE}:{number}: the row does not fit the format") from error
    return found


def gold_digest(rows: Iterable[GoldRow]) -> str:
    """A digest of what the evaluation reads of the gold seed."""
    lines = sorted(
        f"{row.org_string_norm}|{row.label}|{row.cik or ''}|{row.half}|{row.stratum}"
        for row in rows
    )
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def wilson_interval(correct: int, accepted: int) -> tuple[float, float]:
    """The 95% Wilson interval of correct out of accepted.

    The ends are kept inside 0 to 1 and around the observed share: the rounding of the
    formula can move an end past the share by one unit in the last place.
    """
    if accepted <= 0:
        raise ValueError("an interval needs one accepted string or more")
    share = correct / accepted
    square = _Z * _Z
    centre = (share + square / (2 * accepted)) / (1 + square / accepted)
    spread = (
        _Z
        * math.sqrt(share * (1 - share) / accepted + square / (4 * accepted * accepted))
        / (1 + square / accepted)
    )
    low = max(0.0, min(centre - spread, share))
    high = min(1.0, max(centre + spread, share))
    return low, high


@dataclass(frozen=True)
class Metrics:
    """The result of one variant on one half."""

    variant: str
    half: str
    gold_strings: int
    in_universe: int
    accepted: int
    correct: int
    needs_review: int
    precision_observed: float | None
    precision_low: float | None
    precision_high: float | None
    recall: float | None
    review_queue_rate: float | None
    verdict: str | None = None
    #: Counts by stratum, and accepted strings and errors by alias type.
    detail: Mapping[str, Any] = field(default_factory=dict)
    #: The accepted strings which are an error. The caller reads the list of the tuning half
    #: only: the errors of the held-out half are counted and never read one by one.
    errors: tuple[str, ...] = ()


def is_correct(row: GoldRow, decision: Decision) -> bool:
    """True for an accepted string with the label company_in_universe and the CIK of the label."""
    return decision.accepted and row.label == IN_UNIVERSE and decision.cik == row.cik


def gate_verdict(accepted: int, precision: float | None, low: float | None) -> str:
    """The gate of blueprint 3.4; advisory with fewer than 150 accepted strings."""
    if accepted < GATE_ACCEPTED or precision is None or low is None:
        return GATE_ADVISORY
    return GATE_PASSED if precision >= GATE_PRECISION and low >= GATE_LOWER_BOUND else GATE_FAILED


def publication_verdict(accepted: int, precision: float | None) -> str:
    """The rule which refuses a publication: a broken seed or a broken rule, not a weak result."""
    refused = (
        accepted >= REFUSE_FROM_ACCEPTED and precision is not None and precision < REFUSE_BELOW
    )
    return PUBLICATION_REFUSED if refused else PUBLICATION_ALLOWED


def _metrics(
    variant: str, half: str, rows: Sequence[GoldRow], decisions: Sequence[Decision]
) -> Metrics:
    accepted = [
        (row, decision) for row, decision in zip(rows, decisions, strict=True) if decision.accepted
    ]
    correct = [(row, decision) for row, decision in accepted if is_correct(row, decision)]
    in_universe = sum(row.label == IN_UNIVERSE for row in rows)
    waiting = sum(decision.decision == NEEDS_REVIEW for decision in decisions)
    precision = low = high = None
    if accepted:
        precision = len(correct) / len(accepted)
        low, high = wilson_interval(len(correct), len(accepted))
    by_stratum: dict[str, dict[str, int]] = {}
    for row, decision in zip(rows, decisions, strict=True):
        counts = by_stratum.setdefault(
            row.stratum, {"gold_strings": 0, "in_universe": 0, "accepted": 0, "correct": 0}
        )
        counts["gold_strings"] += 1
        counts["in_universe"] += row.label == IN_UNIVERSE
        counts["accepted"] += decision.accepted
        counts["correct"] += is_correct(row, decision)
    by_alias_type: dict[str, dict[str, int]] = {}
    for row, decision in accepted:
        counts = by_alias_type.setdefault(
            decision.alias_type or decision.method, {"accepted": 0, "errors": 0}
        )
        counts["accepted"] += 1
        counts["errors"] += not is_correct(row, decision)
    verdict = None
    if variant == AUTOMATIC:
        verdict = (
            gate_verdict(len(accepted), precision, low)
            if half == HELD_OUT
            else publication_verdict(len(accepted), precision)
        )
    return Metrics(
        variant=variant,
        half=half,
        gold_strings=len(rows),
        in_universe=in_universe,
        accepted=len(accepted),
        correct=len(correct),
        needs_review=waiting,
        precision_observed=precision,
        precision_low=low,
        precision_high=high,
        recall=len(correct) / in_universe if in_universe else None,
        review_queue_rate=waiting / len(rows) if rows else None,
        verdict=verdict,
        detail={
            "by_stratum": dict(sorted(by_stratum.items())),
            "by_alias_type": dict(sorted(by_alias_type.items())),
        },
        errors=tuple(
            sorted(
                row.org_string_norm for row, decision in accepted if not is_correct(row, decision)
            )
        ),
    )


def evaluate(
    gold: Sequence[GoldRow],
    dictionary: Dictionary,
    lists: Lists,
    candidates: Mapping[str, Sequence[Candidate]],
    *,
    threshold: float,
) -> list[Metrics]:
    """Decide every string of the gold set in the three variants; one result for each half.

    ``candidates`` gives the fuzzy candidates of the strings which need the fuzzy stage. The
    cascade is called directly, so the result does not depend on a run of the pipeline.
    """
    found: list[Metrics] = []
    for name, variant in VARIANTS.items():
        for half in HALVES:
            rows = [row for row in gold if row.half == half]
            decisions = [
                decide(
                    row.org_string_norm,
                    dictionary,
                    lists,
                    candidates.get(row.org_string_norm, ()),
                    threshold=threshold,
                    variant=variant,
                )
                for row in rows
            ]
            found.append(_metrics(name, half, rows, decisions))
    return found


def result_of(metrics: Sequence[Metrics], variant: str, half: str) -> Metrics:
    """The result of one variant and half."""
    return next(item for item in metrics if (item.variant, item.half) == (variant, half))


def publication_refused(metrics: Sequence[Metrics]) -> bool:
    """True when the rule on the tuning half refuses the publication of the version."""
    return result_of(metrics, AUTOMATIC, TUNING).verdict == PUBLICATION_REFUSED


def summary(metrics: Sequence[Metrics]) -> list[dict[str, Any]]:
    """The results in built-in types; the errors are listed for the tuning half only."""
    return [
        {
            "variant": item.variant,
            "half": item.half,
            "gold_strings": item.gold_strings,
            "in_universe": item.in_universe,
            "accepted": item.accepted,
            "correct": item.correct,
            "errors": item.accepted - item.correct,
            "needs_review": item.needs_review,
            "precision_observed": item.precision_observed,
            "precision_low": item.precision_low,
            "precision_high": item.precision_high,
            "recall": item.recall,
            "review_queue_rate": item.review_queue_rate,
            "verdict": item.verdict,
            **item.detail,
            **({"error_strings": list(item.errors)} if item.half == TUNING else {}),
        }
        for item in metrics
    ]
