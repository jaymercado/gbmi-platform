"""The match version: a hash of every input of the decisions (blueprint 8.8; week 4 plan 3.3).

A match version is the letter ``m`` and the first 12 hexadecimal characters of a SHA-256 hash
over the identifier of the promoted alias snapshot, the content of the negative list, of the
ambiguity list and of the override seed, the review threshold, and three constants: the version
of the frozen normal form, of the normal form for matching and of the rules of the cascade.

The Git commit is no part of the hash: a deployment which changes no rule keeps every decision.
A seed row which is taken back gives the hash of an older version, which is then published
again.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from gbmi.core.text import TEXT_NORMALISATION_VERSION
from gbmi.er.cascade import ER_LOGIC_VERSION
from gbmi.er.normalise import ER_NORMALISATION_VERSION
from gbmi.er.seeds import (
    AmbiguousAlias,
    NegativeEntry,
    Override,
    ambiguity_digest,
    negative_digest,
    override_digest,
)


@dataclass(frozen=True)
class MatchInputs:
    """What the decisions of one match version depend on."""

    alias_snapshot_id: str
    negative_list: str
    ambiguity_list: str
    overrides: str
    review_threshold: float
    text_normalisation_version: int = TEXT_NORMALISATION_VERSION
    er_normalisation_version: int = ER_NORMALISATION_VERSION
    er_logic_version: int = ER_LOGIC_VERSION

    def document(self) -> dict[str, Any]:
        """The inputs as the registry stores the inputs."""
        return {
            "alias_snapshot_id": self.alias_snapshot_id,
            "negative_list": self.negative_list,
            "ambiguity_list": self.ambiguity_list,
            "overrides": self.overrides,
            "review_threshold": float(self.review_threshold),
            "text_normalisation_version": self.text_normalisation_version,
            "er_normalisation_version": self.er_normalisation_version,
            "er_logic_version": self.er_logic_version,
        }

    @property
    def match_version(self) -> str:
        text = json.dumps(self.document(), sort_keys=True, separators=(",", ":"))
        return "m" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


def match_inputs(
    alias_snapshot_id: str,
    negative: Iterable[NegativeEntry],
    ambiguous: Iterable[AmbiguousAlias],
    overrides: Iterable[Override],
    review_threshold: float,
) -> MatchInputs:
    """The inputs of a version from the promoted snapshot, the three seeds and the threshold."""
    return MatchInputs(
        alias_snapshot_id=alias_snapshot_id,
        negative_list=negative_digest(negative),
        ambiguity_list=ambiguity_digest(ambiguous),
        overrides=override_digest(overrides),
        review_threshold=review_threshold,
    )
