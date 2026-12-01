"""The normal form for matching (blueprint 8.8; week 4 plan 3.3).

An organisation string and an alias are compared in the frozen normal form of
``gbmi.core.text.normalise_text``: the identifier of a string is a hash of that form, and the
form never changes. Matching adds two steps, which change no identifier:

* a name of the SEC can end with a place between slashes (``MATTEL INC /DE/``). The place is
  removed before the normalisation, because the normalisation turns a slash into a space;
* ``split_legal_form`` cuts the words of a legal form from the end of a normal form
  (``mattel inc`` gives the base form ``mattel``), while more than one word remains.

A change of a rule of the module raises ``ER_NORMALISATION_VERSION``, which is an input of the
match version.
"""

from __future__ import annotations

import re

from gbmi.core.text import normalise_text

#: Version of the two steps of the module. A change of a rule is a new version.
ER_NORMALISATION_VERSION = 1

#: The words of a legal form at the end of a company name.
LEGAL_FORMS = frozenset(
    {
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
    }
)

#: The SEC ends some names with a marker between slashes: a place (``/DE/``, ``/CAN/``, ``/MN``)
#: or a note such as ``/NEW/``.
_PLACE = re.compile(r"\s*[/\\][A-Za-z]{2,4}[/\\]?\s*$")


def strip_place_marker(name: str) -> str:
    """A name of the SEC without the marker at its end: ``MATTEL INC /DE/`` gives ``MATTEL INC``."""
    return _PLACE.sub("", name)


def sec_name_norm(name: str) -> str:
    """The normal form of a name of the SEC: the marker removed, then the frozen normal form."""
    return normalise_text(strip_place_marker(name))


def split_legal_form(normalised: str) -> tuple[str, str]:
    """The base form and the legal form of a normal form.

    The words of a legal form are cut from the end while more than one word remains:
    ``wells fargo company`` gives (``wells fargo``, ``company``), and the one word ``company``
    stays (``company``, ````). A base form is never empty unless the input is empty.
    """
    words = normalised.split()
    kept = len(words)
    while kept > 1 and words[kept - 1] in LEGAL_FORMS:
        kept -= 1
    return " ".join(words[:kept]), " ".join(words[kept:])


def base_form(normalised: str) -> str:
    """The normal form without the words of a legal form at its end."""
    return split_legal_form(normalised)[0]


def word_count(normalised: str) -> int:
    """The number of words of a normal form."""
    return len(normalised.split())
