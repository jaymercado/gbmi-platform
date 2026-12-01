"""The rows of an alias snapshot from the companies, the former names and the curated seed."""

from __future__ import annotations

from datetime import date

from gbmi.er import aliases as module
from gbmi.er.aliases import (
    CURATED,
    FORMER,
    FORMER_NAME,
    FORMER_NAME_BASE,
    MARKED,
    ONE_WORD,
    SEC_NAME,
    SEC_NAME_BASE,
    SHARED,
    Alias,
    FormerName,
    build_aliases,
)
from gbmi.er.seeds import CuratedAlias

DAY = date(2026, 11, 28)
MATTEL, NVIDIA, DELTA_AIR, DELTA_CORP, WELLS, DASHES, REUTERS = 1, 2, 3, 4, 5, 6, 7
COMPANIES = {
    MATTEL: "MATTEL INC /DE/",
    NVIDIA: "NVIDIA CORP",
    DELTA_AIR: "DELTA AIR LINES, INC.",
    DELTA_CORP: "Delta Corp",
    WELLS: "WELLS FARGO & COMPANY/MN",
    DASHES: "---",
    REUTERS: "THOMSON REUTERS CORP /CAN/",
}
FORMER_NAMES = [
    FormerName(NVIDIA, "NVIDIA CORP/CA", date(1998, 5, 1), date(2002, 6, 30)),
    FormerName(MATTEL, "Mattel Toys Inc", date(1990, 1, 1), date(1995, 1, 1)),
    FormerName(99, "A COMPANY OUTSIDE THE SNAPSHOT", date(2000, 1, 1), None),
]


def curated(
    alias: str,
    cik: int,
    kind: str = "short_name",
    *,
    ambiguous: bool = False,
    valid_from: date | None = None,
) -> CuratedAlias:
    from gbmi.core.text import normalise_text

    return CuratedAlias(
        alias=alias,
        alias_norm=normalise_text(alias),
        cik=cik,
        alias_kind=kind,
        is_ambiguous=ambiguous,
        valid_from=valid_from,
        note="",
        added_on=date(2026, 12, 1),
    )


SEED = [
    curated("Nvidia", NVIDIA),
    curated("Delta", DELTA_AIR),
    curated("Reuters", REUTERS, ambiguous=True),
    curated("Hot Wheels", MATTEL, "brand"),
    curated("Barbie", MATTEL, "brand", valid_from=date(2027, 1, 1)),
    curated("Apple", 320193),
]


def rows(build: module.AliasBuild) -> dict[tuple[str, int, str], Alias]:
    return {(alias.alias_norm, alias.cik, alias.alias_type): alias for alias in build.aliases}


def test_a_name_of_the_sec_gives_the_name_and_its_base_form() -> None:
    found = rows(build_aliases(COMPANIES, [], [], snapshot_date=DAY))

    # The marker at the end is removed before the normalisation; the raw text keeps the case.
    mattel = found[("mattel inc", MATTEL, SEC_NAME)]
    assert (mattel.alias_raw, mattel.alias_kind, mattel.source, mattel.reasons) == (
        "MATTEL INC",
        "legal_name",
        "sec_company_snapshot",
        (),
    )
    assert found[("mattel", MATTEL, SEC_NAME_BASE)].alias_raw == "MATTEL INC"
    assert ("wells fargo company", WELLS, SEC_NAME) in found
    assert ("wells fargo", WELLS, SEC_NAME_BASE) in found
    assert ("thomson reuters corp", REUTERS, SEC_NAME) in found
    assert ("delta air lines inc", DELTA_AIR, SEC_NAME) in found
    # A name without a letter and without a digit gives no alias.
    assert not [key for key in found if key[1] == DASHES]


def test_a_name_without_a_legal_form_has_no_second_row() -> None:
    build = build_aliases({1: "Alphabet", 2: "Company"}, [], [], snapshot_date=DAY)

    assert [(alias.alias_norm, alias.alias_type) for alias in build.aliases] == [
        ("alphabet", SEC_NAME),
        ("company", SEC_NAME),
    ]
    # A full name of one word is no base form: the row carries no reason.
    assert [alias.reasons for alias in build.aliases] == [(), ()]


def test_the_stored_reasons_follow_from_the_alias_alone() -> None:
    found = rows(build_aliases(COMPANIES, FORMER_NAMES, SEED, snapshot_date=DAY))

    # (c) A base form of one word is often a common word.
    assert found[("mattel", MATTEL, SEC_NAME_BASE)].reasons == (ONE_WORD,)
    assert found[("wells fargo", WELLS, SEC_NAME_BASE)].reasons == ()
    # (a) Two companies hold the alias "delta": the curated row and the base form of the other.
    assert found[("delta", DELTA_AIR, CURATED)].reasons == (SHARED,)
    assert found[("delta", DELTA_CORP, SEC_NAME_BASE)].reasons == (SHARED, ONE_WORD)
    assert found[("delta air lines", DELTA_AIR, SEC_NAME_BASE)].reasons == ()
    # One company holds "nvidia" three times: no other company shares the alias.
    assert found[("nvidia", NVIDIA, CURATED)].reasons == ()
    assert found[("nvidia", NVIDIA, SEC_NAME_BASE)].reasons == (ONE_WORD,)
    # (d) A former name is never accepted without a review.
    assert found[("nvidia corp", NVIDIA, FORMER_NAME)].reasons == (FORMER,)
    assert found[("nvidia", NVIDIA, FORMER_NAME_BASE)].reasons == (ONE_WORD, FORMER)
    assert found[("mattel toys", MATTEL, FORMER_NAME_BASE)].reasons == (FORMER,)
    # (e) The seed marks the alias.
    assert found[("reuters", REUTERS, CURATED)].reasons == (MARKED,)
    assert all(alias.is_ambiguous == bool(alias.reasons) for alias in found.values())


def test_a_former_name_keeps_its_days_and_a_company_outside_the_snapshot_gives_no_row() -> None:
    build = build_aliases(COMPANIES, FORMER_NAMES, [], snapshot_date=DAY)
    found = rows(build)

    former = found[("nvidia corp", NVIDIA, FORMER_NAME)]
    assert (former.alias_raw, former.source, former.valid_from, former.valid_to) == (
        "NVIDIA CORP",
        "sec_company_former_name",
        date(1998, 5, 1),
        date(2002, 6, 30),
    )
    assert not [alias for alias in build.aliases if alias.cik == 99]


def test_two_former_names_with_one_normal_form_keep_the_newer_row() -> None:
    names = [
        FormerName(MATTEL, "MATTEL TOYS INC", date(1990, 1, 1), date(1995, 1, 1)),
        FormerName(MATTEL, "Mattel Toys, Inc. /DE/", date(1996, 1, 1), date(1999, 1, 1)),
    ]

    build = build_aliases(COMPANIES, reversed(names), [], snapshot_date=DAY)

    former = rows(build)[("mattel toys inc", MATTEL, FORMER_NAME)]
    assert (former.alias_raw, former.valid_from) == ("Mattel Toys, Inc.", date(1996, 1, 1))
    assert len([alias for alias in build.aliases if alias.alias_type == FORMER_NAME]) == 1


def test_a_curated_alias_needs_a_company_of_the_snapshot_and_a_valid_day() -> None:
    build = build_aliases(COMPANIES, [], SEED, snapshot_date=DAY)
    found = rows(build)

    brand = found[("hot wheels", MATTEL, CURATED)]
    assert (brand.alias_raw, brand.alias_kind, brand.source) == (
        "Hot Wheels",
        "brand",
        "er_curated_alias",
    )
    # The company of the alias "Apple" is not in the snapshot: the row is left out and counted.
    assert [row.alias for row in build.curated_left_out] == ["Apple"]
    # The alias "Barbie" belongs to the company from 2027 on: not on the date of the snapshot.
    assert [row.alias for row in build.curated_not_yet_valid] == ["Barbie"]
    assert ("barbie", MATTEL, CURATED) not in found
    later = build_aliases(COMPANIES, [], SEED, snapshot_date=date(2027, 1, 1))
    assert rows(later)[("barbie", MATTEL, CURATED)].valid_from == date(2027, 1, 1)


def test_the_counts_of_a_snapshot() -> None:
    build = build_aliases(COMPANIES, FORMER_NAMES, SEED, snapshot_date=DAY)

    assert build.company_count == 6
    assert build.names_without_alias == 1
    assert build.counts() == {
        "by_type": {
            CURATED: 4,
            SEC_NAME: 6,
            SEC_NAME_BASE: 6,
            FORMER_NAME: 2,
            FORMER_NAME_BASE: 2,
        },
        "ambiguous_by_reason": {SHARED: 2, ONE_WORD: 4, FORMER: 4, MARKED: 1},
        "curated_by_kind": {"brand": 1, "short_name": 3},
        "curated_not_yet_valid": 1,
        "names_without_alias": 1,
    }
    assert build.ambiguous_rows == sum(alias.is_ambiguous for alias in build.aliases) == 9
    # The rows stand in the order of the key, with the alias types in the order of the cascade.
    keys = [alias.key for alias in build.aliases]
    assert keys == sorted(keys)
    nvidia = [alias.alias_type for alias in build.aliases if alias.alias_norm == "nvidia"]
    assert nvidia == [CURATED, SEC_NAME_BASE, FORMER_NAME_BASE]


def test_equal_inputs_give_an_equal_identifier() -> None:
    first = build_aliases(COMPANIES, FORMER_NAMES, SEED, snapshot_date=DAY)
    shuffled = build_aliases(
        dict(reversed(list(COMPANIES.items()))),
        list(reversed(FORMER_NAMES)),
        list(reversed(SEED)),
        snapshot_date=DAY,
    )

    assert first.alias_snapshot_id == shuffled.alias_snapshot_id
    assert first.content_digest == shuffled.content_digest
    assert first.aliases == shuffled.aliases
    # The letter a, the date of the SEC snapshot and six characters of the digest: 15 characters.
    assert first.alias_snapshot_id == f"a20261128{first.content_digest[:6]}"
    assert len(first.alias_snapshot_id) == 15


def test_a_change_of_an_input_gives_another_identifier() -> None:
    first = build_aliases(COMPANIES, FORMER_NAMES, SEED, snapshot_date=DAY)
    changes = {
        "another day": build_aliases(
            COMPANIES, FORMER_NAMES, SEED, snapshot_date=date(2026, 11, 29)
        ),
        "a new name": build_aliases(
            {**COMPANIES, MATTEL: "MATTEL TOYS INC"}, FORMER_NAMES, SEED, snapshot_date=DAY
        ),
        "a new company": build_aliases(
            {**COMPANIES, 8: "HASBRO INC"}, FORMER_NAMES, SEED, snapshot_date=DAY
        ),
        "a former name less": build_aliases(COMPANIES, FORMER_NAMES[:1], SEED, snapshot_date=DAY),
        "a mark in the seed": build_aliases(
            COMPANIES,
            FORMER_NAMES,
            [curated("Nvidia", NVIDIA, ambiguous=True), *SEED[1:]],
            snapshot_date=DAY,
        ),
        # The rows stay equal: the record of what was left out differs.
        "a row which is left out": build_aliases(
            COMPANIES, FORMER_NAMES, [*SEED, curated("Amazon", 1018724)], snapshot_date=DAY
        ),
        "a name without an alias": build_aliases(
            {**COMPANIES, 9: "***"}, FORMER_NAMES, SEED, snapshot_date=DAY
        ),
    }

    identifiers = {name: build.alias_snapshot_id for name, build in changes.items()}
    assert first.alias_snapshot_id not in identifiers.values(), identifiers
    assert len(set(identifiers.values())) == len(identifiers)
    assert changes["a row which is left out"].aliases == first.aliases
