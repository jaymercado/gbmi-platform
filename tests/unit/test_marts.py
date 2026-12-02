"""The registry of the marts and the check after a build (week 4 plan 3.3): each built mart
comes from the pinned tables of the run."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from gbmi.lake.tables import ALL_SCHEMAS, SEC_SCHEMAS
from gbmi.warehouse.marts import (
    AGGREGATES,
    CORE,
    CORE_TABLES,
    EVENTS,
    FACTS,
    MART,
    MARTS,
    NEWS,
    NEWS_TABLES,
    SEC_MARTS,
    build_problems,
    partition_values,
)

MODELS = Path(__file__).resolve().parents[2] / "dbt" / "models" / "marts"
SNAPSHOTS = dict(
    zip(sorted({mart.silver for mart in MARTS if mart.silver}), range(11, 40), strict=False)
)
VERSION = "0123456789abcdef0123456789abcdef01234567"


def states(**changes: dict[str, Any]) -> dict[str, dict[str, Any]]:
    sound = {
        mart.name: {
            "rows": 7,
            "silver_snapshot_ids": [SNAPSHOTS[mart.silver] if mart.silver else 0],
            "pipeline_versions": [VERSION],
        }
        for mart in MARTS
    }
    return {name: {**state, **changes.get(name, {})} for name, state in sound.items()}


def test_a_build_from_the_pinned_tables_has_no_problem() -> None:
    assert build_problems(states(), SNAPSHOTS, VERSION) == []


def test_a_mart_from_another_snapshot_is_a_problem() -> None:
    problems = build_problems(states(dim_company={"silver_snapshot_ids": [99]}), SNAPSHOTS, VERSION)

    pinned = SNAPSHOTS["sec_company_snapshot"]
    assert problems == [
        f"dim_company was built from the snapshots [99] of sec_company_snapshot, but {pinned} "
        "was pinned"
    ]


def test_a_mart_with_rows_of_two_builds_is_a_problem() -> None:
    problems = build_problems(
        states(fct_news_document={"silver_snapshot_ids": [13, 14]}), SNAPSHOTS, VERSION
    )

    assert len(problems) == 1
    assert problems[0].startswith("fct_news_document was built from the snapshots [13, 14]")


def test_a_mart_of_another_version_of_the_code_is_a_problem() -> None:
    problems = build_problems(
        states(fct_filing_item={"pipeline_versions": ["unknown"]}), SNAPSHOTS, VERSION
    )

    assert problems == [
        f"fct_filing_item carries the pipeline versions ['unknown'], but the run is {VERSION}"
    ]


def test_an_empty_mart_carries_no_provenance_and_passes() -> None:
    empty = {"rows": 0, "silver_snapshot_ids": [], "pipeline_versions": []}

    assert build_problems(states(**dict.fromkeys(MART, empty)), SNAPSHOTS, VERSION) == []


def test_a_table_without_a_snapshot_is_pinned_as_zero() -> None:
    # An empty table which no pipeline has filled: the models write 0 into the marts.
    never_filled = {**SNAPSHOTS, "sec_filing_index": 0}

    assert (
        build_problems(states(fct_filing={"silver_snapshot_ids": [0]}), never_filled, VERSION) == []
    )


def test_a_mart_which_reads_seeds_only_records_the_snapshot_zero() -> None:
    # dim_date reads no silver table: the snapshot 0 is right, and another one is a problem.
    assert MART["dim_date"].silver is None
    problems = build_problems(states(dim_date={"silver_snapshot_ids": [5]}), SNAPSHOTS, VERSION)

    assert problems == [
        "dim_date was built from the snapshots [5] of no silver table, but 0 was pinned"
    ]


def test_only_the_built_marts_are_checked() -> None:
    # An hourly run builds the news marts: the state of a core mart is no part of the check.
    hourly = {name: state for name, state in states().items() if MART[name].group == NEWS}

    assert build_problems(hourly, SNAPSHOTS, VERSION) == []


def test_each_mart_names_the_same_silver_table_in_its_model() -> None:
    # The model writes the snapshot of one silver table, and the check reads the same table.
    for mart in MARTS:
        (model,) = MODELS.glob(f"*/{mart.name}.sql")
        named = re.findall(
            r"mart_provenance\((?:'(\w+)'|(none))\)", model.read_text(encoding="utf-8")
        )
        assert named == [(mart.silver or "", "" if mart.silver else "none")], mart.name
        if mart.silver:
            assert mart.silver in ALL_SCHEMAS, mart.name


def test_each_partition_replaced_mart_names_its_partition_as_the_model_does() -> None:
    for mart in MARTS:
        (model,) = MODELS.glob(f"*/{mart.name}.sql")
        text = model.read_text(encoding="utf-8")
        if mart.replaced:
            assert "materialized='partition_replace'" in text, mart.name
            assert f"partition_by='{mart.partition_expression}'" in text, mart.name
            assert mart.stale_by == tuple(sorted(mart.stale_by)) and mart.stale_by, mart.name
        else:
            assert "materialized='table'" in text, mart.name
            assert (mart.grain, mart.partition_expression, mart.stale_by) == (None, None, ()), (
                mart.name
            )
        bridge = "bridge_org_company"
        assert mart.reads_bridge == (mart.name == bridge or bridge in text), mart.name


def test_the_groups_of_the_registry() -> None:
    assert [MART[name].grain for name in FACTS] == ["day", "day"]
    assert [MART[name].grain for name in (EVENTS, *AGGREGATES)] == ["month"] * 4
    assert {MART[name].group for name in (*FACTS, EVENTS, *AGGREGATES)} == {NEWS}
    assert set(SEC_MARTS.values()) <= set(SEC_SCHEMAS)
    assert set(SEC_MARTS) == {
        "dim_company",
        "fct_filing",
        "fct_filing_item",
        "fct_financial_fact",
        "fct_financial_metric",
    }
    assert tuple(SEC_SCHEMAS) == CORE_TABLES
    assert set(NEWS_TABLES) == {
        "gdelt_event",
        "gdelt_gkg_doc",
        "gdelt_gkg_org",
        "er_org_match",
        "ref_company_alias",
    }
    assert {mart.group for mart in MARTS} == {CORE, NEWS}


def test_no_mart_computes_a_mean_of_floats() -> None:
    # Week 4 plan, change C68: a mean of floats depends on the order of the rows in its last
    # digits, and so does the content digest of a partition. The macro mean_of adds decimals.
    texts = {path.name: path.read_text(encoding="utf-8") for path in sorted(MODELS.rglob("*.sql"))}

    assert [name for name, text in texts.items() if re.search(r"\bavg\s*\(", text)] == []
    assert sorted(name for name, text in texts.items() if "mean_of(" in text) == [
        "fct_company_news_daily.sql",
        "fct_company_news_story_daily.sql",
        "fct_gdelt_event_daily.sql",
        "fct_industry_news_daily.sql",
    ]


def test_a_day_stays_a_text_and_a_month_becomes_a_number() -> None:
    # dbt compares the partition expression with the values: a Date with a text, toYYYYMM with
    # a number.
    assert partition_values(MART["fct_news_document"], ["2026-11-25"]) == ["2026-11-25"]
    assert partition_values(MART["fct_company_news_daily"], ["202611", "202612"]) == [
        202611,
        202612,
    ]
