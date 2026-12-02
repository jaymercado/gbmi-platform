"""The definitions of the three dashboards (week 4 plan 3.3 and WP-11): what a definition has
to hold before Metabase sees the definition."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from monitoring.metabase.dashboards import (
    ATTRIBUTION,
    DASHBOARDS,
    DATE,
    EVENTS_BY_ROOT_CODE,
    GOLD_LABEL_LIMITS,
    GRID,
    HEALTH,
    INDUSTRY,
    TEXT,
    VALUE_LISTS,
    WATCHLIST,
    Dashboard,
    all_questions,
    variables,
)
from monitoring.metabase.provision import parameters_by_slug

MODELS = Path(__file__).resolve().parents[2] / "dbt" / "models"
OPTIONAL = re.compile(r"\[\[.*?\]\]", re.DOTALL)
#: A table which a question reads: the name after FROM or JOIN.
TABLE = re.compile(r"\b(?:FROM|JOIN)\s+(marts|ops)\.(\w+)")


def test_the_three_dashboards_have_the_filters_of_the_plan() -> None:
    assert [dashboard.name for dashboard in DASHBOARDS] == [
        "Watchlist: news, filings and financials",
        "Industry: news and events",
        "Pipeline health",
    ]
    filters = {
        dashboard.name: [(item.slug, item.kind) for item in dashboard.parameters]
        for dashboard in DASHBOARDS
    }
    dates = [("date_from", DATE), ("date_to", DATE)]
    assert filters == {
        WATCHLIST.name: [("company", TEXT), *dates],
        INDUSTRY.name: [("division", TEXT), *dates, ("event_root_code", TEXT), ("country", TEXT)],
        HEALTH.name: dates,
    }
    assert sorted(parameters_by_slug()) == [
        "company",
        "country",
        "date_from",
        "date_to",
        "division",
        "event_root_code",
    ]


def test_each_question_has_a_name_of_its_own_and_a_description() -> None:
    questions = all_questions()
    names = [question.name for question in questions]

    assert len(names) == len(set(names)) == 25
    assert all(question.description.strip() for question in questions)
    assert all(question.display in {"table", "line", "bar", "row"} for question in questions)
    assert all(0 < question.size[0] <= GRID and question.size[1] > 0 for question in questions)


@pytest.mark.parametrize("dashboard", DASHBOARDS, ids=lambda item: item.name)
def test_a_filter_is_a_variable_in_an_optional_clause(dashboard: Dashboard) -> None:
    slugs = {parameter.slug for parameter in dashboard.parameters}
    used: set[str] = set()
    for question in dashboard.questions:
        named = set(variables(question))
        # Without a value the clause is left out: no variable stands outside a clause.
        assert "{{" not in OPTIONAL.sub("", question.sql), question.name
        assert named <= slugs, question.name
        used |= named
    # Each filter of the dashboard reaches one question or more.
    assert used == slugs


@pytest.mark.parametrize("dashboard", DASHBOARDS, ids=lambda item: item.name)
def test_a_filter_with_a_list_takes_its_values_from_a_question(dashboard: Dashboard) -> None:
    lists = {question.name: question for question in VALUE_LISTS}
    for parameter in dashboard.parameters:
        assert parameter.probe.strip(), parameter.slug
        if parameter.kind == DATE:
            assert parameter.values_from is None
            continue
        source = lists[str(parameter.values_from)]
        assert str(parameter.values_column) in source.sql, parameter.slug
        assert variables(source) == []


def test_a_question_reads_marts_and_ops_and_never_the_two_large_facts() -> None:
    # The models of the two databases which the user bi may read.
    models = {
        database: {path.stem for path in (MODELS / database).rglob("*.sql")}
        for database in ("marts", "ops")
    }
    for question in all_questions():
        tables = TABLE.findall(question.sql)
        assert tables, question.name
        for database, table in tables:
            assert table in models[database], f"{question.name} reads {database}.{table}"
            assert table not in {"fct_news_document", "fct_news_org_mention"}, question.name
        # No other database, and no table function.
        assert not re.search(
            r"\b(?:FROM|JOIN)\s+(lake|staging|intermediate|seeds)\.", question.sql
        ), question.name
        assert "postgresql(" not in question.sql, question.name


@pytest.mark.parametrize("dashboard", DASHBOARDS, ids=lambda item: item.name)
def test_the_comparison_of_a_dashboard_names_its_own_parts(dashboard: Dashboard) -> None:
    comparison = dashboard.comparison
    (question,) = [item for item in dashboard.questions if item.name == comparison.question]

    assert comparison.parameter in variables(question)
    assert f"AS {comparison.column}" in question.sql
    assert "%(value)s" in comparison.direct
    assert TABLE.search(comparison.direct)


def test_the_question_of_phase_p0_keeps_its_name_and_its_two_columns() -> None:
    assert EVENTS_BY_ROOT_CODE.name == "GDELT events by CAMEO root code"
    assert "AS event_root_code, sum(facts.events) AS events" in EVENTS_BY_ROOT_CODE.sql
    assert EVENTS_BY_ROOT_CODE in INDUSTRY.questions


def test_a_precision_number_stands_beside_the_limits_of_the_gold_labels() -> None:
    with_precision = [
        question for question in all_questions() if "precision" in question.sql.lower()
    ]

    assert [question.name for question in with_precision] == [
        "Health: entity resolution, the published match version"
    ]
    assert GOLD_LABEL_LIMITS in with_precision[0].description
    assert HEALTH.notes == (GOLD_LABEL_LIMITS,)


def test_the_attribution_names_both_sources() -> None:
    for required in (
        "The GDELT Project",
        "https://www.gdeltproject.org/",
        "U.S. Securities and Exchange Commission",
        "EDGAR",
        "https://www.sec.gov/",
    ):
        assert required in ATTRIBUTION


def test_the_revenue_question_says_which_companies_it_reads() -> None:
    (question,) = [item for item in INDUSTRY.questions if "median" in item.name]

    assert "watchlist companies only" in question.name
    assert question.description.startswith("Watchlist companies only")
