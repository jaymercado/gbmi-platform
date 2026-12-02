"""The three dashboards of the MVP as data (blueprint 3.3, FR-15, FR-16 and FR-21; week 4 plan
3.3 and WP-11).

Metabase OSS has no file export for dashboards, so the definitions here are the committed
state: ``provision.py`` creates or replaces every question and every dashboard by name, and
``check.py`` calls each question with its filters.

Every question is SQL for the user ``bi``, over the databases ``marts`` and ``ops``. A question
reads aggregates and dimensions, never the two large news facts. A filter is a variable of the
SQL in an optional clause: without a value the clause is left out.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

TEXT, DATE = "text", "date"
#: The width of the grid of a Metabase dashboard.
GRID = 24

#: The limit which stands beside every precision number (week 4 plan, D63).
GOLD_LABEL_LIMITS = (
    "Limits of the gold labels: one source made the labels of both sheets, the curated lists "
    "and the review decisions; the labels are not reviewed; the gate is advisory in P3."
)

ATTRIBUTION = (
    "**Sources.** News and events: [The GDELT Project](https://www.gdeltproject.org/), GDELT "
    "2.0 Events and Global Knowledge Graph, English feed. The platform stores GDELT metadata, "
    "article titles and links only; no article text is fetched or stored. Companies, filings "
    "and financial facts: public data from the EDGAR system of the U.S. Securities and "
    "Exchange Commission (https://www.sec.gov/). The platform is not affiliated with, endorsed "
    "by or sponsored by the SEC."
)


@dataclass(frozen=True)
class Parameter:
    """One filter of a dashboard, and the variable of the same name in the SQL of a question."""

    slug: str
    label: str
    kind: str
    #: The name of the saved question which lists the values, with the column of the values.
    values_from: str | None = None
    values_column: str | None = None
    #: A query for the user bi which gives values with data, for the check: two rows or more
    #: for a text filter; for a date filter one row with a day with data and a day without.
    probe: str = ""


@dataclass(frozen=True)
class Question:
    """One saved question: native SQL with optional clauses for the filters."""

    name: str
    description: str
    sql: str
    display: str = "table"
    settings: Mapping[str, Any] = field(default_factory=dict)
    #: Width and height on the grid of a dashboard.
    size: tuple[int, int] = (12, 6)


@dataclass(frozen=True)
class Comparison:
    """One result of a dashboard which the check compares with a direct query as the user bi.

    The question is called with one value of the parameter; the sum of the column has to equal
    the one number of the direct query, in which ``%(value)s`` stands for the value.
    """

    question: str
    parameter: str
    column: str
    direct: str


@dataclass(frozen=True)
class Dashboard:
    name: str
    description: str
    parameters: tuple[Parameter, ...]
    questions: tuple[Question, ...]
    comparison: Comparison
    #: Text cards before the attribution, which every dashboard ends with.
    notes: tuple[str, ...] = ()


# --- value lists of the filters -----------------------------------------------------------------

WATCHLIST_COMPANIES = Question(
    name="Filter values: watchlist companies",
    description="The current names of the watchlist companies, for the company filter.",
    sql="SELECT name FROM marts.dim_company WHERE is_current AND is_watchlist ORDER BY name",
)
SIC_DIVISIONS = Question(
    name="Filter values: SIC divisions",
    description="The divisions of the Standard Industrial Classification, for the division filter.",
    sql="SELECT DISTINCT division_title FROM marts.dim_industry ORDER BY division_title",
)
CAMEO_ROOT_CODES = Question(
    name="Filter values: CAMEO root codes",
    description="The 20 root codes of the CAMEO event taxonomy, for the event filter.",
    sql="SELECT event_code FROM marts.dim_cameo_event WHERE is_root_code ORDER BY event_code",
)
COUNTRIES = Question(
    name="Filter values: countries",
    description="The country names of the GDELT country codes, for the country filter.",
    sql="SELECT country_name FROM marts.dim_country ORDER BY country_name",
)
VALUE_LISTS = (WATCHLIST_COMPANIES, SIC_DIVISIONS, CAMEO_ROOT_CODES, COUNTRIES)

# --- filters --------------------------------------------------------------------------------------

_NEWS_DAYS = (
    "SELECT toString(max(date)) AS with_data, toString(max(date) + 1) AS after, "
    "toString(min(date)) AS first, toString(min(date) - 1) AS before "
    "FROM marts.fct_company_news_daily"
)
_EVENT_DAYS = _NEWS_DAYS.replace("fct_company_news_daily", "fct_gdelt_event_daily")
_SLOT_DAYS = (
    "SELECT toString(max(slot_date)) AS with_data, toString(max(slot_date) + 1) AS after, "
    "toString(min(slot_date)) AS first, toString(min(slot_date) - 1) AS before "
    "FROM ops.ops_slot_status_daily"
)

COMPANY = Parameter(
    slug="company",
    label="Company",
    kind=TEXT,
    values_from=WATCHLIST_COMPANIES.name,
    values_column="name",
    probe=(
        "SELECT companies.name FROM marts.dim_company AS companies "
        "WHERE companies.is_current AND companies.is_watchlist AND companies.cik IN "
        "(SELECT cik FROM marts.fct_company_news_daily) ORDER BY companies.name"
    ),
)
DIVISION = Parameter(
    slug="division",
    label="SIC division",
    kind=TEXT,
    values_from=SIC_DIVISIONS.name,
    values_column="division_title",
    probe=(
        "SELECT DISTINCT industries.division_title FROM marts.fct_industry_news_daily AS news "
        "INNER JOIN marts.dim_industry AS industries ON news.sic = industries.sic "
        "ORDER BY industries.division_title"
    ),
)
EVENT_ROOT_CODE = Parameter(
    slug="event_root_code",
    label="CAMEO root code",
    kind=TEXT,
    values_from=CAMEO_ROOT_CODES.name,
    values_column="event_code",
    probe=(
        "SELECT event_root_code FROM marts.fct_gdelt_event_daily WHERE event_root_code != '' "
        "GROUP BY event_root_code ORDER BY sum(events) DESC, event_root_code"
    ),
)
COUNTRY = Parameter(
    slug="country",
    label="Country",
    kind=TEXT,
    values_from=COUNTRIES.name,
    values_column="country_name",
    probe=(
        "SELECT countries.country_name FROM marts.fct_gdelt_event_daily AS facts "
        "INNER JOIN marts.dim_country AS countries "
        "ON facts.action_geo_country_code = countries.country_code "
        "GROUP BY countries.country_name ORDER BY sum(facts.events) DESC, countries.country_name"
    ),
)


def _dates(probe: str) -> tuple[Parameter, Parameter]:
    return (
        Parameter(slug="date_from", label="From", kind=DATE, probe=probe),
        Parameter(slug="date_to", label="To", kind=DATE, probe=probe),
    )


# --- the watchlist dashboard (use case UC-1, FR-15) -------------------------------------------

_WATCHLIST = (
    "SELECT cik, name FROM marts.dim_company "
    "WHERE is_current AND is_watchlist [[AND name = {{company}}]]"
)
_WATCHLIST_NEWS = f"""\
FROM marts.fct_company_news_daily
WHERE cik IN (SELECT cik FROM ({_WATCHLIST}))
  [[AND date >= {{{{date_from}}}}]]
  [[AND date <= {{{{date_to}}}}]]
GROUP BY date
ORDER BY date"""

WATCHLIST = Dashboard(
    name="Watchlist: news, filings and financials",
    description=(
        "Use case UC-1: the news, the filings and the key financial numbers of the watchlist "
        "companies. Without a company the news charts add up the watchlist companies."
    ),
    parameters=(COMPANY, *_dates(_NEWS_DAYS)),
    questions=(
        Question(
            name="Watchlist: stories and articles by day",
            description=(
                "Stories and articles which name a watchlist company, by UTC day. A story is "
                "one distinct title. With more than one company, a story which names two "
                "companies counts for each."
            ),
            sql=(
                "SELECT date, sum(stories) AS stories, sum(documents) AS articles\n"
                f"{_WATCHLIST_NEWS}"
            ),
            display="line",
            settings={"graph.dimensions": ["date"], "graph.metrics": ["stories", "articles"]},
        ),
        Question(
            name="Watchlist: mean tone by day",
            description=(
                "The mean tone of the articles which name a watchlist company, by UTC day: "
                "the GDELT tone score, from -100 (negative) to +100 (positive)."
            ),
            sql=(
                "SELECT date, round(sumIf(mean_tone * documents, mean_tone IS NOT NULL) "
                "/ nullIf(sumIf(documents, mean_tone IS NOT NULL), 0), 2) AS mean_tone\n"
                f"{_WATCHLIST_NEWS}"
            ),
            display="line",
            settings={"graph.dimensions": ["date"], "graph.metrics": ["mean_tone"]},
        ),
        Question(
            name="Watchlist: completeness of the news feed by day",
            description=(
                "The share of the expected GKG files of the day which are loaded, in percent. "
                "A day below 100 holds fewer articles than the source published."
            ),
            sql=f"SELECT date, max(completeness_pct) AS completeness_pct\n{_WATCHLIST_NEWS}",
            display="line",
            settings={"graph.dimensions": ["date"], "graph.metrics": ["completeness_pct"]},
        ),
        Question(
            name="Watchlist: stories",
            description=(
                "The stories of the range, the newest day first: title, source, the link of "
                "the earliest article and the number of articles. At most 200 rows."
            ),
            sql=f"""\
SELECT
    stories.date AS date,
    companies.name AS company,
    stories.title AS title,
    stories.source AS source,
    stories.url AS link,
    stories.documents AS articles
FROM marts.fct_company_news_story_daily AS stories
INNER JOIN ({_WATCHLIST}) AS companies ON stories.cik = companies.cik
WHERE 1 = 1
  [[AND stories.date >= {{{{date_from}}}}]]
  [[AND stories.date <= {{{{date_to}}}}]]
ORDER BY stories.date DESC, stories.documents DESC, stories.title ASC
LIMIT 200""",
            size=(24, 8),
        ),
        Question(
            name="Watchlist: filings",
            description=(
                "The filings of the range, the newest first: form, filing date and the link "
                "to the filing index at sec.gov. At most 200 rows."
            ),
            sql=f"""\
SELECT
    filings.filing_date AS filed,
    companies.name AS company,
    filings.form AS form,
    filings.primary_doc_description AS document,
    filings.filing_url AS link
FROM marts.fct_filing AS filings
INNER JOIN ({_WATCHLIST}) AS companies ON filings.cik = companies.cik
WHERE 1 = 1
  [[AND filings.filing_date >= {{{{date_from}}}}]]
  [[AND filings.filing_date <= {{{{date_to}}}}]]
ORDER BY filings.filing_date DESC, filings.accession_number ASC
LIMIT 200""",
            size=(24, 8),
        ),
        Question(
            name="Watchlist: newest annual revenue, net income and total assets",
            description=(
                "For each company the newest fiscal year: revenue and net income of the year, "
                "total assets at the end of the year, each with the value of the year before "
                "and the change in percent. The date filters do not apply."
            ),
            sql=f"""\
SELECT
    companies.name AS company,
    metrics.metric AS metric,
    metrics.period_end AS period_end,
    metrics.value_latest AS value,
    metrics.value_year_ago AS value_year_before,
    round(100 * metrics.change_year_on_year, 1) AS change_pct
FROM marts.fct_financial_metric AS metrics
INNER JOIN (
    SELECT cik, max(period_end) AS year_end
    FROM marts.fct_financial_metric
    WHERE metric = 'revenue' AND period_kind = 'year'
    GROUP BY cik
) AS years ON metrics.cik = years.cik AND metrics.period_end = years.year_end
INNER JOIN ({_WATCHLIST}) AS companies ON metrics.cik = companies.cik
WHERE (metrics.metric IN ('revenue', 'net_income') AND metrics.period_kind = 'year')
   OR (metrics.metric = 'total_assets' AND metrics.period_kind = 'instant')
ORDER BY company ASC, metric ASC""",
            size=(24, 6),
        ),
    ),
    comparison=Comparison(
        question="Watchlist: stories and articles by day",
        parameter="company",
        column="stories",
        direct=(
            "SELECT sum(stories) FROM marts.fct_company_news_daily WHERE cik IN "
            "(SELECT cik FROM marts.dim_company WHERE is_current AND name = %(value)s)"
        ),
    ),
)

# --- the industry dashboard (use case UC-2, FR-16) ----------------------------------------------

_INDUSTRY_NEWS = """\
FROM marts.fct_industry_news_daily AS news
INNER JOIN marts.dim_industry AS industries ON news.sic = industries.sic
WHERE 1 = 1
  [[AND industries.division_title = {{division}}]]
  [[AND news.date >= {{date_from}}]]
  [[AND news.date <= {{date_to}}]]"""
_EVENT_FILTERS = """\
WHERE 1 = 1
  [[AND facts.event_root_code = {{event_root_code}}]]
  [[AND facts.action_geo_country_code IN (
      SELECT country_code FROM marts.dim_country WHERE country_name = {{country}})]]
  [[AND facts.date >= {{date_from}}]]
  [[AND facts.date <= {{date_to}}]]"""

#: The question of phase P0, by name: the end-to-end test compares its total with the rows of
#: the recorded files.
EVENTS_BY_ROOT_CODE = Question(
    name="GDELT events by CAMEO root code",
    description="GDELT events per CAMEO root code. Source: The GDELT Project.",
    sql=f"""\
SELECT facts.event_root_code AS event_root_code, sum(facts.events) AS events
FROM marts.fct_gdelt_event_daily AS facts
{_EVENT_FILTERS}
GROUP BY facts.event_root_code
ORDER BY event_root_code ASC""",
    display="bar",
    settings={
        "graph.dimensions": ["event_root_code"],
        "graph.metrics": ["events"],
        "graph.x_axis.title_text": "CAMEO root code",
        "graph.y_axis.title_text": "Events",
    },
)

INDUSTRY = Dashboard(
    name="Industry: news and events",
    description=(
        "Use case UC-2: the news of the companies of an industry by SIC division, and the "
        "GDELT events by CAMEO root code and country. The division filter applies to the "
        "news; the event and country filters apply to the events."
    ),
    parameters=(DIVISION, *_dates(_EVENT_DAYS), EVENT_ROOT_CODE, COUNTRY),
    questions=(
        Question(
            name="Industry: stories by day and division",
            description=(
                "Stories which name a company of the division, by UTC day. An industry is the "
                "SIC code of the current row of a company."
            ),
            sql=(
                "SELECT news.date AS date, industries.division_title AS division, "
                f"sum(news.stories) AS stories\n{_INDUSTRY_NEWS}\n"
                "GROUP BY news.date, industries.division_title\nORDER BY date ASC, division ASC"
            ),
            display="bar",
            settings={
                "graph.dimensions": ["date", "division"],
                "graph.metrics": ["stories"],
                "stackable.stack_type": "stacked",
            },
        ),
        Question(
            name="Industry: mean tone by division",
            description="The mean tone of the articles which name a company of the division.",
            sql=(
                "SELECT industries.division_title AS division, "
                "round(sumIf(news.mean_tone * news.documents, news.mean_tone IS NOT NULL) "
                "/ nullIf(sumIf(news.documents, news.mean_tone IS NOT NULL), 0), 2) AS mean_tone\n"
                f"{_INDUSTRY_NEWS}\nGROUP BY industries.division_title\nORDER BY division ASC"
            ),
            display="row",
            settings={"graph.dimensions": ["division"], "graph.metrics": ["mean_tone"]},
        ),
        Question(
            name="Industry: industries with the most stories",
            description="The 25 industries with the most stories in the range.",
            sql=(
                "SELECT industries.industry_title AS industry, industries.sic AS sic, "
                "industries.division_title AS division, sum(news.stories) AS stories, "
                f"sum(news.documents) AS articles\n{_INDUSTRY_NEWS}\n"
                "GROUP BY industries.industry_title, industries.sic, industries.division_title\n"
                "ORDER BY stories DESC, industry ASC\nLIMIT 25"
            ),
        ),
        Question(
            name="Industry: companies mentioned by day and division",
            description="The companies of the division which a story of the day names.",
            sql=(
                "SELECT news.date AS date, industries.division_title AS division, "
                f"sum(news.companies_mentioned) AS mentioned\n{_INDUSTRY_NEWS}\n"
                "GROUP BY news.date, industries.division_title\nORDER BY date ASC, division ASC"
            ),
            display="bar",
            settings={
                "graph.dimensions": ["date", "division"],
                "graph.metrics": ["mentioned"],
                "stackable.stack_type": "stacked",
            },
        ),
        Question(
            name="Industry: median change of revenue, watchlist companies only",
            description=(
                "Watchlist companies only: the median change of the annual revenue against "
                "the year before, in percent, by division, with the number of companies "
                "behind the median. The platform holds financial facts for the watchlist "
                "companies only. The date filters do not apply."
            ),
            sql="""\
SELECT
    industries.division_title AS division,
    count() AS watchlist_companies,
    round(100 * medianExact(changes.change), 1) AS median_change_pct
FROM (
    SELECT cik, argMax(change_year_on_year, period_end) AS change
    FROM marts.fct_financial_metric
    WHERE metric = 'revenue' AND period_kind = 'year' AND change_year_on_year IS NOT NULL
    GROUP BY cik
) AS changes
INNER JOIN (
    SELECT cik, coalesce(sic, '') AS sic FROM marts.dim_company WHERE is_current AND is_watchlist
) AS firms ON changes.cik = firms.cik
INNER JOIN marts.dim_industry AS industries ON firms.sic = industries.sic
WHERE 1 = 1
  [[AND industries.division_title = {{division}}]]
GROUP BY industries.division_title
ORDER BY division ASC""",
        ),
        Question(
            name="Industry: GDELT events by day and CAMEO root code",
            description=(
                "GDELT events by the UTC day on which GDELT published them and by the root "
                "code of the CAMEO event taxonomy, with the description of the code."
            ),
            sql=f"""\
SELECT
    facts.date AS date,
    concat(facts.event_root_code, ' ', codes.description) AS event_root,
    sum(facts.events) AS event_count
FROM marts.fct_gdelt_event_daily AS facts
LEFT JOIN (
    SELECT event_code, description FROM marts.dim_cameo_event WHERE is_root_code
) AS codes ON facts.event_root_code = codes.event_code
{_EVENT_FILTERS}
GROUP BY facts.date, event_root
ORDER BY date ASC, event_root ASC""",
            display="bar",
            settings={
                "graph.dimensions": ["date", "event_root"],
                "graph.metrics": ["event_count"],
                "stackable.stack_type": "stacked",
            },
        ),
        Question(
            name="Industry: GDELT events by country",
            description="The 25 countries with the most events: the country of the action.",
            sql=f"""\
SELECT
    if(facts.action_geo_country_code = '', '(no country)',
       if(countries.country_name = '', facts.action_geo_country_code, countries.country_name))
        AS country,
    sum(facts.events) AS event_count
FROM marts.fct_gdelt_event_daily AS facts
LEFT JOIN marts.dim_country AS countries
    ON facts.action_geo_country_code = countries.country_code
{_EVENT_FILTERS}
GROUP BY country
ORDER BY event_count DESC, country ASC
LIMIT 25""",
            display="row",
            settings={"graph.dimensions": ["country"], "graph.metrics": ["event_count"]},
        ),
        EVENTS_BY_ROOT_CODE,
    ),
    comparison=Comparison(
        question=EVENTS_BY_ROOT_CODE.name,
        parameter="event_root_code",
        column="events",
        direct=(
            "SELECT sum(events) FROM marts.fct_gdelt_event_daily WHERE event_root_code = %(value)s"
        ),
    ),
)

# --- pipeline health, version 1 (use case UC-6, FR-21) ------------------------------------------

_SLOT_DATES = "  [[AND slot_date >= {{date_from}}]]\n  [[AND slot_date <= {{date_to}}]]"
_RUN_DATES = "  [[AND run_date >= {{date_from}}]]\n  [[AND run_date <= {{date_to}}]]"

HEALTH = Dashboard(
    name="Pipeline health",
    description=(
        "Use case UC-6: the completeness of the GDELT files, the runs of the pipelines, the "
        "results of the quality gates, the numbers of entity resolution and the age of each "
        "mart. The date filters apply to the first five questions."
    ),
    parameters=_dates(_SLOT_DAYS),
    questions=(
        Question(
            name="Health: completeness by day and feed",
            description=(
                "Loaded files of a UTC day as a share of the expected files without the "
                "files which are confirmed as missing, in percent, for each GDELT feed."
            ),
            sql=(
                "SELECT slot_date AS date, feed, round(100 * completeness, 2) AS completeness_pct\n"
                "FROM ops.ops_slot_status_daily\nWHERE source = 'gdelt'\n"
                f"{_SLOT_DATES}\nORDER BY date ASC, feed ASC"
            ),
            display="line",
            settings={
                "graph.dimensions": ["date", "feed"],
                "graph.metrics": ["completeness_pct"],
            },
        ),
        Question(
            name="Health: days with files which are not loaded",
            description=(
                "Each day and feed with a file which is neither loaded nor confirmed as "
                "missing, with the number of files in each state. At most 200 rows."
            ),
            sql=(
                "SELECT slot_date AS date, feed, calendar_slots, loaded_slots, expected_slots, "
                "listed_slots, downloaded_slots, verified_slots, quarantined_slots, "
                "confirmed_missing_slots\nFROM ops.ops_slot_status_daily\n"
                "WHERE source = 'gdelt'\n"
                "  AND loaded_slots + confirmed_missing_slots < calendar_slots\n"
                f"{_SLOT_DATES}\nORDER BY date DESC, feed ASC\nLIMIT 200"
            ),
        ),
        Question(
            name="Health: runs and failed runs by day and entry point",
            description="The runs of each task entry point by UTC day, with the failed runs.",
            sql=(
                "SELECT run_date AS date, entry_point, sum(runs) AS runs, "
                "sum(failed) AS failed_runs\nFROM ops.ops_pipeline_runs\nWHERE 1 = 1\n"
                f"{_RUN_DATES}\nGROUP BY run_date, entry_point\n"
                "ORDER BY date DESC, entry_point ASC"
            ),
        ),
        Question(
            name="Health: duration of the builds",
            description=(
                "The median and the longest duration of the silver builds, of entity "
                "resolution, of the plan and the record of a mart build and of the SEC "
                "pipelines, in seconds, by UTC day."
            ),
            sql=(
                "SELECT run_date AS date, entry_point, "
                "round(max(median_duration_ms) / 1000, 1) AS median_seconds, "
                "round(max(max_duration_ms) / 1000, 1) AS longest_seconds\n"
                "FROM ops.ops_pipeline_runs\n"
                "WHERE entry_point IN ('gdelt.silver_hour', 'gdelt.silver_day', 'er.resolve', "
                "'marts.plan', 'marts.build', 'sec.reference', 'sec.filings', 'sec.facts')\n"
                f"{_RUN_DATES}\nGROUP BY run_date, entry_point\n"
                "ORDER BY date DESC, entry_point ASC"
            ),
        ),
        Question(
            name="Health: quality results by gate",
            description=(
                "The results of the quality checks by gate: G1 landing, G2 parse, G3 audit "
                "before a commit, G4 mart build, G6 reconciliation."
            ),
            sql=(
                "SELECT gate, sum(results) AS results, sum(passed) AS passed, "
                "sum(failed) AS failed, sum(skipped) AS skipped, sum(accepted) AS accepted\n"
                "FROM ops.ops_dq_results\nWHERE 1 = 1\n"
                "  [[AND result_date >= {{date_from}}]]\n  [[AND result_date <= {{date_to}}]]\n"
                "GROUP BY gate\nORDER BY gate ASC"
            ),
        ),
        Question(
            name="Health: entity resolution, the published match version",
            description=(
                "The decisions of the published match version by kind, the size of the "
                "review queue, and the newest precision on the held-out half of the gold set "
                f"with its 95% interval. {GOLD_LABEL_LIMITS}"
            ),
            sql="""\
SELECT
    match_version,
    bridge_revision,
    decisions,
    auto_accept,
    accepted_override,
    rejected_negative,
    rejected_override,
    needs_review AS review_queue,
    unmatched,
    held_out_accepted,
    round(100 * held_out_precision, 1) AS held_out_precision_pct,
    round(100 * held_out_precision_low, 1) AS interval_low_pct,
    round(100 * held_out_precision_high, 1) AS interval_high_pct,
    held_out_verdict,
    evaluated_at
FROM ops.ops_er_metrics
WHERE is_latest""",
            size=(24, 4),
        ),
        Question(
            name="Health: age of the newest build of each mart",
            description=(
                "For each mart the partitions with a watermark, the newest partition, the "
                "time of the last recorded build and the minutes since that build."
            ),
            sql=(
                "SELECT model AS mart, partitions, newest_partition, last_built_at, "
                "dateDiff('minute', last_built_at, now()) AS minutes_since_last_build, "
                "row_count AS rows_of_last_build\nFROM ops.ops_mart_freshness\nORDER BY mart ASC"
            ),
            size=(24, 8),
        ),
    ),
    comparison=Comparison(
        question="Health: runs and failed runs by day and entry point",
        parameter="date_from",
        column="runs",
        direct="SELECT sum(runs) FROM ops.ops_pipeline_runs WHERE run_date >= %(value)s",
    ),
    notes=(GOLD_LABEL_LIMITS,),
)

DASHBOARDS = (WATCHLIST, INDUSTRY, HEALTH)
#: The dashboard of phase P0, which the provisioning removes.
TRACER_DASHBOARD = "GDELT events (tracer)"


def variables(question: Question) -> list[str]:
    """The variables of the SQL of a question, in the order of their first use."""
    import re

    found: list[str] = []
    for name in re.findall(r"\{\{\s*(\w+)\s*\}\}", question.sql):
        if name not in found:
            found.append(name)
    return found


def all_questions() -> list[Question]:
    """Every question which the provisioning creates: the value lists, then each dashboard."""
    questions = list(VALUE_LISTS)
    for dashboard in DASHBOARDS:
        questions.extend(dashboard.questions)
    return questions
