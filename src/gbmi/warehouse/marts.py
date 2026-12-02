"""The marts which the DAG marts_build builds and checks (blueprint 7.6 and 8.9; week 4 plan 3.3).

One entry for each mart with provenance columns: the group of the build, the silver table whose
snapshot the mart records, and for a partition-replaced mart the grain and the silver tables
whose new version makes a partition stale. The plan task and the record task of
``gbmi.warehouse.build`` read the entries; the dbt models state the same facts in SQL, and a
test compares both.

dbt writes, into each mart, the Iceberg snapshot of the silver table of the mart and the version
of the pipeline code (blueprint 7.12). The record task reads the two values back: a mart which
was built from another snapshot than the pinned one, or by another version of the code, fails
the run.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from clickhouse_connect.driver.client import Client

from gbmi.lake.tables import (
    ER_ORG_MATCH,
    GDELT_EVENT,
    GDELT_GKG_DOC,
    GDELT_GKG_ORG,
    REF_COMPANY_ALIAS,
    SEC_COMPANY_SNAPSHOT,
    SEC_FILING_DETAIL,
    SEC_FILING_INDEX,
    SEC_SCHEMAS,
    SEC_XBRL_FACT,
)
from gbmi.warehouse.client import quote_identifier
from gbmi.warehouse.digest import PartitionValue, partition_literal

MARTS_DATABASE = "marts"
#: The two groups of the DAG: the models which change once a day, and the news models.
CORE = "core"
NEWS = "news"
DAY = "day"
MONTH = "month"
#: The partition of a mart which is rebuilt in full.
ALL = "all"

#: The lake tables which a run pins: the news tables in every run, the SEC tables in a daily
#: run too.
NEWS_TABLES = (GDELT_EVENT, GDELT_GKG_DOC, GDELT_GKG_ORG, ER_ORG_MATCH, REF_COMPANY_ALIAS)
CORE_TABLES = tuple(SEC_SCHEMAS)


@dataclass(frozen=True)
class Mart:
    """One mart with provenance columns."""

    name: str
    group: str
    #: The silver table whose snapshot the mart records in _silver_snapshot_id (the same name
    #: stands in the model, macro mart_provenance). None for a mart which reads seeds only:
    #: the snapshot of such a mart is 0.
    silver: str | None
    #: "day" or "month" for a partition-replaced mart; None for a mart which is rebuilt in full.
    grain: str | None = None
    #: The partition expression of the model, as the model writes the expression.
    partition_expression: str | None = None
    #: The silver tables whose new version makes a partition stale, in alphabetical order.
    stale_by: tuple[str, ...] = ()
    #: True for a mart which reads bridge_org_company.
    reads_bridge: bool = False

    @property
    def replaced(self) -> bool:
        return self.grain is not None


_BY_MONTH = "toYYYYMM(date)"
_GKG = (GDELT_GKG_DOC, GDELT_GKG_ORG)

MARTS: tuple[Mart, ...] = (
    Mart("dim_company", CORE, SEC_COMPANY_SNAPSHOT),
    Mart("fct_filing", CORE, SEC_FILING_INDEX),
    Mart("fct_filing_item", CORE, SEC_FILING_DETAIL),
    Mart("fct_financial_fact", CORE, SEC_XBRL_FACT),
    Mart("fct_financial_metric", CORE, SEC_XBRL_FACT),
    Mart("dim_industry", CORE, SEC_COMPANY_SNAPSHOT),
    Mart("dim_date", CORE, None),
    Mart("dim_cameo_event", CORE, None),
    Mart("dim_country", CORE, None),
    Mart("fct_news_document", NEWS, GDELT_GKG_DOC, DAY, "slot_date", (GDELT_GKG_DOC,)),
    Mart("fct_news_org_mention", NEWS, GDELT_GKG_ORG, DAY, "slot_date", _GKG),
    Mart("fct_gdelt_event_daily", NEWS, GDELT_EVENT, MONTH, _BY_MONTH, (GDELT_EVENT,)),
    Mart("bridge_org_company", NEWS, ER_ORG_MATCH, reads_bridge=True),
    Mart("fct_company_news_daily", NEWS, GDELT_GKG_ORG, MONTH, _BY_MONTH, _GKG, True),
    Mart("fct_company_news_story_daily", NEWS, GDELT_GKG_ORG, MONTH, _BY_MONTH, _GKG, True),
    Mart("fct_industry_news_daily", NEWS, GDELT_GKG_ORG, MONTH, _BY_MONTH, _GKG, True),
    Mart("dim_news_source", NEWS, GDELT_GKG_DOC),
)
MART: dict[str, Mart] = {mart.name: mart for mart in MARTS}
#: The two news facts by day: one run takes the same days for both.
FACTS = ("fct_news_document", "fct_news_org_mention")
EVENTS = "fct_gdelt_event_daily"
#: The three aggregates by month, which read the two facts and the bridge.
AGGREGATES = (
    "fct_company_news_daily",
    "fct_company_news_story_daily",
    "fct_industry_news_daily",
)
#: Each SEC mart with its main silver table.
SEC_MARTS: dict[str, str] = {
    mart.name: mart.silver
    for mart in MARTS
    if mart.group == CORE and mart.silver is not None and mart.name != "dim_industry"
}


class MartBuildError(Exception):
    """The marts do not come from the pinned tables; the run must not be reported as a success."""


def partition_values(mart: Mart, partitions: Sequence[str]) -> list[PartitionValue]:
    """The partitions of a mart as dbt and ClickHouse take the values: a day as a text, a month
    as a whole number."""
    if mart.grain == MONTH:
        return [int(value) for value in partitions]
    return [str(value) for value in partitions]


def mart_state(client: Client, mart: Mart, partitions: Sequence[str]) -> dict[str, Any]:
    """The rows and the provenance of the built partitions of one mart, read from ClickHouse.

    For a mart which is rebuilt in full the state is the state of the whole table.
    """
    relation = f"{quote_identifier(MARTS_DATABASE)}.{quote_identifier(mart.name)}"
    where = ""
    if mart.replaced:
        values = partition_values(mart, partitions)
        if not values:
            return {"rows": 0, "silver_snapshot_ids": [], "pipeline_versions": []}
        listed = ", ".join(partition_literal(value) for value in values)
        where = f" WHERE {mart.partition_expression} IN ({listed})"
    rows, snapshots, versions = client.query(
        "SELECT count(), arraySort(groupUniqArray(_silver_snapshot_id)), "  # noqa: S608
        f"arraySort(groupUniqArray(_pipeline_version)) FROM {relation}{where}"
    ).result_rows[0]
    return {
        "rows": int(rows),
        "silver_snapshot_ids": [int(value) for value in snapshots],
        "pipeline_versions": [str(value) for value in versions],
    }


def build_problems(
    states: Mapping[str, Mapping[str, Any]],
    snapshot_ids: Mapping[str, Any],
    pipeline_version: str,
) -> list[str]:
    """What is wrong with the built marts of a run, in words; an empty list for a sound build.

    ``states`` holds the state of each mart which the run built, ``snapshot_ids`` the pinned
    snapshot of each lake table of the run. A mart without a row carries no provenance and
    passes: an empty silver table gives an empty mart. A mart which reads seeds only records
    the snapshot 0.
    """
    problems: list[str] = []
    for name, state in states.items():
        mart = MART[name]
        expected = int(snapshot_ids.get(mart.silver) or 0) if mart.silver else 0
        if state["rows"] and state["silver_snapshot_ids"] != [expected]:
            source = mart.silver or "no silver table"
            problems.append(
                f"{name} was built from the snapshots {state['silver_snapshot_ids']} of "
                f"{source}, but {expected} was pinned"
            )
        if state["rows"] and state["pipeline_versions"] != [pipeline_version]:
            problems.append(
                f"{name} carries the pipeline versions {state['pipeline_versions']}, "
                f"but the run is {pipeline_version}"
            )
    return problems
