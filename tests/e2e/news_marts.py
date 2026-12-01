"""One build of the news marts on the demo stack, for the modules which need one.

A module pins the lake tables of the news models and builds every model with the tag news as a
run of the mart build will: one list of partitions for each partition-replaced model, the
pinned snapshots, the version of the code and the published match version. No DAG builds the
news models before the DAG marts_build gains the group of the news models (WP-09).
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from clickhouse_connect.driver.client import Client

from gbmi.lake.tables import (
    ER_ORG_MATCH,
    GDELT_EVENT,
    GDELT_GKG_DOC,
    GDELT_GKG_ORG,
    REF_COMPANY_ALIAS,
)
from gbmi.warehouse.digest import PartitionContent, PartitionValue, partition_contents
from gbmi.warehouse.pin import pin_silver_tables_task
from tests.e2e import fixture_counts as recorded

DBT = Path(__file__).resolve().parents[2] / "dbt"
STAMP = recorded.HOUR_STAMPS[0]
#: The UTC day and the month of the recorded hour: the one partition of each model on the stack.
DAY = f"{STAMP[:4]}-{STAMP[4:6]}-{STAMP[6:8]}"
MONTH = int(STAMP[:6])
#: The lake tables of the news models.
TABLES = (GDELT_EVENT, GDELT_GKG_DOC, GDELT_GKG_ORG, ER_ORG_MATCH, REF_COMPANY_ALIAS)
#: The two facts by day, each with the silver table whose snapshot the fact records.
FACTS = {"fct_news_document": GDELT_GKG_DOC, "fct_news_org_mention": GDELT_GKG_ORG}
#: The aggregates by month, each with the silver table whose snapshot the aggregate records.
AGGREGATES = {
    "fct_company_news_daily": GDELT_GKG_ORG,
    "fct_company_news_story_daily": GDELT_GKG_ORG,
    "fct_industry_news_daily": GDELT_GKG_ORG,
    "fct_gdelt_event_daily": GDELT_EVENT,
}
#: Every partition-replaced model with its partition expression and the partition of the hour.
REPLACED: dict[str, tuple[str, PartitionValue]] = {
    **dict.fromkeys(FACTS, ("slot_date", DAY)),
    **dict.fromkeys(AGGREGATES, ("toYYYYMM(date)", MONTH)),
}


@dataclass(frozen=True)
class Build:
    """One dbt build of the news models and what each partition-replaced model held after."""

    statuses: dict[str, str]
    contents: dict[str, PartitionContent]
    invocations: dict[str, str]


def dbt(work: Path, *arguments: str, variables: dict[str, Any] | None = None) -> dict[str, str]:
    """Run dbt in the toolbox; give the status of each node by the unique identifier."""
    command = [
        "/opt/venvs/dbt/bin/dbt",
        *arguments,
        "--project-dir",
        str(DBT),
        "--profiles-dir",
        str(DBT / "profiles"),
        "--target-path",
        str(work / "target"),
        "--vars",
        json.dumps(variables or {}),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False, timeout=900)
    assert result.returncode == 0, result.stdout[-4000:]
    results = json.loads((work / "target" / "run_results.json").read_text(encoding="utf-8"))
    return {entry["unique_id"]: entry["status"] for entry in results["results"]}


def rows(clickhouse: Client, statement: str) -> list[tuple[Any, ...]]:
    return list(clickhouse.query(statement).result_rows)


def in_partition(model: str) -> str:
    """The condition which is true for the rows of the partition of the recorded hour."""
    expression, value = REPLACED[model]
    return f"{expression} = {value!r}" if isinstance(value, str) else f"{expression} = {value}"


def pin() -> dict[str, Any]:
    """The lake tables of the news models, each bound to the current metadata file."""
    return pin_silver_tables_task(list(TABLES))


def build(work: Path, pinned: dict[str, Any], published: str, clickhouse: Client) -> Build:
    """Build the models with the tag news as a run of the mart build will: one list of
    partitions for each partition-replaced model, the pinned snapshots, the version of the
    code and the published match version."""
    statuses = dbt(
        work,
        "build",
        "--select",
        "tag:news",
        "--exclude",
        "resource_type:unit_test",
        variables={
            "model_partitions": {model: [value] for model, (_, value) in REPLACED.items()},
            "silver_snapshot_ids": pinned["snapshot_ids"],
            "pipeline_version": pinned["pipeline_version"],
            "match_version": published,
        },
    )
    contents, invocations = {}, {}
    for model, (expression, value) in REPLACED.items():
        contents[model] = partition_contents(
            clickhouse, "marts", model, expression, partitions=[value]
        )[str(value)]
        ((invocations[model],),) = rows(
            clickhouse,
            f"SELECT DISTINCT _dbt_invocation_id FROM marts.{model} WHERE {in_partition(model)}",
        )
    return Build(statuses, contents, invocations)
