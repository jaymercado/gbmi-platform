"""What the mart halves of the drills DR2 and DR8 share (week 4 plan 3.3, change C37).

A mart half works on a running stack, not in a throwaway world: the dbt models read the ledger
through a named collection which is fixed to the database of the stack, read the pinned lake
tables and build into fixed databases. On the demo stack a mart half takes the recorded day,
after ``make demo``. Another stack is refused unless the option ``--day`` names a real day
of the stack.

A mart half starts runs of the DAG marts_build through the API of Airflow. The DAG keeps the
pause state which the drill found.
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

from clickhouse_connect.driver.client import Client

from gbmi.core.clock import parse_day
from gbmi.ledger.db import Connection
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops.watermarks import BuildRow, builds_of_run
from gbmi.warehouse.client import connect
from gbmi.warehouse.digest import PartitionContent, partition_contents
from gbmi.warehouse.marts import AGGREGATES, EVENTS, FACTS, MART, MARTS_DATABASE, partition_values
from tests.e2e.airflow import AirflowClient, DagRun

DAG = "marts_build"
#: The day of the recorded hour: the one day of the demo stack.
RECORDED_DAY = date(2026, 11, 25)
RECORDED_HOUR = "2026-11-25T08"
#: The partition-replaced marts: the two facts, the events mart and the three aggregates.
REPLACED = (*FACTS, EVENTS, *AGGREGATES)
#: A run of marts_build has more than a hundred tasks.
RUN_TIMEOUT = 1500


class RefusedError(Exception):
    """The stack is not the demo stack, and no option names a real day."""


def demo_stack(environment: Mapping[str, str] | None = None) -> bool:
    """True on the demo stack: the one stack which runs its DAGs without a schedule."""
    values = os.environ if environment is None else environment
    return values.get("GBMI_DAG_SCHEDULES", "on") == "off"


def target_day(named: str | None, environment: Mapping[str, str] | None = None) -> date:
    """The day of a mart half: the recorded day on the demo stack, or the day of --day."""
    if named:
        return parse_day(named)
    if not demo_stack(environment):
        raise RefusedError(
            "the mart half of the drill builds and replaces partitions of the marts of the "
            "stack. Without an option the drill takes the recorded day of the demo stack "
            "(STACK=gbmi-demo, after make demo). On another stack name a real day: "
            'ARGS="--day YYYY-MM-DD".'
        )
    return RECORDED_DAY


def clock_of(day: date) -> str:
    """The clock of the runs of a drill: noon of the day after, so the trailing days of the
    clock hold the day."""
    return f"{(day + timedelta(days=1)).isoformat()}T12:00:00+00:00"


def partition_of(model: str, day: date) -> str:
    """The partition of a partition-replaced mart which holds the day."""
    return day.isoformat() if MART[model].grain == "day" else f"{day.year}{day.month:02d}"


def same_inputs(first: BuildRow, second: BuildRow) -> bool:
    """True when two builds read the same silver version, match version and bridge revision.

    The builds of the facts which an aggregate names are left out: the drill compares the
    content of the facts themselves.
    """

    def read(row: BuildRow) -> tuple[Any, ...]:
        inputs = row.inputs
        return (
            inputs.silver_tables,
            inputs.silver_partition_version_id,
            inputs.match_version,
            inputs.bridge_revision,
        )

    return read(first) == read(second)


@dataclass
class Stack:
    """The services of the stack which a mart half talks to."""

    airflow: AirflowClient
    clickhouse: Client
    admin: Client
    ledger: Connection

    def run_marts(self, conf: Mapping[str, Any]) -> tuple[DagRun, dict[str, Any]]:
        """One run of marts_build, and the plan of the run."""
        run = self.airflow.run(DAG, dict(conf), timeout=RUN_TIMEOUT)
        return run, self.airflow.xcom(DAG, run.run_id, "plan")

    def builds(self, run_id: str) -> dict[tuple[str, str], BuildRow]:
        """The builds which a run planned, by mart and partition."""
        return {(row.model, row.partition_id): row for row in builds_of_run(self.ledger, run_id)}

    def watermark(self, model: str, partition: str) -> dict[str, Any] | None:
        row = self.ledger.execute(
            "SELECT mart_build_id, row_count, content_digest, silver_partition_version_id "
            "FROM ops.mart_watermark WHERE model = %s AND partition_id = %s",
            (model, partition),
        ).fetchone()
        if row is None:
            return None
        return {
            "mart_build_id": int(row[0]),
            "rows": int(row[1]),
            "digest": str(row[2]),
            "silver_version": row[3],
        }

    def content(self, model: str, partition: str) -> PartitionContent:
        """The rows and the content digest of one partition of a mart, read from ClickHouse."""
        mart = MART[model]
        values = partition_values(mart, [partition])
        found = partition_contents(
            self.clickhouse,
            MARTS_DATABASE,
            model,
            str(mart.partition_expression),
            partitions=values,
        )
        return found[partition]

    def invocations(self, model: str, partition: str) -> list[str]:
        """The dbt invocations which wrote the rows of one partition of a mart."""
        mart = MART[model]
        (value,) = partition_values(mart, [partition])
        literal = f"'{value}'" if isinstance(value, str) else str(value)
        rows = self.clickhouse.query(
            f"SELECT DISTINCT toString(_dbt_invocation_id) FROM {MARTS_DATABASE}.{model} "  # noqa: S608
            f"WHERE {mart.partition_expression} = {literal}"
        ).result_rows
        return sorted(str(row[0]) for row in rows)


def _admin() -> Client:
    """ClickHouse as the administrator: the list of the running queries, and the clean-up."""
    host = os.environ.get("DBT_CH_HOST", "clickhouse")
    port = os.environ.get("DBT_CH_PORT", "8123")
    return connect(f"http://default:{os.environ['CLICKHOUSE_ADMIN_PASSWORD']}@{host}:{port}")


@contextmanager
def stack() -> Iterator[Stack]:
    """The stack for one mart half. At the end marts_build has the pause state which was found."""
    airflow = AirflowClient()
    airflow.wait_until_listed(DAG)
    paused = bool(airflow.dag(DAG)["is_paused"])
    clickhouse, admin = connect(), _admin()
    try:
        with connect_ledger(autocommit=True) as ledger:
            yield Stack(airflow=airflow, clickhouse=clickhouse, admin=admin, ledger=ledger)
    finally:
        if paused:
            airflow.pause(DAG)
        clickhouse.close()
        admin.close()
