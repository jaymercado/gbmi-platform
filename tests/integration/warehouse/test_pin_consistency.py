"""Consistent pins of the two GKG tables (week 4 plan 3.3, exit-gate row 11).

A silver build commits gdelt_gkg_doc and gdelt_gkg_org one after the other. A build which
stops between the two commits leaves the documents of a file without their organisation rows
until the next build of the unit. The plan task of marts_build pins both tables and compares
two numbers for each day of the run: a day with two different numbers is left out, and the
failed check is recorded.

The test pins under names of its own: the pins of the stack stay as they are.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.config import get_settings
from gbmi.core.gdelt import Feed
from gbmi.lake.commit import commit_with_retry
from gbmi.ledger.repository import Ledger
from gbmi.ledger.states import State
from gbmi.ops.watermarks import HOURLY
from gbmi.transforms import build as silver_build
from gbmi.transforms.build import build_unit
from gbmi.warehouse import build
from gbmi.warehouse.marts import FACTS, NEWS_TABLES

from ..conftest import SHARED_LAKE, Lake
from ..silver.helpers import AS_OF, DAY, HOUR, ROWS, land, states

pytestmark = pytest.mark.integration

#: At this clock the calendar expects three of the four files of the recorded hour.
BEFORE_THE_LAST_FILE = datetime(2026, 11, 25, 8, 20, tzinfo=UTC)
DOC, ORG = "gdelt_gkg_doc", "gdelt_gkg_org"

Plan = Callable[[str], dict[str, Any]]


class BuildStoppedError(Exception):
    """The build of the test stops between the two commits."""


@pytest.fixture
def shared(local_lake: Lake) -> Lake:
    if not local_lake.settings.lake_uri.startswith(f"file://{SHARED_LAKE}/"):
        pytest.skip("needs the lake mount of the Compose stack (run with make integration)")
    return local_lake


@pytest.fixture
def plan(
    shared: Lake, scratch_dsn: str, clickhouse: Client, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Plan]:
    """The plan task of an hourly run, on the lake and the database of the test."""
    names = {name: f"{name}_{uuid.uuid4().hex[:8]}" for name in NEWS_TABLES}
    monkeypatch.setenv("GBMI_PG_DSN", scratch_dsn)
    get_settings.cache_clear()

    def run(run_id: str) -> dict[str, Any]:
        return build.plan_task(
            mode=HOURLY,
            as_of=AS_OF.isoformat(),
            run_id=run_id,
            settings=shared.settings,
            pinned_names=names,
        )

    try:
        yield run
    finally:
        get_settings.cache_clear()
        for name in names.values():
            clickhouse.command(f"DROP TABLE IF EXISTS lake.{name}")


def pin_checks(ledger: Ledger) -> list[tuple[Any, ...]]:
    return ledger.connection.execute(
        "SELECT run_id, status, observed_value, detail FROM ops.dq_result "
        "WHERE gate = 'G4' AND check_name = %s AND table_name = %s AND unit = %s "
        "ORDER BY dq_result_id",
        (build.PIN_CONSISTENCY, ORG, DAY.isoformat()),
    ).fetchall()


def test_a_day_with_one_of_the_two_commits_missing_is_left_out_until_the_second_commit(
    ledger: Ledger, shared: Lake, plan: Plan, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = shared.settings
    day = DAY.isoformat()
    # Three files of the hour are landed and built: both tables hold the three files.
    land(ledger, shared, as_of=BEFORE_THE_LAST_FILE)
    three = build_unit(Feed.GKG, HOUR, as_of=BEFORE_THE_LAST_FILE, ledger=ledger, settings=settings)
    assert states(ledger, Feed.GKG) == {State.LOADED: 3}
    rows_of_three = three["tables"][ORG]["rows"]
    assert 0 < rows_of_three < ROWS[ORG]

    # The last file arrives, and the build of the hour stops between the two commits.
    land(ledger, shared)
    committed: list[str] = []

    def stops_before_the_second_commit(load: Any, commit: Any, **options: Any) -> Any:
        if committed:
            raise BuildStoppedError
        committed.append(load.args[0])
        return commit_with_retry(load, commit, **options)

    with monkeypatch.context() as patch:
        patch.setattr(silver_build, "commit_with_retry", stops_before_the_second_commit)
        with pytest.raises(BuildStoppedError):
            build_unit(Feed.GKG, HOUR, as_of=AS_OF, ledger=ledger, settings=settings)
    assert committed == [DOC]

    # The lake holds the documents of four files and the organisation rows of three. The day
    # is stale through the first build: the plan checks the day and leaves the day out.
    stopped = plan("run-1")

    assert stopped["days"] == []
    assert stopped["left_out"][build.PIN_CONSISTENCY] == [day]
    assert [stopped["model_partitions"][fact] for fact in FACTS] == [[], []]
    assert pin_checks(ledger) == [
        (
            "run-1",
            "failed",
            float(ROWS[ORG] - rows_of_three),
            {"sum_of_org_count": ROWS[ORG], "rows": rows_of_three},
        )
    ]
    planned_days = ledger.connection.execute(
        "SELECT count(*) FROM ops.mart_build WHERE model = ANY(%s)", (list(FACTS),)
    ).fetchone()
    assert planned_days == (0,)

    # The next build of the hour commits both tables: the next plan takes the day.
    build_unit(Feed.GKG, HOUR, as_of=AS_OF, ledger=ledger, settings=settings)
    complete = plan("run-2")

    assert complete["days"] == [day]
    assert complete["left_out"][build.PIN_CONSISTENCY] == []
    assert [complete["model_partitions"][fact] for fact in FACTS] == [[day], [day]]
    assert pin_checks(ledger)[1:] == [
        ("run-2", "passed", 0.0, {"sum_of_org_count": ROWS[ORG], "rows": ROWS[ORG]})
    ]
