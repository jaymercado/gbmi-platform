"""What the end-to-end tests expect of the fixture hour, counted from the fixture zips, and the
daily run of the mart build which two modules share."""

from __future__ import annotations

import pytest

from tests.e2e.airflow import AirflowClient, DagRun
from tests.e2e.fixture_counts import event_counts, silver_rows

MARTS_DAG = "marts_build"
#: The clock of the mart builds of the tests: the day after the recorded hour. The trailing
#: three days of the clock lie in the month of the hour.
MARTS_AS_OF = "2026-11-26T12:00:00+00:00"
#: A daily run has more than a hundred tasks: the wait is longer than the wait for another DAG.
MARTS_TIMEOUT = 1500


@pytest.fixture(scope="session")
def expected() -> dict[str, int]:
    """Raw lines, quarantined rows, duplicate rows and committed rows of the events."""
    return event_counts()


@pytest.fixture(scope="session")
def expected_rows() -> dict[str, int]:
    """The rows of the fixture hour in each of the four silver tables."""
    return silver_rows()


@pytest.fixture(scope="session")
def daily_marts_run() -> DagRun:
    """One daily run of marts_build: the seeds, the SEC models, the dimensions, the news models.

    The run names the mode: on a stack with an earlier daily build the mode auto would take
    the hourly path.
    """
    return AirflowClient().run(
        MARTS_DAG, {"mode": "daily", "as_of": MARTS_AS_OF}, timeout=MARTS_TIMEOUT
    )
