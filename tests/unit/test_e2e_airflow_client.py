"""The client of the end-to-end tests reads every task of a run (week 4 plan, WP-07).

The API of Airflow gives one page of task instances for a request. The mart build has more
tasks than one page holds, so a client which reads one page misses tasks.
"""

from __future__ import annotations

from typing import Any

from tests.e2e.airflow import PAGE_SIZE, AirflowClient


class Pages:
    """A stand-in for the API: the task instances of one run, served in pages."""

    def __init__(self, tasks: int, *, page_limit: int = PAGE_SIZE) -> None:
        self.instances = [
            {"task_id": f"task_{number:03d}", "state": "success" if number else None}
            for number in range(tasks)
        ]
        self.page_limit = page_limit
        self.requests: list[dict[str, Any]] = []

    def get(self, path: str, **params: Any) -> dict[str, Any]:
        assert path == "/dags/marts_build/dagRuns/run_1/taskInstances"
        self.requests.append(params)
        size = min(int(params["limit"]), self.page_limit)
        offset = int(params["offset"])
        return {
            "task_instances": self.instances[offset : offset + size],
            "total_entries": len(self.instances),
        }


def client(pages: Pages) -> AirflowClient:
    # The constructor signs in over HTTP; the method under test needs the reader only.
    made = AirflowClient.__new__(AirflowClient)
    made._get = pages.get  # type: ignore[method-assign]
    return made


def test_a_run_with_more_tasks_than_one_page_gives_every_task() -> None:
    pages = Pages(2 * PAGE_SIZE + 20)

    states = client(pages).task_states("marts_build", "run_1")

    assert len(states) == 2 * PAGE_SIZE + 20
    assert states["task_000"] == "none" and states[f"task_{2 * PAGE_SIZE + 19:03d}"] == "success"
    assert [request["offset"] for request in pages.requests] == [0, PAGE_SIZE, 2 * PAGE_SIZE]


def test_a_server_with_a_smaller_page_is_read_to_the_end() -> None:
    pages = Pages(70, page_limit=50)

    states = client(pages).task_states("marts_build", "run_1")

    assert len(states) == 70
    assert [request["offset"] for request in pages.requests] == [0, 50]


def test_a_run_without_a_task_gives_an_empty_mapping() -> None:
    pages = Pages(0)

    assert client(pages).task_states("marts_build", "run_1") == {}
    assert len(pages.requests) == 1
