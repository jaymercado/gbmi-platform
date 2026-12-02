"""Check the provisioned dashboards through the API of Metabase (week 4 plan, WP-11 step 6).

The check is the test of exit-gate rows 3 and 14 on the stack on which it runs, and runs
wherever the provisioning runs. For each dashboard of the definitions:

1. the dashboard exists, holds every question, and ends with the attribution;
2. every question answers without a filter;
3. every filter is set to two values with data. Each question which uses the filter is called
   through the dashboard, as a person who sets the filter calls the question. The filter
   offers the two values, and the two values give two different results for one question or
   more;
4. one result is compared with a direct query of the user ``bi``.

    make toolbox CMD="python -m monitoring.metabase.check"

The command prints one JSON summary. The exit code is 1 when the summary lists a problem.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from monitoring.metabase.dashboards import (
    ATTRIBUTION,
    DASHBOARDS,
    DATE,
    TRACER_DASHBOARD,
    Dashboard,
    Parameter,
    variables,
)
from monitoring.metabase.provision import MetabaseClient


def bi_client() -> Client:
    """ClickHouse as the read-only user of the dashboards."""
    return clickhouse_connect.get_client(
        host=os.environ.get("DBT_CH_HOST", "clickhouse"),
        port=int(os.environ.get("DBT_CH_PORT", "8123")),
        username="bi",
        password=os.environ["CH_BI_PASSWORD"],
    )


def two_values(bi: Client, parameter: Parameter) -> list[str]:
    """Two values of a filter for the check, read with the probe of the filter.

    A text filter: the first two values with data. A date filter: for "from" the first day
    with data and the day after the last; for "to" the last day with data and the day before
    the first. The second value of a date filter leaves no row.
    """
    rows = bi.query(parameter.probe).result_rows
    if parameter.kind != DATE:
        return [str(row[0]) for row in rows[:2]]
    with_data, after, first, before = (str(value) for value in rows[0])
    return [first, after] if parameter.slug == "date_from" else [with_data, before]


def check_dashboard(client: MetabaseClient, bi: Client, dashboard: Dashboard) -> dict[str, Any]:
    """The summary of one dashboard; the key problems lists what is wrong."""
    problems: list[str] = []
    entry: dict[str, Any] = {"problems": problems}
    dashboard_id = client.find_dashboard(dashboard.name)
    if dashboard_id is None:
        problems.append("Metabase has no dashboard of this name: run the provisioning")
        return entry
    held = client.dashboard(dashboard_id)
    entry["id"] = dashboard_id
    # The cards in the order of the layout: the API promises no order.
    placed = sorted(held["dashcards"], key=lambda card: (card["row"], card["col"]))
    cards = {
        card["card"]["name"]: (int(card["id"]), int(card["card_id"]))
        for card in placed
        if card.get("card_id")
    }
    texts = [
        card["visualization_settings"].get("text") for card in placed if not card.get("card_id")
    ]
    missing = [question.name for question in dashboard.questions if question.name not in cards]
    if missing:
        problems.append(f"the dashboard does not hold the questions {missing}")
        return entry
    if texts != [*dashboard.notes, ATTRIBUTION]:
        problems.append("the dashboard does not end with its notes and the attribution")
    if [item["slug"] for item in held.get("parameters", [])] != [
        parameter.slug for parameter in dashboard.parameters
    ]:
        problems.append("the filters of the dashboard differ from the definitions")

    def run(name: str, values: dict[str, str]) -> dict[str, Any] | None:
        dashcard_id, card_id = cards[name]
        try:
            return client.dashcard_data(dashboard_id, dashcard_id, card_id, values)
        except RuntimeError as error:
            problems.append(f"{name} with {values}: {error}")
            return None

    # 2. Every question answers without a filter.
    entry["questions"] = {}
    for question in dashboard.questions:
        data = run(question.name, {})
        if data is not None:
            entry["questions"][question.name] = {"rows": len(data["rows"])}

    # 3. Every filter, with two values.
    entry["filters"] = {}
    chosen: dict[str, list[str]] = {}
    for parameter in dashboard.parameters:
        values = two_values(bi, parameter)
        chosen[parameter.slug] = values
        users = [
            question.name
            for question in dashboard.questions
            if parameter.slug in variables(question)
        ]
        record: dict[str, Any] = {"values": values, "questions": len(users), "changes": []}
        entry["filters"][parameter.slug] = record
        if len(values) < 2:
            problems.append(f"the filter {parameter.slug} has fewer than two values with data")
            continue
        if parameter.values_from is not None:
            offered = client.parameter_values(dashboard_id, parameter.slug)
            absent = [value for value in values if value not in offered]
            if absent:
                problems.append(f"the filter {parameter.slug} does not offer {absent}")
        for name in users:
            answers = [run(name, {parameter.slug: value}) for value in values]
            if None in answers:
                continue
            first, second = (json.dumps(data["rows"], default=str) for data in answers)  # type: ignore[index]
            if first != second:
                record["changes"].append(name)
        if not record["changes"]:
            problems.append(f"the filter {parameter.slug} changes the result of no question")

    # 4. One result against a direct query as the user bi.
    comparison = dashboard.comparison
    values = chosen.get(comparison.parameter) or []
    value = values[0] if values else None
    if value is not None:
        data = run(comparison.question, {comparison.parameter: value})
        if data is not None:
            names = [column["name"] for column in data["cols"]]
            position = names.index(comparison.column)
            through_metabase = sum(float(row[position] or 0) for row in data["rows"])
            direct = bi.query(comparison.direct, parameters={"value": value}).result_rows[0][0]
            entry["comparison"] = {
                "question": comparison.question,
                "filter": {comparison.parameter: value},
                "column": comparison.column,
                "through_metabase": through_metabase,
                "direct_as_bi": float(direct or 0),
            }
            if through_metabase != float(direct or 0):
                problems.append(
                    f"{comparison.question}: Metabase gives {through_metabase}, and the direct "
                    f"query of the user bi gives {direct}"
                )
    return entry


def check(client: MetabaseClient | None = None, bi: Client | None = None) -> dict[str, Any]:
    """Check every dashboard; the summary says passed only when no problem was found."""
    if client is None:
        client = MetabaseClient()
        client.wait_until_healthy()
        client.set_up_and_log_in()
    own = bi is None
    bi = bi or bi_client()
    try:
        dashboards = {
            dashboard.name: check_dashboard(client, bi, dashboard) for dashboard in DASHBOARDS
        }
    finally:
        if own:
            bi.close()
    problems = [
        f"{name}: {problem}" for name, entry in dashboards.items() for problem in entry["problems"]
    ]
    if client.find_dashboard(TRACER_DASHBOARD) is not None:
        problems.append(f"the dashboard {TRACER_DASHBOARD!r} of phase P0 still exists")
    return {"passed": not problems, "problems": problems, "dashboards": dashboards}


def main() -> int:
    summary = check()
    print(json.dumps(summary, indent=2, default=str))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
