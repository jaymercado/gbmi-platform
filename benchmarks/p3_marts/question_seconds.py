"""The seconds of each question of the dashboards (week 4 plan, WP-12 step 5).

Each question of the three dashboards is called through the dashboard, as a person who opens
the dashboard calls the question: first without a filter, then with the first value of each
filter of the question. A call is repeated, and the result holds the median and the highest
value of the seconds. The seconds are the time of the call to Metabase, with the query of
ClickHouse inside. Blueprint 3.4 names 2 seconds as the target for the 95th percentile of the
query time of the watchlist page and of the industry page.

    make toolbox CMD="python -m benchmarks.p3_marts.question_seconds --out <file>"

The stack needs Metabase with the provisioned dashboards: make up-bi, then
python -m monitoring.metabase.provision.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path
from typing import Any

from monitoring.metabase.check import bi_client, two_values
from monitoring.metabase.dashboards import DASHBOARDS, variables
from monitoring.metabase.provision import MetabaseClient

TARGET_SECONDS = 2.0


def seconds_of(call: Any, runs: int) -> dict[str, Any]:
    taken: list[float] = []
    rows = 0
    for _ in range(runs):
        started = time.monotonic()
        rows = len(call()["rows"])
        taken.append(time.monotonic() - started)
    return {
        "rows": rows,
        "median_seconds": round(statistics.median(taken), 3),
        "highest_seconds": round(max(taken), 3),
        "seconds": [round(value, 3) for value in taken],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="The seconds of each dashboard question.")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    client = MetabaseClient()
    client.wait_until_healthy()
    client.set_up_and_log_in()
    bi = bi_client()
    result: dict[str, Any] = {"runs": options.runs, "target_seconds": TARGET_SECONDS}
    slowest = 0.0
    try:
        for dashboard in DASHBOARDS:
            dashboard_id = client.find_dashboard(dashboard.name)
            if dashboard_id is None:
                raise SystemExit(f"Metabase has no dashboard {dashboard.name!r}")
            cards = {
                card["card"]["name"]: (int(card["id"]), int(card["card_id"]))
                for card in client.dashboard(dashboard_id)["dashcards"]
                if card.get("card_id")
            }
            first_values = {
                parameter.slug: two_values(bi, parameter)[0] for parameter in dashboard.parameters
            }
            questions: dict[str, Any] = {}
            for question in dashboard.questions:
                dashcard_id, card_id = cards[question.name]

                def call(
                    values: dict[str, str],
                    dashcard_id: int = dashcard_id,
                    card_id: int = card_id,
                    dashboard_id: int = dashboard_id,
                ) -> dict[str, Any]:
                    return client.dashcard_data(dashboard_id, dashcard_id, card_id, values)

                filters = {
                    slug: value
                    for slug, value in first_values.items()
                    if slug in variables(question)
                }
                entry = {"without_a_filter": seconds_of(lambda call=call: call({}), options.runs)}
                if filters:
                    entry["with_every_filter"] = {
                        "filters": filters,
                        **seconds_of(lambda call=call, f=filters: call(f), options.runs),
                    }
                questions[question.name] = entry
                slowest = max(slowest, *(part["highest_seconds"] for part in entry.values()))
            result[dashboard.name] = questions
    finally:
        bi.close()
    result["highest_seconds_of_all_calls"] = slowest
    result["every_call_within_the_target"] = slowest <= TARGET_SECONDS
    options.out.parent.mkdir(parents=True, exist_ok=True)
    options.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "questions": sum(len(result[dashboard.name]) for dashboard in DASHBOARDS),
                "highest_seconds_of_all_calls": slowest,
                "every_call_within_the_target": slowest <= TARGET_SECONDS,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
