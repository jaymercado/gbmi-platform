"""The evidence of the AWS host for the exit gate of week 4 (work packages WP-13 and WP-15).

Reads the operational database and the warehouse of the stack in which it runs and prints one
JSON document with the readings of four rows of the exit gate:

* row 1: the rows of the two news facts for each day; the rows of the four GDELT silver
  tables for the 30 days of phase P1; the watchlist companies with a matched mention; the rows
  of the five SEC marts;
* row 2: the completeness of each of the 30 days, and the loaded files whose raw lines differ
  from the parsed rows plus the quarantined rows;
* row 7: the published match version with the strings without a decision and with two
  decisions, and the runs of er_resolve by schedule;
* row 10: the runs of marts_build by schedule, each with the days of its plan beside the
  days which ops.mart_build holds for the run, and the watermarks.

A run by schedule is one entry, also when Airflow started one of its tasks a second time: the
entry shows the newest try and the number of tries.

The script sends no request to a source and changes nothing. The script is not part of the
image. On the host it reaches the interpreter of the scheduler container on standard input,
from the release folder. The two options name the window of the rows 1 and 2; without the
options the window is the 30 days of phase P1:

    docker exec -i gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/python - \\
        --from 2026-10-26 --to 2026-11-24 < benchmarks/p3_host/evidence.py > evidence.json

On the laptop the same command works in the toolbox of a stack.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from typing import Any

from gbmi.core.clock import parse_day, utc_now
from gbmi.er.tasks import status_task
from gbmi.ledger.db import connect
from gbmi.warehouse.client import connect as warehouse

GDELT = "gdelt"
#: The 30 days of phase P1 (week 4 plan, exit-gate row 1).
FIRST_DAY = "2026-10-26"
LAST_DAY = "2026-11-24"
FACTS = ("fct_news_document", "fct_news_org_mention")
SEC_MARTS = (
    "dim_company",
    "fct_filing",
    "fct_filing_item",
    "fct_financial_fact",
    "fct_financial_metric",
)
SCHEDULED = "scheduled__%"
#: The rows of the four GDELT silver tables for the 30 days in phase P1 on the laptop (week 4
#: plan, WP-15 step 6).
ROWS_IN_PHASE_P1 = {
    "gdelt_event": 3_102_544,
    "gdelt_mention": 8_235_535,
    "gdelt_gkg_doc": 2_905_938,
    "gdelt_gkg_org": 6_608_297,
}


def rows(connection: Any, statement: str, *arguments: Any) -> list[dict[str, Any]]:
    cursor = connection.execute(statement, arguments)
    names = [column.name for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def newest_tries(connection: Any, entry_point: str, columns: str) -> list[dict[str, Any]]:
    """One row for each run by schedule of an entry point, in the order of the runs: the
    newest try, with the number of tries. A task which Airflow starts a second time writes a
    second row for the same run."""
    return rows(
        connection,
        f"SELECT run_id, {columns}, tries FROM ("
        "SELECT DISTINCT ON (run_id) *, count(*) OVER (PARTITION BY run_id) AS tries "
        "FROM ops.pipeline_run WHERE entry_point = %s AND run_id LIKE %s "
        "ORDER BY run_id, pipeline_run_id DESC) AS newest ORDER BY pipeline_run_id",
        entry_point,
        SCHEDULED,
    )


def successes_at_the_end(runs: list[dict[str, Any]]) -> int:
    """The runs with success in a row, counted from the newest run back."""
    count = 0
    for run in reversed(runs):
        if run["status"] != "success":
            break
        count += 1
    return count


# --- row 1 --------------------------------------------------------------------------------------


def news_days(client: Any) -> dict[str, Any]:
    """The rows of the two news facts for each day, and the days without rows."""
    counts: dict[str, dict[str, int]] = {}
    for fact in FACTS:
        found = client.query(
            f"SELECT toString(slot_date), count() FROM marts.{fact} GROUP BY slot_date"
        ).result_rows
        for day, number in found:
            counts.setdefault(str(day), {})[fact] = int(number)
    days = sorted(counts)
    missing: list[str] = []
    if days:
        day = date.fromisoformat(FIRST_DAY)
        last = date.fromisoformat(days[-1])
        while day <= last:
            text = day.isoformat()
            if any(counts.get(text, {}).get(fact, 0) == 0 for fact in FACTS):
                missing.append(text)
            day += timedelta(days=1)
    return {
        "first_day": days[0] if days else None,
        "last_day": days[-1] if days else None,
        "days": len(days),
        "days_without_rows_from_the_first_day_of_phase_p1_on": missing,
        "rows_by_day": [{"day": day, **counts[day]} for day in days],
    }


def silver_rows(connection: Any, first: date, last: date) -> list[dict[str, Any]]:
    """The rows of each GDELT silver table in the newest day build of each day of the window."""
    found = rows(
        connection,
        "SELECT table_name, count(*) AS days, sum(committed_rows)::bigint AS rows FROM ("
        "SELECT DISTINCT ON (table_name, slot_date) table_name, slot_date, committed_rows "
        "FROM ops.silver_partition WHERE source = %s AND slot_hour IS NULL "
        "AND slot_date BETWEEN %s AND %s "
        "ORDER BY table_name, slot_date, partition_version_id DESC) AS newest "
        "GROUP BY table_name ORDER BY table_name",
        GDELT,
        first,
        last,
    )
    for entry in found:
        entry["rows_in_phase_p1_on_the_laptop"] = ROWS_IN_PHASE_P1.get(entry["table_name"])
    return found


def companies(client: Any) -> dict[str, Any]:
    watchlist, named = client.query(
        "SELECT uniqExact(cik), uniqExactIf(cik, cik IN "
        "(SELECT cik FROM marts.fct_company_news_daily)) "
        "FROM marts.dim_company WHERE is_current AND is_watchlist"
    ).result_rows[0]
    marts = {
        mart: int(client.query(f"SELECT count() FROM marts.{mart}").result_rows[0][0])
        for mart in SEC_MARTS
    }
    return {
        "watchlist_companies": int(watchlist),
        "watchlist_companies_with_a_matched_mention": int(named),
        "rows_of_the_sec_marts": marts,
    }


# --- row 2 --------------------------------------------------------------------------------------


def completeness(client: Any, first: date, last: date) -> dict[str, Any]:
    """The rows of ops_slot_status_daily for the window: each feed, and the feeds together."""
    found = client.query(
        "SELECT toString(slot_date), feed, calendar_slots, loaded_slots, confirmed_missing_slots, "
        "quarantined_slots, completeness FROM ops.ops_slot_status_daily "
        "WHERE source = %(source)s AND slot_date BETWEEN %(first)s AND %(last)s "
        "ORDER BY slot_date, feed",
        parameters={"source": GDELT, "first": first, "last": last},
    ).result_rows
    entries: list[dict[str, Any]] = [
        {
            "day": str(day),
            "feed": str(feed),
            "calendar_slots": int(calendar),
            "loaded_slots": int(loaded),
            "confirmed_missing_slots": int(missing),
            "quarantined_slots": int(quarantined),
            "completeness": float(share),
        }
        for day, feed, calendar, loaded, missing, quarantined, share in found
    ]
    together = [entry for entry in entries if entry["feed"] == "all"]
    return {
        "days": len(together),
        "lowest_completeness_of_a_day": min(
            (entry["completeness"] for entry in together), default=None
        ),
        "rows": entries,
    }


def accounting(connection: Any, first: date, last: date) -> dict[str, Any]:
    """The loaded files of the window whose raw lines are not the parsed rows plus the
    quarantined rows."""
    (row,) = rows(
        connection,
        "SELECT count(*) FILTER (WHERE state = 'loaded') AS loaded_files, "
        "count(*) FILTER (WHERE state = 'loaded' "
        "AND raw_lines IS DISTINCT FROM parsed_rows + quarantined_rows) AS unbalanced_files, "
        "count(*) FILTER (WHERE state <> 'loaded') AS files_in_another_state "
        "FROM ops.source_slot WHERE source = %s "
        "AND (slot_ts AT TIME ZONE 'UTC')::date BETWEEN %s AND %s",
        GDELT,
        first,
        last,
    )
    return row


# --- rows 7 and 10 ------------------------------------------------------------------------------


def entity_resolution(connection: Any) -> dict[str, Any]:
    runs = newest_tries(connection, "er.resolve", "status, started_at, duration_ms, row_count")
    return {
        "status": status_task(check=True),
        "match_versions": rows(
            connection,
            "SELECT match_version, state, alias_snapshot_id, inputs ->> 'overrides' AS overrides, "
            "created_at, published_at, retired_at, pipeline_version FROM ops.er_match_version "
            "ORDER BY created_at",
        ),
        "publications": rows(
            connection,
            "SELECT publication_id, match_version, bridge_revision, run_kind, strings_added, "
            "auto_accept, accepted_override, rejected_negative, rejected_override, needs_review, "
            "unmatched, published_at, run_id FROM ops.er_publication ORDER BY publication_id",
        ),
        "scheduled_runs": runs,
        "scheduled_runs_with_success_in_a_row_at_the_end": successes_at_the_end(runs),
    }


def mart_builds(connection: Any) -> dict[str, Any]:
    plans = newest_tries(
        connection,
        "marts.plan",
        "status, started_at, duration_ms, detail ->> 'mode' AS mode, detail -> 'days' AS days",
    )
    records = {row["run_id"]: row for row in newest_tries(connection, "marts.build", "status")}
    built: dict[str, dict[str, list[str]]] = {}
    for row in rows(
        connection,
        "SELECT run_id, model, array_agg(partition_id ORDER BY partition_id) AS days "
        "FROM ops.mart_build WHERE model = ANY(%s) AND status = 'built' AND run_id LIKE %s "
        "GROUP BY run_id, model",
        list(FACTS),
        SCHEDULED,
    ):
        built.setdefault(row["run_id"], {})[row["model"]] = list(row["days"])
    runs = []
    for plan in plans:
        planned = sorted(plan["days"] or [])
        days = built.get(plan["run_id"], {})
        record = records.get(plan["run_id"], {})
        status = (
            "success" if (plan["status"], record.get("status")) == ("success",) * 2 else "failed"
        )
        runs.append(
            {
                "run_id": plan["run_id"],
                "mode": plan["mode"],
                "started_at": plan["started_at"],
                "status": status,
                "tries_of_the_plan": plan["tries"],
                "tries_of_the_record": record.get("tries"),
                "days_of_the_plan": planned,
                "days_built": {fact: days.get(fact, []) for fact in FACTS},
                # A fact is built for a day of the plan only when the fact is stale for the day.
                "no_day_outside_the_plan": all(
                    set(days.get(fact, [])) <= set(planned) for fact in FACTS
                ),
            }
        )
    by_mode: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        by_mode.setdefault(str(run["mode"]), []).append(run)
    return {
        "scheduled_runs": runs,
        "scheduled_runs_with_success_in_a_row_at_the_end": {
            mode: successes_at_the_end(found) for mode, found in sorted(by_mode.items())
        },
        "runs_with_a_day_outside_the_plan": [
            run["run_id"] for run in runs if not run["no_day_outside_the_plan"]
        ],
        "watermarks": rows(
            connection,
            "SELECT model, count(*) AS partitions, min(partition_id) AS first_partition, "
            "max(partition_id) AS last_partition, max(built_at) AS newest_build "
            "FROM ops.mart_watermark GROUP BY model ORDER BY model",
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--from", dest="first", default=FIRST_DAY, help="first day of the window")
    parser.add_argument("--to", dest="last", default=LAST_DAY, help="last day of the window")
    arguments = parser.parse_args()
    first, last = parse_day(arguments.first), parse_day(arguments.last)
    result: dict[str, Any] = {
        "evaluated_at": utc_now().isoformat(timespec="seconds"),
        "window": {"from": first.isoformat(), "to": last.isoformat()},
    }
    client = warehouse()
    try:
        result["news_days"] = news_days(client)
        result["companies"] = companies(client)
        result["completeness"] = completeness(client, first, last)
    finally:
        client.close()
    with connect(autocommit=True) as connection:
        result["silver_rows_of_the_window"] = silver_rows(connection, first, last)
        result["accounting"] = accounting(connection, first, last)
        result["entity_resolution"] = entity_resolution(connection)
        result["mart_builds"] = mart_builds(connection)
    json.dump(result, sys.stdout, default=str, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
