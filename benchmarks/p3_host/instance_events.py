"""The stops and the starts of the AWS host, read from CloudTrail (week 4 plan, WP-14 step 1 and
WP-15 step 9).

    python3 benchmarks/p3_host/instance_events.py --from 2026-11-28 --to 2026-12-02 > events.json

The script asks CloudTrail for the management events StopInstances, StartInstances and
RunInstances of a range of UTC days, through the AWS CLI of the laptop and its sign-in, and
prints one JSON document: each event with its time, its name, who called and the result, and
for each day the number of stops and starts by caller. The Spot service repeats its stop call
while an interruption lasts, so a day also has the number of interruptions: the stop calls of
the Spot service which follow a start of the instance.

A caller is one of four: the schedule of the host (the role of EventBridge Scheduler), the
Spot service of AWS, the root user (a command of an operator or of Terraform), or another
caller, named by the kind of its identity. The document holds no account number, no address
of a caller and no identifier of the instance: the script reads these fields and writes none
of them.

The standard library only. CloudTrail keeps management events for 90 days.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from typing import Any

EVENT_NAMES = ("StopInstances", "StartInstances", "RunInstances")
SCHEDULE_ROLE = "gbmi-host-scheduler"
SPOT_ROLE = "AWSServiceRoleForEC2Spot"
SCHEDULE, SPOT, ROOT = "schedule", "spot_service", "root_user"


def caller(identity: dict[str, Any]) -> str:
    """Who called, as one of the four kinds; never an account number or an address."""
    kind = str(identity.get("type") or "unknown")
    if kind == "Root":
        return ROOT
    issuer = (identity.get("sessionContext") or {}).get("sessionIssuer") or {}
    role = str(issuer.get("userName") or "")
    if role == SCHEDULE_ROLE:
        return SCHEDULE
    if role == SPOT_ROLE:
        return SPOT
    return f"other ({kind})"


def instances(record: dict[str, Any]) -> set[str]:
    """The instances which an event names in its request."""
    parameters = record.get("requestParameters") or {}
    items = (parameters.get("instancesSet") or {}).get("items") or []
    return {str(item.get("instanceId")) for item in items if item.get("instanceId")}


def event_rows(answers: list[dict[str, Any]], instance_id: str | None) -> list[dict[str, str]]:
    """One row for each event of the answers of CloudTrail, the oldest first. With an instance
    id, an event which names other instances only is left out; a RunInstances event names no
    instance in its request and stays."""
    rows = []
    for answer in answers:
        for event in answer.get("Events", []):
            record = json.loads(event["CloudTrailEvent"])
            named = instances(record)
            if instance_id and named and instance_id not in named:
                continue
            rows.append(
                {
                    "time": str(record["eventTime"]),
                    "event": str(record["eventName"]),
                    "caller": caller(record.get("userIdentity") or {}),
                    "result": str(record.get("errorCode") or "ok"),
                }
            )
    return sorted(rows, key=lambda row: (row["time"], row["event"]))


INTERRUPTIONS = "interruptions by the Spot service"


def by_day(rows: list[dict[str, str]], first: date, last: date) -> list[dict[str, Any]]:
    """For each UTC day of the range: the events which succeeded, counted by name and caller,
    and the interruptions. An interruption is a stop call of the Spot service which follows a
    start of the instance: the service repeats the call while the interruption lasts, and
    also calls after a stop by the schedule."""
    counts: dict[str, Counter[str]] = {}
    running = False
    for row in rows:
        if row["result"] != "ok":
            continue
        found = counts.setdefault(row["time"][:10], Counter())
        found[f"{row['event']} by {row['caller']}"] += 1
        if row["event"] == "StopInstances":
            if running and row["caller"] == SPOT:
                found[INTERRUPTIONS] += 1
            running = False
        else:
            running = True
    days = []
    day = first
    while day <= last:
        found = counts.get(day.isoformat(), Counter())
        days.append({"day": day.isoformat(), **dict(sorted(found.items()))})
        day += timedelta(days=1)
    return days


def lookup(name: str, first: date, last: date) -> dict[str, Any]:
    """Every event of one name in the range of days; the AWS CLI reads every page."""
    command = [
        "aws",
        "cloudtrail",
        "lookup-events",
        "--lookup-attributes",
        f"AttributeKey=EventName,AttributeValue={name}",
        "--start-time",
        f"{first.isoformat()}T00:00:00Z",
        "--end-time",
        f"{(last + timedelta(days=1)).isoformat()}T00:00:00Z",
        "--output",
        "json",
    ]
    done = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603
    if done.returncode != 0:
        # The error text of the AWS CLI can name the account: the script prints the last line
        # without digits.
        last_line = (done.stderr.strip().splitlines() or ["no message"])[-1]
        raise RuntimeError("".join("#" if char.isdigit() else char for char in last_line))
    answer: dict[str, Any] = json.loads(done.stdout)
    return answer


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--from", dest="first", required=True, help="first UTC day, YYYY-MM-DD")
    parser.add_argument("--to", dest="last", required=True, help="last UTC day, YYYY-MM-DD")
    parser.add_argument("--instance-id", help="keep the events which name the instance")
    options = parser.parse_args(arguments)
    first, last = date.fromisoformat(options.first), date.fromisoformat(options.last)
    try:
        answers = [lookup(name, first, last) for name in EVENT_NAMES]
    except RuntimeError as error:
        sys.stderr.write(f"instance-events: {error}\n")
        return 1
    rows = event_rows(answers, options.instance_id)
    document = {
        "read_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "from": first.isoformat(),
        "to": last.isoformat(),
        "source": "CloudTrail management events, read with aws cloudtrail lookup-events",
        "events": rows,
        "days": by_day(rows, first, last),
    }
    json.dump(document, sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
