"""benchmarks/p3_host/instance_events.py: the stops and the starts of the host from CloudTrail
(week 4 plan, WP-14 step 1 and WP-15 step 9).

The tests give the script made-up answers of CloudTrail in the form of the service. The
answers hold an account number, an address and an instance id; the tests search the result
for each of them.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "instance_events", REPO / "benchmarks" / "p3_host" / "instance_events.py"
)
assert SPEC is not None and SPEC.loader is not None
instance_events = importlib.util.module_from_spec(SPEC)
sys.modules["instance_events"] = instance_events
SPEC.loader.exec_module(instance_events)

ACCOUNT = "000000000000"
HOST = "i-0123456789abcdef0"
OTHER = "i-0fedcba9876543210"
ADDRESS = "203.0.113.7"


def role(name: str, service: str) -> dict[str, Any]:
    return {
        "type": "AssumedRole",
        "principalId": f"AROAEXAMPLE:{name}",
        "arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{name}/a-caller-name",
        "accountId": ACCOUNT,
        "invokedBy": service,
        "sessionContext": {
            "sessionIssuer": {
                "type": "Role",
                "arn": f"arn:aws:iam::{ACCOUNT}:role/{name}",
                "accountId": ACCOUNT,
                "userName": name,
            }
        },
    }


ROOT = {"type": "Root", "principalId": ACCOUNT, "arn": f"arn:aws:iam::{ACCOUNT}:root"}
SCHEDULER = role("gbmi-host-scheduler", "scheduler.amazonaws.com")
SPOT = role("AWSServiceRoleForEC2Spot", "spot.amazonaws.com")


def event(
    time: str, name: str, identity: dict[str, Any], *, instance: str = HOST, error: str = ""
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "eventTime": time,
        "eventName": name,
        "userIdentity": identity,
        "sourceIPAddress": ADDRESS,
        "userAgent": "aws-cli/2.42.3",
        "recipientAccountId": ACCOUNT,
        "requestParameters": {"instancesSet": {"items": [{"instanceId": instance}]}},
    }
    if error:
        record["errorCode"] = error
    return {"EventName": name, "Username": "a-caller-name", "CloudTrailEvent": json.dumps(record)}


ANSWERS = [
    {
        "Events": [
            event("2026-12-01T08:00:21Z", "StopInstances", SCHEDULER),
            event("2026-12-01T19:11:02Z", "StopInstances", SPOT),
            # The Spot service repeats its call while the interruption lasts.
            event("2026-12-01T19:12:02Z", "StopInstances", SPOT),
            event("2026-12-02T08:00:20Z", "StopInstances", SCHEDULER),
            # A call of the Spot service which follows the stop by the schedule.
            event("2026-12-02T08:02:08Z", "StopInstances", SPOT),
            event("2026-12-01T10:00:00Z", "StopInstances", ROOT, instance=OTHER),
        ]
    },
    {
        "Events": [
            event("2026-12-01T16:00:20Z", "StartInstances", SCHEDULER),
            event("2026-12-01T19:12:30Z", "StartInstances", SPOT),
            event(
                "2026-12-01T19:11:40Z",
                "StartInstances",
                ROOT,
                error="Client.IncorrectSpotRequestState",
            ),
        ]
    },
    {"Events": []},
]


def test_each_event_is_one_row_with_the_kind_of_the_caller_and_the_result() -> None:
    rows = instance_events.event_rows(ANSWERS, HOST)

    assert [(row["time"], row["event"], row["caller"], row["result"]) for row in rows] == [
        ("2026-12-01T08:00:21Z", "StopInstances", "schedule", "ok"),
        ("2026-12-01T16:00:20Z", "StartInstances", "schedule", "ok"),
        ("2026-12-01T19:11:02Z", "StopInstances", "spot_service", "ok"),
        (
            "2026-12-01T19:11:40Z",
            "StartInstances",
            "root_user",
            "Client.IncorrectSpotRequestState",
        ),
        ("2026-12-01T19:12:02Z", "StopInstances", "spot_service", "ok"),
        ("2026-12-01T19:12:30Z", "StartInstances", "spot_service", "ok"),
        ("2026-12-02T08:00:20Z", "StopInstances", "schedule", "ok"),
        ("2026-12-02T08:02:08Z", "StopInstances", "spot_service", "ok"),
    ]


def test_an_event_of_another_instance_is_left_out_only_with_an_instance_id() -> None:
    assert len(instance_events.event_rows(ANSWERS, HOST)) == 8
    assert len(instance_events.event_rows(ANSWERS, None)) == 9


def test_the_days_count_the_events_which_succeeded_and_one_interruption_for_its_calls() -> None:
    rows = instance_events.event_rows(ANSWERS, HOST)

    days = instance_events.by_day(rows, date(2026, 11, 30), date(2026, 12, 2))

    assert days == [
        {"day": "2026-11-30"},
        {
            "day": "2026-12-01",
            "StartInstances by schedule": 1,
            "StartInstances by spot_service": 1,
            "StopInstances by schedule": 1,
            "StopInstances by spot_service": 2,
            "interruptions by the Spot service": 1,
        },
        # The call of the Spot service after the stop by the schedule is no interruption.
        {
            "day": "2026-12-02",
            "StopInstances by schedule": 1,
            "StopInstances by spot_service": 1,
        },
    ]


def test_the_result_holds_no_account_number_no_address_and_no_instance_id() -> None:
    rows = instance_events.event_rows(ANSWERS, HOST)
    text = json.dumps(
        {"events": rows, "days": instance_events.by_day(rows, date(2026, 12, 1), date(2026, 12, 2))}
    )

    for private in (ACCOUNT, ADDRESS, HOST, OTHER, "arn:aws", "AROAEXAMPLE", "a-caller-name"):
        assert private not in text


def test_a_caller_which_the_script_does_not_know_is_named_by_the_kind_of_its_identity() -> None:
    user = {"type": "IAMUser", "userName": "a-user", "arn": f"arn:aws:iam::{ACCOUNT}:user/a-user"}
    other_role = role("another-role", "ec2.amazonaws.com")

    assert instance_events.caller(user) == "other (IAMUser)"
    assert instance_events.caller(other_role) == "other (AssumedRole)"
    assert instance_events.caller({}) == "other (unknown)"
