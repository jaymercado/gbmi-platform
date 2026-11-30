"""The CloudWatch metrics of the AWS host for a period (week 3 plan, WP-13 step 3).

Reads, for the instance with the tag Name=gbmi-prod-host: the CPU use, the CPU credit balance,
the surplus credits and the charged surplus credits (namespace AWS/EC2), and the memory, the
swap and the disk use which the CloudWatch agent of the host sends (namespace CWAgent). The
script prints one JSON document with the data points of each metric and a summary. The
instance id and the account number are not part of the output. The script only reads.

Run on the laptop with a sign-in (profile gbmi):

    AWS_PROFILE=gbmi uv run python benchmarks/p2_host/cloudwatch_metrics.py \\
        --from 2026-11-29T08:00:00+00:00 --to 2026-11-29T16:30:00+00:00 \\
        > benchmarks/p2_host/results/cloudwatch-2026-11-29.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from typing import Any

import boto3

REGION = "us-east-1"
HOST_NAME = "gbmi-prod-host"
PERIOD_SECONDS = 300
#: (namespace, metric, statistic, further dimensions)
METRICS: tuple[tuple[str, str, str, dict[str, str]], ...] = (
    ("AWS/EC2", "CPUUtilization", "Average", {}),
    ("AWS/EC2", "CPUUtilization", "Maximum", {}),
    ("AWS/EC2", "CPUCreditBalance", "Minimum", {}),
    ("AWS/EC2", "CPUCreditUsage", "Sum", {}),
    ("AWS/EC2", "CPUSurplusCreditBalance", "Maximum", {}),
    ("AWS/EC2", "CPUSurplusCreditsCharged", "Maximum", {}),
    ("CWAgent", "mem_used_percent", "Maximum", {}),
    ("CWAgent", "swap_used_percent", "Maximum", {}),
    ("CWAgent", "disk_used_percent", "Maximum", {"path": "/"}),
)


def instance_id(ec2: Any) -> str:
    found = ec2.describe_instances(
        Filters=[
            {"Name": "tag:Name", "Values": [HOST_NAME]},
            {
                "Name": "instance-state-name",
                "Values": ["pending", "running", "stopping", "stopped"],
            },
        ]
    )
    ids = [i["InstanceId"] for r in found["Reservations"] for i in r["Instances"]]
    if len(ids) != 1:
        raise SystemExit(f"expected one instance with the tag Name={HOST_NAME}, found {len(ids)}")
    return str(ids[0])


def series(
    cloudwatch: Any,
    host: str,
    namespace: str,
    metric: str,
    statistic: str,
    more: dict[str, str],
    first: datetime,
    last: datetime,
) -> list[tuple[str, float]]:
    dimensions = [{"Name": "InstanceId", "Value": host}]
    dimensions += [{"Name": name, "Value": value} for name, value in more.items()]
    answer = cloudwatch.get_metric_statistics(
        Namespace=namespace,
        MetricName=metric,
        Dimensions=dimensions,
        StartTime=first,
        EndTime=last,
        Period=PERIOD_SECONDS,
        Statistics=[statistic],
    )
    points = sorted(answer["Datapoints"], key=lambda point: point["Timestamp"])
    # boto3 answers with times of the zone of the machine: the output is in UTC.
    return [
        (
            point["Timestamp"].astimezone(UTC).strftime("%Y-%m-%dT%H:%MZ"),
            round(float(point[statistic]), 3),
        )
        for point in points
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--from", dest="first", required=True, type=datetime.fromisoformat)
    parser.add_argument("--to", dest="last", required=True, type=datetime.fromisoformat)
    arguments = parser.parse_args()
    session = boto3.Session(region_name=REGION)
    host = instance_id(session.client("ec2"))
    cloudwatch = session.client("cloudwatch")
    result: dict[str, Any] = {
        "from": arguments.first.isoformat(),
        "to": arguments.last.isoformat(),
        "period_seconds": PERIOD_SECONDS,
        "metrics": {},
    }
    for namespace, metric, statistic, more in METRICS:
        points = series(
            cloudwatch, host, namespace, metric, statistic, more, arguments.first, arguments.last
        )
        values = [value for _, value in points]
        result["metrics"][f"{metric}.{statistic}"] = {
            "namespace": namespace,
            "points": len(points),
            "min": min(values) if values else None,
            "max": max(values) if values else None,
            "first": points[0] if points else None,
            "last": points[-1] if points else None,
            "at_max": max(points, key=lambda point: point[1]) if points else None,
            "series": points,
        }
    json.dump(result, sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
