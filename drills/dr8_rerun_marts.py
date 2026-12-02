"""Drill DR8, mart half: the mart partitions of a day are built twice (blueprint 9.8; week 4
plan 3.3 and WP-10 step 7).

Fault: none. The drill repeats work which is done: two runs of marts_build which name the same
day. Each run builds the day of the two news facts and the month of the events mart and of the
three aggregates.

Checked for each of the six partitions: both runs recorded a build; the two builds read the
same silver version, the same match version and the same revision of the bridge; the rows and
the content digest of the two builds are equal. For each fact the second run replaced the
partition.

Without an option the drill takes the recorded day of the demo stack, after ``make demo``.
With ``--day YYYY-MM-DD`` the drill takes a real day of the stack.
"""

from __future__ import annotations

import argparse
from typing import Any

from drills.common import Drill
from drills.marts import (
    REPLACED,
    RefusedError,
    clock_of,
    partition_of,
    same_inputs,
    stack,
    target_day,
)
from gbmi.ops.watermarks import BUILT
from gbmi.warehouse.marts import FACTS


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--day", help="a UTC day of the stack, YYYY-MM-DD; default: the demo day")
    arguments = parser.parse_args()
    try:
        day = target_day(arguments.day)
    except RefusedError as refusal:
        print(f"DR8, mart half: refused: {refusal}")
        return 2
    drill = Drill("DR8", f"two builds of the mart partitions of {day} give equal content digests")
    facts: dict[str, Any] = {"day": day.isoformat(), "runs": [], "partitions": {}}
    conf = {"mode": "hourly", "partitions": [day.isoformat()], "as_of": clock_of(day)}
    with stack() as services:
        builds, written = [], []
        for attempt in ("first", "second"):
            drill.step(f"the {attempt} run of marts_build names the day {day}")
            run, plan = services.run_marts(conf)
            drill.check(
                f"the {attempt} run planned the day and left no partition out",
                plan["days"] == [day.isoformat()] and not any(plan["left_out"].values()),
                {"days": plan["days"], "left_out": plan["left_out"]},
            )
            facts["runs"].append({"run_id": run.run_id, "seconds": round(run.seconds)})
            builds.append(services.builds(run.run_id))
            written.append(
                {fact: services.invocations(fact, partition_of(fact, day)) for fact in FACTS}
            )
        first, second = builds
        for model in REPLACED:
            key = (model, partition_of(model, day))
            name = f"{model} {key[1]}"
            if not drill.check(
                f"{name}: both runs recorded a build",
                key in first
                and key in second
                and (first[key].status, second[key].status) == (BUILT, BUILT),
            ):
                continue
            one, two = first[key], second[key]
            facts["partitions"][name] = {
                "rows": [one.row_count, two.row_count],
                "content_digest": [one.content_digest, two.content_digest],
            }
            drill.check(
                f"{name}: both builds read the same silver version, match version and revision",
                same_inputs(one, two),
                {"first": str(one.inputs), "second": str(two.inputs)},
            )
            drill.check(
                f"{name}: equal rows and an equal content digest",
                (one.row_count, one.content_digest) == (two.row_count, two.content_digest),
                facts["partitions"][name],
            )
        for fact in FACTS:
            drill.check(
                f"{fact}: the second run replaced the partition of the day",
                len(written[1][fact]) == 1 and written[1][fact] != written[0][fact],
                {"first": written[0][fact], "second": written[1][fact]},
            )
    return drill.finish(facts)


if __name__ == "__main__":
    raise SystemExit(main())
