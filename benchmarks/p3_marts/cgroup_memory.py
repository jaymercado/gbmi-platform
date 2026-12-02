"""The memory of the control group of a container while a command runs (week 4 plan, WP-12).

``docker stats`` reports the working set of a container. The working set holds the active
part of the page cache, so the number does not say how much memory the processes hold. The
script reads the control group itself, about once a second, through ``docker exec``:

* the anonymous memory: the memory of the processes of the container;
* the file memory: the page cache, which the kernel drops when memory is short;
* the total and the swap.

Before and after the command the script reads memory.events: how often the container reached
its limit (the line "max"), and how often the kernel ended a process (the line "oom_kill").

    python benchmarks/p3_marts/cgroup_memory.py --container gbmi-clickhouse-1 \\
        --label run-3 --out result.json -- make toolbox CMD="..."

The script uses the standard library only, reads, and changes nothing.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

MIB = 1024 * 1024
CGROUP = "/sys/fs/cgroup"
#: One shell command for a sample: three numbers, then the lines of memory.stat.
SAMPLE = (
    f"cat {CGROUP}/memory.current {CGROUP}/memory.swap.current; "
    f"grep -E '^(anon|file|active_file|inactive_file) ' {CGROUP}/memory.stat"
)
STATE = (
    f"cat {CGROUP}/memory.max {CGROUP}/memory.peak {CGROUP}/memory.swap.current; "
    f"cat {CGROUP}/memory.events"
)
#: One point of the series for each number of samples.
SERIES_STEP = 5


def read(container: str, command: str) -> list[str]:
    done = subprocess.run(  # noqa: S603
        ["docker", "exec", container, "sh", "-c", command],
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout.split()


def mib(value: int) -> float:
    return round(value / MIB, 1)


def state(container: str) -> dict[str, Any]:
    """The limit, the highest total since the start of the container, and the event counters."""
    words = read(container, STATE)
    limit, peak, swap = words[0], int(words[1]), int(words[2])
    events = dict(zip(words[3::2], (int(word) for word in words[4::2]), strict=True))
    return {
        "limit_mib": None if limit == "max" else mib(int(limit)),
        "highest_total_since_the_start_mib": mib(peak),
        "swap_mib": mib(swap),
        "events": events,
    }


def sample(container: str) -> dict[str, int]:
    words = read(container, SAMPLE)
    stat = dict(zip(words[2::2], (int(word) for word in words[3::2]), strict=True))
    return {"total": int(words[0]), "swap": int(words[1]), **stat}


def summarise(
    samples: list[tuple[float, dict[str, int]]], before: dict[str, Any], after: dict[str, Any]
) -> dict[str, Any]:
    at_peak = max(samples, key=lambda item: item[1]["anon"])[1]
    return {
        "limit_mib": after["limit_mib"],
        "samples": len(samples),
        "anonymous_peak_mib": mib(at_peak["anon"]),
        "file_at_the_anonymous_peak_mib": mib(at_peak["file"]),
        "total_at_the_anonymous_peak_mib": mib(at_peak["total"]),
        "total_peak_mib": mib(max(item["total"] for _, item in samples)),
        "file_peak_mib": mib(max(item["file"] for _, item in samples)),
        "swap_peak_mib": mib(max(item["swap"] for _, item in samples)),
        "times_at_the_limit": after["events"]["max"] - before["events"]["max"],
        "processes_ended_by_the_kernel": after["events"]["oom_kill"] - before["events"]["oom_kill"],
        "before": before,
        "after": after,
        "series_seconds_anonymous_file_mib": [
            [round(moment), mib(item["anon"]), mib(item["file"])]
            for moment, item in samples[::SERIES_STEP]
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--container", action="append", required=True, help="a container name")
    parser.add_argument("--label", required=True, help="name of the measurement")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between samples")
    parser.add_argument("--out", type=Path, required=True)
    # Everything after "--" is the command to watch; argparse never sees the command.
    argv = sys.argv[1:]
    if "--" not in argv:
        parser.error("a command is needed after --")
    split = argv.index("--")
    options, command = parser.parse_args(argv[:split]), argv[split + 1 :]

    started = datetime.now(UTC)
    clock = time.monotonic()
    before = {container: state(container) for container in options.container}
    samples: dict[str, list[tuple[float, dict[str, int]]]] = {
        container: [] for container in options.container
    }
    process = subprocess.Popen(command)  # noqa: S603
    while True:
        tick = time.monotonic()
        for container in options.container:
            samples[container].append((tick - clock, sample(container)))
        if process.poll() is not None:
            break
        time.sleep(max(0.0, options.interval - (time.monotonic() - tick)))
    after = {container: state(container) for container in options.container}
    result = {
        "label": options.label,
        "started_at": started.isoformat(timespec="seconds"),
        "finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "interval_seconds": options.interval,
        "command": command,
        "exit_code": process.returncode,
        "containers": {
            container: summarise(samples[container], before[container], after[container])
            for container in options.container
        },
    }
    options.out.parent.mkdir(parents=True, exist_ok=True)
    options.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    for container, entry in result["containers"].items():
        print(
            f"{container}: anonymous peak {entry['anonymous_peak_mib']} MiB, total peak "
            f"{entry['total_peak_mib']} MiB, limit {entry['limit_mib']} MiB, "
            f"{entry['times_at_the_limit']} times at the limit"
        )
    return int(process.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
