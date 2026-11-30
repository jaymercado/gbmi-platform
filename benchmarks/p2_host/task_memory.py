"""The memory of one container and of its new processes while a task runs (week 3 plan, WP-13).

The week 3 plan asks for the peak memory of the SEC facts task and of the SEC reference task,
because an SEC task can run beside a GDELT build (difference D49). The script runs inside the
container of the Airflow scheduler, where every task of the host runs. The script only reads.

Every 0.2 seconds the script reads:

* the memory of the control group of the container: the total (memory.current), the anonymous
  part and the file part (memory.stat) and the swap (memory.swap.current). The anonymous part
  is the memory of the processes. The file part is the page cache of the files which the
  container read or wrote; the kernel takes the file part back when memory is short;
* the resident memory of every process of the container (/proc/<pid>/status).

The script ends when the stop file exists, or after the maximum time, and prints one JSON
document. A "new process" is a process which started after the script: the processes of the
task. The script itself needs about 15 MiB of the container.

The script is not part of the image. On the host, the script reaches the interpreter of the
container on standard input:

    docker exec -i gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/python - \
        --label sec_xbrl_facts --stop-file /tmp/task-memory.stop --max-seconds 1700 \
        < benchmarks/p2_host/task_memory.py > task-memory-sec_xbrl_facts.json

A second shell starts the DAG run, waits for the end of the run and creates the stop file.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

CGROUP = Path("/sys/fs/cgroup")
PROC = Path("/proc")
INTERVAL_SECONDS = 0.2
SERIES_SECONDS = 5.0
MIB = 1024 * 1024
#: The fields of /proc/<pid>/status which the script reads, in kB.
STATUS_FIELDS = ("VmHWM", "VmRSS", "VmSwap")
COMMAND_CHARACTERS = 160
NEW_PROCESSES_SHOWN = 8


def mib(value: int) -> float:
    return round(value / MIB, 1)


def read_int(path: Path) -> int | None:
    try:
        text = path.read_text(encoding="ascii").strip()
    except OSError:
        return None
    return int(text) if text.isdigit() else None


def read_pairs(path: Path) -> dict[str, int]:
    """A file of "name value" lines, such as memory.stat and memory.events."""
    pairs: dict[str, int] = {}
    try:
        lines = path.read_text(encoding="ascii").splitlines()
    except OSError:
        return pairs
    for line in lines:
        name, _, value = line.partition(" ")
        if value.strip().isdigit():
            pairs[name] = int(value)
    return pairs


def container_memory() -> dict[str, int]:
    """The memory of the control group in bytes."""
    stat = read_pairs(CGROUP / "memory.stat")
    return {
        "total": read_int(CGROUP / "memory.current") or 0,
        "anonymous": stat.get("anon", 0),
        "file": stat.get("file", 0),
        "swap": read_int(CGROUP / "memory.swap.current") or 0,
    }


def process_table() -> dict[tuple[int, int], dict[str, Any]]:
    """Every process of the container: (process id, start tick) -> memory in kB and command."""
    table: dict[tuple[int, int], dict[str, Any]] = {}
    for folder in PROC.iterdir():
        if not folder.name.isdigit():
            continue
        try:
            stat = (folder / "stat").read_text(encoding="utf-8", errors="replace")
            status = (folder / "status").read_text(encoding="utf-8", errors="replace")
            command = (folder / "cmdline").read_bytes()
        except OSError:
            continue  # the process ended between the listing and the read
        # The start tick is field 22 of /proc/<pid>/stat; the command name can hold spaces.
        after_name = stat.rsplit(")", 1)[-1].split()
        start_tick = int(after_name[19]) if len(after_name) > 19 else 0
        row: dict[str, Any] = dict.fromkeys(STATUS_FIELDS, 0)
        for line in status.splitlines():
            name, _, value = line.partition(":")
            if name in row:
                row[name] = int(value.split()[0])
        row["command"] = command.replace(b"\x00", b" ").decode("utf-8", "replace").strip()
        table[(int(folder.name), start_tick)] = row
    return table


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--label", required=True, help="the name of the measured task")
    parser.add_argument("--stop-file", required=True, type=Path)
    parser.add_argument("--max-seconds", type=float, default=1700.0)
    arguments = parser.parse_args()

    started_at = datetime.now(UTC)
    started = time.monotonic()
    own = int((PROC / "self").resolve().name)
    known = set(process_table())
    first = container_memory()
    events_at_start = read_pairs(CGROUP / "memory.events")
    peak = dict(first)
    peak_second = dict.fromkeys(first, 0.0)
    new: dict[tuple[int, int], dict[str, Any]] = {}
    series: list[list[float]] = []
    next_point = 0.0
    samples = 0
    while True:
        elapsed = time.monotonic() - started
        memory = container_memory()
        samples += 1
        for name, value in memory.items():
            if value > peak[name]:
                peak[name] = value
                peak_second[name] = round(elapsed, 1)
        if elapsed >= next_point:
            series.append([round(elapsed, 1), *(mib(memory[name]) for name in first)])
            next_point += SERIES_SECONDS
        for key, row in process_table().items():
            if key in known or key[0] == own:
                continue
            entry = new.setdefault(
                key,
                {
                    "command": row["command"][:COMMAND_CHARACTERS],
                    "first_seen_second": round(elapsed, 1),
                    "peak_resident_kb": 0,
                    "peak_swap_kb": 0,
                },
            )
            if row["command"] and not entry["command"]:
                entry["command"] = row["command"][:COMMAND_CHARACTERS]
            entry["last_seen_second"] = round(elapsed, 1)
            entry["peak_resident_kb"] = max(entry["peak_resident_kb"], row["VmHWM"], row["VmRSS"])
            entry["peak_swap_kb"] = max(entry["peak_swap_kb"], row["VmSwap"])
        if arguments.stop_file.exists() or elapsed >= arguments.max_seconds:
            break
        time.sleep(max(0.0, INTERVAL_SECONDS - (time.monotonic() - started - elapsed)))

    events_at_end = read_pairs(CGROUP / "memory.events")
    limit = read_int(CGROUP / "memory.max")
    largest = sorted(new.values(), key=lambda entry: entry["peak_resident_kb"], reverse=True)
    result = {
        "label": arguments.label,
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "seconds": round(time.monotonic() - started, 1),
        "interval_seconds": INTERVAL_SECONDS,
        "samples": samples,
        "ended_by": "stop file" if arguments.stop_file.exists() else "maximum time",
        "container_limit_mib": mib(limit) if limit is not None else None,
        "container_at_start_mib": {name: mib(value) for name, value in first.items()},
        "container_peak_mib": {name: mib(value) for name, value in peak.items()},
        "container_peak_at_second": peak_second,
        "anonymous_peak_above_start_mib": mib(peak["anonymous"] - first["anonymous"]),
        "container_peak_since_its_start_mib": mib(read_int(CGROUP / "memory.peak") or 0),
        "limit_events": {
            name: events_at_end.get(name, 0) - events_at_start.get(name, 0)
            for name in ("high", "max", "oom", "oom_kill")
        },
        "new_processes": len(new),
        "largest_new_processes": [
            {
                "command": entry["command"],
                "first_seen_second": entry["first_seen_second"],
                "last_seen_second": entry.get("last_seen_second"),
                "peak_resident_mib": round(entry["peak_resident_kb"] / 1024, 1),
                "peak_swap_mib": round(entry["peak_swap_kb"] / 1024, 1),
            }
            for entry in largest[:NEW_PROCESSES_SHOWN]
        ],
        "series_columns": ["second", *(f"{name}_mib" for name in first)],
        "series": series,
    }
    json.dump(result, sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
