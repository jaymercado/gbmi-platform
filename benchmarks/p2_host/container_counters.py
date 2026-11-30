"""The memory counters of each container of the stack and of the host (week 3 plan, WP-13).

Reads, for each running container of the Compose project, the files of its control group on
the host: the limit, the memory in use, the highest value since the start of the container,
the anonymous part (the memory of the processes), the file part (the page cache), the swap, and
how often the container reached its limit (the line "max" of memory.events). Reads also the
memory and the swap of the host, and the pages which the host moved to and from the swap since
its start. The script only reads and prints one JSON document.

Run on the host as root, with the Python of the host:

    python3.12 benchmarks/p2_host/container_counters.py > container-counters.json
"""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PROJECT = "gbmi"
CGROUP = Path("/sys/fs/cgroup")
MIB = 1024 * 1024
PAGE_KIB = 4


def mib(value: int | None) -> float | None:
    return None if value is None else round(value / MIB, 1)


def read_int(path: Path) -> int | None:
    try:
        text = path.read_text(encoding="ascii").strip()
    except OSError:
        return None
    return int(text) if text.isdigit() else None


def read_pairs(path: Path) -> dict[str, int]:
    """A file of "name value" lines, such as memory.stat, memory.events and /proc/vmstat."""
    pairs: dict[str, int] = {}
    try:
        lines = path.read_text(encoding="ascii").splitlines()
    except OSError:
        return pairs
    for line in lines:
        name, _, value = line.replace(":", " ").partition(" ")
        number = value.split()[0] if value.split() else ""
        if number.isdigit():
            pairs[name] = int(number)
    return pairs


def containers() -> dict[str, str]:
    """The Compose service of each running container of the project, by full container id."""
    output = subprocess.run(  # noqa: S603
        [
            "docker", "ps", "--no-trunc",
            "--filter", f"label=com.docker.compose.project={PROJECT}",
            "--format", '{{.ID}}\t{{.Label "com.docker.compose.service"}}',
        ],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    return dict(line.split("\t") for line in output.splitlines() if line)


def group_folder(container_id: str) -> Path | None:
    """The control group of a container: the systemd layout first, then the plain layout."""
    for folder in (
        CGROUP / "system.slice" / f"docker-{container_id}.scope",
        CGROUP / "docker" / container_id,
    ):
        if folder.is_dir():
            return folder
    return None


def container_row(folder: Path) -> dict[str, Any]:
    stat = read_pairs(folder / "memory.stat")
    events = read_pairs(folder / "memory.events")
    return {
        "limit_mib": mib(read_int(folder / "memory.max")),
        "swap_limit_mib": mib(read_int(folder / "memory.swap.max")),
        "in_use_mib": mib(read_int(folder / "memory.current")),
        "highest_since_start_mib": mib(read_int(folder / "memory.peak")),
        "anonymous_mib": mib(stat.get("anon")),
        "file_mib": mib(stat.get("file")),
        "swap_mib": mib(read_int(folder / "memory.swap.current")),
        "times_at_limit": events.get("max"),
        "out_of_memory_events": events.get("oom"),
        "out_of_memory_kills": events.get("oom_kill"),
    }


def main() -> int:
    rows: dict[str, Any] = {}
    for container_id, service in sorted(containers().items(), key=lambda item: item[1]):
        folder = group_folder(container_id)
        rows[service] = container_row(folder) if folder else {"error": "no control group found"}
    memory = read_pairs(Path("/proc/meminfo"))  # values in kB
    paging = read_pairs(Path("/proc/vmstat"))
    uptime = float(Path("/proc/uptime").read_text(encoding="ascii").split()[0])
    result = {
        "read_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "project": PROJECT,
        "containers": rows,
        "host": {
            "seconds_since_start": round(uptime),
            "memory_total_mib": round(memory.get("MemTotal", 0) / 1024, 1),
            "memory_available_mib": round(memory.get("MemAvailable", 0) / 1024, 1),
            "page_cache_mib": round((memory.get("Cached", 0) + memory.get("Buffers", 0)) / 1024, 1),
            "swap_total_mib": round(memory.get("SwapTotal", 0) / 1024, 1),
            "swap_used_mib": round(
                (memory.get("SwapTotal", 0) - memory.get("SwapFree", 0)) / 1024, 1
            ),
            "moved_to_swap_since_start_mib": round(paging.get("pswpout", 0) * PAGE_KIB / 1024, 1),
            "read_from_swap_since_start_mib": round(paging.get("pswpin", 0) * PAGE_KIB / 1024, 1),
        },
    }
    json.dump(result, sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
