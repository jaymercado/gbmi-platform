"""One PDF file of each dashboard (week 4 plan, WP-15 step 7).

Metabase renders a dashboard as a PDF file on the server. The script asks for the file of each
of the three dashboards and writes the files into a folder. A PDF file is evidence which a
check cannot read, so the files go to the folder p3_dashboards/ of the artifacts folder and
not into the repository (week 4 plan 3.3). The script prints one JSON document with the name,
the bytes and the seconds of each file.

    make toolbox CMD="python -m benchmarks.p3_host.dashboard_pdf --out-dir <folder>"

On the host the script reaches the toolbox on standard input, and the folder is a folder of
the host which the command mounts.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path
from typing import Any

from monitoring.metabase.dashboards import DASHBOARDS
from monitoring.metabase.provision import MetabaseClient

#: The first bytes of every PDF file.
PDF_START = b"%PDF-"


def file_name(dashboard: str) -> str:
    """The name of the PDF file of a dashboard: small letters, digits and hyphens."""
    return re.sub(r"[^a-z0-9]+", "-", dashboard.lower()).strip("-") + ".pdf"


def main() -> int:
    parser = argparse.ArgumentParser(description="One PDF file of each dashboard.")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--seconds", type=float, default=300.0, help="limit of one render")
    options = parser.parse_args()
    client = MetabaseClient()
    client.wait_until_healthy()
    client.set_up_and_log_in()
    options.out_dir.mkdir(parents=True, exist_ok=True)
    files: list[dict[str, Any]] = []
    problems: list[str] = []
    for dashboard in DASHBOARDS:
        dashboard_id = client.find_dashboard(dashboard.name)
        if dashboard_id is None:
            problems.append(f"the dashboard {dashboard.name!r} does not exist")
            continue
        started = time.monotonic()
        response = client._http.post(f"/api/dashboard/{dashboard_id}/pdf", timeout=options.seconds)
        taken = round(time.monotonic() - started, 1)
        entry: dict[str, Any] = {
            "dashboard": dashboard.name,
            "http_status": response.status_code,
            "seconds": taken,
            "bytes": len(response.content),
        }
        if response.status_code == 200 and response.content.startswith(PDF_START):
            path = options.out_dir / file_name(dashboard.name)
            path.write_bytes(response.content)
            entry["file"] = path.name
        else:
            problems.append(
                f"{dashboard.name}: HTTP {response.status_code}, "
                f"{response.content[:120].decode('utf-8', 'replace')}"
            )
        files.append(entry)
    print(json.dumps({"files": files, "problems": problems}, indent=1))
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
