"""Task entry points of entity resolution (blueprint 8.1; week 4 plan 3.3).

A command of the command line and a task of a DAG call one function of this module. Each
function reads the settings, does one step inside a run record and returns built-in types.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from gbmi.config import get_settings
from gbmi.core.clock import parse_day
from gbmi.er.aliases import build_snapshot
from gbmi.er.gold import GoldError, sample_gold
from gbmi.er.lake import SOURCE, ErRun
from gbmi.ledger.db import connect
from gbmi.ops import er as registry
from gbmi.ops.runs import recorded_run


def build_aliases_task(
    promote: bool = False, snapshot_date: str | None = None, run_id: str | None = None
) -> dict[str, Any]:
    """Build one snapshot of the alias dictionary; ``promote`` also promotes the snapshot."""
    settings = get_settings()
    day = parse_day(snapshot_date) if snapshot_date else None
    run = ErRun(settings=settings, run_id=run_id)
    with (
        connect(autocommit=True) as connection,
        recorded_run(connection, f"{SOURCE}.build_aliases", run_id=run_id) as record,
    ):
        summary = build_snapshot(
            run, connection, Path(settings.er_seeds_dir), promote=promote, snapshot_date=day
        )
        record.row_count = summary["rows"]
        record.detail = summary
        return summary


def sample_gold_task(
    first: str,
    last: str,
    sheet: str,
    key: str,
    first_sheet: str,
    lookup: str | None = None,
) -> dict[str, Any]:
    """Draw the second sheet of the gold set from the strings of the held-out side."""
    settings = get_settings()
    with connect(autocommit=True) as connection:
        promoted = registry.promoted_alias_snapshot(connection)
    if promoted is None:
        raise GoldError("no alias snapshot is promoted: run gbmi er build-aliases --promote")
    return sample_gold(
        ErRun(settings=settings),
        promoted.alias_snapshot_id,
        first=parse_day(first),
        last=parse_day(last),
        first_sheet=Path(first_sheet),
        sheet=Path(sheet),
        key=Path(key),
        lookup=Path(lookup) if lookup else None,
    )


def status_task() -> dict[str, Any]:
    """The promoted alias snapshot, the published match version and the newest publication."""
    with connect(autocommit=True) as connection:
        promoted = registry.promoted_alias_snapshot(connection)
        version = registry.published_match_version(connection)
        publication = registry.latest_publication(connection)
    return {
        "alias_snapshot": None
        if promoted is None
        else {
            "alias_snapshot_id": promoted.alias_snapshot_id,
            "sec_snapshot_date": promoted.sec_snapshot_date,
            "rows": promoted.alias_rows,
            "companies": promoted.company_count,
            "ambiguous_rows": promoted.ambiguous_rows,
            "curated_left_out": promoted.curated_left_out,
            "counts": dict(promoted.counts),
            "promoted_at": promoted.promoted_at,
        },
        "match_version": version,
        "publication": None
        if publication is None
        else {
            "match_version": publication.match_version,
            "bridge_revision": publication.bridge_revision,
            "run_kind": publication.run_kind,
            "decided_unit": publication.decided_unit,
            "read_through_version_id": publication.read_through_version_id,
            "strings_added": publication.strings_added,
            "decisions": dict(publication.decisions),
            "published_at": publication.published_at,
        },
    }
