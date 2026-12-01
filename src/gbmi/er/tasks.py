"""Task entry points of entity resolution (blueprint 8.1; week 4 plan 3.3).

A command of the command line and a task of a DAG call one function of this module. Each
function reads the settings, does one step inside a run record and returns built-in types.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from gbmi.config import get_settings
from gbmi.core.clock import parse_day, resolve_as_of, utc_now
from gbmi.er.aliases import build_snapshot
from gbmi.er.gold import GoldError, sample_gold
from gbmi.er.lake import SOURCE, ErRun
from gbmi.er.resolve import check_published, evaluate_version, resolve
from gbmi.er.review import export_queue, import_decisions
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


def resolve_task(
    as_of: str | None = None,
    max_units: int | None = None,
    run_id: str | None = None,
    max_strings: int | None = None,
) -> dict[str, Any]:
    """One run of entity resolution: decide the new strings, or a whole new match version."""
    settings = get_settings()
    moment = resolve_as_of(as_of)
    run = ErRun(settings=settings, run_id=run_id)
    with (
        connect(autocommit=True) as connection,
        recorded_run(connection, f"{SOURCE}.resolve", as_of=moment, run_id=run_id) as record,
    ):
        summary = resolve(
            run,
            connection,
            Path(settings.er_seeds_dir),
            threshold=settings.er_review_threshold,
            max_units=max_units or settings.er_max_units,
            max_strings=max_strings or settings.er_max_strings,
            as_of=moment,
        )
        record.row_count = summary.get("strings_added", 0)
        record.detail = summary
        return summary


def evaluate_task(run_id: str | None = None) -> dict[str, Any]:
    """Evaluate the match version of the inputs of the stack on the gold set."""
    settings = get_settings()
    run = ErRun(settings=settings, run_id=run_id)
    with (
        connect(autocommit=True) as connection,
        recorded_run(connection, f"{SOURCE}.evaluate", run_id=run_id) as record,
    ):
        summary = evaluate_version(
            run, connection, Path(settings.er_seeds_dir), threshold=settings.er_review_threshold
        )
        record.row_count = len(summary["evaluation"])
        record.detail = summary
        return summary


def export_queue_task(
    top: int = 200,
    as_of: str | None = None,
    out_dir: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Write the two queue files of a review round for the published match version.

    ``as_of`` is the last UTC day of the 30 days of news behind the counts; without a value,
    the day of the real clock. Without ``out_dir`` the files go below the artifacts folder of
    the stack.
    """
    from gbmi.warehouse.client import connect as connect_warehouse

    settings = get_settings()
    day = parse_day(as_of) if as_of else utc_now().date()
    run = ErRun(settings=settings, run_id=run_id)
    with (
        connect(autocommit=True) as connection,
        recorded_run(connection, f"{SOURCE}.export_queue", run_id=run_id) as record,
    ):
        client = connect_warehouse(settings=settings)
        try:
            summary = export_queue(
                run,
                connection,
                client,
                top=top,
                as_of=day,
                out_dir=Path(out_dir) if out_dir else None,
            )
        finally:
            client.close()
        record.row_count = sum(entry["rows"] for entry in summary["files"])
        record.detail = summary
        return summary


def import_decisions_task(
    path: str, reviewed_on: str | None = None, run_id: str | None = None
) -> dict[str, Any]:
    """Check a filled queue file and append its decisions to the override seed of the stack."""
    settings = get_settings()
    day = parse_day(reviewed_on) if reviewed_on else utc_now().date()
    run = ErRun(settings=settings, run_id=run_id)
    with (
        connect(autocommit=True) as connection,
        recorded_run(connection, f"{SOURCE}.import_decisions", run_id=run_id) as record,
    ):
        summary = import_decisions(
            run, connection, Path(path), Path(settings.er_seeds_dir), reviewed_on=day
        )
        record.row_count = summary["added"]
        record.detail = summary
        return summary


def status_task(check: bool = False) -> dict[str, Any]:
    """The promoted alias snapshot, the published match version and the newest publication.

    ``check`` also reads the lake: the strings of the news without a decision and with two.
    """
    settings = get_settings()
    with connect(autocommit=True) as connection:
        promoted = registry.promoted_alias_snapshot(connection)
        version = registry.published_match_version(connection)
        publication = registry.latest_publication(connection)
        checked = check_published(ErRun(settings=settings), connection) if check else None
    return {
        **({"check": checked} if checked is not None else {}),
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
