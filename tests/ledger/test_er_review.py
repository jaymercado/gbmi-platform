"""The import of a review round on a lake and a database (week 4 plan 3.3 and WP-08).

The fixture ``world`` of ``test_er_resolve`` gives a stack with six companies, the seed lists
and one hour of news strings. A first run publishes a match version in which the name of the
news agency waits for a review.
"""

from __future__ import annotations

import csv
import io
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from gbmi.cli import app
from gbmi.er import review, seeds
from gbmi.er.tasks import build_aliases_task, import_decisions_task, resolve_task
from gbmi.ops import er as registry
from tests.ledger.test_er_resolve import (  # noqa: F401 (world is a fixture)
    MONDAY,
    REUTERS,
    TUESDAY,
    by_string,
    world,
)

runner = CliRunner()
QUEUE = "review_queue_2026-12-01_{version}.csv"


def filled(folder: Path, version: str, *lines: tuple[str, str, str]) -> Path:
    """A queue file of the version with the given strings, decisions and CIKs."""
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=review.QUEUE_COLUMNS, lineterminator="\n")
    writer.writeheader()
    for norm, decision, cik in lines:
        row = dict.fromkeys(review.QUEUE_COLUMNS, "")
        row.update(org_string_norm=norm, review_decision=decision, review_cik=cik)
        writer.writerow(row)
    path = folder / QUEUE.format(version=version)
    path.write_text(stream.getvalue(), encoding="utf-8")
    return path


@pytest.fixture
def published(world: dict[str, Any]) -> str:  # noqa: F811 (the fixture of the same name)
    build_aliases_task(promote=True)
    version = str(resolve_task(as_of=MONDAY)["match_version"])
    assert by_string(version)["reuters"]["decision"] == "needs_review"
    return version


def test_an_import_reaches_the_bridge_through_the_seed_and_a_new_match_version(
    world: dict[str, Any],  # noqa: F811
    published: str,
    tmp_path: Path,
) -> None:
    path = filled(
        tmp_path,
        published,
        ("reuters", "accept", str(REUTERS)),
        ("parish council", "reject", ""),
        ("mattel", "", ""),
    )

    summary = import_decisions_task(str(path), reviewed_on="2026-12-01")
    again = import_decisions_task(str(path), reviewed_on="2026-12-02")

    assert {name: summary[name] for name in ("decisions", "accepted", "rejected", "added")} == {
        "decisions": 2,
        "accepted": 1,
        "rejected": 1,
        "added": 2,
    }
    assert (again["added"], again["already_in_the_seed"]) == (0, 2)
    assert again["override_digest"] == summary["override_digest"]
    history = seeds.read_overrides(world["folder"])
    assert [(row.org_string_norm, row.decision, row.cik, row.queue_file) for row in history] == [
        ("parish council", "reject", None, path.name),
        ("reuters", "accept", REUTERS, path.name),
    ]
    assert {str(row.reviewed_on) for row in history} == {"2026-12-01"}

    # The next run finds new inputs: a new version decides every string again.
    second = resolve_task(as_of=TUESDAY)

    assert second["match_version"] != published
    decided = by_string(str(second["match_version"]))
    assert (decided["reuters"]["decision"], decided["reuters"]["cik"]) == (
        "accepted_override",
        REUTERS,
    )
    assert (decided["parish council"]["decision"], decided["parish council"]["cik"]) == (
        "rejected_override",
        None,
    )
    states = dict(
        world["connection"]
        .execute("SELECT match_version, state FROM ops.er_match_version")
        .fetchall()
    )
    assert states == {published: "retired", second["match_version"]: "published"}
    # Each of the two imports is one recorded run.
    runs = (
        world["connection"]
        .execute(
            "SELECT status, row_count FROM ops.pipeline_run "
            "WHERE entry_point = 'er.import_decisions' ORDER BY pipeline_run_id"
        )
        .fetchall()
    )
    assert runs == [("success", 2), ("success", 0)]


def test_a_file_with_one_bad_row_changes_nothing_and_names_the_row(
    world: dict[str, Any],  # noqa: F811
    published: str,
    tmp_path: Path,
) -> None:
    before = (world["folder"] / seeds.OVERRIDE_FILE).read_text(encoding="utf-8")
    path = filled(
        tmp_path,
        published,
        ("reuters", "accept", str(REUTERS)),
        ("ghost corp", "reject", ""),
        ("mattel", "accept", "4242"),
        ("shell", "perhaps", ""),
    )

    with pytest.raises(review.ReviewError) as refused:
        import_decisions_task(str(path))

    message = str(refused.value)
    assert message.startswith(f"{path.name}: nothing was imported. ")
    assert "line 5: the decision is accept or reject, not 'perhaps'" in message
    assert "line 3: 'ghost corp' has no decision in the published match version" in message
    assert "line 4: the CIK 4242 is no company of the promoted alias snapshot" in message
    assert (world["folder"] / seeds.OVERRIDE_FILE).read_text(encoding="utf-8") == before
    failed = (
        world["connection"]
        .execute("SELECT status FROM ops.pipeline_run WHERE entry_point = 'er.import_decisions'")
        .fetchall()
    )
    assert failed == [("failed",)]


def test_an_import_needs_a_published_match_version(
    world: dict[str, Any],  # noqa: F811
    tmp_path: Path,
) -> None:
    path = filled(tmp_path, "m000000000000", ("reuters", "accept", str(REUTERS)))

    with pytest.raises(review.ReviewError, match="no match version is published"):
        import_decisions_task(str(path))


def test_the_command_reports_the_import_and_a_refused_file(
    world: dict[str, Any],  # noqa: F811
    published: str,
    tmp_path: Path,
) -> None:
    good = filled(tmp_path, published, ("reuters", "accept", str(REUTERS)))

    done = runner.invoke(app, ["er", "import-decisions", str(good), "--reviewed-on", "2026-12-01"])

    assert done.exit_code == 0, done.output
    assert '"added": 1' in done.output

    (tmp_path / "bad").mkdir()
    bad = filled(tmp_path / "bad", published, ("reuters", "reject", str(REUTERS)))
    refused = runner.invoke(app, ["er", "import-decisions", str(bad)])

    assert refused.exit_code == 1
    assert "nothing was imported" in refused.output
    assert "a rejected string names no CIK" in refused.output
    assert registry.published_match_version(world["connection"]) == published
