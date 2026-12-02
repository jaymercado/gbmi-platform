"""The commands which the backfill drill reads and writes with (week 4 plan 3.3 and WP-10
step 8): the day builds of a range, the builds of the mart partitions of a range, and a result
file below the artifacts folder."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from typer.testing import CliRunner

from gbmi.cli import app
from gbmi.ledger.db import connect
from gbmi.ops.partitions import PartitionVersion, newest_day_versions, record_versions
from gbmi.ops.watermarks import PlannedBuild, plan_builds, record_built

runner = CliRunner()
TABLES = ["gdelt_event", "gdelt_mention", "gdelt_gkg_doc", "gdelt_gkg_org"]
NOV_30, DEC_01 = date(2026, 11, 30), date(2026, 12, 1)


def version(table: str, day: date, rows: int, hour: int | None = None) -> PartitionVersion:
    return PartitionVersion(
        feed="gkg" if "gkg" in table else "export",
        table_name=table,
        slot_date=day,
        slot_hour=hour,
        committed_rows=rows,
        file_count=1,
        fileset_hash="f" * 32,
        content_digest=f"{rows:016x}",
        pipeline_version="test",
    )


def test_the_day_builds_of_a_range_show_which_day_is_built(stack: str) -> None:
    with connect(stack, autocommit=True) as connection:
        record_versions(
            connection,
            [
                *(version(table, NOV_30, 10) for table in TABLES),
                # A second day build of one table: the newest version counts.
                version("gdelt_event", NOV_30, 12),
                # On 1 December one table has an hour build only, and one table has no build.
                *(version(table, DEC_01, 7) for table in TABLES[:2]),
                version("gdelt_gkg_doc", DEC_01, 3, hour=8),
            ],
            source="gdelt",
        )
        # A version of another source is no build of a GDELT table.
        record_versions(connection, [version("gdelt_gkg_org", DEC_01, 9)], source="other")
        found = newest_day_versions(
            connection, source="gdelt", tables=TABLES, first=NOV_30, last=DEC_01
        )

    result = runner.invoke(app, ["silver", "days", "--from", "2026-11-30", "--to", "2026-12-01"])

    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert (shown["from"], shown["to"], shown["tables"]) == ("2026-11-30", "2026-12-01", TABLES)
    first, second = shown["days"]
    assert (first["day"], first["built"]) == ("2026-11-30", True)
    assert {name: entry["rows"] for name, entry in first["tables"].items()} == {
        "gdelt_event": 12,
        "gdelt_mention": 10,
        "gdelt_gkg_doc": 10,
        "gdelt_gkg_org": 10,
    }
    assert first["tables"]["gdelt_event"]["content_digest"] == f"{12:016x}"
    assert (second["day"], second["built"]) == ("2026-12-01", False)
    assert {name: entry is not None for name, entry in second["tables"].items()} == {
        "gdelt_event": True,
        "gdelt_mention": True,
        "gdelt_gkg_doc": False,
        "gdelt_gkg_org": False,
    }
    assert found[NOV_30]["gdelt_event"]["rows"] == 12 and "gdelt_gkg_doc" not in found[DEC_01]


def test_a_range_which_ends_before_it_starts_is_refused(stack: str) -> None:
    for command in (["silver", "days"], ["marts", "builds"]):
        result = runner.invoke(app, [*command, "--from", "2026-12-02", "--to", "2026-12-01"])

        assert result.exit_code == 1
        assert f"gbmi {' '.join(command)}: the range ends before it starts" in result.output


def test_the_builds_of_a_range_list_each_partition_with_its_newest_builds(stack: str) -> None:
    def planned(model: str, partition: str, run_id: str) -> PlannedBuild:
        return PlannedBuild(
            model=model,
            partition_id=partition,
            run_mode="hourly",
            reason="named",
            pipeline_version="test",
            run_id=run_id,
        )

    with connect(stack, autocommit=True) as connection:
        first, second, _third, other = plan_builds(
            connection,
            [
                planned("fct_news_document", "2026-12-01", "run-1"),
                planned("fct_news_document", "2026-12-01", "run-2"),
                planned("fct_news_document", "2026-12-01", "run-3"),
                planned("fct_company_news_daily", "202612", "run-1"),
            ],
        )
        record_built(connection, first, row_count=5, content_digest="d1")
        record_built(connection, second, row_count=5, content_digest="d1")
        record_built(connection, other, row_count=2, content_digest="d2")

    result = runner.invoke(
        app, ["marts", "builds", "--from", "2026-11-30", "--to", "2026-12-01", "--limit", "2"]
    )

    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    builds = {
        (entry["model"], entry["partition"]): entry["builds"] for entry in shown["partitions"]
    }
    # Two days of each fact, and two months of the events mart and of each aggregate.
    assert len(builds) == 2 * 2 + 4 * 2
    assert {key for key in builds if key[0] == "fct_gdelt_event_daily"} == {
        ("fct_gdelt_event_daily", "202611"),
        ("fct_gdelt_event_daily", "202612"),
    }
    # The newest builds of the partition, the oldest first: the limit leaves the first out.
    newest = builds[("fct_news_document", "2026-12-01")]
    assert [(build["run_id"], build["status"]) for build in newest] == [
        ("run-2", "built"),
        ("run-3", "planned"),
    ]
    assert (newest[0]["row_count"], newest[0]["content_digest"]) == (5, "d1")
    assert (newest[1]["row_count"], newest[1]["content_digest"]) == (None, None)
    assert builds[("fct_news_document", "2026-11-30")] == []
    (aggregate,) = builds[("fct_company_news_daily", "202612")]
    assert (aggregate["mart_build_id"], aggregate["content_digest"]) == (other, "d2")
    assert set(aggregate) == {
        "mart_build_id",
        "status",
        "run_id",
        "run_mode",
        "reason",
        "row_count",
        "content_digest",
        "silver_tables",
        "silver_partition_version_id",
        "match_version",
        "bridge_revision",
    }


def test_a_result_file_goes_below_the_artifacts_folder(stack: str, tmp_path: Path) -> None:
    summary = json.dumps({"drill": "DR1", "phase": "assert"})

    result = runner.invoke(app, ["artifacts", "put", "drills/dr1_assert.json"], input=summary)

    assert result.exit_code == 0, result.output
    stored = tmp_path / "artifacts" / "drills" / "dr1_assert.json"
    assert json.loads(result.stdout) == {
        "location": f"file://{tmp_path}/artifacts/drills/dr1_assert.json",
        "bytes": len(summary),
    }
    assert stored.read_text(encoding="utf-8") == summary


@pytest.mark.parametrize(
    "key", ["../outside.json", "/etc/passwd", "drills//x.json", ".hidden", "a b"]
)
def test_a_name_which_leaves_the_artifacts_folder_is_refused(
    stack: str, tmp_path: Path, key: str
) -> None:
    result = runner.invoke(app, ["artifacts", "put", "--", key], input="text")

    assert result.exit_code == 1
    assert "gbmi artifacts put: the name of a result file is a path below" in result.output
    assert not (tmp_path / "artifacts").exists()


def test_an_empty_input_is_no_result_file(stack: str, tmp_path: Path) -> None:
    result = runner.invoke(app, ["artifacts", "put", "drills/empty.json"], input="")

    assert result.exit_code == 1
    assert "gbmi artifacts put: standard input holds nothing to store" in result.output
    assert not (tmp_path / "artifacts").exists()
