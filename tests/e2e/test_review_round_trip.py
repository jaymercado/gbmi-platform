"""The review round trip on the demo stack (week 4 plan, WP-08 step 4 and WP-10 steps 3 and 5).

The module runs after ``test_news_marts.py``: the marts hold the mentions and the articles of
the recorded hour. One round: export the queue of the published match version; accept the name
of the news agency, which waits for a review, for the company which the queue names as the
candidate; import the file into the seed folder of the demo; one run of the DAG er_resolve finds
a new match version and decides every string again; one hourly run of marts_build; the bridge
holds the string.

The demo stack keeps its override seed between two runs of the demo (week 4 plan, change C49).
The first run of a stack imports the decision; a later run finds the decision in the seed and
the string no longer in the queue. Every assertion holds in both cases. The last test reads what
a second demo must not change: the match versions, the revisions of the bridge and the content
of the news marts.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.config import get_settings
from gbmi.er import review, seeds
from gbmi.er.lake import ErRun
from gbmi.er.resolve import version_rows
from gbmi.er.tasks import export_queue_task, import_decisions_task
from gbmi.ledger.db import connect as connect_ledger
from gbmi.ops.er import published_match_version
from gbmi.warehouse.client import connect
from gbmi.warehouse.marts import AGGREGATES, EVENTS, FACTS
from tests.e2e import fixture_counts as recorded
from tests.e2e.airflow import AirflowClient
from tests.e2e.conftest import MARTS_AS_OF, MARTS_DAG, MARTS_TIMEOUT
from tests.e2e.news_marts import DAY, rows

pytestmark = pytest.mark.e2e

#: The day after the recorded hour: the 30 days of the export hold the hour.
AS_OF = "2026-11-26"
AGENCY = "reuters"
REPOSITORY_SEEDS = Path(__file__).resolve().parents[2] / "dbt" / "seeds"


def read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def published() -> str:
    with connect_ledger(autocommit=True) as connection:
        version = published_match_version(connection)
    assert version is not None, "no match version is published: test_er did not run"
    return version


@pytest.fixture(scope="module")
def clickhouse() -> Client:
    return connect()


@pytest.fixture(scope="module")
def seed_folder() -> Path:
    """The seed folder of the demo stack: a copy inside the lake, not the folder of the checkout."""
    folder = Path(get_settings().er_seeds_dir)
    assert folder != REPOSITORY_SEEDS and (folder / seeds.OVERRIDE_FILE).is_file()
    return folder


@pytest.fixture(scope="module")
def exported(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The two queue files of the match version which is published when the module starts."""
    folder = tmp_path_factory.mktemp("queue")
    version = published()
    summary = export_queue_task(top=200, as_of=AS_OF, out_dir=str(folder))
    return {"folder": folder, "version": version, "summary": summary}


def test_the_export_writes_the_two_files_of_the_published_version(
    exported: dict[str, Any],
) -> None:
    summary, version = exported["summary"], exported["version"]
    names = [entry["file"] for entry in summary["files"]]

    assert summary["match_version"] == version
    assert (summary["first_day"], summary["last_day"]) == ("2026-10-28", AS_OF)
    assert names == [f"review_queue_{AS_OF}_{version}.csv", f"unmatched_{AS_OF}_{version}.csv"]
    for entry, decision in zip(summary["files"], ("needs_review", "unmatched"), strict=True):
        lines = read(exported["folder"] / entry["file"])
        assert len(lines) == entry["rows"]
        assert list(lines[0]) == list(review.QUEUE_COLUMNS)
        assert {line["decision"] for line in lines} == {decision}
        # The string with the most mentions stands first, and the review columns are empty.
        counts = [(int(line["mentions"]), int(line["documents"])) for line in lines]
        assert counts == sorted(counts, reverse=True)
        assert {(line["review_decision"], line["review_cik"], line["note"]) for line in lines} == {
            ("", "", "")
        }
        # The counts of the five largest strings equal the counts from the zip files.
        for line in lines[:5]:
            assert int(line["documents"]) == recorded.documents_naming(line["org_string_norm"])
            assert int(line["mentions"]) >= int(line["documents"]) > 0
            assert line["title_1"]
    assert summary["files"][1]["rows"] == 100


def test_a_decision_reaches_the_bridge_through_the_seed_and_a_new_match_version(
    exported: dict[str, Any], seed_folder: Path, clickhouse: Client
) -> None:
    path = exported["folder"] / exported["summary"]["files"][0]["file"]
    lines = read(path)
    waiting = next((line for line in lines if line["org_string_norm"] == AGENCY), None)

    if waiting is not None:
        # The first round of the stack: the queue names the company as the candidate.
        assert (waiting["method"], waiting["candidate_alias"]) == ("exact", AGENCY)
        assert waiting["candidate_name"].upper().startswith("THOMSON REUTERS")
        assert int(waiting["documents"]) == recorded.documents_naming(AGENCY) > 0
        waiting.update(
            review_decision="accept",
            review_cik=waiting["candidate_cik"],
            note="the news agency as a company of the universe",
        )
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=review.QUEUE_COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(lines)
        imported = import_decisions_task(str(path), reviewed_on=AS_OF)
        again = import_decisions_task(str(path), reviewed_on=AS_OF)

        assert (imported["decisions"], imported["added"]) == (1, 1)
        assert (again["added"], again["already_in_the_seed"]) == (0, 1)
    in_force = seeds.latest_overrides(seeds.read_overrides(seed_folder))
    assert AGENCY in in_force, "no run of the demo has imported the decision"
    cik = in_force[AGENCY].cik
    assert in_force[AGENCY].decision == "accept" and cik is not None

    # One run of entity resolution: the inputs with the override are a match version of their
    # own, which decides every string again and replaces the version before.
    airflow = AirflowClient()
    resolved = airflow.run("er_resolve", {"as_of": MARTS_AS_OF})
    run = airflow.xcom("er_resolve", resolved.run_id, "resolve")

    version = published()
    assert run["match_version"] == version
    with connect_ledger(autocommit=True) as connection:
        states = [
            state
            for (state,) in connection.execute(
                "SELECT state FROM ops.er_match_version ORDER BY created_at"
            ).fetchall()
        ]
        digest = connection.execute(
            "SELECT inputs ->> 'overrides' FROM ops.er_match_version WHERE match_version = %s",
            (version,),
        ).fetchone()
    assert states.count("published") == 1 and states.count("retired") >= 1
    assert digest == (seeds.override_digest(seeds.read_overrides(seed_folder)),)
    decisions = {
        row["org_string_norm"]: row
        for row in version_rows(
            ErRun(settings=get_settings()),
            version,
            ("org_string_norm", "decision", "method", "cik"),
        ).to_pylist()
    }
    assert (
        decisions[AGENCY]["decision"],
        decisions[AGENCY]["method"],
        decisions[AGENCY]["cik"],
    ) == ("accepted_override", "override", cik)
    assert len(decisions) > 100

    # One hourly run of the mart build: the bridge holds the string, and the company has its
    # articles.
    built = airflow.run(MARTS_DAG, {"mode": "hourly", "as_of": MARTS_AS_OF}, timeout=MARTS_TIMEOUT)
    planned = airflow.xcom(MARTS_DAG, built.run_id, "plan")

    assert planned["match_version"] == version
    assert {state for task, state in built.task_states.items() if task.startswith("dbt_news.")} == {
        "success"
    }
    assert rows(
        clickhouse,
        "SELECT cik, decision, method, match_version FROM marts.bridge_org_company "
        f"WHERE org_string_norm = '{AGENCY}'",
    ) == [(cik, "accepted_override", "override", version)]
    names = [
        name
        for (name,) in rows(
            clickhouse, f"SELECT org_string_norm FROM marts.bridge_org_company WHERE cik = {cik}"
        )
    ]
    assert rows(
        clickhouse,
        f"SELECT toString(date), documents, _match_version FROM marts.fct_company_news_daily "
        f"WHERE cik = {cik}",
    ) == [(DAY, recorded.documents_naming(*names), version)]


def test_a_string_with_a_decision_of_a_review_leaves_the_queue(tmp_path: Path) -> None:
    summary = export_queue_task(top=200, as_of=AS_OF, out_dir=str(tmp_path))

    lines = read(tmp_path / summary["files"][0]["file"])

    assert summary["match_version"] == published()
    assert AGENCY not in {line["org_string_norm"] for line in lines}
    assert {line["decision"] for line in lines} <= {"needs_review"}


def test_a_second_demo_adds_no_match_version_no_revision_and_no_other_content() -> None:
    # Week 4 plan, WP-10 step 5. The first demo of a stack publishes one version, imports the
    # decision and publishes the second version with the second revision of the bridge. A
    # later demo finds the override in the seed: no version and no revision are added. The
    # log of the mart builds keeps every build of every demo of the stack: a partition which
    # was built from one match version and one revision has one content digest.
    replaced = [*FACTS, EVENTS, *AGGREGATES, "bridge_org_company"]
    with connect_ledger(autocommit=True) as connection:
        versions = dict(
            connection.execute(
                "SELECT state, count(*) FROM ops.er_match_version GROUP BY state"
            ).fetchall()
        )
        revisions = connection.execute(
            "SELECT max(bridge_revision), count(DISTINCT bridge_revision) FROM ops.er_publication"
        ).fetchone()
        contents = connection.execute(
            "SELECT model, partition_id, coalesce(match_version, ''), count(*), "
            "count(DISTINCT content_digest), count(DISTINCT row_count) FROM ops.mart_build "
            "WHERE status = 'built' AND model = ANY(%s) GROUP BY 1, 2, 3",
            (replaced,),
        ).fetchall()

    assert versions == {"published": 1, "retired": 1}
    assert revisions == (2, 2)
    assert {row[0] for row in contents} == set(replaced)
    assert [row for row in contents if row[4:] != (1, 1)] == []
    # Each mart which reads the bridge was built twice or more under one match version: the
    # comparison is not empty. On a new stack the version is the first version of the demo,
    # which the daily run and the hourly runs read before the round.
    twice = {row[0] for row in contents if row[3] >= 2}
    assert twice >= {*AGGREGATES, "bridge_org_company"}
