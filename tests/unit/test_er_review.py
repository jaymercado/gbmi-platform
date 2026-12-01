"""The review round trip without a stack: the file of an export and the checks of an import
(week 4 plan 3.3 and WP-08 step 3). A made-up queue file stands for each check.
"""

from __future__ import annotations

import csv
import io
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from clickhouse_connect.driver.client import Client

from gbmi.er import cascade, review, seeds
from gbmi.er.cascade import AliasEntry, Dictionary, Lists

DAY = date(2026, 11, 26)
VERSION = "m0123456789ab"
HEADER = ",".join(review.QUEUE_COLUMNS)
NVIDIA, REUTERS = 1045810, 1075124


def queue(
    tmp_path: Path, *lines: str, name: str = "review_queue_2026-11-26_m0123456789ab.csv"
) -> Path:
    """A queue file with the given rows; a row gives the string, the decision, the CIK, the note."""
    path = tmp_path / name
    rows = []
    for line in lines:
        norm, decision, cik, note = [*line.split("|"), "", "", ""][:4]
        cells = dict.fromkeys(review.QUEUE_COLUMNS, "")
        cells.update(
            org_string_norm=norm, org_string=norm.title(), decision="needs_review",
            review_decision=decision, review_cik=cik, note=note,
        )  # fmt: skip
        rows.append(cells)
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=review.QUEUE_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    path.write_text(stream.getvalue(), encoding="utf-8")
    return path


def seed_folder(tmp_path: Path, *rows: str) -> Path:
    folder = tmp_path / "seeds"
    folder.mkdir(exist_ok=True)
    (folder / seeds.OVERRIDE_FILE).write_text(
        "\n".join([",".join(seeds.OVERRIDE_COLUMNS), *rows]) + "\n", encoding="utf-8"
    )
    return folder


# --- export ---------------------------------------------------------------------------------


def test_a_file_name_holds_the_day_and_the_match_version_and_no_clock_time() -> None:
    assert (
        review.queue_file_name(review.REVIEW_QUEUE, DAY, VERSION)
        == "review_queue_2026-11-26_m0123456789ab.csv"
    )
    assert review.queue_file_name(review.UNMATCHED_QUEUE, DAY, VERSION).startswith("unmatched_")
    with pytest.raises(ValueError, match="a queue file is one of"):
        review.queue_file_name("other", DAY, VERSION)


def test_the_counts_cover_thirty_days_which_end_on_the_day_of_the_export() -> None:
    first, last = review.window(DAY)

    assert (first, last) == (date(2026, 10, 28), DAY)
    assert (last - first).days + 1 == review.WINDOW_DAYS == 30


def test_the_best_candidate_is_the_first_entry_of_the_evidence() -> None:
    evidence = (
        '[{"alias":"reuters","alias_type":"curated","cik":1075124,"score":100.0},'
        '{"alias":"reuter","alias_type":"sec_name_base","cik":7,"score":93.1}]'
    )

    assert review.first_candidate(evidence) == {
        "alias": "reuters",
        "alias_type": "curated",
        "cik": REUTERS,
        "score": 100.0,
    }
    assert review.first_candidate(None) is None
    assert review.first_candidate("") is None
    assert review.first_candidate("not json") is None
    assert review.first_candidate("[]") is None


class Warehouse:
    """A stand-in for the client: the answer of each of the three queries of an export."""

    def __init__(self, decisions: list[tuple[Any, ...]]) -> None:
        self.decisions = decisions
        self.queries: list[tuple[str, dict[str, Any]]] = []

    @property
    def client(self) -> Client:
        return cast(Client, self)

    def query(self, statement: str, parameters: dict[str, Any] | None = None) -> Any:
        self.queries.append((statement, parameters or {}))
        if "er_org_match_review" in statement:
            return SimpleNamespace(result_rows=self.decisions)
        if "fct_news_document" in statement:
            return SimpleNamespace(
                result_rows=[
                    ("id-reuters", "Newest story", "2026-11-25 08:45:00"),
                    ("id-reuters", "Older story", "2026-11-25 08:00:00"),
                ]
            )
        assert "dim_company" in statement
        return SimpleNamespace(result_rows=[(REUTERS, "THOMSON REUTERS CORP /CAN/")])


def test_a_queue_row_shows_the_candidate_the_counts_and_the_titles() -> None:
    evidence = '[{"alias":"reuters","alias_type":"curated","cik":1075124,"score":100.0}]'
    warehouse = Warehouse(
        [
            ("id-reuters", "reuters", "Reuters", "exact", 100.0, "reuters", evidence, 7, 5),
            (
                "id-acme",
                "acme holding",
                "Acme Holding",
                "fuzzy",
                93.456,
                "acme holdings",
                None,
                None,
                None,
            ),
        ]
    )

    rows = review.queue_rows(
        warehouse.client,
        match_version=VERSION,
        decision="needs_review",
        first=date(2026, 10, 28),
        last=DAY,
        limit=200,
    )
    titles = review.titles_of(
        warehouse.client, [row.org_string_id for row in rows], *review.window(DAY)
    )
    names = review.company_names(warehouse.client, [REUTERS])
    lines = list(csv.DictReader(io.StringIO(review.queue_text(rows, titles, names))))

    assert warehouse.queries[0][1] == {
        "version": VERSION,
        "decision": "needs_review",
        "first": date(2026, 10, 28),
        "last": DAY,
        "limit": 200,
    }
    assert warehouse.queries[1][1]["ids"] == ["id-reuters", "id-acme"]
    assert (warehouse.queries[1][1]["mentions"], warehouse.queries[1][1]["titles"]) == (40, 5)
    assert lines[0] == {
        "org_string_norm": "reuters",
        "org_string": "Reuters",
        "decision": "needs_review",
        "method": "exact",
        "candidate_cik": str(REUTERS),
        "candidate_name": "THOMSON REUTERS CORP /CAN/",
        "candidate_alias": "reuters",
        "score": "100.00",
        "mentions": "7",
        "documents": "5",
        "title_1": "Newest story",
        "title_2": "Older story",
        "title_3": "",
        "title_4": "",
        "title_5": "",
        "review_decision": "",
        "review_cik": "",
        "note": "",
    }
    # A string without a mention and without evidence: the alias and the score of the decision.
    assert (lines[1]["candidate_cik"], lines[1]["candidate_alias"], lines[1]["score"]) == (
        "",
        "acme holdings",
        "93.46",
    )
    assert (lines[1]["mentions"], lines[1]["documents"], lines[1]["title_1"]) == ("0", "0", "")


def test_an_export_without_a_string_asks_for_no_title_and_no_name() -> None:
    warehouse = Warehouse([])

    assert review.titles_of(warehouse.client, [], *review.window(DAY)) == {}
    assert review.company_names(warehouse.client, []) == {}
    assert warehouse.queries == []
    assert review.queue_text([], {}, {}) == HEADER + "\n"


def test_the_two_statements_read_the_review_table_and_the_marts() -> None:
    queue_sql, titles_sql = review.queue_statement(), review.titles_statement()

    assert "FROM `lake`.`er_org_match_review` AS decisions" in queue_sql
    assert (
        "ORDER BY counts.mentions DESC, counts.documents DESC, decisions.org_string_norm ASC"
        in (queue_sql)
    )
    # The mentions of the chosen strings are the right side of the join, and are bounded.
    assert "FROM marts.fct_news_document AS documents INNER JOIN (SELECT" in titles_sql
    assert "LIMIT %(mentions)s BY org_string_id) AS chosen" in titles_sql
    assert titles_sql.endswith("LIMIT %(titles)s BY chosen.org_string_id")


# --- import ---------------------------------------------------------------------------------


def test_a_row_without_a_decision_is_no_part_of_an_import(tmp_path: Path) -> None:
    path = queue(tmp_path, "reuters|accept|1075124|the agency", "acme holding||", "shell|reject||")

    decided, problems = review.read_decisions(path)

    assert problems == []
    assert [
        (row.org_string_norm, row.decision, row.cik, row.note, row.line) for row in decided
    ] == [
        ("reuters", "accept", REUTERS, "the agency", 2),
        ("shell", "reject", None, "", 4),
    ]


@pytest.mark.parametrize(
    ("line", "problem"),
    [
        ("reuters|maybe|1075124", "line 2: the decision is accept or reject, not 'maybe'"),
        ("reuters|accept|", "line 2: an accepted string names a CIK, digits only"),
        ("reuters|accept|CIK1075124", "line 2: an accepted string names a CIK, digits only"),
        ("reuters|reject|1075124", "line 2: a rejected string names no CIK"),
        ("reuters||1075124", "line 2: a CIK without a decision"),
        ("Reuters|accept|1075124", "line 2: 'Reuters' is not a string in the normal form"),
        ("|accept|1075124", "line 2: '' is not a string in the normal form"),
    ],
)
def test_a_row_which_breaks_a_rule_is_named_with_its_line(
    tmp_path: Path, line: str, problem: str
) -> None:
    decided, problems = review.read_decisions(queue(tmp_path, line))

    assert (decided, problems) == ([], [problem])


def test_two_decisions_for_one_string_in_one_file_are_a_problem(tmp_path: Path) -> None:
    path = queue(tmp_path, "reuters|accept|1075124", "nvidia|accept|1045810", "reuters|reject|")

    _, problems = review.read_decisions(path)

    assert problems == ["lines 2, 4: 'reuters' has more than one decision"]


def test_a_file_without_the_review_columns_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "other.csv"
    path.write_text("org_string_norm,decision\nreuters,needs_review\n", encoding="utf-8")

    with pytest.raises(review.ReviewError, match="no column note, review_cik, review_decision"):
        review.read_decisions(path)
    with pytest.raises(review.ReviewError, match="cannot be read"):
        review.read_decisions(tmp_path / "missing.csv")


def test_an_unknown_string_and_a_cik_outside_the_universe_are_problems(tmp_path: Path) -> None:
    decided, _ = review.read_decisions(
        queue(tmp_path, "reuters|accept|1075124", "acme holding|accept|42", "ghost|reject|")
    )

    problems = review.check_decisions(
        decided, known={"reuters", "acme holding"}, universe=frozenset({REUTERS, NVIDIA})
    )

    assert problems == [
        "line 3: the CIK 42 is no company of the promoted alias snapshot",
        "line 4: 'ghost' has no decision in the published match version",
    ]
    assert (
        review.check_decisions(decided[:1], known={"reuters"}, universe=frozenset({REUTERS})) == []
    )


def test_the_decisions_are_appended_in_the_order_of_the_strings(tmp_path: Path) -> None:
    folder = seed_folder(tmp_path)
    path = queue(
        tmp_path, "shell|reject||a common word", "reuters|accept|1075124|the agency, as a company"
    )
    decided, _ = review.read_decisions(path)

    added = review.append_overrides(folder, decided, reviewed_on=DAY, queue_file=path.name)

    assert added == 2
    assert (folder / seeds.OVERRIDE_FILE).read_text(encoding="utf-8").splitlines() == [
        "org_string_norm,decision,cik,reviewed_on,queue_file,note",
        f'reuters,accept,1075124,2026-11-26,{path.name},"the agency, as a company"',
        f"shell,reject,,2026-11-26,{path.name},a common word",
    ]
    # The readers of the seed accept the file, and the newest row of a string is in force.
    assert [row.org_string_norm for row in seeds.read_overrides(folder)] == ["reuters", "shell"]


def test_a_second_import_of_one_file_adds_no_row(tmp_path: Path) -> None:
    folder = seed_folder(tmp_path)
    path = queue(tmp_path, "reuters|accept|1075124", "shell|reject|")
    decided, _ = review.read_decisions(path)
    review.append_overrides(folder, decided, reviewed_on=DAY, queue_file=path.name)
    before = (folder / seeds.OVERRIDE_FILE).read_text(encoding="utf-8")

    again = review.append_overrides(
        folder, decided, reviewed_on=date(2026, 12, 2), queue_file=path.name
    )

    assert again == 0
    assert (folder / seeds.OVERRIDE_FILE).read_text(encoding="utf-8") == before


def test_a_later_round_adds_a_row_and_the_older_row_stays(tmp_path: Path) -> None:
    folder = seed_folder(
        tmp_path, "reuters,reject,,2026-11-20,review_queue_2026-11-20_m000000000001.csv,"
    )
    path = queue(tmp_path, "reuters|accept|1075124")
    decided, _ = review.read_decisions(path)

    added = review.append_overrides(folder, decided, reviewed_on=DAY, queue_file=path.name)

    history = seeds.read_overrides(folder)
    assert added == 1
    assert [(row.decision, row.cik) for row in history] == [("reject", None), ("accept", REUTERS)]
    assert seeds.latest_overrides(history)["reuters"].decision == "accept"


def test_a_seed_which_the_readers_refuse_stops_the_import(tmp_path: Path) -> None:
    folder = seed_folder(tmp_path, "reuters,perhaps,,2026-11-20,old.csv,")
    decided, _ = review.read_decisions(queue(tmp_path, "shell|reject|"))

    with pytest.raises(review.ReviewError, match="decision is one of"):
        review.append_overrides(folder, decided, reviewed_on=DAY, queue_file="new.csv")


# --- the cascade reads the newest row ---------------------------------------------------------


def test_the_latest_row_of_a_string_wins_in_the_cascade(tmp_path: Path) -> None:
    folder = seed_folder(
        tmp_path,
        "reuters,reject,,2026-11-20,review_queue_2026-11-20_m000000000001.csv,",
        "reuters,accept,1075124,2026-11-26,review_queue_2026-11-26_m0123456789ab.csv,",
        "nvidia,accept,1045810,2026-11-20,review_queue_2026-11-20_m000000000001.csv,",
        "nvidia,reject,,2026-11-26,review_queue_2026-11-26_m0123456789ab.csv,",
    )
    dictionary = Dictionary(
        [
            AliasEntry("reuters", REUTERS, "curated", "brand", ("marked_in_seed",)),
            AliasEntry("nvidia", NVIDIA, "curated", "short_name"),
        ]
    )
    lists = Lists(overrides=seeds.latest_overrides(seeds.read_overrides(folder)))

    accepted = cascade.decide_exact("reuters", dictionary, lists)
    rejected = cascade.decide_exact("nvidia", dictionary, lists)

    assert accepted is not None and rejected is not None
    assert (accepted.decision, accepted.method, accepted.cik) == (
        cascade.ACCEPTED_OVERRIDE,
        cascade.OVERRIDE,
        REUTERS,
    )
    assert (rejected.decision, rejected.method, rejected.cik) == (
        cascade.REJECTED_OVERRIDE,
        cascade.OVERRIDE,
        None,
    )
