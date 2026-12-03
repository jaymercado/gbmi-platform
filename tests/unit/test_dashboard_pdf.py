"""benchmarks/p3_host/dashboard_pdf.py: one PDF file of each dashboard (week 4 plan, WP-15
step 7). The tests give the script a stand-in for the Metabase client."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

from monitoring.metabase.dashboards import DASHBOARDS

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "dashboard_pdf", REPO / "benchmarks" / "p3_host" / "dashboard_pdf.py"
)
assert SPEC is not None and SPEC.loader is not None
dashboard_pdf = importlib.util.module_from_spec(SPEC)
sys.modules["dashboard_pdf"] = dashboard_pdf
SPEC.loader.exec_module(dashboard_pdf)

PDF = b"%PDF-1.7 the bytes of a file"
NAMES = [
    "watchlist-news-filings-and-financials.pdf",
    "industry-news-and-events.pdf",
    "pipeline-health.pdf",
]


class Answer:
    def __init__(self, status_code: int, content: bytes) -> None:
        self.status_code = status_code
        self.content = content


class Http:
    def __init__(self, answers: dict[int, Answer]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, float]] = []

    def post(self, path: str, timeout: float) -> Answer:
        self.calls.append((path, timeout))
        return self.answers[int(path.split("/")[3])]


class Client:
    """A stand-in for the Metabase client: the dashboards have the ids 1, 2 and 3."""

    def __init__(self, answers: dict[int, Answer], missing: str | None = None) -> None:
        self._http = Http(answers)
        self.missing = missing
        self.ids = {board.name: number for number, board in enumerate(DASHBOARDS, start=1)}

    def wait_until_healthy(self) -> None:
        return None

    def set_up_and_log_in(self) -> None:
        return None

    def find_dashboard(self, name: str) -> int | None:
        return None if name == self.missing else self.ids[name]


def run(
    client: Client,
    folder: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *options: str,
) -> tuple[int, dict[str, list[dict[str, object]]]]:
    monkeypatch.setattr(dashboard_pdf, "MetabaseClient", lambda: client)
    monkeypatch.setattr(sys, "argv", ["dashboard_pdf", "--out-dir", str(folder), *options])
    code = dashboard_pdf.main()
    return code, json.loads(capsys.readouterr().out)


def test_the_name_of_a_file_has_small_letters_digits_and_hyphens() -> None:
    assert [dashboard_pdf.file_name(board.name) for board in DASHBOARDS] == NAMES


def test_each_dashboard_gets_one_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = Client({number: Answer(200, PDF + bytes([number])) for number in (1, 2, 3)})

    code, printed = run(client, tmp_path / "out", monkeypatch, capsys, "--seconds", "45")

    assert code == 0
    assert printed["problems"] == []
    assert [entry["file"] for entry in printed["files"]] == NAMES
    assert [entry["bytes"] for entry in printed["files"]] == [len(PDF) + 1] * 3
    assert sorted(path.name for path in (tmp_path / "out").iterdir()) == sorted(NAMES)
    assert (tmp_path / "out" / NAMES[1]).read_bytes() == PDF + bytes([2])
    assert client._http.calls == [(f"/api/dashboard/{number}/pdf", 45.0) for number in (1, 2, 3)]


def test_an_answer_which_is_no_pdf_file_is_a_problem_and_writes_no_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = Client(
        {1: Answer(200, b"<html>sign in</html>"), 2: Answer(500, b"no memory"), 3: Answer(200, PDF)}
    )

    code, printed = run(client, tmp_path, monkeypatch, capsys)

    assert code == 1
    assert [path.name for path in tmp_path.iterdir()] == [NAMES[2]]
    assert [entry.get("file") for entry in printed["files"]] == [None, None, NAMES[2]]
    assert len(printed["problems"]) == 2
    assert "HTTP 200" in str(printed["problems"][0])
    assert "HTTP 500" in str(printed["problems"][1])


def test_a_dashboard_which_does_not_exist_is_a_problem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = Client({number: Answer(200, PDF) for number in (1, 2, 3)}, missing="Pipeline health")

    code, printed = run(client, tmp_path, monkeypatch, capsys)

    assert code == 1
    assert len(printed["files"]) == 2
    assert printed["problems"] == ["the dashboard 'Pipeline health' does not exist"]
    assert [path for path, _ in client._http.calls] == [
        "/api/dashboard/1/pdf",
        "/api/dashboard/2/pdf",
    ]
