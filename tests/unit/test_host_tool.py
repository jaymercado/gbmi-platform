"""The commands of tools/host.sh which start a long command on the AWS host (week 4 plan 3.3).

The real script runs with a stand-in ``aws``, which records each call and answers as Systems
Manager does: a command id, a status which changes from InProgress to its end, and the output.
The tests read what the script sends to the host and in which order the script asks.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
TOOL = REPO / "tools" / "host.sh"
RELEASE = '/opt/gbmi/releases/$(tr -d "[:space:]" < /opt/gbmi/DEPLOYED)'

AWS_STUB = """#!/bin/bash
printf '%s\\n' "$*" >> "$STUB_CALLS"
case "$1 $2" in
  "ec2 describe-instances") echo "i-0123456789abcdef0" ;;
  "ssm send-command") echo "command-1" ;;
  "ssm get-command-invocation")
    case "$*" in
      *"--query Status"*)
        status="$(head -n 1 "$STUB_STATUSES")"
        sed -i.bak 1d "$STUB_STATUSES"
        echo "${status:-Success}"
        ;;
      *StandardOutputContent*) echo "output of the host" ;;
      *StandardErrorContent*) echo "error output of the host" ;;
    esac
    ;;
  *) echo "unexpected call of aws: $*" >&2; exit 64 ;;
esac
"""
SLEEP_STUB = """#!/bin/bash
printf 'sleep %s\\n' "$*" >> "$STUB_CALLS"
"""


class Tool:
    def __init__(self, root: Path) -> None:
        self.calls = root / "calls.log"
        self.statuses = root / "statuses"
        self.bin = root / "bin"
        self.bin.mkdir()
        for name, text in (("aws", AWS_STUB), ("sleep", SLEEP_STUB)):
            stub = self.bin / name
            stub.write_text(text, encoding="utf-8")
            stub.chmod(0o755)
        self.calls.write_text("", encoding="utf-8")
        self.answer()

    def answer(self, *statuses: str) -> None:
        """The statuses which Systems Manager gives, one for each question; then Success."""
        self.statuses.write_text("".join(f"{status}\n" for status in statuses), encoding="utf-8")

    def run(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        python = shutil.which("python3") or "/usr/bin/python3"
        return subprocess.run(
            [shutil.which("bash") or "/bin/bash", str(TOOL), *arguments],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
            env={
                "PATH": f"{self.bin}:{Path(python).parent}:/usr/bin:/bin",
                "STUB_CALLS": str(self.calls),
                "STUB_STATUSES": str(self.statuses),
            },
        )

    def called(self) -> list[str]:
        return self.calls.read_text(encoding="utf-8").splitlines()

    def sent(self) -> list[dict[str, list[str]]]:
        """The parameters of each command which was sent to the host with a time limit."""
        found = []
        for call in self.called():
            if call.startswith("ssm send-command") and "executionTimeout" in call:
                text = call.split("--parameters ", 1)[1].split(" --query", 1)[0]
                found.append(json.loads(text))
        return found


@pytest.fixture
def tool(tmp_path: Path) -> Tool:
    return Tool(tmp_path)


def test_a_drill_phase_runs_the_script_of_the_release_with_a_limit_of_two_hours(tool: Tool) -> None:
    tool.answer("Pending", "InProgress", "InProgress", "Success")

    result = tool.run("drill", "silver", "2026-10-26", "2026-11-26")

    assert result.returncode == 0, result.stderr
    (sent,) = tool.sent()
    assert sent["executionTimeout"] == ["7200"]
    summary, progress = "/tmp/gbmi-dr1-silver.json", "/tmp/gbmi-dr1-silver.log"
    assert sent["commands"] == [
        f"cd {RELEASE}",
        # The Python 3.12 of the host: the script needs nothing but the standard library.
        "python3.12 drills/dr1_backfill.py silver --from 2026-10-26 --to 2026-11-26 "
        f"> {summary} 2> {progress}; code=$?",
        f"tail -n 40 {progress}",
        'echo "exit code of the phase: $code"',
        "exit $code",
    ]
    calls = tool.called()
    # The status is asked every 15 seconds until the command has ended.
    assert [call for call in calls if call.startswith("sleep")] == ["sleep 15"] * 3
    # The summary is read with a second, short command.
    assert f'commands=["cat {summary}"]' in calls[-3]
    assert result.stdout.count("output of the host") == 2


def test_a_failed_phase_still_shows_the_summary_and_ends_with_an_error(tool: Tool) -> None:
    tool.answer("Failed")

    result = tool.run("drill", "assert", "2026-10-26", "2026-11-26")

    assert result.returncode == 1
    assert "the command on the host ended with: Failed" in result.stderr
    assert 'commands=["cat /tmp/gbmi-dr1-assert.json"]' in tool.called()[-3]


@pytest.mark.parametrize(
    "arguments",
    [
        ("drill",),
        ("drill", "everything", "2026-10-26", "2026-11-26"),
        ("drill", "silver", "2026-10-26"),
        ("drill", "silver", "26 October", "2026-11-26"),
        ("drill", "silver", "2026-10-26", "2026-11-26; reboot"),
    ],
)
def test_a_wrong_phase_or_day_is_refused_before_any_call(
    tool: Tool, arguments: tuple[str, ...]
) -> None:
    result = tool.run(*arguments)

    assert result.returncode == 2
    assert tool.called() == []


@pytest.mark.parametrize(("command", "limit"), [("bi-up", "1800"), ("bi-down", "600")])
def test_metabase_is_started_and_stopped_by_the_script_of_the_release(
    tool: Tool, command: str, limit: str
) -> None:
    result = tool.run(command)

    assert result.returncode == 0, result.stderr
    (sent,) = tool.sent()
    assert sent == {
        "commands": [f"{RELEASE}/compose/host/{command}"],
        "executionTimeout": [limit],
    }
