"""The smoke test in the mode of the host, run with a stand-in docker (week 4 plan 3.3 and
change C45).

The real script ``compose/smoke.sh`` runs with made-up values. A stand-in ``docker`` answers
each call as a sound host would and keeps a small state: the pause state of the DAG
marts_build, and the runs which the next looks find. The tests read the order of the calls: the
tracer starts only while marts_build is paused and has no run, and marts_build gets the pause
state back which the smoke test found, also after a failure.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
STUB = Path(__file__).with_name("smoke_docker_stub.py")
COMMIT = "0123456789abcdef0123456789abcdef01234567"
SECRETS = {
    name: f"madeup{index:02d}{'c0ffee' * 4}"
    for index, name in enumerate(
        (
            "CLICKHOUSE_ADMIN_PASSWORD",
            "CH_DBT_PASSWORD",
            "CH_BI_PASSWORD",
            "CH_GBMI_PASSWORD",
            "GBMI_DB_PASSWORD",
        )
    )
}
TRACER = "the tracer DAG lands and builds one live hour on S3 and Glue"
HELD = "no run of marts_build runs or waits, and marts_build is paused for the tracer"
LOOK = ["list-runs running", "list-runs queued"]

#: The stand-in docker is a Python file beside the test; the launcher starts the file.
DOCKER_STUB = """#!/bin/bash
exec "{python}" "{stub}" "$@"
"""
DATE_STUB = """#!/bin/bash
case "$*" in
  *"90 minutes ago"*) echo "2026-12-01T05" ;;
  *) echo "20261201T070000" ;;
esac
"""
SLEEP_STUB = """#!/bin/bash
printf 'sleep %s\n' "$*" >> "$STUB_SLEEPS"
"""


class Smoke:
    """The smoke test of a made-up host: the stand-ins, the environment file, the state."""

    def __init__(self, root: Path) -> None:
        self.state = root / "state.json"
        self.sleeps = root / "sleeps.log"
        self.env_file = root / "env"
        self.bin = root / "bin"
        self.bin.mkdir()
        stubs = (
            ("docker", DOCKER_STUB.format(python=sys.executable, stub=STUB)),
            ("date", DATE_STUB),
            ("sleep", SLEEP_STUB),
        )
        for name, text in stubs:
            stub = self.bin / name
            stub.write_text(text, encoding="utf-8")
            stub.chmod(0o755)
        self.sleeps.write_text("", encoding="utf-8")
        lines = [f"{name}='{value}'" for name, value in SECRETS.items()]
        lines += ["GBMI_OPS_BUCKET='gbmi-prod-ops-000000000000'"]
        lines += ["GBMI_LAKE_BUCKET='gbmi-prod-lake-000000000000'"]
        lines += ["GBMI_CH_LAKE_ROLE_ARN='arn:aws:iam::000000000000:role/gbmi-clickhouse-lake-ro'"]
        self.env_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.set()

    def set(self, **changes: Any) -> None:
        """What the host is like: the pause state, and the runs which each look finds."""
        state = {"paused": False, "running": [], "queued": [], "tracer": "success", "calls": []}
        self.state.write_text(json.dumps({**state, **changes}), encoding="utf-8")

    def run(self, **environment: str) -> subprocess.CompletedProcess[str]:
        migrations = sorted((REPO / "db" / "postgres" / "migrations").glob("[0-9]*_*.sql"))
        result = subprocess.run(
            [shutil.which("bash") or "/bin/bash", "compose/smoke.sh"],
            capture_output=True,
            text=True,
            check=False,
            cwd=REPO,
            timeout=120,
            env={
                "PATH": f"{self.bin}:/usr/bin:/bin",
                "GBMI_SMOKE_MODE": "host",
                "GBMI_ENV_FILE": str(self.env_file),
                "GBMI_RELEASE": COMMIT,
                "STUB_STATE": str(self.state),
                "STUB_SLEEPS": str(self.sleeps),
                "STUB_MIGRATION": str(int(migrations[-1].name[:4])),
                **environment,
            },
        )
        # The smoke test prints no value of the environment file.
        for value in SECRETS.values():
            assert value not in result.stdout + result.stderr
        return result

    @property
    def calls(self) -> list[str]:
        """The calls for the two DAGs, in order."""
        calls: list[str] = json.loads(self.state.read_text(encoding="utf-8"))["calls"]
        return calls

    @property
    def paused(self) -> bool:
        return bool(json.loads(self.state.read_text(encoding="utf-8"))["paused"])

    @property
    def slept(self) -> list[str]:
        return self.sleeps.read_text(encoding="utf-8").splitlines()


@pytest.fixture
def smoke(tmp_path: Path) -> Smoke:
    return Smoke(tmp_path)


def lines(result: subprocess.CompletedProcess[str], status: str) -> list[str]:
    return [line[6:] for line in result.stdout.splitlines() if line.startswith(f"{status}  ")]


TRACER_CALLS = [
    "tracer unpause while marts_build is paused",
    "tracer trigger while marts_build is paused",
    "tracer state while marts_build is paused",
]


def test_the_tracer_runs_while_marts_build_is_paused_and_the_dag_is_switched_on_again(
    smoke: Smoke,
) -> None:
    result = smoke.run()

    assert result.returncode == 0, result.stdout
    assert result.stdout.splitlines()[0] == "smoke: stack gbmi, mode host"
    assert result.stdout.splitlines()[-1] == "smoke: all checks passed"
    assert lines(result, "FAIL") == []
    assert lines(result, "PASS")[-3:] == [
        HELD,
        TRACER,
        "marts_build has the pause state again which the smoke test found (paused: False)",
    ]
    # One look, the pause, a second look, the tracer, and the DAG is switched on again.
    assert smoke.calls == ["details", *LOOK, "pause", *LOOK, *TRACER_CALLS, "unpause"]
    assert smoke.paused is False
    assert smoke.slept == []


def test_the_host_mode_expects_no_triggerer(smoke: Smoke) -> None:
    # Week 4 plan, change C42: the overlay of the host gives the triggerer the scale 0.
    result = smoke.run()

    assert result.returncode == 0, result.stdout
    assert "the host runs no triggerer" in lines(result, "PASS")
    asked = json.loads(smoke.state.read_text(encoding="utf-8"))["health_asked"]
    assert asked == [
        "postgres",
        "clickhouse",
        "airflow-apiserver",
        "airflow-scheduler",
        "airflow-dag-processor",
    ]


def test_a_dag_which_was_found_paused_stays_paused(smoke: Smoke) -> None:
    smoke.set(paused=True)

    result = smoke.run()

    assert result.returncode == 0, result.stdout
    assert lines(result, "PASS")[-1] == (
        "marts_build has the pause state again which the smoke test found (paused: True)"
    )
    assert smoke.calls == ["details", *LOOK, "pause", *LOOK, *TRACER_CALLS, "pause"]
    assert smoke.paused is True


def test_the_smoke_test_waits_for_a_run_of_marts_build_with_the_dag_switched_on(
    smoke: Smoke,
) -> None:
    # Two looks find a run which works, the third look finds a run which waits.
    smoke.set(running=[1, 1, 0], queued=[0, 0, 1])

    result = smoke.run()

    assert result.returncode == 0, result.stdout
    # No pause before the runs have ended: Airflow does not go on with a run of a paused DAG.
    assert smoke.calls == ["details", *LOOK * 4, "pause", *LOOK, *TRACER_CALLS, "unpause"]
    assert smoke.slept == ["sleep 10"] * 3
    assert smoke.paused is False


def test_a_run_which_starts_between_the_look_and_the_pause_ends_before_the_tracer(
    smoke: Smoke,
) -> None:
    # The first look finds no run; the look after the pause finds one.
    smoke.set(running=[0, 1, 0, 0])

    result = smoke.run()

    assert result.returncode == 0, result.stdout
    assert smoke.calls == [
        "details",
        *LOOK,
        "pause",
        *LOOK,
        # The DAG is switched on again, so the run can end.
        "unpause",
        *LOOK,
        "pause",
        *LOOK,
        *TRACER_CALLS,
        "unpause",
    ]
    assert smoke.slept == ["sleep 10"]


def test_without_a_free_moment_the_smoke_test_fails_and_the_tracer_does_not_start(
    smoke: Smoke,
) -> None:
    smoke.set(running=[1] * 50)

    result = smoke.run(GBMI_SMOKE_MARTS_WAIT="0")

    assert result.returncode == 1
    assert lines(result, "FAIL") == [HELD, TRACER]
    assert (
        "a run of marts_build ran or waited for the whole wait of 0 seconds, so the tracer did "
        "not start. Run the smoke test again when no run of marts_build is active."
    ) in result.stdout
    assert "not started: marts_build was not held" in result.stdout
    assert result.stdout.splitlines()[-1] == "smoke: 2 check(s) failed"
    # The DAG was never paused, and stays switched on.
    assert smoke.calls == ["details", *LOOK, "unpause"]
    assert smoke.paused is False


def test_a_paused_dag_with_a_waiting_run_fails_at_once(smoke: Smoke) -> None:
    smoke.set(paused=True, queued=[1] * 50)

    result = smoke.run()

    assert result.returncode == 1
    assert lines(result, "FAIL") == [HELD, TRACER]
    assert "marts_build is paused and has 1 run(s) which run or wait" in result.stdout
    assert smoke.calls == ["details", *LOOK, "pause"]
    assert smoke.slept == []
    assert smoke.paused is True


def test_after_a_failed_tracer_marts_build_is_switched_on_again(smoke: Smoke) -> None:
    smoke.set(tracer="failed")

    result = smoke.run()

    assert result.returncode == 1
    assert lines(result, "FAIL") == [TRACER]
    assert "the run smoke__20261201T070000 for the hour 2026-12-01T05 failed" in result.stdout
    assert smoke.calls[-1] == "unpause"
    assert smoke.paused is False


def test_without_a_readable_pause_state_no_dag_is_touched(smoke: Smoke) -> None:
    smoke.set(details_exit=1)

    result = smoke.run()

    assert result.returncode == 1
    assert lines(result, "FAIL") == ["the pause state of marts_build is readable", TRACER]
    assert "not started: the pause state of marts_build is not known" in result.stdout
    assert smoke.calls == ["details"]
