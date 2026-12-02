"""The Makefile keeps the working stack and the demo stack apart (week 2 plan 3.3).

Every check is a dry run: ``make --dry-run`` prints the commands and runs none of them, except
the calls of make itself, which are dry runs too.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
_MAKE_STATE = {
    "STACK",
    "COMPOSE_PROJECT_NAME",
    "GBMI_LAKE_DIR",
    "GBMI_DAG_SCHEDULES",
    "GBMI_TASK_RETRIES",
    "GBMI_SEC_SOURCE",
    "GBMI_WATCHLIST_SIZE",
    "GBMI_ER_SEEDS_DIR",
    "CONFIRM",
    "MAKEFLAGS",
    "MFLAGS",
}

pytestmark = pytest.mark.skipif(shutil.which("make") is None, reason="GNU Make is not installed")


def dry_run(*arguments: str, **environment: str) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if name not in _MAKE_STATE}
    make = shutil.which("make") or "make"
    return subprocess.run(
        [make, "--dry-run", "--no-print-directory", *arguments],
        cwd=REPO,
        env={**env, **environment},
        capture_output=True,
        text=True,
        check=False,
    )


def compose_commands(output: str) -> list[str]:
    return [line for line in output.splitlines() if line.lstrip().startswith("docker compose")]


@pytest.mark.parametrize("target", ["demo", "e2e"])
@pytest.mark.parametrize("given", [{}, {"arguments": ("STACK=gbmi",)}, {"environment": "gbmi"}])
def test_the_demo_targets_name_only_the_demo_stack(target: str, given: dict[str, object]) -> None:
    arguments = given.get("arguments", ())
    environment = {"STACK": str(given["environment"])} if "environment" in given else {}

    result = dry_run(target, *arguments, **environment)  # type: ignore[misc]

    assert result.returncode == 0, result.stderr
    commands = compose_commands(result.stdout)
    assert commands, result.stdout
    assert all("--project-name gbmi-demo " in command for command in commands), commands
    assert "mkdir -p data/demo/lake" in result.stdout
    # The demo stops while the working stack runs.
    assert "label=com.docker.compose.project=gbmi)" in result.stdout


def test_other_targets_use_the_working_stack_unless_told_otherwise() -> None:
    working = dry_run("up")
    demo = dry_run("up", "STACK=gbmi-demo")

    assert working.returncode == 0 and demo.returncode == 0
    assert all("--project-name gbmi " in command for command in compose_commands(working.stdout))
    assert "mkdir -p data/lake" in working.stdout
    assert "label=com.docker.compose.project=gbmi-demo)" in working.stdout
    assert all("--project-name gbmi-demo " in command for command in compose_commands(demo.stdout))
    assert "mkdir -p data/demo/lake" in demo.stdout


def test_the_demo_stack_runs_its_dags_by_hand_and_the_working_stack_by_the_clock() -> None:
    # The value reaches the containers through compose/compose.yaml; dags/common reads the value.
    working = dry_run("--print-data-base", "up")
    demo = dry_run("--print-data-base", "up", "STACK=gbmi-demo")
    inherited = dry_run("--print-data-base", "up", GBMI_DAG_SCHEDULES="off")

    assert "GBMI_DAG_SCHEDULES := on" in working.stdout
    assert "GBMI_DAG_SCHEDULES := off" in demo.stdout
    # A value from the shell does not take the schedules from the working stack.
    assert "GBMI_DAG_SCHEDULES := on" in inherited.stdout
    compose = (REPO / "compose" / "compose.yaml").read_text(encoding="utf-8")
    assert "GBMI_DAG_SCHEDULES: ${GBMI_DAG_SCHEDULES:-on}" in compose


def test_the_working_stack_retries_a_failed_task_and_the_demo_stack_does_not() -> None:
    working = dry_run("--print-data-base", "up")
    demo = dry_run("--print-data-base", "up", "STACK=gbmi-demo")

    # Three retries on live data (blueprint 8.1); on the fixtures a failure shows at once.
    assert "GBMI_TASK_RETRIES := 3" in working.stdout
    assert "GBMI_TASK_RETRIES := 0" in demo.stdout


def test_the_stack_alone_decides_where_the_sec_client_reads() -> None:
    # The value reaches the containers through compose/compose.yaml; gbmi.config reads the value.
    working = dry_run("--print-data-base", "up")
    demo = dry_run("--print-data-base", "up", "STACK=gbmi-demo")
    inherited = dry_run("--print-data-base", "up", "STACK=gbmi-demo", GBMI_SEC_SOURCE="live")
    one_command = dry_run("--print-data-base", "up", "STACK=gbmi-demo", "GBMI_SEC_SOURCE=live")

    # Since the first deployment the working stack of the laptop sends no request to the SEC:
    # the AWS host is the one place with the source "live" (change C22). The demo stack reads
    # the recorded files.
    assert "GBMI_SEC_SOURCE := off" in working.stdout
    assert "GBMI_SEC_SOURCE := fixture" in demo.stdout
    # Neither a value of the shell nor a value on the command line of make turns the demo
    # stack into a stack which asks the SEC: live requests leave from one stack only, so one
    # database remembers a block (review 1 of week 3, finding B2).
    for result in (inherited, one_command):
        assert result.returncode == 0, result.stderr
        assert "GBMI_SEC_SOURCE := fixture" in result.stdout
        assert "GBMI_SEC_SOURCE := live" not in result.stdout
    # The command line cannot turn the working stack back to the live source either.
    live = dry_run("--print-data-base", "up", "GBMI_SEC_SOURCE=live")
    assert "GBMI_SEC_SOURCE := off" in live.stdout
    assert "GBMI_SEC_SOURCE := live" not in live.stdout
    compose = (REPO / "compose" / "compose.yaml").read_text(encoding="utf-8")
    assert "GBMI_SEC_SOURCE: ${GBMI_SEC_SOURCE:-off}" in compose


@pytest.mark.parametrize("target", ["demo", "e2e"])
def test_the_demo_never_asks_the_sec(target: str) -> None:
    result = dry_run("--print-data-base", target, "GBMI_SEC_SOURCE=live")

    assert result.returncode == 0, result.stderr
    # make demo starts make again for the demo stack, whose source is the recorded files.
    assert f"STACK=gbmi-demo _{target}" in result.stdout
    assert "GBMI_SEC_SOURCE := fixture" in result.stdout


def test_a_reset_of_the_working_stack_asks_the_circuit_first() -> None:
    confirmed = dry_run("reset", "CONFIRM=yes")
    demo = dry_run("reset", "STACK=gbmi-demo")

    # A recorded block by the SEC stops the reset before any volume is deleted.
    guard = confirmed.stdout.index("bash compose/circuit_guard.sh")
    assert guard < confirmed.stdout.index("down --volumes")
    # The demo stack never asks the SEC, so the demo stack has no block to forget.
    assert "circuit_guard" not in demo.stdout
    script = (REPO / "compose" / "circuit_guard.sh").read_text(encoding="utf-8")
    assert "blocked_until IS NOT NULL" in script and "exit 1" in script


def test_an_unknown_stack_is_refused() -> None:
    result = dry_run("up", "STACK=production")

    assert result.returncode != 0
    assert 'STACK is "production"' in result.stderr


def test_a_reset_deletes_one_stack_and_the_working_stack_asks_first() -> None:
    working = dry_run("reset")
    confirmed = dry_run("reset", "CONFIRM=yes")
    demo = dry_run("reset", "STACK=gbmi-demo")

    # The first command of the recipe is the question; without CONFIRM=yes the recipe stops there.
    assert working.stdout.lstrip().startswith('if [ "" != "yes" ]')
    assert confirmed.stdout.lstrip().startswith('if [ "yes" != "yes" ]')
    assert "rm -rf data/lake\n" in working.stdout
    # The demo stack has nothing which cannot be built again, so nothing is asked.
    assert demo.stdout.lstrip().startswith("docker compose --project-name gbmi-demo ")
    assert "rm -rf data/demo/lake\n" in demo.stdout
    for result in (working, confirmed, demo):
        assert "rm -rf data\n" not in result.stdout
        assert "rm -rf data " not in result.stdout


def test_each_stack_reads_its_number_of_watchlist_companies() -> None:
    # The recorded SEC files hold the documents of the five demo companies (week 3 plan 3.3).
    working = dry_run("--print-data-base", "up")
    demo = dry_run("--print-data-base", "up", "STACK=gbmi-demo")

    assert "GBMI_WATCHLIST_SIZE := 50" in working.stdout
    assert "GBMI_WATCHLIST_SIZE := 5" in demo.stdout
    compose = (REPO / "compose" / "compose.yaml").read_text(encoding="utf-8")
    assert "GBMI_WATCHLIST_SIZE: ${GBMI_WATCHLIST_SIZE:-50}" in compose
    assert "GBMI_WATCHLIST_FILE: /opt/gbmi/dbt/seeds/watchlist.csv" in compose
    assert "GBMI_ER_SEEDS_DIR: ${GBMI_ER_SEEDS_DIR:-/opt/gbmi/dbt/seeds}" in compose


def test_the_demo_stack_reads_a_copy_of_the_seeds_of_entity_resolution() -> None:
    # Week 4 plan, change C49: the review round trip of the demo imports a decision, and the
    # import must not change a file of the checkout.
    working = dry_run("--print-data-base", "up")
    demo = dry_run("--print-data-base", "up", "STACK=gbmi-demo")

    assert "GBMI_ER_SEEDS_DIR := /opt/gbmi/dbt/seeds" in working.stdout
    assert "GBMI_ER_SEEDS_DIR := /lake/er-seeds" in demo.stdout

    lake_of_the_demo = dry_run("_lake-dir", "STACK=gbmi-demo").stdout
    lake_of_the_working_stack = dry_run("_lake-dir").stdout

    # The lists and the gold seed follow the checkout; the override seed is written once,
    # with the header line alone, and then keeps the decisions of the demo.
    assert "mkdir -p data/demo/lake/er-seeds" in lake_of_the_demo
    for name in ("er_curated_alias", "er_negative_list", "er_ambiguous_alias", "er_gold_label"):
        assert f"dbt/seeds/{name}.csv" in lake_of_the_demo
    copy = next(line for line in lake_of_the_demo.splitlines() if line.startswith("cp "))
    assert "er_override.csv" not in copy and copy.endswith(" data/demo/lake/er-seeds/")
    assert (
        "test -f data/demo/lake/er-seeds/er_override.csv || "
        "head -1 dbt/seeds/er_override.csv > data/demo/lake/er-seeds/er_override.csv"
    ) in lake_of_the_demo
    assert "er-seeds" not in lake_of_the_working_stack


@pytest.mark.parametrize("target", ["demo", "e2e"])
def test_the_end_to_end_modules_run_in_the_order_of_the_pipeline(target: str) -> None:
    # A module reads what the modules before have built (week 4 plan 3.3), so the Makefile
    # names the modules, and pytest takes the modules in the order of the command line.
    result = dry_run(target)

    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    pipeline, dashboards = [
        index for index, line in enumerate(lines) if " pytest tests/e2e/" in line
    ]
    named = [word for word in lines[pipeline].split() if word.startswith("tests/e2e/")]
    assert named == [
        "tests/e2e/test_demo.py",
        "tests/e2e/test_gdelt_dags.py",
        "tests/e2e/test_ops_models.py",
        "tests/e2e/test_sec_dags.py",
        "tests/e2e/test_er.py",
        "tests/e2e/test_sec_marts.py",
        "tests/e2e/test_news_marts.py",
        "tests/e2e/test_review_round_trip.py",
    ]
    # The provisioning of Metabase comes behind the pipeline modules and before the module
    # of the dashboards: the dashboards read the marts which the modules build (change C35).
    (provisioning,) = [
        index
        for index, line in enumerate(lines)
        if "python -m monitoring.metabase.provision" in line
    ]
    assert pipeline < provisioning < dashboards
    last = [word for word in lines[dashboards].split() if word.startswith("tests/e2e/")]
    assert last == ["tests/e2e/test_dashboards.py"]
    # Every test module of the folder is named: a new module cannot be forgotten.
    on_disk = sorted(
        f"tests/e2e/{path.name}" for path in (REPO / "tests" / "e2e").glob("test_*.py")
    )
    assert sorted([*named, *last]) == on_disk


@pytest.mark.parametrize(
    ("number", "modules"),
    [
        ("2", "dr2_crash_silver dr2_crash_marts"),
        ("4", "dr4_corrupt_file"),
        ("8", "dr8_rerun_silver dr8_rerun_marts"),
    ],
)
def test_a_drill_with_a_mart_half_runs_the_silver_part_first(number: str, modules: str) -> None:
    result = dry_run("drill", f"DR={number}", "STACK=gbmi-demo", "ARGS=--day 2026-11-04")

    assert result.returncode == 0, result.stderr
    # One call of the toolbox for each module, in the order of the list; a failed module stops
    # the drill.
    assert f"for module in {modules}; do" in result.stdout
    assert "run --rm toolbox python -m drills.$module --day 2026-11-04 || exit 1" in result.stdout
    assert "--project-name gbmi-demo " in result.stdout


def test_the_backfill_drill_runs_one_phase_through_the_commands_of_the_stack() -> None:
    result = dry_run(
        "drill-dr1",
        "PHASE=silver",
        "FROM=2026-11-27",
        "TO=2026-11-28",
        "AS_OF=2026-11-29T16:25:00+00:00",
    )
    refused = dry_run("drill-dr1", "PHASE=silver")

    assert result.returncode == 0, result.stderr
    (command,) = [line for line in result.stdout.splitlines() if "dr1_backfill.py" in line]
    assert (
        "drills/dr1_backfill.py silver --from 2026-11-27 --to 2026-11-28 --commands package"
        in command
    )
    assert "make drill-dr1 PHASE=<enqueue|drain|silver|marts|rebuild|assert>" in refused.stdout
