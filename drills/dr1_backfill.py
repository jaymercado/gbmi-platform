#!/usr/bin/env python3
"""Drill DR1: a backfill of a range of days, from the files of the source to the marts
(blueprint 9.8; week 4 plan 3.3 and WP-10 step 8).

Six phases, started one at a time:

    enqueue   the ledger rows of the days, from the master list of the source
    drain     the files are downloaded and verified, until no slot of the range is listed
    silver    one day build of each silver table for each day
    marts     entity resolution reads every new unit; marts_build runs until no day is stale
    rebuild   a second build of each mart partition of the range, named by its days
    assert    the two newest builds of each partition have one content digest, and each day
              is complete

Each phase reads the state of the stack first and does the missing work only. A phase which is
cut, by a stop of the host or by its time limit, starts again and continues.

The script imports nothing of the package and nothing outside the standard library. Each
command of the stack runs through a command prefix: ``docker exec -i gbmi-airflow-scheduler-1``
on the host, ``docker compose ... exec -T airflow-scheduler`` on the laptop. A phase prints
one JSON summary on standard output, writes its progress to standard error, and stores the
summary below the artifacts folder of the stack, in ``drills/``.

    python3.12 drills/dr1_backfill.py silver --from 2026-10-26 --to 2026-11-26

Two ways to do the work of the phases drain and silver (option --commands):

    dags      runs of gdelt_ingest and one backfill of gdelt_silver_daily: the way of the host
    package   gbmi gdelt ingest and gbmi silver build-day with a fixed clock: the way of a
              stack whose three GDELT DAGs stay paused

The phases marts and rebuild start runs of er_resolve and of marts_build in both ways. The
phase marts leaves er_resolve paused: the two builds which the phase assert compares have to
read one revision of the bridge. marts_build keeps the pause state which a phase found. A
phase pauses a DAG at a moment at which no run of the DAG runs or waits; a DAG which a phase
had to pause with a run inside stands in the summary.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

PHASES = ("enqueue", "drain", "silver", "marts", "rebuild", "assert")
DAGS, PACKAGE = "dags", "package"
DONE, NOTHING, FAILED = "done", "nothing_to_do", "failed"
GBMI = "/opt/venvs/gbmi/bin/gbmi"
HOST_PREFIX = "docker exec -i gbmi-airflow-scheduler-1"
INGEST, DAILY, ER, MARTS = "gdelt_ingest", "gdelt_silver_daily", "er_resolve", "marts_build"
FEEDS = ("export", "mentions", "gkg")
SLOTS_OF_A_DAY = 96
EVENTS = "fct_gdelt_event_daily"
#: The time of the daily schedule of gdelt_silver_daily: the run which may start at the time on
#: one day builds the day before.
SCHEDULE_TIME = "16:25:00+00:00"
#: The lowest completeness of a day, for the three feeds together (exit-gate row 2).
COMPLETENESS = 0.995
#: Runs of one loop at most: a loop which needs more does not come to an end by itself.
MAX_RUNS = 60
#: The line of a dry run of a backfill above the table of the runs.
RUNS_TO_CREATE = "Runs to be attempted:"
#: Seconds for which the drill asks again for a backfill which Airflow refuses because an
#: earlier backfill of the DAG still counts as running: the scheduler closes a backfill up to
#: 30 seconds after the last run of the backfill has ended.
BACKFILL_WAIT = 180.0
#: Looks at the runs of a DAG at most before the DAG is paused with a run inside.
PAUSE_ROUNDS = 3


class DrillError(Exception):
    """A phase cannot go on. The facts which the phase had read go into the summary."""

    def __init__(self, message: str, facts: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.facts = facts or {}


@dataclass(frozen=True)
class Result:
    code: int
    output: str
    error: str = ""


class Runner:
    """Runs one command of the stack through the command prefix."""

    def __init__(self, prefix: Sequence[str]) -> None:
        self.prefix = list(prefix)

    def run(self, *arguments: str, stdin: str | None = None, timeout: float = 3600) -> Result:
        completed = subprocess.run(
            [*self.prefix, *arguments],
            input=stdin,
            stdin=None if stdin is not None else subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return Result(completed.returncode, completed.stdout, completed.stderr)


def note(text: str) -> None:
    """One line of progress on standard error: standard output holds the summary alone."""
    print(f"dr1: {text}", file=sys.stderr, flush=True)


def inputs_of(build: dict[str, Any]) -> tuple[Any, ...]:
    """What two builds have to share before their content is compared: the silver version, the
    match version and the revision of the bridge. The builds of the facts which an aggregate
    names are left out: the same phase compares the content of the facts themselves."""
    return (
        tuple(build.get("silver_tables") or ()),
        build.get("silver_partition_version_id"),
        build.get("match_version"),
        build.get("bridge_revision"),
    )


def comparable_pair(
    builds: Sequence[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """The two newest recorded builds of a partition, when both read the same inputs."""
    built = [build for build in builds if build.get("status") == "built"]
    if len(built) < 2 or inputs_of(built[-2]) != inputs_of(built[-1]):
        return None
    return built[-2], built[-1]


@dataclass
class Backfill:
    """The six phases for one range of days."""

    runner: Any
    first: date
    last: date
    commands: str = DAGS
    #: Files of one ingest run at most.
    batch_limit: int = 1500
    #: Days which one run of the phase rebuild names at most.
    chunk: int = 10
    #: The clock of the package commands; None for the real clock.
    clock: str | None = None
    #: Seconds between two looks at a run, and the seconds of one phase at most.
    poll: float = 15.0
    limit: float = 6900.0
    sleep: Callable[[float], None] = time.sleep
    now: Callable[[], float] = time.monotonic
    started: float = field(init=False, default=0.0)
    triggered: int = field(init=False, default=0)
    #: For each DAG which was paused with a run inside: the ids of the runs.
    caught: dict[str, list[str]] = field(init=False, default_factory=dict)

    def __post_init__(self) -> None:
        if self.first > self.last:
            raise DrillError(f"the range ends before it starts: {self.first} to {self.last}")
        if self.commands not in (DAGS, PACKAGE):
            raise DrillError(f"the option --commands is {DAGS} or {PACKAGE}, not {self.commands}")
        self.started = self.now()

    # --- the range ------------------------------------------------------------------------

    @property
    def days(self) -> list[date]:
        return [self.first + timedelta(days=n) for n in range((self.last - self.first).days + 1)]

    @property
    def span(self) -> list[str]:
        return ["--from", self.first.isoformat(), "--to", self.last.isoformat()]

    # --- commands -------------------------------------------------------------------------

    def check_time(self) -> None:
        spent = self.now() - self.started
        if spent > self.limit:
            raise DrillError(
                f"the phase has run for {spent:.0f} seconds, more than its limit of "
                f"{self.limit:.0f}: start the phase again, and the phase continues from the state"
            )

    def gbmi(self, *arguments: str) -> Any:
        """One command of the package; the JSON document which the command printed."""
        result = self.runner.run(GBMI, *arguments)
        if result.code != 0:
            raise DrillError(
                f"gbmi {' '.join(arguments)} ended with exit code {result.code}: "
                f"{(result.error or result.output).strip()[-600:]}"
            )
        try:
            return json.loads(result.output)
        except ValueError as error:
            raise DrillError(
                f"gbmi {' '.join(arguments)} printed no JSON document: {result.output[-300:]!r}"
            ) from error

    def airflow(self, *arguments: str) -> Result:
        result: Result = self.runner.run("airflow", *arguments)
        if result.code != 0:
            raise DrillError(
                f"airflow {' '.join(arguments)} ended with exit code {result.code}: "
                f"{(result.error or result.output).strip()[-600:]}"
            )
        return result

    def airflow_json(self, *arguments: str) -> Any:
        output = self.airflow(*arguments, "--output", "json").output
        # A line of a log can stand before the document: the document starts at the first bracket.
        start = min(
            (index for index in (output.find("["), output.find("{")) if index >= 0), default=-1
        )
        try:
            return json.loads(output[start:]) if start >= 0 else []
        except ValueError as error:
            raise DrillError(
                f"airflow {' '.join(arguments)} printed no JSON document: {output[-300:]!r}"
            ) from error

    def paused(self, dag: str) -> bool:
        details = self.airflow_json("dags", "details", dag)
        entry = details[0] if isinstance(details, list) and details else details
        return str(entry.get("is_paused")).lower() == "true"

    def switch(self, dag: str, *, on: bool) -> None:
        self.airflow("dags", "unpause" if on else "pause", dag)

    @contextmanager
    def switched_on(self, dag: str, *, leave_paused: bool = False) -> Iterator[None]:
        """Airflow starts no run of a paused DAG: the DAG is switched on for the block. At the
        end the DAG has the pause state which was found, or is paused."""
        found = self.paused(dag)
        if found:
            note(f"{dag} is paused: switched on for the phase")
            self.switch(dag, on=True)
        try:
            yield
        finally:
            if found or leave_paused:
                self.pause_when_free(dag)

    def active_runs(self, dag: str) -> list[dict[str, Any]]:
        """The runs of a DAG which run or wait."""
        runs: list[dict[str, Any]] = []
        for state in ("running", "queued"):
            runs.extend(self.airflow_json("dags", "list-runs", dag, "--state", state))
        return runs

    def wait_until_free(self, dag: str) -> None:
        """A scheduled run can work beside the drill: the drill waits for the run."""
        while self.active_runs(dag):
            self.check_time()
            self.sleep(self.poll)

    def pause_when_free(self, dag: str) -> None:
        """Pause a DAG at a moment at which no run of the DAG runs or waits. Airflow starts no
        task of a run inside a paused DAG: a scheduled run which a pause catches does not end
        before the DAG is switched on again."""
        for _ in range(PAUSE_ROUNDS):
            try:
                self.wait_until_free(dag)
                self.switch(dag, on=False)
                if not self.active_runs(dag):
                    note(f"{dag} is paused")
                    return
                # A run started between the look and the pause: the run needs the DAG.
                self.switch(dag, on=True)
            except DrillError:
                # The time of the phase is over, or a command failed.
                break
        self.switch(dag, on=False)
        try:
            runs = sorted(str(run.get("run_id")) for run in self.active_runs(dag))
        except DrillError:
            runs = ["the runs could not be read"]
        if runs:
            self.caught[dag] = runs
            note(
                f"{dag} is paused with {len(runs)} run(s) inside: the runs go on when the DAG "
                "is switched on again"
            )

    def run_dag(self, dag: str, conf: dict[str, Any]) -> str:
        """Start one run of a DAG and wait for its end; a failed run stops the phase."""
        self.triggered += 1
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
        run_id = f"dr1__{stamp}__{self.triggered}"
        note(f"{dag}: run {run_id} with {json.dumps(conf)}")
        self.airflow("dags", "trigger", dag, "--run-id", run_id, "--conf", json.dumps(conf))
        while True:
            lines = self.airflow("dags", "state", dag, run_id).output.strip().splitlines()
            state = lines[-1].strip() if lines else ""
            if state.startswith("success"):
                return run_id
            if state.startswith("failed"):
                raise DrillError(f"the run {run_id} of {dag} failed: read the log of the run")
            self.check_time()
            self.sleep(self.poll)

    # --- readers --------------------------------------------------------------------------

    def ledger_rows(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = self.gbmi("ledger", "status", *self.span)
        return rows

    @staticmethod
    def by_state(rows: Sequence[dict[str, Any]]) -> dict[str, int]:
        states: dict[str, int] = {}
        for row in rows:
            states[row["state"]] = states.get(row["state"], 0) + int(row["slots"])
        return dict(sorted(states.items()))

    def without_rows(self, rows: Sequence[dict[str, Any]]) -> list[tuple[str, str]]:
        """Each day and feed which has fewer than 96 ledger rows, or a slot which is only
        expected: the master list has not been read for the slot."""
        total: dict[tuple[str, str], int] = {}
        expected: dict[tuple[str, str], int] = {}
        for row in rows:
            key = (str(row["slot_date"]), str(row["feed"]))
            total[key] = total.get(key, 0) + int(row["slots"])
            if row["state"] == "expected":
                expected[key] = expected.get(key, 0) + int(row["slots"])
        return [
            (day.isoformat(), feed)
            for day in self.days
            for feed in FEEDS
            if total.get((day.isoformat(), feed), 0) < SLOTS_OF_A_DAY
            or expected.get((day.isoformat(), feed), 0) > 0
        ]

    def unbuilt_days(self) -> list[date]:
        """The days of the range without a day build of one silver table or more."""
        shown = self.gbmi("silver", "days", *self.span)
        return [date.fromisoformat(entry["day"]) for entry in shown["days"] if not entry["built"]]

    def mart_builds(self) -> dict[tuple[str, str], list[dict[str, Any]]]:
        shown = self.gbmi("marts", "builds", *self.span)
        return {
            (entry["model"], entry["partition"]): entry["builds"] for entry in shown["partitions"]
        }

    # --- the phases -----------------------------------------------------------------------

    def enqueue(self) -> tuple[str, dict[str, Any]]:
        before = self.ledger_rows()
        if not self.without_rows(before):
            return NOTHING, {"slots": self.by_state(before)}
        clock = ["--as-of", self.clock] if self.clock else []
        result = self.gbmi("gdelt", "enqueue", *self.span, *clock)
        after = self.ledger_rows()
        return DONE, {
            "enqueue": result,
            "slots": self.by_state(after),
            "days_with_a_slot_which_is_still_expected": sorted(
                {day for day, _ in self.without_rows(after)}
            ),
        }

    def _ingest(self) -> None:
        if self.commands == DAGS:
            self.wait_until_free(INGEST)
            self.run_dag(INGEST, {"batch_limit": self.batch_limit})
            return
        clock = ["--as-of", self.clock] if self.clock else []
        self.gbmi("gdelt", "ingest", "--batch-limit", str(self.batch_limit), *clock)

    def drain(self) -> tuple[str, dict[str, Any]]:
        states = self.by_state(self.ledger_rows())
        if not states.get("listed", 0) and not states.get("quarantined", 0):
            return NOTHING, {"ingest_runs": 0, "slots": states}
        runs, before, stalled = 0, None, 0
        with self.switched_on(INGEST) if self.commands == DAGS else _nothing():
            while True:
                states = self.by_state(self.ledger_rows())
                facts = {"ingest_runs": runs, "slots": states}
                if states.get("quarantined", 0):
                    raise DrillError(
                        f"{states['quarantined']} slot(s) of the range are quarantined: decide "
                        "each slot with the runbook gdelt-slot-quarantined-or-overdue.md, then "
                        "start the phase again",
                        facts,
                    )
                listed = states.get("listed", 0)
                if listed == 0:
                    return DONE, facts
                stalled = stalled + 1 if before is not None and listed >= before else 0
                if stalled >= 2 or runs >= MAX_RUNS:
                    raise DrillError(
                        f"{listed} slot(s) of the range stay listed after {runs} ingest run(s), "
                        "the last two without progress: read gbmi ledger status and the runbook "
                        "gdelt-slot-quarantined-or-overdue.md",
                        facts,
                    )
                before = listed
                note(f"drain: {listed} slot(s) listed, ingest run {runs + 1}")
                self._ingest()
                runs += 1
                self.check_time()

    def _backfill_runs(self) -> list[dict[str, Any]]:
        return [
            run
            for run in self.active_runs(DAILY)
            if str(run.get("run_id", "")).startswith("backfill__")
        ]

    def _wait_for_backfill(self, *, created: bool) -> bool:
        """Wait while a backfill of gdelt_silver_daily has a run which runs or waits. After a
        new backfill the runs need a moment to appear. Returns True when a run was seen."""
        seen, since = False, self.now()
        while True:
            if self._backfill_runs():
                seen = True
            elif seen or not created or self.now() - since > 300:
                return seen
            self.check_time()
            self.sleep(self.poll)

    @staticmethod
    def _days_of_a_dry_run(output: str) -> set[date]:
        """The days which the runs of a dry run would build: the date of each logical date in
        the table below the line "Runs to be attempted:". The lines above the table repeat the
        two dates of the command, and a line of a log starts with the day of the clock: neither
        is a day which a run builds."""
        _, line, table = output.partition(RUNS_TO_CREATE)
        if not line:
            raise DrillError(
                f"the dry run of the backfill printed no line {RUNS_TO_CREATE!r}, so its runs "
                f"cannot be read: {output.strip()[-300:]!r}"
            )
        days: set[date] = set()
        for row in table.splitlines():
            cells = [cell.strip() for cell in row.split("|")]
            if len(cells) > 2 and re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\S+", cells[1]):
                days.add(date.fromisoformat(cells[1][:10]))
        return days

    def _create_backfill(self, unbuilt: Sequence[date]) -> dict[str, Any]:
        """One backfill for the days without a day build, from the first to the last of them.
        The two dates of the command are the times at which the runs may start: the run of one
        day builds the day before. Airflow creates a run for a day which has no run and for a
        day whose run failed, so a phase which was cut can continue; a day whose run succeeded
        gets no second run."""
        first, last = unbuilt[0], unbuilt[-1]
        window = [
            "--from-date",
            f"{(first + timedelta(days=1)).isoformat()}T{SCHEDULE_TIME}",
            "--to-date",
            f"{(last + timedelta(days=1)).isoformat()}T{SCHEDULE_TIME}",
        ]
        command = ["backfill", "create", "--dag-id", DAILY, *window, "--max-active-runs", "1"]
        command += ["--reprocess-behavior", "failed"]
        words = f"airflow {' '.join(command)}"
        named = self._days_of_a_dry_run(self.airflow(*command, "--dry-run").output)
        outside = sorted(day.isoformat() for day in named if not first <= day <= last)
        if outside:
            raise DrillError(
                f"the dry run of the backfill names the logical dates {outside}, outside the "
                f"days {first} to {last}: no backfill was created. The command: {words} --dry-run"
            )
        absent = [day.isoformat() for day in unbuilt if day not in named]
        if absent:
            raise DrillError(
                f"the dry run of the backfill names no run for the days {absent}, which have "
                "no day build: a run of each day exists which succeeded, runs or waits. No "
                f"backfill was created. Read the runs of {DAILY} for the days; one run which "
                "names a day with the parameter day builds the day. The command: "
                f"{words} --dry-run"
            )
        note(f"silver: backfill of {DAILY} for {len(named)} day(s) from {first} to {last}")
        asked = self.now()
        while True:
            result: Result = self.runner.run("airflow", *command)
            if result.code == 0:
                break
            answer = f"{result.output}\n{result.error}".strip()
            if "Another backfill is running" not in answer or self.now() - asked > BACKFILL_WAIT:
                raise DrillError(f"{words} ended with exit code {result.code}: {answer[-600:]}")
            note("silver: Airflow still counts an earlier backfill as running: asked again")
            self.check_time()
            self.sleep(self.poll)
        return {
            "from": first.isoformat(),
            "to": last.isoformat(),
            "days": sorted(day.isoformat() for day in named),
            "command": words,
        }

    def silver(self) -> tuple[str, dict[str, Any]]:
        missing = self.unbuilt_days()
        if not missing:
            return NOTHING, {"days": len(self.days), "days_without_a_day_build": []}
        states = self.by_state(self.ledger_rows())
        if states.get("listed", 0) or states.get("quarantined", 0):
            raise DrillError(
                "slots of the range are listed or quarantined: the phase drain comes before "
                "the builds",
                {"slots": states},
            )
        facts: dict[str, Any] = {"days": len(self.days), "built_by_the_phase": []}
        if self.commands == PACKAGE:
            clock = ["--as-of", self.clock] if self.clock else []
            for day in missing:
                note(f"silver: build of the day {day}")
                self.gbmi("silver", "build-day", "--day", day.isoformat(), *clock)
                facts["built_by_the_phase"].append(day.isoformat())
                self.check_time()
        else:
            with self.switched_on(DAILY):
                # A backfill which runs already builds its days first: no second one is created.
                facts["waited_for_a_running_backfill"] = self._wait_for_backfill(created=False)
                still = self.unbuilt_days()
                if still:
                    facts["backfill"] = self._create_backfill(still)
                    self._wait_for_backfill(created=True)
            facts["built_by_the_phase"] = [
                day.isoformat() for day in missing if day not in set(self.unbuilt_days())
            ]
        left = self.unbuilt_days()
        facts["days_without_a_day_build"] = [day.isoformat() for day in left]
        if left:
            raise DrillError(
                f"{len(left)} day(s) of the range have no day build of every table: read the "
                f"runs of {DAILY} for the days, then start the phase again",
                facts,
            )
        return DONE, facts

    def _er_status(self, facts: dict[str, Any]) -> int:
        """The units which entity resolution has not read yet."""
        status = self.gbmi("er", "status", "--check")
        if not status.get("match_version"):
            raise DrillError(
                "no match version is published: start one run of er_resolve with the "
                "parameter promote_aliases first (week 4 plan, WP-14 step 6)",
                facts,
            )
        unread = int((status.get("check") or {}).get("units_not_read_yet") or 0)
        facts["units_not_read_yet"] = unread
        return unread

    def _marts_status(self, facts: dict[str, Any]) -> tuple[bool, str]:
        """Whether a day of a fact or a month of the events mart is stale, and the mode of the
        next run. A partition which is set aside stops the phase."""
        status = self.gbmi("marts", "status")
        aside = sorted(
            f"{name} {partition}"
            for name, entry in status["marts"].items()
            for partition in entry.get("set_aside", [])
        )
        stale = list(status["days_of_the_next_run"])
        stale_months = list(status["marts"].get(EVENTS, {}).get("stale", []))
        facts.update({"stale_days": stale, "set_aside": aside})
        if aside:
            raise DrillError(
                f"{len(aside)} partition(s) are set aside: build each again with the "
                "parameter partitions (runbook mart-build-failed-or-stale.md)",
                facts,
            )
        # The first run of a stack builds the dimensions which an hourly run reads.
        mode = "hourly" if status.get("daily_build_recorded") else "daily"
        return bool(stale or stale_months), mode

    def marts(self) -> tuple[str, dict[str, Any]]:
        facts: dict[str, Any] = {"er_resolve_runs": 0, "marts_build_runs": 0}
        if self._er_status(facts) > 0:
            with self.switched_on(ER, leave_paused=True):
                while self._er_status(facts) > 0:
                    if facts["er_resolve_runs"] >= MAX_RUNS:
                        raise DrillError(f"units are not read after {MAX_RUNS} runs of {ER}", facts)
                    self.wait_until_free(ER)
                    self.run_dag(ER, {})
                    facts["er_resolve_runs"] += 1
        elif not self.paused(ER):
            # The phases after compare two builds: no publication may come between the two.
            self.pause_when_free(ER)
        stale, mode = self._marts_status(facts)
        if stale:
            with self.switched_on(MARTS):
                while stale:
                    if facts["marts_build_runs"] >= MAX_RUNS:
                        raise DrillError(f"days are stale after {MAX_RUNS} runs of {MARTS}", facts)
                    self.wait_until_free(MARTS)
                    self.run_dag(MARTS, {"mode": mode})
                    facts["marts_build_runs"] += 1
                    stale, mode = self._marts_status(facts)
        worked = facts["er_resolve_runs"] or facts["marts_build_runs"]
        return (DONE if worked else NOTHING), facts

    def _days_to_rebuild(self, builds: dict[tuple[str, str], list[dict[str, Any]]]) -> list[date]:
        """The days which a second build has to name: each day of a fact without two comparable
        builds, and one day for each month partition without two comparable builds."""
        named: set[date] = set()
        for (_, partition), rows in builds.items():
            if comparable_pair(rows) is not None:
                continue
            if len(partition) == 10:
                named.add(date.fromisoformat(partition))
            else:
                of_month = [day for day in self.days if f"{day.year}{day.month:02d}" == partition]
                if of_month and not named.intersection(of_month):
                    named.add(of_month[0])
        return sorted(named)

    def rebuild(self) -> tuple[str, dict[str, Any]]:
        if not self.paused(ER):
            raise DrillError(
                f"{ER} is switched on: a new publication between two builds changes the "
                "revision of the bridge, and the phase assert then refuses the comparison. "
                f"Pause {ER}, then start the phase again"
            )
        days = self._days_to_rebuild(self.mart_builds())
        if not days:
            return NOTHING, {"days_named": [], "runs": 0}
        facts: dict[str, Any] = {"days_named": [day.isoformat() for day in days], "runs": 0}
        with self.switched_on(MARTS):
            for start in range(0, len(days), self.chunk):
                names = [day.isoformat() for day in days[start : start + self.chunk]]
                self.wait_until_free(MARTS)
                self.run_dag(MARTS, {"mode": "hourly", "partitions": names})
                facts["runs"] += 1
        return DONE, facts

    def check(self) -> tuple[str, dict[str, Any]]:
        """The phase assert."""
        builds = self.mart_builds()
        problems: list[str] = []
        compared = 0
        for (model, partition), rows in sorted(builds.items()):
            built = [build for build in rows if build.get("status") == "built"]
            name = f"{model} {partition}"
            if len(built) < 2:
                problems.append(
                    f"{name}: {len(built)} recorded build(s); the phase rebuild builds the second"
                )
                continue
            first, second = built[-2], built[-1]
            if inputs_of(first) != inputs_of(second):
                problems.append(
                    f"{name}: the builds {first['mart_build_id']} and {second['mart_build_id']} "
                    "read different inputs, so their content is not compared: start the phase "
                    f"rebuild again while {ER} is paused"
                )
                continue
            compared += 1
            if (first["row_count"], first["content_digest"]) != (
                second["row_count"],
                second["content_digest"],
            ):
                problems.append(
                    f"{name}: the builds {first['mart_build_id']} and {second['mart_build_id']} "
                    f"read the same inputs and differ: {first['row_count']} and "
                    f"{second['row_count']} rows, content digests {first['content_digest']} and "
                    f"{second['content_digest']}"
                )
        days = [
            row for row in self.gbmi("ledger", "completeness", *self.span) if row["feed"] is None
        ]
        low = sorted(str(row["slot_date"]) for row in days if row["completeness"] < COMPLETENESS)
        if len(days) != len(self.days):
            problems.append(f"the ledger shows {len(days)} day(s) of the {len(self.days)} days")
        if low:
            problems.append(f"the completeness is below {COMPLETENESS:.1%} for the days {low}")
        facts = {
            "partitions": len(builds),
            "partitions_compared": compared,
            "lowest_completeness": min((row["completeness"] for row in days), default=None),
            "problems": problems,
        }
        if problems:
            raise DrillError(f"{len(problems)} problem(s); the summary lists each", facts)
        return DONE, facts

    # --- one phase with its summary ---------------------------------------------------------

    def run(self, phase: str) -> dict[str, Any]:
        """Run one phase; the summary of the phase, also for a phase which failed."""
        work = {
            "enqueue": self.enqueue,
            "drain": self.drain,
            "silver": self.silver,
            "marts": self.marts,
            "rebuild": self.rebuild,
            "assert": self.check,
        }[phase]
        started = datetime.now(UTC)
        self.started = self.now()
        self.caught = {}
        error = None
        try:
            status, facts = work()
        except DrillError as problem:
            status, facts, error = FAILED, problem.facts, str(problem)
        ended = datetime.now(UTC)
        summary: dict[str, Any] = {
            "drill": "DR1",
            "phase": phase,
            "from": self.first.isoformat(),
            "to": self.last.isoformat(),
            "commands": self.commands,
            "status": status,
            "error": error,
            "started_at": started.isoformat(timespec="seconds"),
            "ended_at": ended.isoformat(timespec="seconds"),
            "facts": facts,
        }
        if self.caught:
            summary["dags_paused_with_a_run_inside"] = self.caught
        key = f"drills/dr1_{phase}_{ended.strftime('%Y%m%dT%H%M%SZ')}.json"
        stored = self.runner.run(GBMI, "artifacts", "put", key, stdin=json.dumps(summary, indent=2))
        try:
            summary["stored"] = json.loads(stored.output)["location"] if stored.code == 0 else None
        except (ValueError, KeyError):
            summary["stored"] = None
        return summary


@contextmanager
def _nothing() -> Iterator[None]:
    yield


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Drill DR1: one phase of a backfill of a range of days."
    )
    parser.add_argument("phase", choices=PHASES)
    parser.add_argument("--from", dest="first", required=True, help="first UTC day, YYYY-MM-DD")
    parser.add_argument("--to", dest="last", required=True, help="last UTC day, YYYY-MM-DD")
    parser.add_argument(
        "--prefix",
        default=HOST_PREFIX,
        help="the command which runs a command in the scheduler container of the stack",
    )
    parser.add_argument("--commands", choices=(DAGS, PACKAGE), default=DAGS)
    parser.add_argument("--batch-limit", type=int, default=1500, help="files of one ingest run")
    parser.add_argument("--chunk", type=int, default=10, help="days of one run of the rebuild")
    parser.add_argument("--as-of", dest="clock", help="the clock of the package commands")
    options = parser.parse_args(arguments)
    try:
        backfill = Backfill(
            runner=Runner(shlex.split(options.prefix)),
            first=date.fromisoformat(options.first),
            last=date.fromisoformat(options.last),
            commands=options.commands,
            batch_limit=options.batch_limit,
            chunk=options.chunk,
            clock=options.clock,
        )
    except (DrillError, ValueError) as error:
        print(f"dr1: {error}", file=sys.stderr)
        return 2
    summary = backfill.run(options.phase)
    print(json.dumps(summary, indent=2))
    return 0 if summary["status"] in (DONE, NOTHING) else 1


if __name__ == "__main__":
    raise SystemExit(main())
