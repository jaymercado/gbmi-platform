"""Drill DR1 against a stand-in stack (week 4 plan 3.3 and WP-10 step 8).

The script of the drill calls the commands of a stack through a command runner. The stand-in
here answers each command from a small state: the slots of the ledger, the day builds, the
units which entity resolution has not read, the stale days, the log of the mart builds and the
pause state of each DAG. The tests read what a phase called and what the phase reported: a
phase which finds the work done does nothing, a phase which is cut continues, the phase silver
waits for a running backfill, and the phase assert refuses two builds with different inputs.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import Any

import pytest

from drills import dr1_backfill as dr1
from drills.dr1_backfill import DAILY, ER, GBMI, INGEST, MARTS, Backfill, Result

FIRST, LAST = date(2026, 11, 29), date(2026, 12, 1)
FACTS = ("fct_news_document", "fct_news_org_mention")
BY_MONTH = (
    "fct_gdelt_event_daily",
    "fct_company_news_daily",
    "fct_company_news_story_daily",
    "fct_industry_news_daily",
)


#: What Airflow 3.4.0 prints for a dry run of a backfill: a line of a log which starts with the
#: day of the clock, the two dates of the command, and one row for each run it would create.
DRY_RUN = """{clock}T06:53:23.060737Z [warning  ] a line of a log [airflow.sdk] loc=parser.py:1463
Performing dry run of backfill.
Printing params:
    - dag_id = gdelt_silver_daily
    - from_date = {start} 16:25:00+00:00
    - to_date = {end} 16:25:00+00:00
    - max_active_runs = 1
    - reverse = False
    - dag_run_conf = None
    - reprocess_behavior = ReprocessBehavior.FAILED
    - run_on_latest_version = True
Runs to be attempted:
{table}
"""
RULE = "+---------------------------+-----------------+------------------+"
#: The last line of the error with which Airflow refuses a second backfill of a DAG.
ALREADY_RUNNING = (
    "airflow.models.backfill.AlreadyRunningBackfill: Another backfill is running for Dag "
    "gdelt_silver_daily. There can be only one running backfill per Dag.\n"
)


def dry_run(start: date, end: date, logical: list[str]) -> str:
    rows = [RULE, "| logical_date              | partition_key   | partition_date   |"]
    rows.append(RULE.replace("-", "="))
    for day in logical:
        rows += [f"| {day} 16:25:00+00:00 |                 |                  |", RULE]
    return DRY_RUN.format(
        clock=end.isoformat(),
        start=start.isoformat(),
        end=end.isoformat(),
        table="\n".join(rows) if logical else "",
    )


class CutError(Exception):
    """The stand-in stops a phase from outside, as a stop of the host does."""


class Clock:
    """A clock which moves only when a phase sleeps."""

    def __init__(self) -> None:
        self.seconds = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.seconds

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.seconds += seconds


class Stack:
    """A stand-in for the stack behind the commands of the drill."""

    def __init__(self, first: date = FIRST, last: date = LAST) -> None:
        self.days = [
            (first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)
        ]
        self.slots: dict[tuple[str, str], dict[str, int]] = {}
        self.built: set[str] = set()
        self.unread = 0
        self.match_version: str | None = "m0123456789ab"
        self.revision = 3
        self.stale: list[str] = []
        self.daily_build = True
        self.aside: dict[str, list[str]] = {}
        self.paused = {INGEST: False, DAILY: False, ER: True, MARTS: True}
        self.builds: dict[tuple[str, str], list[dict[str, Any]]] = {}
        #: The days which a running backfill still has to build: one day for each look.
        self.backfill: list[str] = []
        #: The days whose run of gdelt_silver_daily succeeded: Airflow creates no second run.
        self.succeeded: set[str] = set()
        #: The days whose run of a backfill fails.
        self.failing_days: set[str] = set()
        #: The next creations of a backfill which Airflow refuses: an earlier one still counts.
        self.refusals = 0
        #: For each DAG: the scheduled runs which the next looks find.
        self.busy: dict[str, list[int]] = {}
        #: Slots which no ingest run can download.
        self.stuck = 0
        self.completeness = 1.0
        self.dry_run_shift = 0
        self.states: dict[str, str] = {}
        self.failing: set[str] = set()
        self.stored: dict[str, str] = {}
        self.calls: list[str] = []
        #: The call with this text stops the phase from outside, once.
        self.cut_at: str | None = None

    # --- the state which a test prepares --------------------------------------------------

    def ledger(self, state: str, slots: int = 96) -> None:
        self.slots = {(day, feed): {state: slots} for day in self.days for feed in dr1.FEEDS}

    def partitions(self) -> list[tuple[str, str]]:
        months = sorted({day[:4] + day[5:7] for day in self.days})
        return [(fact, day) for fact in FACTS for day in self.days] + [
            (model, month) for model in BY_MONTH for month in months
        ]

    def build(self, model: str, partition: str, **changes: Any) -> None:
        number = sum(len(rows) for rows in self.builds.values()) + 1
        self.builds.setdefault((model, partition), []).append(
            {
                "mart_build_id": number,
                "status": "built",
                "run_id": f"run-{number}",
                "run_mode": "hourly",
                "reason": "named",
                "row_count": 10,
                "content_digest": f"digest of {model} {partition}",
                "silver_tables": ["gdelt_gkg_doc"],
                "silver_partition_version_id": 7,
                "match_version": self.match_version,
                "bridge_revision": self.revision,
                **changes,
            }
        )

    def everything_done(self) -> None:
        """A range after the six phases: loaded, built, read, fresh, and built twice."""
        self.ledger("loaded")
        self.built = set(self.days)
        for _ in range(2):
            for model, partition in self.partitions():
                self.build(model, partition)

    # --- the commands -----------------------------------------------------------------------

    def run(self, *arguments: str, stdin: str | None = None, timeout: float = 3600) -> Result:
        words = list(arguments)
        text = " ".join("gbmi" if word == GBMI else word for word in words)
        if self.cut_at is not None and text.startswith(self.cut_at):
            self.cut_at = None
            raise CutError(text)
        self.calls.append(text)
        if words[0] == GBMI:
            return self._gbmi(words[1:], stdin)
        assert words[0] == "airflow", text
        return self._airflow(words[1:])

    @staticmethod
    def _answer(document: Any) -> Result:
        return Result(0, json.dumps(document))

    def _ingest(self, limit: int) -> None:
        left = limit
        for key in sorted(self.slots):
            states = self.slots[key]
            movable = max(
                0, states.get("listed", 0) - (self.stuck if key == min(self.slots) else 0)
            )
            moved = min(movable, left)
            if moved:
                states["listed"] -= moved
                states["verified"] = states.get("verified", 0) + moved
                left -= moved
        for states in self.slots.values():
            if states.get("listed") == 0:
                del states["listed"]

    def _build_day(self, day: str) -> None:
        self.built.add(day)
        for feed in dr1.FEEDS:
            states = self.slots.get((day, feed), {})
            states["loaded"] = states.get("loaded", 0) + states.pop("verified", 0)

    def _gbmi(self, words: list[str], stdin: str | None) -> Result:
        command = " ".join(words[:2])
        if command == "ledger status":
            return self._answer(
                [
                    {"feed": feed, "slot_date": day, "state": state, "slots": slots}
                    for (day, feed), states in sorted(self.slots.items())
                    for state, slots in sorted(states.items())
                ]
            )
        if command == "gdelt enqueue":
            for day in self.days:
                for feed in dr1.FEEDS:
                    self.slots.setdefault((day, feed), {"listed": 96})
            return self._answer({"listed": 96 * 3 * len(self.days)})
        if command == "gdelt ingest":
            self._ingest(int(words[words.index("--batch-limit") + 1]))
            return self._answer({"verified": 1})
        if command == "silver days":
            return self._answer(
                {
                    "days": [
                        {"day": day, "built": day in self.built, "tables": {}} for day in self.days
                    ]
                }
            )
        if command == "silver build-day":
            self._build_day(words[words.index("--day") + 1])
            return self._answer({"export": {}, "mentions": {}, "gkg": {}})
        if command == "er status":
            return self._answer(
                {"match_version": self.match_version, "check": {"units_not_read_yet": self.unread}}
            )
        if command == "marts status":
            marts = {
                model: {"set_aside": self.aside.get(model, [])} for model in (*FACTS, *BY_MONTH)
            }
            marts["fct_gdelt_event_daily"]["stale"] = []
            return self._answer(
                {
                    "days_of_the_next_run": self.stale[:10],
                    "daily_build_recorded": self.daily_build,
                    "set_aside": [],
                    "marts": marts,
                }
            )
        if command == "marts builds":
            return self._answer(
                {
                    "partitions": [
                        {
                            "model": model,
                            "partition": partition,
                            "builds": self.builds.get((model, partition), []),
                        }
                        for model, partition in self.partitions()
                    ]
                }
            )
        if command == "ledger completeness":
            return self._answer(
                [
                    {"feed": feed, "slot_date": day, "completeness": self.completeness}
                    for day in self.days
                    for feed in (*dr1.FEEDS, None)
                ]
            )
        if command == "artifacts put":
            assert stdin is not None
            self.stored[words[2]] = stdin
            return self._answer({"location": f"s3://ops/artifacts/{words[2]}", "bytes": len(stdin)})
        raise AssertionError(f"the stand-in knows no command gbmi {' '.join(words)}")

    def _start(self, dag: str, run_id: str, conf: dict[str, Any]) -> None:
        # Airflow starts no run of a paused DAG: a drill which forgets the switch would wait
        # for ever.
        assert not self.paused[dag], f"{dag} is paused: the run {run_id} would never start"
        self.states[run_id] = "failed" if dag in self.failing else "success"
        if dag == INGEST:
            self._ingest(int(conf["batch_limit"]))
        elif dag == ER:
            self.unread = max(0, self.unread - 48)
        elif dag == MARTS:
            if conf.get("mode") == "daily":
                self.daily_build = True
            days = conf.get("partitions") or self.stale[:10]
            self.stale = [day for day in self.stale if day not in days]
            months = sorted({day[:4] + day[5:7] for day in days})
            for fact in FACTS:
                for day in days:
                    self.build(fact, day)
            for model in BY_MONTH:
                for month in months:
                    self.build(model, month)

    def _airflow(self, words: list[str]) -> Result:
        command = " ".join(words[:2])
        if command == "dags details":
            return self._answer([{"dag_id": words[2], "is_paused": str(self.paused[words[2]])}])
        if command in ("dags pause", "dags unpause"):
            self.paused[words[2]] = command == "dags pause"
            return Result(0, "")
        if command == "dags list-runs":
            dag, state = words[2], words[words.index("--state") + 1]
            if state == "queued":
                return self._answer([])
            if dag == DAILY and self.backfill:
                day = self.backfill.pop(0)
                if day not in self.failing_days:
                    self._build_day(day)
                    self.succeeded.add(day)
                return self._answer([{"dag_id": dag, "run_id": f"backfill__{day}T16:25:00+00:00"}])
            waiting = self.busy.get(dag) or [0]
            number = waiting.pop(0) if len(waiting) > 1 else waiting[0]
            return self._answer(
                [{"dag_id": dag, "run_id": f"scheduled__{n}"} for n in range(number)]
            )
        if command == "dags trigger":
            conf = json.loads(words[words.index("--conf") + 1])
            self._start(words[2], words[words.index("--run-id") + 1], conf)
            return Result(0, "")
        if command == "dags state":
            return Result(0, f"a line of a log\n{self.states[words[3]]}\n")
        if command == "backfill create":
            start = date.fromisoformat(words[words.index("--from-date") + 1][:10])
            end = date.fromisoformat(words[words.index("--to-date") + 1][:10])
            window = [
                (start + timedelta(days=n - 1 + self.dry_run_shift)).isoformat()
                for n in range((end - start).days + 1)
            ]
            # Airflow creates a run for a day without a run and for a day whose run failed.
            logical = [day for day in window if day not in self.succeeded]
            if "--dry-run" in words:
                return Result(0, dry_run(start, end, logical))
            if self.refusals:
                self.refusals -= 1
                return Result(1, "", ALREADY_RUNNING)
            self.backfill = logical
            return Result(0, "")
        raise AssertionError(f"the stand-in knows no command airflow {' '.join(words)}")

    # --- what a test reads ------------------------------------------------------------------

    def changes(self) -> list[str]:
        """The calls which change the stack, without the store of the summary."""
        reads = (
            "gbmi ledger",
            "gbmi silver days",
            "gbmi er status",
            "gbmi marts status",
            "gbmi marts builds",
            "gbmi artifacts put",
            "airflow dags details",
            "airflow dags list-runs",
            "airflow dags state",
        )
        return [call for call in self.calls if not call.startswith(reads)]

    def runs(self, dag: str) -> list[dict[str, Any]]:
        """The parameters of the runs which the drill started for a DAG."""
        started = [call for call in self.calls if call.startswith(f"airflow dags trigger {dag} ")]
        return [json.loads(call[call.index("--conf ") + 7 :]) for call in started]


def backfill(stack: Stack, timer: Clock | None = None, **options: Any) -> Backfill:
    timer = timer or Clock()
    return Backfill(
        runner=stack, first=FIRST, last=LAST, sleep=timer.sleep, now=timer.now, **options
    )


# --- a phase which finds the work done ---------------------------------------------------------


@pytest.mark.parametrize("commands", [dr1.DAGS, dr1.PACKAGE])
@pytest.mark.parametrize("phase", ["enqueue", "drain", "silver", "marts", "rebuild"])
def test_a_phase_which_finds_the_work_done_does_nothing(phase: str, commands: str) -> None:
    stack = Stack()
    stack.everything_done()

    summary = backfill(stack, commands=commands).run(phase)

    assert (summary["status"], summary["error"]) == (dr1.NOTHING, None)
    assert stack.changes() == []
    assert stack.paused == {INGEST: False, DAILY: False, ER: True, MARTS: True}


def test_the_six_phases_in_order_build_a_range_and_the_last_phase_passes() -> None:
    stack = Stack()
    stack.unread = 60
    stack.stale = list(stack.days)
    stack.daily_build = False
    drill = backfill(
        stack, commands=dr1.PACKAGE, batch_limit=500, clock="2026-12-02T16:25:00+00:00"
    )

    statuses = {phase: drill.run(phase)["status"] for phase in dr1.PHASES}

    assert statuses == dict.fromkeys(dr1.PHASES, dr1.DONE)
    assert stack.built == set(stack.days)
    assert {state for states in stack.slots.values() for state in states} == {"loaded"}
    # Entity resolution read every unit and is paused; marts_build has the pause state again.
    assert (stack.unread, stack.paused[ER], stack.paused[MARTS]) == (0, True, True)
    # The first run of the stack takes the daily path; the second build names the days.
    assert stack.runs(MARTS) == [
        {"mode": "daily"},
        {"mode": "hourly", "partitions": stack.days},
    ]
    assert len(stack.runs(ER)) == 2
    # A second start of each phase finds the work done.
    again = {phase: drill.run(phase)["status"] for phase in dr1.PHASES[:5]}
    assert again == dict.fromkeys(dr1.PHASES[:5], dr1.NOTHING)


# --- enqueue and drain -------------------------------------------------------------------------


def test_enqueue_reads_the_master_list_once_for_a_range_without_rows() -> None:
    stack = Stack()

    summary = backfill(stack).run("enqueue")

    assert summary["status"] == dr1.DONE
    assert stack.changes() == ["gbmi gdelt enqueue --from 2026-11-29 --to 2026-12-01"]
    assert summary["facts"]["slots"] == {"listed": 864}
    assert summary["facts"]["days_with_a_slot_which_is_still_expected"] == []


def test_a_slot_which_is_only_expected_sends_enqueue_to_the_master_list_again() -> None:
    stack = Stack()
    stack.ledger("loaded")
    stack.slots[("2026-11-30", "gkg")] = {"loaded": 95, "expected": 1}

    summary = backfill(stack).run("enqueue")

    assert summary["status"] == dr1.DONE
    assert summary["facts"]["days_with_a_slot_which_is_still_expected"] == ["2026-11-30"]


def test_a_drain_which_is_cut_continues_with_the_slots_which_are_left() -> None:
    stack = Stack()
    stack.ledger("listed")
    drill = backfill(stack, commands=dr1.PACKAGE, batch_limit=300)
    # 864 files in runs of 300: the host stops during the second run.
    stack.cut_at = "gbmi gdelt ingest"
    with pytest.raises(CutError):
        drill.run("drain")
    first = [call for call in stack.calls if call.startswith("gbmi gdelt ingest")]
    assert first == []

    summary = drill.run("drain")

    assert (summary["status"], summary["facts"]["ingest_runs"]) == (dr1.DONE, 3)
    assert summary["facts"]["slots"] == {"verified": 864}
    assert drill.run("drain")["status"] == dr1.NOTHING


def test_the_drain_of_the_host_starts_runs_of_gdelt_ingest_and_waits_for_a_scheduled_run() -> None:
    stack, clock = Stack(), Clock()
    stack.ledger("listed")
    stack.paused[INGEST] = True
    stack.busy[INGEST] = [1, 1, 0]

    summary = backfill(stack, clock, batch_limit=1500).run("drain")

    assert summary["status"] == dr1.DONE
    assert stack.runs(INGEST) == [{"batch_limit": 1500}]
    # The scheduled run ends first: two looks find the run, and the drill sleeps twice.
    assert clock.sleeps == [15.0, 15.0]
    # The DAG was paused, is switched on for the phase and is paused again.
    assert [call for call in stack.changes() if "pause" in call] == [
        f"airflow dags unpause {INGEST}",
        f"airflow dags pause {INGEST}",
    ]
    assert stack.paused[INGEST] is True


def test_a_quarantined_slot_stops_the_drain_before_any_download() -> None:
    stack = Stack()
    stack.ledger("listed")
    stack.slots[("2026-11-30", "export")] = {"listed": 95, "quarantined": 1}

    summary = backfill(stack, commands=dr1.PACKAGE).run("drain")

    assert summary["status"] == dr1.FAILED
    assert "1 slot(s) of the range are quarantined" in summary["error"]
    assert summary["facts"]["slots"] == {"listed": 863, "quarantined": 1}
    assert stack.changes() == []


def test_a_drain_without_progress_stops_and_names_the_slots_which_are_left() -> None:
    stack = Stack()
    stack.ledger("listed")
    stack.stuck = 4

    summary = backfill(stack, commands=dr1.PACKAGE, batch_limit=2000).run("drain")

    assert summary["status"] == dr1.FAILED
    assert "4 slot(s) of the range stay listed after 3 ingest run(s)" in summary["error"]
    assert summary["facts"]["slots"] == {"listed": 4, "verified": 860}


# --- silver ------------------------------------------------------------------------------------


def test_the_silver_phase_of_the_package_builds_the_missing_days_and_continues_after_a_cut() -> (
    None
):
    stack = Stack()
    stack.ledger("verified")
    stack.built = {"2026-11-29"}
    drill = backfill(stack, commands=dr1.PACKAGE, clock="2026-12-02T16:25:00+00:00")
    stack.cut_at = "gbmi silver build-day --day 2026-12-01"
    with pytest.raises(CutError):
        drill.run("silver")
    assert stack.built == {"2026-11-29", "2026-11-30"}

    summary = drill.run("silver")

    assert summary["status"] == dr1.DONE
    assert summary["facts"]["built_by_the_phase"] == ["2026-12-01"]
    assert stack.changes() == [
        "gbmi silver build-day --day 2026-11-30 --as-of 2026-12-02T16:25:00+00:00",
        "gbmi silver build-day --day 2026-12-01 --as-of 2026-12-02T16:25:00+00:00",
    ]


def test_the_silver_phase_waits_for_a_running_backfill_and_creates_no_second_one() -> None:
    stack, clock = Stack(), Clock()
    stack.ledger("verified")
    stack.backfill = list(stack.days)

    summary = backfill(stack, clock).run("silver")

    assert summary["status"] == dr1.DONE
    assert summary["facts"]["waited_for_a_running_backfill"] is True
    assert "backfill" not in summary["facts"]
    assert [call for call in stack.calls if call.startswith("airflow backfill")] == []
    assert stack.built == set(stack.days)
    assert len(clock.sleeps) == 3


def test_the_silver_phase_creates_one_backfill_for_the_days_which_are_left() -> None:
    stack, clock = Stack(), Clock()
    stack.ledger("verified")
    stack.built = {"2026-11-29"}

    summary = backfill(stack, clock).run("silver")

    # The two dates are the times at which the runs may start: the days after the days to build.
    command = (
        f"airflow backfill create --dag-id {DAILY} --from-date 2026-12-01T16:25:00+00:00 "
        "--to-date 2026-12-02T16:25:00+00:00 --max-active-runs 1 --reprocess-behavior failed"
    )
    assert summary["status"] == dr1.DONE
    assert stack.changes() == [f"{command} --dry-run", command]
    assert summary["facts"]["backfill"] == {
        "from": "2026-11-30",
        "to": "2026-12-01",
        "days": ["2026-11-30", "2026-12-01"],
        "command": command,
    }
    assert summary["facts"]["built_by_the_phase"] == ["2026-11-30", "2026-12-01"]
    assert stack.built == set(stack.days)


def test_two_failed_days_which_are_not_neighbours_are_built_by_a_second_backfill() -> None:
    first, last = date(2026, 11, 26), date(2026, 12, 1)
    stack = Stack(first, last)
    stack.ledger("verified")
    stack.failing_days = {"2026-11-27", "2026-11-30"}
    clock = Clock()
    drill = Backfill(runner=stack, first=first, last=last, sleep=clock.sleep, now=clock.now)

    failed = drill.run("silver")

    assert failed["status"] == dr1.FAILED
    assert "2 day(s) of the range have no day build" in failed["error"]
    assert failed["facts"]["days_without_a_day_build"] == ["2026-11-27", "2026-11-30"]

    # The cause is repaired, and the phase starts again. Airflow creates a run for a failed
    # day only: the dry run names two of the four days between the two dates of the command.
    stack.failing_days = set()
    summary = drill.run("silver")

    assert summary["status"] == dr1.DONE
    assert summary["facts"]["backfill"]["days"] == ["2026-11-27", "2026-11-30"]
    command = summary["facts"]["backfill"]["command"]
    assert "--from-date 2026-11-28T16:25:00+00:00 --to-date 2026-12-01T16:25:00+00:00" in command
    assert stack.built == set(stack.days)


def test_a_dry_run_which_names_other_days_creates_no_backfill() -> None:
    stack = Stack()
    stack.ledger("verified")
    stack.dry_run_shift = 1

    summary = backfill(stack).run("silver")

    assert summary["status"] == dr1.FAILED
    assert "names the logical dates ['2026-12-02'], outside the days" in summary["error"]
    assert [call for call in stack.changes() if "--dry-run" not in call] == []


def test_a_day_whose_run_succeeded_without_a_day_build_creates_no_backfill() -> None:
    stack = Stack()
    stack.ledger("verified")
    stack.built = {"2026-11-29"}
    # The date of the day stands in the lines of the dry run above the table: as the first
    # date of the command and as the day of the clock. No row of the table names the day.
    stack.succeeded = {"2026-12-01"}

    summary = backfill(stack).run("silver")

    assert summary["status"] == dr1.FAILED
    assert "names no run for the days ['2026-12-01']" in summary["error"]
    assert [call for call in stack.changes() if "--dry-run" not in call] == []


def test_a_backfill_which_airflow_refuses_for_an_earlier_one_is_asked_for_again() -> None:
    stack, clock = Stack(), Clock()
    stack.ledger("verified")
    stack.refusals = 2

    summary = backfill(stack, clock).run("silver")

    assert summary["status"] == dr1.DONE
    created = [call for call in stack.changes() if "backfill create" in call]
    assert len([call for call in created if "--dry-run" not in call]) == 3
    assert clock.sleeps[:2] == [15.0, 15.0]
    assert stack.built == set(stack.days)


def test_a_backfill_which_airflow_keeps_refusing_stops_the_phase() -> None:
    stack, clock = Stack(), Clock()
    stack.ledger("verified")
    stack.refusals = 1000

    summary = backfill(stack, clock).run("silver")

    assert summary["status"] == dr1.FAILED
    assert "Another backfill is running" in summary["error"]
    # The drill asks for three minutes, every 15 seconds.
    assert clock.sleeps == [15.0] * 13
    assert stack.built == set()


def test_the_silver_phase_comes_after_the_drain() -> None:
    stack = Stack()
    stack.ledger("listed")

    summary = backfill(stack).run("silver")

    assert summary["status"] == dr1.FAILED
    assert "the phase drain comes before the builds" in summary["error"]
    assert stack.changes() == []


# --- marts and rebuild ---------------------------------------------------------------------------


def test_the_marts_phase_reads_every_unit_and_builds_until_no_day_is_stale() -> None:
    stack = Stack(date(2026, 11, 1), date(2026, 11, 25))
    stack.everything_done()
    stack.unread = 100
    stack.stale = list(stack.days)
    stack.paused[MARTS] = False
    drill = Backfill(runner=stack, first=date(2026, 11, 1), last=date(2026, 11, 25))

    summary = drill.run("marts")

    assert summary["status"] == dr1.DONE
    # 100 units in runs of 48, and 25 days in runs of 10.
    assert (summary["facts"]["er_resolve_runs"], summary["facts"]["marts_build_runs"]) == (3, 3)
    assert stack.runs(MARTS) == [{"mode": "hourly"}] * 3
    assert (stack.unread, stack.stale) == (0, [])
    # er_resolve stays paused for the phases after; marts_build was switched on, and stays on.
    assert (stack.paused[ER], stack.paused[MARTS]) == (True, False)


def test_the_marts_phase_pauses_an_er_resolve_which_is_switched_on() -> None:
    stack = Stack()
    stack.everything_done()
    stack.paused[ER] = False

    summary = backfill(stack).run("marts")

    assert summary["status"] == dr1.NOTHING
    assert stack.changes() == [f"airflow dags pause {ER}"]


def test_a_partition_which_is_set_aside_stops_the_marts_phase() -> None:
    stack = Stack()
    stack.everything_done()
    stack.stale = ["2026-11-30"]
    stack.aside = {"fct_news_document": ["2026-11-29"]}

    summary = backfill(stack).run("marts")

    assert summary["status"] == dr1.FAILED
    assert "1 partition(s) are set aside" in summary["error"]
    assert summary["facts"]["set_aside"] == ["fct_news_document 2026-11-29"]
    assert stack.runs(MARTS) == []


def test_the_marts_phase_needs_a_published_match_version() -> None:
    stack = Stack()
    stack.everything_done()
    stack.match_version = None

    summary = backfill(stack).run("marts")

    assert summary["status"] == dr1.FAILED
    assert "no match version is published" in summary["error"]


def test_a_failed_run_stops_the_phase_and_gives_the_dag_its_pause_state_back() -> None:
    stack = Stack()
    stack.everything_done()
    stack.stale = ["2026-11-30"]
    stack.failing = {MARTS}

    summary = backfill(stack).run("marts")

    assert summary["status"] == dr1.FAILED
    assert "of marts_build failed" in summary["error"]
    assert stack.paused[MARTS] is True


def stale_day_with_a_paused_marts_build() -> Stack:
    stack = Stack()
    stack.everything_done()
    stack.stale = ["2026-11-30"]
    return stack


def test_a_dag_is_paused_again_only_after_a_scheduled_run_has_ended() -> None:
    stack, clock = stale_day_with_a_paused_marts_build(), Clock()
    # The DAG is switched on for the phase, and a scheduled run starts beside the run of the
    # drill: Airflow starts no task of a run inside a paused DAG.
    stack.busy[MARTS] = [0, 1, 0]

    summary = backfill(stack, clock).run("marts")

    assert summary["status"] == dr1.DONE
    assert clock.sleeps == [15.0]
    assert [call for call in stack.changes() if "pause" in call] == [
        f"airflow dags unpause {MARTS}",
        f"airflow dags pause {MARTS}",
    ]
    assert "dags_paused_with_a_run_inside" not in summary


def test_a_run_which_starts_between_the_look_and_the_pause_gets_the_dag_back() -> None:
    stack = stale_day_with_a_paused_marts_build()
    stack.busy[MARTS] = [0, 0, 1, 0]

    summary = backfill(stack).run("marts")

    assert summary["status"] == dr1.DONE
    assert [call for call in stack.changes() if "pause" in call] == [
        f"airflow dags unpause {MARTS}",
        f"airflow dags pause {MARTS}",
        f"airflow dags unpause {MARTS}",
        f"airflow dags pause {MARTS}",
    ]
    assert stack.paused[MARTS] is True
    assert "dags_paused_with_a_run_inside" not in summary


def test_a_dag_which_is_paused_with_a_run_inside_stands_in_the_summary() -> None:
    stack, clock = stale_day_with_a_paused_marts_build(), Clock()
    # A scheduled run which does not end before the time of the phase is over.
    stack.busy[MARTS] = [0, 1]

    summary = backfill(stack, clock, limit=60.0).run("marts")

    assert summary["status"] == dr1.DONE
    assert stack.paused[MARTS] is True
    assert summary["dags_paused_with_a_run_inside"] == {MARTS: ["scheduled__0"]}
    # The next phase starts with an empty list.
    stack.busy[MARTS] = [0]
    assert "dags_paused_with_a_run_inside" not in backfill(stack, clock).run("rebuild")


def test_the_rebuild_names_the_days_without_a_second_build_ten_for_each_run() -> None:
    first, last = date(2026, 11, 1), date(2026, 11, 25)
    stack = Stack(first, last)
    stack.ledger("loaded")
    for model, partition in stack.partitions():
        stack.build(model, partition)
    # Two days have their second build already.
    for fact in FACTS:
        for day in ("2026-11-03", "2026-11-04"):
            stack.build(fact, day)

    summary = Backfill(runner=stack, first=first, last=last).run("rebuild")

    named = [day for day in stack.days if day not in ("2026-11-03", "2026-11-04")]
    assert summary["status"] == dr1.DONE
    assert summary["facts"] == {"days_named": named, "runs": 3}
    assert stack.runs(MARTS) == [
        {"mode": "hourly", "partitions": named[:10]},
        {"mode": "hourly", "partitions": named[10:20]},
        {"mode": "hourly", "partitions": named[20:]},
    ]
    assert stack.paused[MARTS] is True


def test_a_month_without_two_comparable_builds_is_rebuilt_through_one_of_its_days() -> None:
    stack = Stack()
    stack.everything_done()
    # A publication between the two builds of one aggregate of December.
    stack.builds[("fct_company_news_daily", "202612")][-1]["bridge_revision"] = 4

    summary = backfill(stack).run("rebuild")

    assert summary["status"] == dr1.DONE
    assert stack.runs(MARTS) == [{"mode": "hourly", "partitions": ["2026-12-01"]}]


def test_the_rebuild_refuses_to_start_while_er_resolve_is_switched_on() -> None:
    stack = Stack()
    stack.ledger("loaded")
    stack.paused[ER] = False

    summary = backfill(stack).run("rebuild")

    assert summary["status"] == dr1.FAILED
    assert "er_resolve is switched on" in summary["error"]
    assert stack.changes() == []


# --- assert ------------------------------------------------------------------------------------


def test_the_last_phase_passes_when_each_partition_has_two_equal_builds() -> None:
    stack = Stack()
    stack.everything_done()

    summary = backfill(stack).run("assert")

    assert (summary["status"], summary["error"]) == (dr1.DONE, None)
    # Three days of two facts, and two months of the events mart and of the three aggregates.
    assert summary["facts"] == {
        "partitions": 14,
        "partitions_compared": 14,
        "lowest_completeness": 1.0,
        "problems": [],
    }
    assert stack.changes() == []


def test_the_last_phase_refuses_two_builds_with_different_inputs() -> None:
    stack = Stack()
    stack.everything_done()
    newest = stack.builds[("fct_company_news_daily", "202611")][-1]
    # The content differs too: the phase does not compare builds which read different inputs.
    newest.update(bridge_revision=4, content_digest="another digest")

    summary = backfill(stack).run("assert")

    assert summary["status"] == dr1.FAILED
    assert summary["facts"]["partitions_compared"] == 13
    (problem,) = summary["facts"]["problems"]
    assert problem.startswith("fct_company_news_daily 202611: the builds ")
    assert "read different inputs, so their content is not compared" in problem


def test_two_builds_from_the_same_inputs_with_another_content_fail_the_drill() -> None:
    stack = Stack()
    stack.everything_done()
    stack.builds[("fct_news_document", "2026-11-30")][-1].update(row_count=11, content_digest="x")

    summary = backfill(stack).run("assert")

    assert summary["status"] == dr1.FAILED
    (problem,) = summary["facts"]["problems"]
    assert "read the same inputs and differ: 10 and 11 rows" in problem


def test_a_partition_with_one_build_and_a_day_below_the_completeness_are_problems() -> None:
    stack = Stack()
    stack.everything_done()
    stack.builds[("fct_news_org_mention", "2026-12-01")].pop()
    stack.builds[("fct_gdelt_event_daily", "202612")][-1]["status"] = "planned"
    stack.completeness = 0.99

    summary = backfill(stack).run("assert")

    assert summary["status"] == dr1.FAILED
    assert summary["facts"]["problems"] == [
        "fct_gdelt_event_daily 202612: 1 recorded build(s); the phase rebuild builds the second",
        "fct_news_org_mention 2026-12-01: 1 recorded build(s); the phase rebuild builds the second",
        "the completeness is below 99.5% for the days ['2026-11-29', '2026-11-30', '2026-12-01']",
    ]


# --- the summary, the time limit, the command line ------------------------------------------------


def test_the_summary_of_a_phase_is_stored_below_the_artifacts_folder() -> None:
    stack = Stack()
    stack.everything_done()

    summary = backfill(stack).run("assert")

    ((key, text),) = stack.stored.items()
    assert key.startswith("drills/dr1_assert_") and key.endswith("Z.json")
    assert summary["stored"] == f"s3://ops/artifacts/{key}"
    stored = json.loads(text)
    assert stored == {name: value for name, value in summary.items() if name != "stored"}
    assert (stored["drill"], stored["phase"], stored["from"], stored["to"]) == (
        "DR1",
        "assert",
        "2026-11-29",
        "2026-12-01",
    )


def test_a_phase_which_waits_longer_than_its_limit_stops_and_can_start_again() -> None:
    stack, clock = Stack(), Clock()
    stack.everything_done()
    stack.stale = ["2026-11-30"]
    # A scheduled run of marts_build which does not end.
    stack.busy[MARTS] = [1]

    summary = backfill(stack, clock, limit=60.0).run("marts")

    assert summary["status"] == dr1.FAILED
    assert "start the phase again, and the phase continues from the state" in summary["error"]
    assert stack.runs(MARTS) == []
    assert stack.paused[MARTS] is True


def test_a_command_which_fails_stops_the_phase_with_the_words_of_the_command() -> None:
    class Broken(Stack):
        def _gbmi(self, words: list[str], stdin: str | None) -> Result:
            if words[:2] == ["silver", "days"]:
                return Result(1, "", "gbmi silver days: the range ends before it starts")
            return super()._gbmi(words, stdin)

    summary = backfill(Broken()).run("silver")

    assert summary["status"] == dr1.FAILED
    assert summary["error"].startswith("gbmi silver days --from 2026-11-29 --to 2026-12-01 ended")
    assert "the range ends before it starts" in summary["error"]


def test_the_command_line_names_a_phase_and_a_range(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stack = Stack()
    stack.everything_done()
    prefixes: list[list[str]] = []

    def runner(prefix: list[str]) -> Stack:
        prefixes.append(list(prefix))
        return stack

    monkeypatch.setattr(dr1, "Runner", runner)

    code = dr1.main(["assert", "--from", "2026-11-29", "--to", "2026-12-01"])

    printed = json.loads(capsys.readouterr().out)
    assert (code, printed["status"], printed["phase"]) == (0, dr1.DONE, "assert")
    assert prefixes == [["docker", "exec", "-i", "gbmi-airflow-scheduler-1"]]
    # A range which ends before it starts is refused before any command.
    assert dr1.main(["assert", "--from", "2026-12-02", "--to", "2026-12-01"]) == 2
    # A failed phase gives the exit code 1.
    stack.completeness = 0.5
    assert dr1.main(["assert", "--from", "2026-11-29", "--to", "2026-12-01"]) == 1


def test_the_script_imports_the_standard_library_only() -> None:
    # The host runs the script with its own Python, outside the containers.
    import ast
    import sys
    from pathlib import Path

    tree = ast.parse(Path(dr1.__file__).read_text(encoding="utf-8"))
    modules = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module.split(".")[0])
    assert modules <= set(sys.stdlib_module_names)
