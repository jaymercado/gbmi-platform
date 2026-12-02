"""The DAG files as Airflow loads them (week 2 plan WP-07; blueprint 8.1 and 10).

The tests run with the interpreter of Airflow inside the image (``make test-dags``), with the
standard library module unittest: the Airflow environment has no pytest, and no package is
added to the Airflow environment without need.
"""

from __future__ import annotations

import json
import os
import subprocess
import unittest
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import attrs
import jinja2

DAGS = Path(__file__).resolve().parents[2] / "dags"
GDELT_DAGS = ("gdelt_ingest", "gdelt_silver_hourly", "gdelt_silver_daily")
#: The three SEC DAGs of week 3, each with its one task which asks the SEC.
SEC_DAGS = {"sec_filings": "filings", "sec_reference_daily": "reference", "sec_xbrl_facts": "facts"}
TRACER = "tracer_gdelt_events"
#: The mart build: the plan task, two dbt groups of Cosmos and the record task.
MARTS = "marts_build"
#: The runs of entity resolution (week 4 plan 3.3).
ER = "er_resolve"
GBMI_PYTHON = "/opt/venvs/gbmi/bin/python"
DBT_MANIFEST = Path(__file__).resolve().parents[2] / "dbt" / "target" / "manifest.json"
#: The tasks which commit to silver tables, for each DAG.
SILVER_WRITERS = {
    "gdelt_ingest": set(),
    "gdelt_silver_hourly": {"build_units"},
    "gdelt_silver_daily": {"build_export", "build_mentions", "build_gkg"},
    TRACER: {"build_silver"},
    # The SEC tasks commit to the five SEC tables only, and no other job writes the five
    # tables: the tasks take the pool sec_api and not the pool silver_writer (D49).
    **{dag_id: set() for dag_id in SEC_DAGS},
    # The plan task of the mart build pins the lake tables: no silver build may commit between
    # two pins of one run, so the task takes the pool of the writers (week 4 plan 3.3).
    MARTS: {"plan"},
    # The run of entity resolution commits to the decision table.
    ER: {"resolve"},
}
#: The task after each task, for the scheduled DAGs.
ORDER = {
    "gdelt_ingest": {
        "reconcile": {"ingest"},
        "ingest": {"report_overdue"},
        "report_overdue": set(),
    },
    "gdelt_silver_hourly": {"find_units": {"build_units"}, "build_units": set()},
    "gdelt_silver_daily": {
        "build_export": {"build_mentions"},
        "build_mentions": {"build_gkg"},
        "build_gkg": {"summary"},
        "summary": set(),
    },
    **{dag_id: {name: {"summary"}, "summary": set()} for dag_id, name in SEC_DAGS.items()},
}


def load(schedules: str = "on", **settings: str) -> tuple[Any, list[str]]:
    """Load the DAG files as the DAG processor does; also give the commands the import started.

    ``settings`` are more variables of the environment of the stack, for example DBT_TARGET.
    """
    from airflow.dag_processing.dagbag import BundleDagBag

    started: list[str] = []
    real = subprocess.Popen.__init__

    def recording(self: Any, args: Any, *rest: Any, **options: Any) -> None:
        started.append(args if isinstance(args, str) else " ".join(str(part) for part in args))
        real(self, args, *rest, **options)

    with (
        mock.patch.dict(os.environ, {"GBMI_DAG_SCHEDULES": schedules, **settings}),
        mock.patch.object(subprocess.Popen, "__init__", recording),
    ):
        bag = BundleDagBag(dag_folder=DAGS, bundle_path=DAGS, bundle_name="gbmi")
    return bag, started


def timetable_of(dag: Any) -> dict[str, Any]:
    """The declared timetable of a DAG, with the time zone by its name."""
    declared = attrs.asdict(dag.timetable)
    return {
        **declared,
        "type": type(dag.timetable).__name__,
        "timezone": getattr(declared["timezone"], "name", str(declared["timezone"])),
    }


def timetables_of(dag: Any) -> list[dict[str, Any]]:
    """The cron schedules of a DAG with several schedules in one timetable, in the given order."""
    return [
        {
            "expression": part.expression,
            "timezone": getattr(part.timezone, "name", str(part.timezone)),
            "interval": part.interval,
        }
        for part in dag.timetable.timetables
    ]


def is_dbt(task_id: str) -> bool:
    """True for a task of a Cosmos group."""
    return task_id.split(".")[0] in ("dbt", "dbt_core", "dbt_news")


def model_of(task_id: str) -> str:
    """The model or the seed of a dbt task. A model with tests has the tasks <name>.run and
    <name>.test; a model without tests has the one task <name>_run."""
    parts = task_id.split(".")
    if len(parts) == 3:
        return parts[1]
    for suffix in ("_run", "_seed", "_test"):
        if parts[1].endswith(suffix):
            return parts[1][: -len(suffix)]
    return parts[1]


def render(template: str, **context: Any) -> str:
    """Render a template as a task does: a name which the context lacks is an error."""
    environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True)
    return environment.from_string(template).render(**context)


class DagFilesTest(unittest.TestCase):
    bag: Any
    started: list[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.bag, cls.started = load()

    def test_every_dag_file_imports_without_an_error(self) -> None:
        self.assertEqual(self.bag.import_errors, {})
        # Nine DAGs since week 4.
        self.assertEqual(sorted(self.bag.dags), sorted([*GDELT_DAGS, *SEC_DAGS, TRACER, MARTS, ER]))

    def test_the_import_starts_no_dbt_command(self) -> None:
        # Cosmos renders the dbt models from the prebuilt manifest (spike answer B3).
        self.assertEqual([command for command in self.started if "dbt" in command], [])

    def test_each_dag_runs_one_run_at_a_time_and_does_not_catch_up(self) -> None:
        for dag_id, dag in self.bag.dags.items():
            with self.subTest(dag=dag_id):
                self.assertEqual(dag.max_active_runs, 1)
                self.assertIs(dag.catchup, False)
                # New DAGs start paused: the stack sets the rule, and no DAG overrides the rule.
                self.assertIsNone(dag.is_paused_upon_creation)

    def test_each_task_has_an_execution_timeout(self) -> None:
        for dag_id, dag in self.bag.dags.items():
            for task in dag.tasks:
                with self.subTest(dag=dag_id, task=task.task_id):
                    self.assertIsInstance(task.execution_timeout, timedelta)
                    self.assertGreater(task.execution_timeout, timedelta(0))

    def test_each_task_which_writes_to_silver_uses_the_pool_silver_writer(self) -> None:
        for dag_id, writers in SILVER_WRITERS.items():
            with self.subTest(dag=dag_id):
                tasks = self.bag.dags[dag_id].tasks
                in_the_pool = {task.task_id for task in tasks if task.pool == "silver_writer"}
                self.assertEqual(in_the_pool, writers)

    def test_each_python_task_runs_in_the_gbmi_environment(self) -> None:
        for dag_id, dag in self.bag.dags.items():
            for task in dag.tasks:
                if is_dbt(task.task_id):
                    continue  # dbt runs through Cosmos with the executable of the dbt environment
                with self.subTest(dag=dag_id, task=task.task_id):
                    self.assertEqual(task.python, GBMI_PYTHON)
                    self.assertIs(task.expect_airflow, False)

    def test_the_schedules_are_the_schedules_of_the_week_2_plan(self) -> None:
        cron = {"type": "CronTriggerTimetable", "timezone": "UTC", "run_immediately": False}
        self.assertEqual(
            timetable_of(self.bag.dags["gdelt_ingest"]),
            {**cron, "expression": "8,23,38,53 * * * *", "interval": timedelta(0)},
        )
        self.assertEqual(
            timetable_of(self.bag.dags["gdelt_silver_hourly"]),
            {**cron, "expression": "11,26,41,56 * * * *", "interval": timedelta(0)},
        )
        self.assertEqual(
            timetable_of(self.bag.dags["gdelt_silver_daily"]),
            {**cron, "expression": "25 16 * * *", "interval": timedelta(days=1)},
        )
        self.assertEqual(type(self.bag.dags[TRACER].timetable).__name__, "NullTimetable")

    def test_the_daily_run_of_1625_builds_the_day_before(self) -> None:
        # The scheduler class of the same timetable: the run which may start at 16:25 on
        # 26 November has the data interval which starts at 16:25 on 25 November. The start
        # of the interval is the logical date, and its date is the day which the run builds.
        from airflow.timetables.trigger import CronTriggerTimetable

        declared = timetable_of(self.bag.dags["gdelt_silver_daily"])
        timetable = CronTriggerTimetable(
            declared["expression"], timezone=declared["timezone"], interval=declared["interval"]
        )

        interval = timetable.infer_manual_data_interval(
            run_after=datetime(2026, 11, 26, 16, 25, tzinfo=UTC)
        )

        self.assertEqual(interval.start, datetime(2026, 11, 25, 16, 25, tzinfo=UTC))
        self.assertEqual(interval.end, datetime(2026, 11, 26, 16, 25, tzinfo=UTC))

    def test_no_scheduled_dag_has_a_start_date(self) -> None:
        # With a start date, an unpause would create a run for the most recent past time at
        # once, beside the runs of a backfill (week 2 plan 3.5, change C3).
        for dag_id in (*GDELT_DAGS, *SEC_DAGS, MARTS, ER):
            with self.subTest(dag=dag_id):
                self.assertIsNone(self.bag.dags[dag_id].start_date)

    def test_the_tasks_follow_each_other_as_the_plan_says(self) -> None:
        for dag_id, order in ORDER.items():
            dag = self.bag.dags[dag_id]
            with self.subTest(dag=dag_id):
                self.assertEqual(
                    {task.task_id: set(task.downstream_task_ids) for task in dag.tasks}, order
                )

    def test_a_failed_task_does_not_stop_the_tasks_which_have_to_run(self) -> None:
        rules = {
            dag_id: {
                task.task_id: str(getattr(task.trigger_rule, "value", task.trigger_rule))
                for task in self.bag.dags[dag_id].tasks
            }
            for dag_id in GDELT_DAGS
        }
        self.assertEqual(
            rules,
            {
                # The files keep landing when the daily reconciliation fails.
                "gdelt_ingest": {
                    "reconcile": "all_success",
                    "ingest": "all_done",
                    "report_overdue": "all_done",
                },
                "gdelt_silver_hourly": {"find_units": "all_success", "build_units": "all_success"},
                # One feed which fails does not stop the other feeds; the summary fails the run.
                "gdelt_silver_daily": {
                    "build_export": "all_success",
                    "build_mentions": "all_done",
                    "build_gkg": "all_done",
                    "summary": "all_done",
                },
            },
        )

    def test_the_jobs_which_commit_to_silver_have_two_retries_at_most(self) -> None:
        # The local stack sets GBMI_TASK_RETRIES=0; the rule of the blueprint is "at most 2".
        configured = int(os.environ.get("GBMI_TASK_RETRIES", "3"))
        for dag_id in ("gdelt_silver_hourly", "gdelt_silver_daily"):
            for task in self.bag.dags[dag_id].tasks:
                with self.subTest(dag=dag_id, task=task.task_id):
                    self.assertEqual(task.retries, min(configured, 2))
        for task in self.bag.dags["gdelt_ingest"].tasks:
            self.assertEqual(task.retries, configured)


class SecDagsTest(unittest.TestCase):
    """The wiring of the three SEC DAGs (week 3 plan, WP-07)."""

    bag: Any

    @classmethod
    def setUpClass(cls) -> None:
        cls.bag, _ = load()

    def test_the_schedules_are_the_schedules_of_the_week_3_plan(self) -> None:
        # One hour apart: the filings first, then the universe, then the facts.
        cron = {
            "type": "CronTriggerTimetable",
            "timezone": "UTC",
            "run_immediately": False,
            "interval": timedelta(0),
        }
        expressions = {dag_id: timetable_of(self.bag.dags[dag_id]) for dag_id in SEC_DAGS}
        self.assertEqual(
            expressions,
            {
                "sec_filings": {**cron, "expression": "30 5 * * *"},
                "sec_reference_daily": {**cron, "expression": "0 6 * * *"},
                "sec_xbrl_facts": {**cron, "expression": "30 6 * * *"},
            },
        )

    def test_one_task_of_each_dag_asks_the_sec_and_takes_the_pool_with_one_slot(self) -> None:
        for dag_id, name in SEC_DAGS.items():
            with self.subTest(dag=dag_id):
                tasks = self.bag.dags[dag_id].tasks
                self.assertEqual({task.task_id for task in tasks}, {name, "summary"})
                in_the_pool = {task.task_id for task in tasks if task.pool == "sec_api"}
                self.assertEqual(in_the_pool, {name})
        for dag_id in (*GDELT_DAGS, TRACER, MARTS, ER):
            pools = {task.pool for task in self.bag.dags[dag_id].tasks}
            self.assertNotIn("sec_api", pools)

    def test_the_time_limits_of_the_sec_tasks(self) -> None:
        limits = {
            dag_id: {task.task_id: task.execution_timeout for task in self.bag.dags[dag_id].tasks}
            for dag_id in SEC_DAGS
        }
        self.assertEqual(
            limits,
            {
                "sec_filings": {
                    "filings": timedelta(minutes=30),
                    "summary": timedelta(minutes=10),
                },
                # One download of 1.58 GB with a limit of 30 minutes, and 8,000 documents.
                "sec_reference_daily": {
                    "reference": timedelta(minutes=90),
                    "summary": timedelta(minutes=10),
                },
                "sec_xbrl_facts": {
                    "facts": timedelta(minutes=30),
                    "summary": timedelta(minutes=10),
                },
            },
        )

    def test_an_sec_task_has_one_retry_twenty_minutes_after_the_failure(self) -> None:
        # A block by the SEC lasts 15 minutes: the retry has to start after the block.
        configured = int(os.environ.get("GBMI_TASK_RETRIES", "3"))
        for dag_id in SEC_DAGS:
            for task in self.bag.dags[dag_id].tasks:
                with self.subTest(dag=dag_id, task=task.task_id):
                    self.assertEqual(task.retries, min(configured, 1))
                    self.assertEqual(task.retry_delay, timedelta(minutes=20))
                    self.assertIs(task.retry_exponential_backoff, False)

    def test_the_summary_runs_after_a_failed_task_too(self) -> None:
        for dag_id, name in SEC_DAGS.items():
            rules = {
                task.task_id: str(getattr(task.trigger_rule, "value", task.trigger_rule))
                for task in self.bag.dags[dag_id].tasks
            }
            self.assertEqual(rules, {name: "all_success", "summary": "all_done"})

    def test_no_sec_dag_has_a_parameter_for_the_source(self) -> None:
        # The stack decides the source of the SEC client (week 3 plan 3.3, change C22).
        parameters = {dag_id: set(self.bag.dags[dag_id].params) for dag_id in SEC_DAGS}
        self.assertEqual(
            parameters,
            {
                "sec_filings": {"first_day", "last_day", "accept_volume", "as_of"},
                "sec_reference_daily": {"bulk", "accept_volume", "as_of"},
                "sec_xbrl_facts": {"full", "accept_volume", "as_of"},
            },
        )

    def test_a_boolean_parameter_arrives_as_the_text_true_or_false(self) -> None:
        # The task compares the rendered text with "True".
        self.assertEqual(render("{{ params.bulk }}", params={"bulk": True}), "True")
        self.assertEqual(render("{{ params.full }}", params={"full": False}), "False")
        self.assertEqual(render("{{ params.first_day or '' }}", params={"first_day": None}), "")


class MartsBuildTest(unittest.TestCase):
    """The wiring of the mart build (week 4 plan 3.3 and WP-09 step 5; blueprint 8.9)."""

    bag: Any
    dag: Any
    manifest: dict[str, Any]
    #: The models of the daily path: the SEC models and the dimensions.
    CORE: frozenset[str] = frozenset(
        {
            "stg_sec__company_snapshot",
            "stg_sec__company_former_name",
            "stg_sec__filing_index",
            "stg_sec__filing_detail",
            "stg_sec__xbrl_fact",
            "int_company__watchlist",
            "int_company__snapshot_versions",
            "int_company__former_name_versions",
            "int_financials__metric_facts",
            "int_financials__quarters",
            "dim_company",
            "dim_industry",
            "dim_date",
            "dim_cameo_event",
            "dim_country",
            "fct_filing",
            "fct_filing_item",
            "fct_financial_fact",
            "fct_financial_metric",
        }
    )
    SEEDS: frozenset[str] = frozenset(
        {
            "watchlist",
            "metric_concept_map",
            "sic_code",
            "sic_division",
            "cameo_event_code",
            "fips_country",
            "er_curated_alias",
            "er_negative_list",
            "er_ambiguous_alias",
            "er_override",
            "er_gold_label",
        }
    )
    #: The models of every run: the news models, with the two models over the ledger.
    NEWS: frozenset[str] = frozenset(
        {
            "stg_gdelt__event",
            "stg_gdelt__gkg_doc",
            "stg_gdelt__gkg_org",
            "stg_er__org_match",
            "stg_ref__company_alias",
            "stg_ops__source_slot",
            "stg_ops__er_match_version",
            "stg_ops__er_publication",
            "stg_ops__er_eval_run",
            "stg_ops__pipeline_run",
            "stg_ops__dq_result",
            "stg_ops__mart_watermark",
            "int_news__documents",
            "int_news__org_mentions",
            "int_news__company_mentions",
            "fct_news_document",
            "fct_news_org_mention",
            "bridge_org_company",
            "fct_company_news_daily",
            "fct_company_news_story_daily",
            "fct_industry_news_daily",
            "fct_gdelt_event_daily",
            "dim_news_source",
            "ops_slot_status_daily",
            "ops_pipeline_runs",
            "ops_dq_results",
            "ops_er_metrics",
            "ops_mart_freshness",
        }
    )
    PLAIN = ("plan", "choose_path", "join", "record")

    @classmethod
    def setUpClass(cls) -> None:
        cls.bag, _ = load()
        cls.dag = cls.bag.dags[MARTS]
        cls.manifest = json.loads(DBT_MANIFEST.read_text(encoding="utf-8"))

    def group(self, name: str, kind: str | None = None) -> list[Any]:
        """The tasks of one dbt group, of one operator class when ``kind`` names one."""
        return [
            task
            for task in self.dag.tasks
            if task.task_id.startswith(f"{name}.") and kind in (None, type(task).__name__)
        ]

    def groups(self) -> dict[str, set[str]]:
        """The tag of each model and each seed of the project."""
        return {
            node_id: set(node["tags"]) & {"core", "news"}
            for node_id, node in self.manifest["nodes"].items()
            if node["resource_type"] in ("model", "seed") and node["package_name"] == "gbmi"
        }

    def test_two_schedules_in_one_timetable_the_hourly_runs_and_the_daily_run(self) -> None:
        self.assertEqual(type(self.dag.timetable).__name__, "MultipleCronTriggerTimetable")
        self.assertEqual(
            timetables_of(self.dag),
            [
                # Minute 40 of the hours in which the host runs, and 07:00 for the daily path.
                {"expression": "40 16-23,0-4 * * *", "timezone": "UTC", "interval": timedelta(0)},
                {"expression": "0 7 * * *", "timezone": "UTC", "interval": timedelta(0)},
            ],
        )

    def test_the_run_plans_first_and_records_last(self) -> None:
        self.assertEqual([task.task_id for task in self.dag.roots], ["plan"])
        self.assertEqual([task.task_id for task in self.dag.leaves], ["record"])
        plain = {task.task_id for task in self.dag.tasks if not is_dbt(task.task_id)}
        self.assertEqual(plain, set(self.PLAIN))
        prefixes = {task.task_id.split(".")[0] for task in self.dag.tasks} - plain
        self.assertEqual(prefixes, {"dbt_core", "dbt_news"})

    def test_the_branch_leads_to_the_core_group_or_straight_to_the_join(self) -> None:
        choose, join = self.dag.get_task("choose_path"), self.dag.get_task("join")
        core = {task.task_id for task in self.group("dbt_core")}
        news = {task.task_id for task in self.group("dbt_news")}
        core_roots = {name for name in core if not self.dag.get_task(name).upstream_task_ids & core}
        core_leaves = {
            name for name in core if not self.dag.get_task(name).downstream_task_ids & core
        }
        news_roots = {name for name in news if not self.dag.get_task(name).upstream_task_ids & news}
        news_leaves = {
            name for name in news if not self.dag.get_task(name).downstream_task_ids & news
        }

        self.assertIn("Branch", type(choose).__name__)
        self.assertEqual(choose.upstream_task_ids, {"plan"})
        # The daily path enters the core group; the hourly path goes to the join at once.
        self.assertEqual(choose.downstream_task_ids, core_roots | {"join"})
        # A task which reads the plan waits for the plan too.
        self.assertEqual(join.upstream_task_ids, core_leaves | {"choose_path", "plan"})
        # The core group is skipped in an hourly run: the join runs when nothing before failed.
        self.assertEqual(
            str(getattr(join.trigger_rule, "value", join.trigger_rule)),
            "none_failed_min_one_success",
        )
        self.assertEqual(join.downstream_task_ids, news_roots)
        self.assertEqual(self.dag.get_task("record").upstream_task_ids, news_leaves | {"plan"})
        # No task of the news group waits for a task of the core group, and the other way round.
        for name in news:
            self.assertEqual(self.dag.get_task(name).upstream_task_ids & core, set(), name)

    def test_the_large_news_models_run_one_after_another(self) -> None:
        # Week 4 plan, change C67: the two facts, then the three aggregates. The tests of a
        # model end before the run of the next model starts.
        order = [
            "fct_news_document",
            "fct_news_org_mention",
            "fct_company_news_daily",
            "fct_company_news_story_daily",
            "fct_industry_news_daily",
        ]

        for before, after in pairwise(order):
            run = self.dag.get_task(f"dbt_news.{after}.run")
            self.assertIn(f"dbt_news.{before}.test", run.upstream_task_ids, after)

    def test_the_core_group_builds_the_tag_core_and_the_news_group_the_tag_news(self) -> None:
        tags = {node_id.split(".")[-1]: found for node_id, found in self.groups().items()}

        built = {
            name: {model_of(task.task_id) for task in self.group(name, "DbtRunLocalOperator")}
            for name in ("dbt_core", "dbt_news")
        }
        seeded = {model_of(task.task_id) for task in self.group("dbt_core", "DbtSeedLocalOperator")}

        self.assertEqual(built, {"dbt_core": self.CORE, "dbt_news": self.NEWS})
        self.assertEqual(seeded, self.SEEDS)
        self.assertEqual(self.group("dbt_news", "DbtSeedLocalOperator"), [])
        # The selection is a tag (change C31): the two sets are the tags of the project.
        self.assertEqual(
            {name for name, found in tags.items() if found == {"core"}}, self.CORE | self.SEEDS
        )
        self.assertEqual({name for name, found in tags.items() if found == {"news"}}, self.NEWS)

    def test_every_model_and_every_seed_carries_exactly_one_tag(self) -> None:
        # Week 4 plan, change C31: from WP-07 on, no model and no seed is without a group.
        tags = {node_id.split(".")[-1]: sorted(found) for node_id, found in self.groups().items()}

        self.assertGreater(len(tags), 40)
        self.assertEqual({name: found for name, found in tags.items() if len(found) != 1}, {})

    def test_a_test_which_reads_a_model_of_each_group_belongs_to_the_news_group(self) -> None:
        # The core group is skipped in an hourly run, and the news group never builds a core
        # model: a test across the groups carries the tag news and runs in the news group.
        groups = self.groups()
        across = set()
        for node in self.manifest["nodes"].values():
            if node["resource_type"] != "test":
                continue
            read = [groups.get(parent, set()) for parent in node["depends_on"]["nodes"]]
            if {"news"} in read and {"core"} in read:
                across.add(node["name"])
                self.assertIn("news", node["tags"], node["name"])
        self.assertIn("assert_bridge_org_company_companies_are_current", across)

        core = {task.task_id for task in self.group("dbt_core")}
        news = {task.task_id for task in self.group("dbt_news")}
        self.assertEqual({name for name in across if f"dbt_core.{name}_test" in core}, set())
        self.assertEqual({name for name in across if f"dbt_news.{name}_test" not in news}, set())
        for task in self.group("dbt_core", "DbtTestLocalOperator"):
            with self.subTest(task=task.task_id):
                self.assertIn("tag:news", (task.exclude or "").split())

    def test_no_task_runs_a_dbt_unit_test(self) -> None:
        # A unit test checks the code on made-up rows; it runs in make demo, not in a build.
        self.assertGreaterEqual(len(self.manifest["unit_tests"]), 14)
        tests = [*self.group("dbt_core", "DbtTestLocalOperator")]
        tests += self.group("dbt_news", "DbtTestLocalOperator")
        self.assertGreater(len(tests), 40)
        for task in tests:
            with self.subTest(task=task.task_id):
                self.assertIn("resource_type:unit_test", (task.exclude or "").split())
        commands = {type(task).__name__ for task in self.dag.tasks if is_dbt(task.task_id)}
        # Neither dbt build nor dbt test without the exclusion: three kinds of command only.
        self.assertEqual(
            commands, {"DbtRunLocalOperator", "DbtSeedLocalOperator", "DbtTestLocalOperator"}
        )

    def test_dbt_receives_the_plan_as_lists_and_mappings(self) -> None:
        from jinja2.nativetypes import NativeEnvironment

        self.assertIs(self.dag.render_template_as_native_obj, True)
        pinned = {
            "silver_snapshot_ids": "{{ ti.xcom_pull(task_ids='plan')['snapshot_ids'] }}",
            "pipeline_version": "{{ ti.xcom_pull(task_ids='plan')['pipeline_version'] }}",
        }
        planned = {
            **pinned,
            # One list of partitions for each partition-replaced model (change C33), and the
            # match version which the plan read together with the pins.
            "model_partitions": "{{ ti.xcom_pull(task_ids='plan')['model_partitions'] }}",
            "match_version": "{{ ti.xcom_pull(task_ids='plan')['match_version'] }}",
        }
        for name, expected in (("dbt_core", pinned), ("dbt_news", planned)):
            for task in self.group(name):
                with self.subTest(task=task.task_id):
                    self.assertEqual(task.vars, expected)
        # A snapshot is a number of 63 bits, a day a text and a month a number: the rendered
        # values keep their types.
        plan = {
            "snapshot_ids": {"gdelt_gkg_doc": 9115200626639295309},
            "model_partitions": {
                "fct_news_document": ["2026-11-25"],
                "fct_company_news_daily": [202611],
                "fct_gdelt_event_daily": [],
            },
        }
        instance = SimpleNamespace(xcom_pull=lambda task_ids: plan)
        environment = NativeEnvironment()
        self.assertEqual(
            environment.from_string(planned["silver_snapshot_ids"]).render(ti=instance),
            plan["snapshot_ids"],
        )
        self.assertEqual(
            environment.from_string(planned["model_partitions"]).render(ti=instance),
            plan["model_partitions"],
        )

    def test_a_run_names_the_mode_the_days_and_the_clock(self) -> None:
        self.assertEqual(set(self.dag.params), {"mode", "partitions", "as_of"})
        defaults = {name: self.dag.params[name] for name in ("mode", "partitions", "as_of")}
        # A run without a parameter decides the mode by the clock and takes the stale days.
        self.assertEqual(defaults, {"mode": "auto", "partitions": [], "as_of": None})
        plan = self.dag.get_task("plan")
        self.assertEqual(
            plan.op_kwargs,
            {
                "mode": "{{ params.mode }}",
                "partitions": "{{ params.partitions }}",
                "as_of": "{{ params.as_of or dag_run.run_after.isoformat() }}",
                "logical_date": (
                    "{{ dag_run.logical_date.isoformat() if dag_run.logical_date else '' }}"
                ),
                "run_id": "{{ run_id }}",
            },
        )

    def test_the_record_task_receives_what_the_plan_task_returned(self) -> None:
        record = self.dag.get_task("record")

        self.assertEqual(set(record.op_kwargs), {"planned", "run_id"})
        self.assertEqual(record.op_kwargs["run_id"], "{{ run_id }}")
        self.assertEqual(record.op_kwargs["planned"].operator.task_id, "plan")
        for name in ("choose_path", "join"):
            self.assertEqual(self.dag.get_task(name).op_kwargs["planned"].operator.task_id, "plan")

    def test_a_dbt_task_has_thirty_minutes_and_every_other_task_ten(self) -> None:
        limits = {task.task_id: task.execution_timeout for task in self.dag.tasks}

        self.assertEqual(
            {name: limits[name] for name in self.PLAIN},
            dict.fromkeys(self.PLAIN, timedelta(minutes=10)),
        )
        self.assertEqual(
            {limit for name, limit in limits.items() if is_dbt(name)}, {timedelta(minutes=30)}
        )

    def test_a_dbt_task_has_two_retries_at_most(self) -> None:
        configured = int(os.environ.get("GBMI_TASK_RETRIES", "3"))
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                limit = min(configured, 2) if is_dbt(task.task_id) else configured
                self.assertEqual(task.retries, limit)

    def test_the_stack_decides_the_dbt_target(self) -> None:
        targets = {
            task.profile_config.target_name
            for name in ("dbt_core", "dbt_news")
            for task in self.group(name, "DbtRunLocalOperator")
        }
        self.assertEqual(targets, {os.environ.get("DBT_TARGET", "local")})

        bag, _ = load(DBT_TARGET="prod")

        self.assertEqual(bag.import_errors, {})
        on_the_host = {
            task.profile_config.target_name
            for task in bag.dags[MARTS].tasks
            if type(task).__name__ == "DbtRunLocalOperator"
        }
        self.assertEqual(on_the_host, {"prod"})
        # The tracer follows the same setting (week 3 plan, WP-10 step 3).
        tracer = {
            task.profile_config.target_name
            for task in bag.dags[TRACER].tasks
            if type(task).__name__ == "DbtRunLocalOperator"
        }
        self.assertEqual(tracer, {"prod"})


class ErResolveTest(unittest.TestCase):
    """The wiring of the runs of entity resolution (week 4 plan 3.3 and WP-09 step 4)."""

    dag: Any

    @classmethod
    def setUpClass(cls) -> None:
        bag, _ = load()
        cls.dag = bag.dags[ER]

    def test_two_schedules_in_one_timetable_the_hourly_runs_and_the_run_of_0500(self) -> None:
        self.assertEqual(
            timetables_of(self.dag),
            [
                {"expression": "30 16-23,0-4 * * *", "timezone": "UTC", "interval": timedelta(0)},
                # Before the SEC jobs of 05:30: no hourly run starts between 05:00 and 07:00.
                {"expression": "0 5 * * *", "timezone": "UTC", "interval": timedelta(0)},
            ],
        )

    def test_the_tasks_follow_each_other_and_the_summary_reads_all_three(self) -> None:
        order = {task.task_id: set(task.downstream_task_ids) for task in self.dag.tasks}

        self.assertEqual(
            order,
            {
                "resolve": {"evaluate", "summary"},
                "evaluate": {"export_queue", "summary"},
                "export_queue": {"summary"},
                "summary": set(),
            },
        )

    def test_the_run_has_thirty_minutes_and_two_retries_at_most(self) -> None:
        configured = int(os.environ.get("GBMI_TASK_RETRIES", "3"))
        limits = {task.task_id: task.execution_timeout for task in self.dag.tasks}

        self.assertEqual(
            limits,
            {
                # The full run of a new match version decides every string of the lake.
                "resolve": timedelta(minutes=30),
                "evaluate": timedelta(minutes=10),
                "export_queue": timedelta(minutes=10),
                "summary": timedelta(minutes=10),
            },
        )
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                self.assertEqual(task.retries, min(configured, 2))

    def test_a_run_by_hand_can_promote_aliases_and_ask_for_the_evaluation(self) -> None:
        self.assertEqual(set(self.dag.params), {"as_of", "promote_aliases", "evaluate"})
        self.assertEqual(
            {name: self.dag.params[name] for name in ("promote_aliases", "evaluate")},
            {"promote_aliases": False, "evaluate": False},
        )
        resolve = self.dag.get_task("resolve")
        self.assertEqual(resolve.op_kwargs["promote_aliases"], "{{ params.promote_aliases }}")
        # The task compares the rendered text with "True".
        self.assertEqual(
            render("{{ params.promote_aliases }}", params={"promote_aliases": True}), "True"
        )

    def test_the_evaluation_and_the_export_work_in_the_run_of_0500_and_on_demand(self) -> None:
        daily = self.dag.get_task("evaluate").op_kwargs["daily"]
        self.assertEqual(self.dag.get_task("export_queue").op_kwargs["daily"], daily)

        def rendered(logical: datetime | None, evaluate: bool = False) -> str:
            run = SimpleNamespace(logical_date=logical)
            return render(daily, params={"evaluate": evaluate}, dag_run=run)

        self.assertEqual(rendered(datetime(2026, 12, 2, 5, 0, tzinfo=UTC)), "True")
        self.assertEqual(rendered(datetime(2026, 12, 2, 4, 30, tzinfo=UTC)), "False")
        self.assertEqual(rendered(datetime(2026, 12, 1, 16, 30, tzinfo=UTC)), "False")
        # A run by hand has no logical date: the parameter decides.
        self.assertEqual(rendered(None), "False")
        self.assertEqual(rendered(None, evaluate=True), "True")
        self.assertEqual(rendered(datetime(2026, 12, 2, 4, 30, tzinfo=UTC), evaluate=True), "True")


class TracerTest(unittest.TestCase):
    """The dbt part of the tracer (week 4 plan 3.3, changes C31 and C32)."""

    dag: Any

    @classmethod
    def setUpClass(cls) -> None:
        bag, _ = load()
        cls.dag = bag.dags[TRACER]

    def kind(self, name: str) -> list[Any]:
        return [task for task in self.dag.tasks if type(task).__name__ == name]

    def test_the_tracer_builds_its_two_models_by_name(self) -> None:
        # The selection names the two models: a new model of a folder joins no tracer run.
        built = {task.task_id.split(".")[1] for task in self.kind("DbtRunLocalOperator")}

        self.assertEqual(built, {"stg_gdelt__event", "fct_gdelt_event_daily"})
        self.assertEqual(self.kind("DbtSeedLocalOperator"), [])

    def test_no_task_of_the_tracer_runs_a_dbt_unit_test(self) -> None:
        # The tracer is the first step of the demo, before the other models exist.
        tests = self.kind("DbtTestLocalOperator")

        self.assertEqual(
            {task.task_id for task in tests},
            {"dbt.stg_gdelt__event.test", "dbt.fct_gdelt_event_daily.test"},
        )
        for task in tests:
            with self.subTest(task=task.task_id):
                self.assertIn("resource_type:unit_test", (task.exclude or "").split())

    def test_dbt_receives_the_pinned_snapshot_as_a_mapping_of_one_table(self) -> None:
        # The events mart reads the snapshot through the macro mart_provenance, like every
        # other mart (week 4 plan, WP-07 step 4): the tracer passes a mapping with one entry.
        from jinja2.nativetypes import NativeEnvironment

        self.assertIs(self.dag.render_template_as_native_obj, True)
        snapshot = "{{ ti.xcom_pull(task_ids='pin_lake')['snapshot_id'] }}"
        expected = {
            "partitions": "{{ ti.xcom_pull(task_ids='build_silver')['mart_partitions'] }}",
            "pipeline_version": "{{ ti.xcom_pull(task_ids='build_silver')['pipeline_version'] }}",
            "silver_snapshot_ids": {"gdelt_event": snapshot},
        }
        for task in self.dag.tasks:
            if task.task_id.startswith("dbt."):
                with self.subTest(task=task.task_id):
                    self.assertEqual(task.vars, expected)
        # An Iceberg snapshot is a number of 63 bits: the rendered value keeps every digit.
        instance = SimpleNamespace(xcom_pull=lambda task_ids: {"snapshot_id": 9115200626639295309})
        rendered = NativeEnvironment().from_string(snapshot).render(ti=instance)
        self.assertEqual(rendered, 9115200626639295309)


class SchedulesOffTest(unittest.TestCase):
    def test_the_demo_stack_runs_its_dags_by_hand_only(self) -> None:
        bag, _ = load(schedules="off")

        self.assertEqual(bag.import_errors, {})
        for dag_id in (*GDELT_DAGS, *SEC_DAGS, TRACER, MARTS, ER):
            with self.subTest(dag=dag_id):
                self.assertEqual(type(bag.dags[dag_id].timetable).__name__, "NullTimetable")


class TemplatesTest(unittest.TestCase):
    """The clock and the day of a run, for a run with and without a logical date (R10)."""

    @classmethod
    def setUpClass(cls) -> None:
        load()  # puts the DAG folder on the import path
        import common

        cls.as_of = common.AS_OF
        cls.logical_date = common.LOGICAL_DATE

    def test_the_clock_of_a_run_is_the_parameter_or_the_time_of_the_run(self) -> None:
        # A run which is triggered by hand without a logical date: the context has no key
        # logical_date at all, and the run has run_after.
        manual = SimpleNamespace(
            logical_date=None, run_after=datetime(2026, 11, 26, 8, 9, 30, tzinfo=UTC)
        )

        self.assertEqual(
            render(self.as_of, params={"as_of": None}, dag_run=manual), "2026-11-26T08:09:30+00:00"
        )
        self.assertEqual(
            render(self.as_of, params={"as_of": "2026-11-25T09:00:00+00:00"}, dag_run=manual),
            "2026-11-25T09:00:00+00:00",
        )

    def test_the_logical_date_of_a_run_is_empty_for_a_run_without_one(self) -> None:
        manual = SimpleNamespace(
            logical_date=None, run_after=datetime(2026, 11, 26, 8, 9, tzinfo=UTC)
        )
        scheduled = SimpleNamespace(
            logical_date=datetime(2026, 11, 25, 16, 25, tzinfo=UTC),
            run_after=datetime(2026, 11, 26, 16, 25, tzinfo=UTC),
        )

        self.assertEqual(render(self.logical_date, dag_run=manual), "")
        self.assertEqual(render(self.logical_date, dag_run=scheduled), "2026-11-25T16:25:00+00:00")


if __name__ == "__main__":
    unittest.main()
