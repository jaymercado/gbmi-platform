"""Pipeline PL-7: the mart build, each hour and each day (blueprint 8.9; week 4 plan 3.3).

    plan -> choose_path -> dbt_core (a daily run only) -> join -> dbt_news -> record

Two schedules in one timetable, both UTC: minute 40 of the hours 16 to 4, and 07:00. The run of
07:00 takes the daily path: the seeds, the SEC models and the dimensions (the tag core), then the
news models (the tag news). Every other run takes the hourly path and builds the news models
only. The first run of a stack takes the daily path whatever the clock says: an hourly run
reads dimensions which a daily run builds.

plan pins the lake tables while no silver build commits (the pool silver_writer), finds the
stale partitions and writes the planned builds to ops.mart_build. dbt builds exactly the planned
partitions of each partition-replaced model, through the variable model_partitions. record reads
each built partition back and writes the result and the watermark. One run at a time: two runs
would pin the same lake tables.

The five news models with the largest statements run one after another: the two facts, then
the three aggregates. The memory of ClickHouse then follows one statement at a time.

The dbt tasks leave out the unit tests: a unit test checks the code of a model on made-up rows
and not the data of a run, and runs in make demo. A test which reads a model of each group
carries the tag news and runs in the news group.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from itertools import pairwise
from typing import Any

from airflow.sdk import MultipleCronTriggerTimetable, Param, TriggerRule, dag, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, InvocationMode, LoadMode, TestBehavior

from common import (
    AS_OF,
    DBT_EXECUTABLE,
    DBT_MANIFEST,
    DBT_PROFILES_YML,
    DBT_PROJECT_DIR,
    DEFAULT_ARGS,
    GBMI_PYTHON,
    LOGICAL_DATE,
    POOL_SILVER_WRITER,
    TASK_RETRIES,
    as_of_param,
    dbt_target,
    schedule,
)

# Values that dbt receives from the plan task, read from XCom when a dbt task runs.
PLANNED = "{{ ti.xcom_pull(task_ids='plan')['%s'] }}"
#: The two schedules of the DAG (UTC): the hourly runs in the hours of the host, and the daily
#: run after the three SEC pipelines and one hour before the host stops.
HOURLY_CRON = "40 16-23,0-4 * * *"
DAILY_CRON = "0 7 * * *"
#: dbt selectors which no task of the DAG runs.
NO_UNIT_TESTS = "resource_type:unit_test"
#: One dbt task has 30 minutes; plan and record keep the 10 minutes of every other task.
DBT_TIMEOUT = timedelta(minutes=30)
#: The news models with the largest statements, in the order of their builds. The models run
#: one after another: the memory of ClickHouse then follows the largest statement and not a sum
#: of statements (week 4 plan 3.5, change C67).
ONE_AFTER_ANOTHER = (
    "fct_news_document",
    "fct_news_org_mention",
    "fct_company_news_daily",
    "fct_company_news_story_daily",
    "fct_industry_news_daily",
)


def dbt_group(group_id: str, *, select: list[str], exclude: list[str], variables: dict[str, str]):  # type: ignore[no-untyped-def]
    """One Cosmos group over the prebuilt manifest: each model is followed by its tests."""
    return DbtTaskGroup(
        group_id=group_id,
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
            manifest_path=DBT_MANIFEST,
            project_name="gbmi",
            install_dbt_deps=False,
        ),
        profile_config=ProfileConfig(
            profile_name="gbmi",
            target_name=dbt_target(),
            profiles_yml_filepath=DBT_PROFILES_YML,
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            # dbt is not installed beside Airflow; it runs as a subprocess of its own executable.
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path=DBT_EXECUTABLE,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            select=select,
            exclude=exclude,
            # Each model is followed by its tests; a failed test stops the models after it.
            test_behavior=TestBehavior.AFTER_EACH,
            should_detach_multiple_parents_tests=True,
        ),
        operator_args={
            # Cosmos retries a model twice at most (blueprint 8.9).
            "retries": min(TASK_RETRIES, 2),
            "execution_timeout": DBT_TIMEOUT,
            "vars": variables,
        },
    )


@dag(
    dag_id="marts_build",
    description="Plan the stale mart partitions, build them with dbt, record the watermarks.",
    schedule=schedule(MultipleCronTriggerTimetable(HOURLY_CRON, DAILY_CRON, timezone="UTC")),
    catchup=False,
    # Two runs would pin the same lake tables: one build would read the pin of the other.
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "mode": Param(
            "auto",
            enum=["auto", "hourly", "daily"],
            description="auto: daily at 07:00 UTC and for the first run of a stack, else hourly.",
        ),
        "partitions": Param(
            [],
            type="array",
            items={"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
            description="Days of the news facts to build by hand, YYYY-MM-DD. Empty: stale days.",
        ),
        "as_of": as_of_param(),
    },
    # The lists and the mappings of the plan reach dbt as lists and mappings, not as texts.
    render_template_as_native_obj=True,
    tags=["marts", "news", "sec"],
)
def marts_build() -> None:
    @task.external_python(python=GBMI_PYTHON, expect_airflow=False, pool=POOL_SILVER_WRITER)
    def plan(
        mode: str, partitions: list[str], as_of: str, logical_date: str, run_id: str
    ) -> dict[str, Any]:
        from gbmi.logging import configure_logging
        from gbmi.warehouse.build import plan_task

        configure_logging(run_id=run_id)
        return plan_task(mode, partitions, as_of, logical_date or None, run_id)

    @task.branch_external_python(python=GBMI_PYTHON, expect_airflow=False)
    def choose_path(planned: Mapping[str, Any]) -> str:
        # The group of the core models in a daily run; straight to the join in an hourly run.
        return "dbt_core" if planned["mode"] == "daily" else "join"

    @task.external_python(
        python=GBMI_PYTHON,
        expect_airflow=False,
        # The core group is skipped in an hourly run: the join runs when nothing before failed.
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    def join(planned: Mapping[str, Any]) -> str:
        return str(planned["mode"])

    @task.external_python(python=GBMI_PYTHON, expect_airflow=False)
    def record(planned: Mapping[str, Any], run_id: str) -> dict[str, Any]:
        from gbmi.logging import configure_logging
        from gbmi.warehouse.build import record_task

        configure_logging(run_id=run_id)
        return record_task(planned, run_id)

    planned = plan(
        mode="{{ params.mode }}",
        partitions="{{ params.partitions }}",
        as_of=AS_OF,
        logical_date=LOGICAL_DATE,
        run_id="{{ run_id }}",
    )
    path = choose_path(planned=planned)
    snapshots = {
        "silver_snapshot_ids": PLANNED % "snapshot_ids",
        "pipeline_version": PLANNED % "pipeline_version",
    }
    dbt_core = dbt_group(
        "dbt_core",
        select=["tag:core"],
        # A test with the tag news reads a news model, which this group does not build.
        exclude=[NO_UNIT_TESTS, "tag:news"],
        variables=snapshots,
    )
    joined = join(planned=planned)
    dbt_news = dbt_group(
        "dbt_news",
        select=["tag:news"],
        exclude=[NO_UNIT_TESTS],
        variables={
            **snapshots,
            "model_partitions": PLANNED % "model_partitions",
            "match_version": PLANNED % "match_version",
        },
    )

    # Each model is a group of its run and its tests: the tests of a model end before the
    # run of the next model starts.
    for first, second in pairwise(ONE_AFTER_ANOTHER):
        dbt_news.children[f"dbt_news.{first}"] >> dbt_news.children[f"dbt_news.{second}"]

    path >> dbt_core >> joined
    path >> joined
    joined >> dbt_news >> record(planned=planned, run_id="{{ run_id }}")


marts_build()
