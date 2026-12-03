# Runbook: a mart build failed, or a mart is stale

| | |
|---|---|
| **Pipeline** | PL-7, the DAG `marts_build` (blueprint §8.9; week 4 plan §3.3; ADR-006) |
| **Written** | 2026-12-02, phase P3, work package WP-16 |
| **Proved by** | The mart halves of the drills DR2 and DR8 (`make drill DR=2`, `make drill DR=8`), `tests/unit/test_marts_plan.py`, `tests/ledger/test_marts_build.py` and `tests/e2e/test_news_marts.py` |

A run of `marts_build` has three parts. The task `plan` pins the tables of the lake, finds the stale partitions and writes one row to `ops.mart_build` for each partition which the run will build (a **planned build**). dbt then builds exactly the planned partitions. The task `record` reads each built partition back and writes the result of the build and the **watermark** of the partition to `ops.mart_watermark`. The words of the runbook:

- A **partition** of a news fact is one UTC day, for example `2026-11-25`. A partition of the events mart and of the three aggregates is one month, for example `202611`. A mart which is rebuilt in full has the one partition `all`.
- A partition is **stale** when silver holds a newer version of its data than the watermark names, or when the partition has no watermark.
- A partition is **set aside** when three runs planned the partition and no run recorded a build. A plan leaves such a partition out, so one broken partition cannot stop every run.
- The **daily path** builds the seeds, the SEC marts and the dimensions first and then the news marts. The **hourly path** builds the news marts only.

Every command of the runbook runs in the repository folder. `make toolbox CMD="…"` runs a `gbmi` command inside the stack, and `make psql SQL="…"` runs one SQL statement on the operational database. Both commands act on the working stack; add `STACK=gbmi-demo` for the demo stack. On the AWS host the same `gbmi` command runs as `sudo docker exec gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/gbmi …` (`make host-shell`).

## Symptom

One of the following is true.

- A task of `marts_build` failed in Airflow.
- A dashboard shows old numbers: the panel of the pipeline health dashboard which reads `ops_mart_freshness` shows a mart which was not built for hours.
- `gbmi marts status` lists the same days below `days_of_the_next_run` run after run, or lists a partition below `set_aside`.

## Detection

```bash
# The state of every mart: the stale days, the partitions which are set aside, the newest build.
make toolbox CMD="gbmi marts status"

# The failed runs of the last two days, with the error. The entry point marts.plan is the plan
# task and marts.build is the record task; a failed dbt task writes no row here.
make psql SQL="SELECT started_at, entry_point, run_id, left(error, 300) AS error FROM ops.pipeline_run WHERE status = 'failed' AND entry_point LIKE 'marts.%' AND started_at > now() - interval '2 days' ORDER BY started_at"

# The partitions with planned builds and no result since the newest recorded build, with the
# number of runs. At 3 runs the partition is set aside.
make psql SQL="SELECT b.model, b.partition_id, count(DISTINCT b.run_id) AS runs, min(b.planned_at) AS first_plan, max(b.planned_at) AS last_plan FROM ops.mart_build b WHERE b.status = 'planned' AND b.mart_build_id > coalesce((SELECT max(d.mart_build_id) FROM ops.mart_build d WHERE d.model = b.model AND d.partition_id = b.partition_id AND d.status = 'built'), 0) GROUP BY b.model, b.partition_id ORDER BY b.model, b.partition_id"

# The failed checks of the plan of the last two days: a day which the plan left out
# (pin_consistency) and a partition which the plan set aside (mart_partition_stuck).
make psql SQL="SELECT created_at, check_name, table_name, unit, observed_value, detail FROM ops.dq_result WHERE source = 'marts' AND status = 'failed' AND created_at > now() - interval '2 days' ORDER BY created_at"

# The newest six builds of each partition of a range of days, planned and recorded, with the inputs.
make toolbox CMD="gbmi marts builds --from 2026-11-25 --to 2026-11-25"
```

In the answer of `gbmi marts status`, `days_of_the_next_run` holds the stale days which the next run takes: at most `GBMI_MARTS_MAX_PARTITIONS` days (10), the oldest first. More stale days than 10 are no fault: each run takes the next 10.

## Diagnosis

A run which fails writes no watermark: every partition of the run stays stale, and the next run plans the partitions again. Open the failed task in Airflow, find the error text in the table, and follow the row.

| Failed task and error text | Cause | Way out |
|---|---|---|
| A task of the group `dbt_news` or `dbt_core`: `MEMORY_LIMIT_EXCEEDED` (code 241) | One statement needed more memory than ClickHouse may use. A build writes one partition with one statement (change C67), so the statement is the one partition which the log of the task names | Recovery A once. A second failure of the same partition: read the memory of the statement in `system.query_log`, and lower `GBMI_MARTS_MAX_PARTITIONS` when the failing statement is a test which reads every day of the run. On the host a changed value is a line of the Compose overlay and a deployment |
| A task of a model: `partition_replace model … returned … rows outside the requested partitions` | The SQL of the model produced rows for a partition which the run did not name. The swap did not happen, and the mart is unchanged | A defect of the model: the model has to restrict its input with the filter of the requested partitions. Repair the model, with a test of the dbt test project. Then recovery A |
| A task of a model: `partition_replace model … needs the partitions to replace` | A build by hand without a list of partitions, for example `dbt build` without `--full-refresh`. A run of the DAG always passes the list | Use the DAG (recovery A or B), or `make dbt-build` for a full rebuild on the laptop |
| A test task of a model failed | The data of the built partition breaks a rule of the model: a duplicate of the grain, a missing value or a broken relation. The partition is swapped in already; no watermark is written | Read the failing rows with the SQL of the test in the log. Find the cause in silver or in the model before any new run: recovery A alone gives the same failure |
| `record`: `MartBuildError: … was built from the snapshots … but … was pinned`, or `… carries the pipeline versions …` | Another build wrote the mart between the dbt tasks and the record: a `make dbt-build` by hand, or the tracer DAG for `fct_gdelt_event_daily` | Recovery A, while nothing else builds the marts |
| `plan`: `the mode of a run is one of …` or `the parameter partitions …` | A parameter of a run by hand is wrong | Start the run again with `mode` `auto`, `hourly` or `daily`, and with days in the form `YYYY-MM-DD` |
| The task was killed, or the container stopped | A crash or a stop of the host. Before the swap the mart shows the partition of the build before; after the swap the mart shows the new rows without a watermark | Nothing to repair by hand: the next run plans the day again and ends with the rows and the content digest of an undisturbed build (drill DR2) |
| No task failed: the check `pin_consistency` failed for a day | The two GKG tables of the day do not agree in the pinned tables: a silver build of the day stopped between its two commits. The plan leaves the day out, and the day keeps one of the 10 places of every run | Recovery C: build the day again in silver |
| No task failed: `gbmi marts status` lists a partition below `set_aside` | Three runs planned the partition and recorded no build. A run records nothing when one of its tasks fails, so every partition of three failed runs is set aside, whatever made the runs fail | Find the cause in the three failed runs first. Then recovery B |

## Recovery steps

### A. Run the DAG again

A build is safe to repeat. A partition is built into a staging table and swapped in as a whole, and two builds from the same inputs give the same rows and the same content digest (drill DR8).

Start one run of `marts_build` without a parameter: in the web interface of Airflow (**Trigger**), or with the command line of the scheduler container. On the laptop:

```bash
docker compose --project-name gbmi --project-directory . --env-file .env -f compose/compose.yaml exec airflow-scheduler \
  airflow dags trigger marts_build
```

On the host (`make host-shell`):

```bash
sudo docker exec gbmi-airflow-scheduler-1 airflow dags trigger marts_build
```

The DAG has to be switched on: Airflow starts no run of a paused DAG. A run without a parameter takes the hourly path, and takes the daily path while no daily run has recorded a build. A run by hand takes the daily path with the parameter `{"mode": "daily"}`: use the daily path when a dimension or an SEC mart is the stale one.

### B. Build a partition which is set aside

A run which names a day builds each partition which holds the day: the day of the two news facts, and the month of the events mart and of the three aggregates. The parameter reaches a partition which is set aside, and the recorded build sets the count of the partition back to 0.

```bash
# One day of the partition: for the month 202611, any day of November 2026 with news.
sudo docker exec gbmi-airflow-scheduler-1 airflow dags trigger marts_build \
  --conf '{"mode": "hourly", "partitions": ["2026-11-25"]}'
```

Name at most 10 days in one run: the limit `GBMI_MARTS_MAX_PARTITIONS` does not hold for named days, and a test of a fact reads every day of a run in one statement. When the run fails again, the cause is not repaired: go back to the diagnosis table with the error of the run.

### C. A day which the plan leaves out

The check `pin_consistency` compares, for each day of a run, the sum of `org_count` of `gdelt_gkg_doc` with the rows of `gdelt_gkg_org`. Build the day again in silver, with recovery A of the runbook [a silver build failed](silver-build-failed-or-wrong-data.md):

```bash
make toolbox CMD="gbmi silver build-day --day 2026-11-25 --feed gkg"
```

The build writes a new version of the day, so the day is stale, and the next run of `marts_build` takes the day.

### D. Many stale days after a backfill

After a backfill of days, the marts are stale for every day of the range. Each run takes 10 days. On the host the phase `marts` of drill DR1 starts the runs one after another until no day is stale (runbook [backfill a range of days on the host](backfill-days-on-the-host.md)). On the laptop, start recovery A again until `days_of_the_next_run` is empty.

## Verification

- `gbmi marts status`: `days_of_the_next_run` is empty, `set_aside` is empty, and no mart has an entry below `stale`.
- The second detection statement returns no row: no partition has a planned build without a result.
- `gbmi marts builds` for the days shows the status `built` for the newest build of each partition, with a row count and a content digest.
- The next scheduled run of `marts_build` ends with success.

## Prevention

- One statement builds one partition, and the five large news models run one after another (change C67): the memory of ClickHouse follows one statement at a time.
- The DAG runs one run at a time, and the plan task holds the pool `silver_writer`: no silver build and no run of entity resolution commits while the plan pins the tables.
- The smoke test of a deployment waits until no run of `marts_build` runs, pauses the DAG for the tracer run, and gives the DAG its pause state back (change C45).
- A full rebuild with `make dbt-build` belongs to the laptop. On the host every build goes through the DAG, which records each build.
