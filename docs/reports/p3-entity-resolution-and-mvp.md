# P3 status report — entity resolution v1, news marts and dashboards

| | |
|---|---|
| Phase | P3 — entity resolution v1, news marts and dashboards, the MVP (blueprint §11.2), as specified by the week 4 plan (`WEEK_4_IMPLEMENTATION_PLAN.md`) |
| State | **In progress.** Started on 2026-12-01. The report grows with each pull request |
| Run | One laptop for the work packages 01 to 13: MacBook Pro M2 Pro, 16 GB, Docker Desktop with a virtual machine of 7.65 GiB and 12 CPUs. One AWS host: a `t4g.large` spot instance, which runs from 16:00 to 08:00 UTC. The owner approved the plan on 2026-11-30 and agreed to both kinds of requests to the SEC of action J1 on 2026-12-01 (week 4 plan, §3.5) |

## Exit gate

The exit gate of the week 4 plan (§2). A row changes from "Open" to "Holds" with the pull request which brings the evidence.

| # | Criterion | State | Evidence |
|---|---|---|---|
| 1 | Thirty consecutive days of GDELT data and the SEC data of the 50 watchlist companies are queryable in the marts on the AWS host. The 30 days are 2026-10-26 to 2026-11-24, the window of phase P1, and every day from 2026-11-25 to the day before the reading follows without a gap | Holds | `benchmarks/p3_host/results/evidence-2026-10-26-to-2026-11-24-2026-12-03.json`, written by `benchmarks/p3_host/evidence.py` on the host on 2026-12-03 at 19:50 UTC: the two news facts hold rows for each day from 2026-10-26 to 2026-12-03, 39 days without a gap. For the 30 days, silver holds 3,102,544 events, 8,235,535 mentions, 2,905,938 documents and 6,608,297 organisation rows, the counts of phase P1 on the laptop. 49 of the 50 watchlist companies have a matched mention, and the five SEC marts hold 18,190 rows of companies, 233,237 filings, 8,044 filing items, 1,256,624 financial facts and 22,734 financial metrics. Section WP-15 |
| 2 | The completeness is at least 99.5% for each of the 30 days, for the three feeds together, and the accounting is 100% | Holds | The same file: for each of the 30 days the completeness of the three feeds together is 1.0, 288 of 288 slots. The accounting query counts 8,640 loaded files, none with raw lines which differ from the parsed rows plus the quarantined rows, and no slot in another state. Each of the 30 days ended more than 72 hours before the reading. Section WP-15 |
| 3 | The watchlist dashboard and the industry dashboard answer the use cases UC-1 and UC-2 with working filters. The MVP shows the news, the filings and the financial metrics of UC-1; the signals of UC-1 belong to P6 (BP §3.3, FR-13) | Holds | On the host with 39 days of news, on 2026-12-03: `make host-bi-up` ran the provisioning and the check of the three dashboards, and a second run of the check at 19:46 UTC passed with no problem in its list (`benchmarks/p3_host/results/dashboard-check-on-the-host-after-drill-dr1-2026-12-03.json`): every question answers, each filter changes the result of a question for two values, and one result of each dashboard equals the direct query of the user `bi`. The watchlist dashboard shows the news, the filings and the financial metrics of a company (UC-1), and the industry dashboard the news and the events of an industry (UC-2). One PDF file of each dashboard is in `artifacts/p3_dashboards/` of the ops bucket. The same check runs in `make demo` and in the workflow `e2e` (`tests/e2e/test_dashboards.py`). Sections WP-11, WP-12 and WP-15 |
| 4 | Drill DR1 (the 30-day backfill) passes on the host, and drill DR2 (kill and rerun) passes, each with identical checksums | Holds | Drill DR1 on the host for the 32 days 2026-10-26 to 2026-11-26, which hold the 30 days of phase P1: the phases `enqueue`, `drain`, `silver`, `marts`, `rebuild` and `assert`. For each of the 72 partitions of the two facts, of the events mart and of the three aggregates, the two newest builds read the same inputs and have the same content digest, and the completeness of each of the 32 days is 1.0 (`benchmarks/p3_host/results/dr1-assert-2026-10-26-to-2026-11-26-2026-12-03.json`). The Spot service stopped the host seven times during the last part of the drill, and each phase went on from the state. Drill DR2 passes on the demo stack and in the workflow `e2e` (row 12). Section WP-15 |
| 5 | `make demo` runs from end to end on the recorded files in CI, with entity resolution, the news marts and the three dashboards | Holds | The job "integration tests and make demo" of the workflow `e2e` runs `make demo` on the recorded files for every pull request and for `main`: the run of entity resolution, the news marts with the bridge, the review round trip, and `tests/e2e/test_dashboards.py` with the three dashboards, 63 end-to-end tests. On the laptop `make demo` passes from an empty demo stack (sections WP-11 and WP-13). Pull requests #11 and #12 (sections WP-10 and WP-11) |
| 6 | The data dictionary is published, and the README states the measured volume and runtime | Open | — |
| 7 | Entity resolution v1 runs by schedule on the host: alias dictionary (SEC names, former names, curated aliases of the 50 watchlist companies), negative list, cascade and review queue. Each distinct organisation string of the units of `gdelt_gkg_org` which the newest publication has read has exactly one decision in the published match version, and each accepted CIK is a CIK of the universe | Holds | `er_resolve` runs by schedule on the host since 2026-12-03: seven scheduled runs in a row with success, six hourly runs and the daily run of 05:00 UTC. One slot, 17:30, has no run, since the DAG was paused for drill DR1 (section WP-15, "Scheduled runs"). `gbmi er status --check` at 19:50 UTC: 980,388 distinct strings in the units which the newest publication has read, each with exactly one decision in the published match version `ma5f18dfa2d7f`; none without a decision, none with two, no unit unread. The check `accepted_company_in_snapshot` passed before each commit, and the alias snapshot holds companies of the universe only. The version holds the alias snapshot (SEC names, former names and the curated aliases of the 50 watchlist companies), the negative list and the override rows, and the daily run exports the review queue. Sections WP-14 and WP-15 |
| 8 | The gold set v1 holds at least 400 labelled strings (BP §11.2 asks for at least 200) in a tuning half and a held-out half, and the first precision measurement is recorded | Holds | `dbt/seeds/er_gold_label.csv` holds 400 labelled strings: the 200 strings of the first sheet as the tuning half and the 200 strings of the second sheet as the held-out half (section WP-04). The first precision measurement is recorded (section WP-05; after the review round, section WP-12). The daily run of the host wrote the six rows of `ops.er_eval_run` on 2026-12-03 (section WP-15): on the held-out half the variant `automatic` accepts 79 strings, each correct, a precision of 1.000 with the 95% Wilson interval 0.954 to 1.000, a recall of 0.681, and 15.5% of the strings in the review queue. Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3 |
| 9 | The review round trip works: export of the queue, decisions in the file, import, pull request, new match version, changed bridge | Holds | The first review round on the working stack: the export of the queue, 300 decided strings in two files, the import, pull request #13 with the 300 override rows, the new match version `mb7d84d1970e6` and a bridge which grew from 5,643 to 5,772 strings (section WP-12). The demo repeats the round trip on the recorded files in every run of the workflow `e2e` (section WP-08). On the host, the published match version `ma5f18dfa2d7f` carries the override digest of the version `mb7d84d1970e6`, so the version holds the same 300 override rows, and the daily run of 2026-12-03 wrote the queue file `artifacts/er/review_queue_2026-12-03_ma5f18dfa2d7f.csv` to the ops bucket (section WP-15) |
| 10 | The incremental contract of BP §7.7 is complete: `ops.mart_watermark` exists; an hourly run builds the stale days of the two facts, at most 10 days in one run, and no other day; a run without a stale day replaces no partition of a fact; ADR-006 is accepted | Holds | `ops.mart_watermark` exists since the migration file `0007_mart_watermark.sql` and holds the watermarks of 17 marts on the host. On 2026-12-03 seven hourly runs of `marts_build` ran on the host by schedule, each with success (`benchmarks/p3_host/results/evidence-2026-10-26-to-2026-11-26-2026-12-03.json`; section WP-15, "Scheduled runs"). For each run, the days which `ops.mart_build` records for the two facts equal the days of the plan, and the file lists no run with a day outside the plan. The runs of the slots 04:40 and 16:40 UTC built ten days each, the limit of one run, the oldest stale days first; the run which followed each of the two runs built further stale days of the backfill. The run of the slot 17:40 UTC found no stale day and replaced no partition of the two facts: the run built the bridge, the dimension of the news sources and the month 2026-12 of the three aggregates (`benchmarks/p3_host/results/mart-builds-by-run-2026-12-03.json`). ADR-006 is accepted since 2026-12-03 (section WP-16). Section WP-09 has the tests of the plan |
| 11 | One mart build reads `gdelt_gkg_doc` and `gdelt_gkg_org` in the same state | Holds | `tests/dags/test_dags.py`: the task `plan` of `marts_build` holds the pool `silver_writer`. `tests/integration/warehouse/test_pin_consistency.py`: a build of the recorded hour stops between the two commits; the plan leaves the day out, and `ops.dq_result` holds the failed check `pin_consistency`; after a complete build the next plan takes the day. Pull request #10 (section WP-09) |
| 12 | The mart halves of the drills DR2 and DR8 pass | Holds | `make drill DR=2` and `make drill DR=8` run the silver part and the mart half; both pass on the demo stack and in the job "make demo and the drills" of the workflow `e2e`. DR2: the dbt process is killed before and after the swap of a partition, and the next run of `marts_build` ends with the content digest of the undisturbed build. DR8: two builds of six partitions from the same inputs have equal content digests. Pull request #11 (section WP-10) |
| 13 | Metabase is measured on the host; the memory limits of the services which run at the same time add up to at most 7,200 MiB after the last deployment; the full load of the SEC facts works in groups of companies | Open | — |
| 14 | The pipeline health dashboard v1 shows the completeness, the runs, the quality results of the gates G1 to G3, the numbers of entity resolution and the age of each mart | Holds | The pipeline health dashboard has seven questions: the completeness by day and feed, the days with files which are not loaded, the runs and the failed runs by day and entry point, the duration of the builds, the quality results by gate, the decisions of the published match version of entity resolution by kind with the size of the review queue and the newest precision, and the age of the newest build of each mart. The check of row 3 passed for the dashboard on the host on 2026-12-03 and passes in the workflow `e2e`; the PDF file is in `artifacts/p3_dashboards/` of the ops bucket. Sections WP-11 and WP-15 |
| 15 | ADR-008 exists; three runbooks exist (backfill of days on the host; mart build failed or stale; review round and match version); the two new silver tables have a contract file; the version pins are re-verified on the start date; the five workflows are green on `main` after the last merge; `make redact-check` passes; the last commit of the week is deployed | Open | — |

## Work packages

The order is the order of the week 4 plan (§6). Changes C47 and C48 give WP-12 and WP-17 two pull requests each.

| WP | Subject | Start | End | Pull request | State |
|---|---|---|---|---|---|
| 01 | Start: checks, pins, plan in the repository | 2026-12-01 | 2026-12-01 | #2 | Done |
| 02 | Operational tables, the unit of fixed values, stable dbt selections | 2026-12-01 | 2026-12-01 | #3 | Done |
| 03 | Normal form, alias dictionary and seeds | 2026-12-01 | 2026-12-01 | #4 | Done |
| 04 | Gold set v1: second sheet and labels | 2026-12-01 | 2026-12-01 | #5 | Done |
| 05 | Cascade, fuzzy stage, match version, run and evaluation | 2026-12-01 | 2026-12-01 | #6 | Done |
| 06 | dbt: news facts and the bridge | 2026-12-01 | 2026-12-01 | #7 | Done |
| 07 | dbt: dimensions, aggregates, events and operational marts | 2026-12-01 | 2026-12-01 | #8 | Done |
| 08 | Review round trip | 2026-12-01 | 2026-12-01 | #9 | Done |
| 09 | DAGs: `marts_build` each hour and each day, `er_resolve` | 2026-12-01 | 2026-12-01 | #10 | Done |
| 10 | Demo, end-to-end tests and drills | 2026-12-01 | 2026-12-02 | #11 | Done |
| 11 | Dashboards | 2026-12-02 | 2026-12-02 | #12 | Done |
| 12 | The 30 days on the laptop | 2026-12-02 | 2026-12-02 | #13, #14 | Done |
| 13 | Host code: facts in groups, limits, Metabase commands | 2026-12-02 | 2026-12-02 | #15 | Done |
| 14 | Deployment and first runs on the host | 2026-12-02 | 2026-12-03 | #16 | Done |
| 15 | Drill DR1 and the evidence of the MVP on the host | 2026-12-03 | 2026-12-03 | #17 | Done |
| 16 | Documentation: dictionary, README, decision records, runbooks | 2026-12-02 | 2026-12-03 | #18 | Done |
| 17 | Status report and close-out | — | — | — | Open |

## Version pins

Checked on 2026-12-01, the start date, against PyPI, Docker Hub, the GitHub container registry, the GitHub releases and the Terraform registry. Rule of the week 4 plan (§4.2): a newer patch release of the same minor version is taken; any other change stays on the pin.

| Component | Pin of phase P2 | Found on 2026-12-01 | Pin of phase P3 | Where the pin stands |
|---|---|---|---|---|
| Apache Airflow; task SDK | 3.4.0; 1.4.0 | Newest releases | Unchanged | `docker/airflow/Dockerfile` (image by digest) |
| astronomer-cosmos | 1.16.0 | Newest release | Unchanged | `docker/airflow/requirements.txt` |
| DuckDB; PyIceberg; PyArrow; SQLAlchemy | 2.0.1; 0.12.0; 26.0.1; 2.1.9 | Newest releases | Unchanged | `pyproject.toml`, `uv.lock` |
| dbt Core; dbt-clickhouse; sqlfluff | 1.12.7; 1.10.4; 4.5.0 | Newest releases | Unchanged | `dbt/pyproject.toml`, `dbt/uv.lock` |
| ClickHouse | 26.8.49.6 (image tag `26.8`, by digest) | **26.8.51.4** (2026-11-29): the tag `26.8` moved to a newer patch release. 26.11 is the newest line | **26.8.51.4**: the tag `26.8` by the new digest | `compose/compose.yaml` (two services), the workflow `dbt` |
| PostgreSQL | 17.12 (image tag `17`, by digest) | 17.12 is the newest release of version 17. The tag `17` still points at the build of 2026-11-26; the pinned build holds the same PostgreSQL package (17.12-1.pgdg13+1) | Unchanged. A new build is not a release | `compose/compose.yaml`, the workflow `ci` |
| Metabase | 0.65.7.4 | Newest release of the line 0.65; the digest is unchanged | Unchanged | `compose/compose.bi.yaml` |
| Terraform; AWS provider; tflint; AWS rules of tflint | 1.17.2; 6.74.0; 0.66.0; 0.50.0 | Newest releases | Unchanged. Week 4 plans no change of Terraform code | `infra/terraform/`, the workflow `terraform` |
| checkov | 3.4.11 | **3.4.12** (2026-11-30): a patch release | **3.4.12** | `Makefile` |
| Python | CPython 3.12.16, managed by uv | uv is unchanged | Unchanged | `.python-version` |
| uv; ruff; mypy; pytest; pytest-cov; pre-commit | 0.13.10; 0.17.6; 2.4.1; 9.2.0; 7.1.0; 4.7.0 | Newest releases; the digest of the uv image is unchanged | Unchanged | `uv.lock`, four workflows, `docker/airflow/Dockerfile` |
| httpx | 0.28.1 | 0.29.0 (2026-11-26) is the newest release: a new minor version | **0.28.1.** An upgrade needs a decision record (blueprint §6.1, risk R7) | `uv.lock` |
| hypothesis | 6.170.23 | **6.170.27** (2026-11-30): a patch release | **6.170.27** | `uv.lock` |
| Other libraries | typer 0.29.3, clickhouse-connect 1.13.0, psycopg 3.3.9, pydantic 2.14.4, pydantic-settings 2.16.3, tenacity 9.2.1, structlog 26.1.0, tzdata 2026.6, pyyaml 6.0.4 | Newest releases | Unchanged | `uv.lock` |
| boto3 | 1.44.11 in the lock file, as a dependency of PyIceberg | 1.44.15 (2026-11-30) | Unchanged. boto3 has no own pin | `uv.lock` |
| GitHub Actions | checkout 7.0.1, setup-uv 10.4.0, setup-buildx 4.4.1, build-push 7.4.0, login 4.8.0, setup-terraform 4.0.1, setup-tflint 6.3.2, configure-pages 6.0.0, upload-pages-artifact 5.0.0, deploy-pages 5.0.1; gitleaks 8.30.1; Trivy 0.76.2 | Newest releases | Unchanged | The workflows, by commit |
| `aws-actions/configure-aws-credentials` | 6.3.1 | **6.3.2** (2026-11-30): a patch release | **6.3.2**, by commit | The workflows `terraform` and `deploy` |
| Docker Compose of the host | v2.36.2 | The newest release is 5.8.1 | Unchanged: the host installs the release with which the overlay was tested, and the instance ignores a later change of the user data | `infra/terraform/modules/ec2_host/variables.tf` |
| New in week 4 | — | RapidFuzz 3.14.6 (2026-08-30) is the newest release | WP-05 adds `rapidfuzz>=3.14,<4` | `pyproject.toml`, `uv.lock` |

## Start of the week (WP-01)

- The plan of the week is in the repository. Section 3.5 of the plan holds the changes C29 to C51 of 2026-12-01.
- The pins of the table above are in force. `make lint`, `make test` (951 tests, coverage 98%), `make tf-check` (322 policy checks pass with checkov 3.4.12) and `make redact-check` pass on the branch of WP-01.
- `make demo` passes on the demo stack with ClickHouse 26.8.51.4: 313 seconds on the laptop, 31 end-to-end tests.

## Stable selections, operational tables and the unit of fixed values (WP-02)

**Selections (changes C31 and C32).** Each of the 17 models and the 2 seeds of the mart build carries the tag `core`, set by name in `dbt/dbt_project.yml`. `marts_build` selects `tag:core` and builds the same 17 models and 2 seeds as before. The tracer selects `stg_gdelt__event` and `fct_gdelt_event_daily` by name and leaves out the dbt unit tests. Cosmos 1.16.0 in the image renders both selections: `make test-dags` passes with 35 tests, three of them new (the models of the tracer; no unit test in a task of the tracer; the mart build holds what carries the tag `core`, and no model and no seed carries both tags).

**Three migration files.**

| File | Content | What the database refuses |
|---|---|---|
| `0006_entity_resolution.sql` | `ops.er_alias_snapshot` (one row for each alias snapshot, with the counts and a state), `ops.er_match_version` (the hashed inputs and a state), `ops.er_publication` (one row for each run of `er_resolve` on the published version: the bridge revision, the Iceberg snapshot, the decisions by kind, a document with more counts, and the newest partition version of `gdelt_gkg_org` which the run has read), `ops.er_eval_run` (one row for each variant and half of one evaluation, with one identifier for the rows of the evaluation) | A second promoted snapshot and a second published version (two partial unique indexes); a state without the matching times; a change of the content of a snapshot or of the inputs of a version; a move between two states outside the three allowed moves; a deletion of a snapshot or of a version; a publication of a version which is not the published version; a bridge revision which moves back; new decisions or another version without a new revision; a run which added a decision and names no unit or no Iceberg snapshot; a change or a deletion of a publication or of an evaluation; a second row for one variant and half of one evaluation; a verdict which does not belong to the half; a precision outside 0 to 1, a precision without an accepted string, an interval which does not hold the observed value; more correct strings than accepted strings; an unknown variant or half |
| `0007_mart_watermark.sql` | `ops.mart_build` (one row for each planned build of a partition: the mode of the run, the reason, the inputs, and the result) and `ops.mart_watermark` (the copy of the newest recorded build of each partition of a model). The inputs of a build are four values and one document for the inputs which are no silver data: for an aggregate, the newest build of each fact which the month reads | A change of the inputs of a build; a second result for a build; a result which is not whole; a deletion of a row of the log; a match version which is not recorded; a watermark which is not the copy of a recorded build; a watermark of a build which is older than the newest recorded build of the partition |
| `0008_reader_views.sql` | Eight views with plain column types: `ops.v_pipeline_run`, `ops.v_dq_result`, `ops.v_er_alias_snapshot`, `ops.v_er_match_version`, `ops.v_er_publication`, `ops.v_er_eval_run`, `ops.v_mart_build`, `ops.v_mart_watermark`. Each view shows every column of the table | — |

The files apply to a database in the state of phase P2 with rows, and a second run applies nothing (`tests/ledger/test_p3_schema.py`, 101 tests: each constraint and each trigger with one refused row or more). On the demo stack `gbmi db status` lists eight applied files. `gbmi.ops.er` and `gbmi.ops.watermarks` read and write the rows (25 tests): a promotion retires the snapshot before in the same transaction, a publication of a version retires the version before, the rows of one evaluation are stored in one transaction, and a result moves the watermark of the partition in the same transaction. Every time of the six tables is the clock of the database.

**The review of the three migration files (changes C30 and C52).** A review of the three migration files before the merge found 7 defects; each defect is repaired in the pull request. The review read the files at the first commit of the files, before the pull request was opened.

| Defect | Repair |
|---|---|
| The four input values of a build do not name what an aggregate reads: four builds of one month from a growing set of fact days would count as comparable, and the four builds would differ | The document `other_inputs` in both tables; the guard of the log holds the document fixed |
| The rows of one evaluation share no column | `evaluation_id`, and at most one row for a variant and a half of one evaluation |
| A watermark could contradict the log: a row for a planned build, for another partition or for an older build | A trigger: a watermark is the copy of the newest recorded build of the partition |
| A verdict was not tied to the half which the verdict judges | The check constraint names the verdicts of each half |
| A publication could name a full run with the unit of a day, new decisions without a unit, and a version which is not published | One check constraint and one trigger; the trigger also holds the rule of the bridge revision |
| The two registry tables had no guard: the inputs of a published version could change, and a version could return to the state `building` | One trigger for each table: fixed columns, three allowed moves, no deletion |
| No view showed the log of the builds and the alias snapshots | Two views |

The review made 11 remarks more. Taken up in the pull request: a foreign key from the two mart tables to the match version; the time zone UTC for the role `gbmi_ro`; one test which reads a value through a view; the database clock for every time of the six tables; a comment on the meaning of `partition_id`; one transaction for the rows of an evaluation; a comparison with the stored row when an identifier is recorded already; the open plans of a partition counted by run. Left for later work packages: the ends of the Wilson interval, which rounding moves past 0, 1 or the observed value (WP-05); one transaction for a publication, and a stop between the commit to the lake and the publication row (WP-05 and the second review); a record task which skips a build with a recorded result (WP-09); the reader functions of the status commands (WP-05 and WP-09).

**The read of a view from ClickHouse (finding F10).** ClickHouse 26.8.51.4 reads each of the eight views through the function `postgresql()` and the named collection `pg_ops`, as the role `gbmi_ro` (`tests/integration/warehouse/test_reader_views.py`, 9 tests). A `jsonb` column which the view casts to text arrives as `Nullable(String)` with the text of the document. `bigint` arrives as `Int64`, `integer` as `Int32`, `double precision` as `Float64`, `timestamptz` as `DateTime64(6)` and `date` as `Date32`. Every column of a view arrives as `Nullable`: the staging models of WP-07 cast the key columns. The fallback of the plan (plain tables in place of the views) is not needed.

One end-to-end test reads one run of the ledger on both sides after the demo: the start time is equal to the microsecond, and the text of the detail is equal. The time is right only for a session in UTC. A measurement on the demo stack: through a PostgreSQL role with the time zone UTC+8, ClickHouse read the start time of a run as 12:00:28.008951, and PostgreSQL holds 04:00:28.008951 UTC. ClickHouse takes the text of the time and ignores the offset. The role `gbmi_ro` therefore has the time zone UTC as a setting of the role (`docker/postgres/roles/01_readonly.sql`), and the default time zone of the server no longer matters.

**The unit of fixed values.** `Scope.for_values` describes a unit as one fixed value in each of one or two columns: a text of 1 to 16 characters, a whole number or a date. The unit has the kind `keys` and a label which names the values, for example `decided_unit=full,match_version=m0123456789ab`. A commit test on the local catalog shows: two units of one partition do not touch each other, each unit is one data file, and a row of another unit stops the commit.

**The measurement of WP-02 step 6** (`benchmarks/p3_lake/unit_of_values.py`, in the toolbox of the demo stack; raw result in `benchmarks/p3_lake/results/unit_of_values.json`). A made-up decision table with one partition for one match version holds 30 units: one unit with 1,000,000 rows and 29 day units with 30,000 rows each.

| | Value |
|---|---|
| Rows and data files of the partition | 1,870,000 rows in 30 data files, 31.1 MB |
| The commit of the unit with 1,000,000 rows | 1.73 seconds; peak memory of the process 597 MiB, with the made-up rows |
| The replacement of one day unit (30,500 rows) | 0.14 seconds; peak memory of the process 147 MiB |
| Operations of the commit | `delete`, `append`: no data file was read and written again |
| Data files kept; removed; written | 29; 1; 1 |
| Data files of other units which the commit changed | 0 |

The unit of `er_org_match` stays one match version and one decided unit, as the plan says (§3.3, "Decision table"). The fallback of WP-02 (one whole match version as the unit) is not needed.

**Checks.** `make lint` passes. `make test`: 1,095 tests (951 at the start of the week), with a coverage of 98% for the gate. `make test-dags`: 35 tests. `make demo` passes on the demo stack with the tag selections and the eight migration files, with 32 end-to-end tests: 267 seconds for the first run after `make reset`, 230 seconds for a second run on the same stack.

## Normal form, alias dictionary and seeds (WP-03)

**Normal form.** `gbmi.er.normalise` removes the marker at the end of a name of the SEC (`/DE/`, `/CAN/`, `/MN`) and cuts the words of a legal form from the end of a normal form while more than one word remains. The frozen normal form of an organisation string and the identifier of a string are unchanged. The watchlist profile of week 3 imports the functions. 21 tests, with three properties: a base form is never empty, a string of one word stays unchanged, and a second split changes nothing.

**Table and build.** `ref_company_alias` is a silver table with the key (`alias_snapshot_id`, `alias_norm`, `cik`, `alias_type`) and one partition for each snapshot (`docs/contracts/ref_company_alias.yaml`). `gbmi er build-aliases` reads the newest partition of `sec_company_snapshot`, the former names and the curated seed, checks the rows (key not empty, key unique, every row in the unit, every alias in the normal form) and commits the snapshot as one unit of fixed values. The partition version and the four check results carry the source `er` (change C40). `gbmi er status` shows the promoted snapshot.

| Rule of the build | Detail |
|---|---|
| Alias types | `sec_name` and `former_name`: the name without the marker. `sec_name_base` and `former_name_base`: the base form, stored only when the base form differs from the name. `curated`: a row of the seed whose company the SEC snapshot holds and whose first day does not lie after the date of the snapshot |
| Stored reasons | `shared_by_companies`: more than one company of the snapshot holds the alias, counted over every alias type. `one_word`: a base form of one word. `former_name`: the alias comes from a former name. `marked_in_seed`: the curated seed marks the alias |
| Identifier | The letter `a`, the date of the SEC snapshot and six characters of a hash over the rows and over what the build left out (change C54). The order of the inputs changes nothing, and a second build from equal inputs replaces the unit with equal rows and keeps the row of the registry with its state |

**The profile of the open side** (`benchmarks/source_profile/top_strings.py`, on the working stack, the 30 days 2026-10-26 to 2026-11-24). The script shows strings whose identifier ends with 0 to 7 and no other string.

| | Value |
|---|---|
| Rows of `gdelt_gkg_org` in the 30 days | 6,608,297 |
| Rows of the open side; distinct strings of the open side | 3,501,091; 408,967 |
| Strings of the first gold sheet among the strings of the open side | 88 of 200 |
| Strings of the open side which equal an alias; documents of these strings | 2,722; 483,514 (13.8% of the rows of the open side) |
| Result files | `results/top-strings-open-side-2026-10-26-to-2026-11-24.json` (the 500 strings with the most documents) and `results/alias-strings-open-side-2026-10-26-to-2026-11-24.json` (the 400 strings with the most documents which equal an alias, with the companies and the reasons of each alias) |

**The three curated seeds and the empty override seed** (`dbt/seeds/`, no tag until WP-07).

| Seed | Rows | Content |
|---|---|---|
| `er_negative_list.csv` | 303 | 17 places, 181 public bodies, 64 generic words and phrases, 41 parsing errors. 239 rows come from the profile of the open side and 64 from the first gold sheet alone. A unit test refuses a string which is neither on the open side nor in the first gold sheet |
| `er_ambiguous_alias.csv` | 11 | The four common words of the watchlist profile (`shell`, `visa`, `oracle`, `intel`) and seven names of two or three words which the exact stage would accept: a common phrase, or a name which two organisations carry |
| `er_curated_alias.csv` | 70 | 56 short names (one or more for each of the 50 watchlist companies), 8 brands and 6 subsidiaries. Three rows are marked as ambiguous: `Reuters` (in most documents the name stands as the source of the text), `Delta` and `Pearson` (each name is also a common word or the name of other organisations) |
| `er_override.csv` | 0 | The header alone: no review round has run |

A brand or a subsidiary is in the seed when the first gold sheet or the profile of the open side shows the name and a public page outside `sec.gov` states the owner. Each of the 13 names has the page and the day of the reading (2026-12-01) in the note of the row: Instagram, Facebook, Google, YouTube, LinkedIn, ESPN, Marvel Comics, Amazon Autos, Whole Foods Market, Whole Foods, Cessna, CNN and Eastern Daily Press. CNN carries the first day 2026-10-06, the day on which the merger with Warner Bros. Discovery closed. One name stayed out: Nickelodeon, because the pages found within the limit of the rule were no reliable source for the owner in 2026. A name which neither the first gold sheet nor the profile of the open side shows stays out by the rule, whoever owns the name.

**The promoted snapshot of the working stack** (`gbmi er build-aliases --promote` on 2026-12-01, after the three migration files were applied to the working database).

| | Value |
|---|---|
| Snapshot | `a20261128c782b1`, from the SEC snapshot of 2026-11-28 |
| Aliases; companies with an alias | 26,596; 7,988 of 7,988 |
| By alias type | `sec_name` 7,988; `sec_name_base` 6,986; `former_name` 6,240; `former_name_base` 5,312; `curated` 70 |
| Ambiguous aliases | 13,190. By reason (an alias can have several): `former_name` 11,552; `one_word` 2,503; `shared_by_companies` 114; `marked_in_seed` 3 |
| Curated rows left out | 0 |
| Duration | 0.6 seconds |

**The demo stack.** The recorded SEC files hold ten companies, so a build keeps 18 of the 70 curated rows and leaves out 52. One ledger test and one end-to-end test fix the number. A second end-to-end test reads the promoted snapshot from ClickHouse through the view `ops.v_er_alias_snapshot`.

**Checks.** `make lint` passes. `make test`: 1,168 tests, with a coverage of 98% for the first gate and of 99% for the new gate of the package `gbmi.er` (at least 80%, blueprint §3.4). `make test-dags`: 35 tests. `make demo` passes on the demo stack with 34 end-to-end tests.

## Gold set v1: the second sheet and the labels (WP-04)

**The draw.** `gbmi er sample-gold` drew the second sheet on the working stack with the seed 20261201, from the 30 days 2026-10-26 to 2026-11-24. The command prints counts and no string.

| | Value |
|---|---|
| Distinct strings of the held-out side | 408,480 |
| Strings of the first sheet on that side, left out | 76 |
| Strings whose normal form or base form equals an alias of the snapshot `a20261128c782b1` | 3,436 |
| Rows of the sheet | 200: `high_volume` 30, `short_name` 40, `alias_equal` 100 (34, 33 and 33 in the three bands of the document count), `random` 30. No stratum fell short |
| Rows with five titles; rows without a title | 139; 0 |
| Duration | 16 seconds |

**The labels (change C29).** Two passes labelled the 200 rows with one method, each with the sheet, the labelling rules and a lookup file of the 7,988 companies of the universe, and without the labels of the other pass, the key file, a seed list or an output of the matching. The passes agree on 199 of the 200 rows. A third pass decided the one row on which the two passes differ. The agreement shows how stable the method is; the agreement does not show how many labels are right. No decision of the matching existed when the labels were made: the cascade of WP-05 had decided no string of a stack. The sheet with the labels is commit `4811930`; the key file with the stratum of each row and the labels of each pass followed in commit `86c5fc1`.

| Label | `high_volume` | `short_name` | `alias_equal` | `random` | All |
|---|---|---|---|---|---|
| `company_in_universe` | 5 | 15 | 94 | 2 | 116 |
| `company_not_in_universe` | 4 | 11 | 1 | 3 | 19 |
| `not_a_company` | 20 | 10 | 1 | 25 | 56 |
| `ambiguous` | 1 | 4 | 4 | 0 | 9 |

**The seed.** `tools/build_gold_seed.py` builds `dbt/seeds/er_gold_label.csv` from the two sheets: 400 rows, 200 in the tuning half (the first sheet) and 200 in the held-out half, and no string twice. Every CIK of the seed is a CIK of the universe: 151 of 151, compared with the SEC snapshot of 2026-11-28 (`benchmarks/source_profile/results/gold-seed-v1-vs-sec.json`).

**Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.** The held-out half holds 116 strings with the label `company_in_universe`, and the gate of blueprint §3.4 asks for 150 accepted strings: the gold set v1 cannot make the gate binding. The labelling README lists the other limits.

**Checks.** `make lint` passes. `make test`: 1,210 tests. The tests hold the format of both sheets, the rule of the passes for every row, the held-out side for every row of the second sheet, and the equality of the seed with the two sheets.

## Cascade, match version, run and first evaluation (WP-05)

**The parts.** `gbmi.er.cascade` decides one string in four stages and reads no database: the negative list, the overrides, an alias which equals the string, and the fuzzy stage, which never accepts. The alias stage reads the aliases which equal the whole string first; only a string which equals no alias as a whole is compared in its base form (change C56). `gbmi.er.fuzzy` blocks in DuckDB and scores with RapidFuzz 3.14.6 under the length guard. `gbmi.er.version` hashes the inputs of the decisions into the match version. `gbmi.er.resolve` is the run, `gbmi.er.evaluate` the evaluation. The decision table `er_org_match` has the contract `docs/contracts/er_org_match.yaml`.

**The fuzzy stage (step 3)** (`benchmarks/p3_er/decide_strings.py`, in the toolbox of the working stack, with the alias snapshot `a20261128c782b1` and the threshold 92; the script decides and builds the rows in blocks and commits nothing).

| | One day (2026-11-24) | 30 days (2026-10-26 to 2026-11-24) |
|---|---|---|
| Distinct strings | 63,307 | 817,447 |
| Seconds for the decisions | 4.1 | 49.6 (16,498 strings a second) |
| Peak memory of the process | 758 MiB | 1,291 MiB |
| `auto_accept`; `needs_review`; `rejected_negative`; `unmatched` | 820; 1,176; 260; 61,051 | 5,568; 14,599; 287; 796,993 |

The plan calls the stage too slow above 15 minutes for the 30 days or above 2 minutes for one hour. The stage is far inside both limits, so the blocking keeps both rules: the same first word, and the rarest 3-grams.

**The first full run on the working stack** (`gbmi er resolve` on 2026-12-01, every day of `gdelt_gkg_org` which the stack holds).

| | Value |
|---|---|
| Match version; alias snapshot; threshold | `m9214e8aafdff`; `a20261128c782b1`; 92 |
| Distinct strings, each with one decision | 872,215 |
| Decisions by kind | `auto_accept` 5,631; `needs_review` 15,039; `rejected_negative` 303; `unmatched` 851,242; no override exists yet |
| Decisions by method | `exact` 6,985 (5,631 accepted, 1,354 wait for a review); `fuzzy` 13,685 (each waits for a review); `negative_list` 303; `none` 851,242 |
| Seconds | 69.7: 4.8 for the read, 61.4 for the decisions, 3.0 for the commit, 0.1 for the evaluation |
| Peak memory of the process | 2,425 MiB |
| `gbmi er status --check` | 872,215 strings of the news, 872,215 decisions, 0 strings without a decision, 0 strings with two |

**Bounded memory (change C55).** 2,425 MiB is too much for a task on the host, and the number grows with every day of news. The run therefore holds no whole version in memory:

- A version which is not published has no reader. The run writes the unit in blocks of 200,000 rows: the first block replaces the unit, and each other block is added. A run which stops between two blocks leaves rows which the next run replaces.
- A run on the published version takes units, the oldest first, until the new strings reach `GBMI_ER_MAX_STRINGS` (250,000), and commits once. A backlog of many days is decided over several runs.
- The strings of a run are Arrow data, and the blocking reads 20,000 strings for a query with a spill directory; a block which DuckDB cannot hold in 512 MB is split and tried again.

| Measurement on the working stack | Strings | Seconds | Peak memory |
|---|---|---|---|
| The first full run, before the change | 872,215 | 69.7 | 2,425 MiB |
| A second full run in 5 commits (threshold 92.5, version `m4688c0e05d24`; blocks of 50,000 strings for the blocking) | 872,215 | 59.6 | 1,522 MiB |
| The blocks of a full run without the commits, with blocks of 20,000 strings for the blocking (the benchmark above) | 817,447 | 58.4 with the read | 1,291 MiB |
| The run which returned to the threshold 92 | 0 new strings | 1.2 | 649 MiB |

The run with the threshold 92 found the first version in the registry, published the version again as the plan says (§3.3, "Match version") and decided no string a second time: the version `m9214e8aafdff` is published with the bridge revision 3, and the version `m4688c0e05d24` is retired. Three times the seconds of the full run are 210 seconds on the laptop; WP-09 sets the time limit of the task from the number and from the first run on the host.

**The first evaluation** (version `m9214e8aafdff`, gold set v1; precision on the gold sample, with the 95% Wilson interval).

| Variant | Half | Accepted | Correct | Errors | Precision | Recall | Wait for a review |
|---|---|---|---|---|---|---|---|
| `automatic` | tuning | 19 | 19 | 0 | 1.000 (0.832 to 1.000) | 0.760 (19 of 25) | 6 of 200 |
| `automatic` | held-out | 79 | 79 | 0 | 1.000 (0.954 to 1.000) | 0.681 (79 of 116) | 31 of 200 |
| `without_lists` | tuning | 19 | 19 | 0 | 1.000 (0.832 to 1.000) | 0.760 | 7 of 200 |
| `without_lists` | held-out | 79 | 79 | 0 | 1.000 (0.954 to 1.000) | 0.681 | 31 of 200 |
| `effective` | both | as `automatic`: the override seed is empty | | | | | |

**Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.**

- **The gate of blueprint §3.4 is advisory:** the held-out half has 79 accepted strings, and the gate asks for 150. The rule which refuses a publication (a precision below 0.80 on 20 or more accepted strings of the tuning half) did not apply: 19 accepted strings, all correct.
- **The errors of the tuning half were read: none. The errors of the held-out half were counted: 0.**
- **The two lists carry no accepted string of the gold sample.** Without the negative list and the ambiguity list, the accepted strings and the errors stay the same; one more string of the tuning half waits for a review.
- **The cost in recall of the stricter rule (difference D56).** On the held-out half the cascade accepts 77 of the 94 universe strings of the stratum `alias_equal`, 1 of 15 of the stratum `short_name`, 1 of 5 of `high_volume` and 0 of 2 of `random`. A one-word name and a former name wait for a review unless a curated alias names the string. By alias type, the 79 accepted strings of the held-out half come from `sec_name` (39), `sec_name_base` (34) and `curated` (6); the 19 of the tuning half are all `curated`.

**The demo stack (step 7).** One run on the recorded hour publishes a match version. The strings of finding F21 are decided as expected: `instagram`, `facebook`, `nvidia`, `linkedin`, `microsoft` and `mattel` are accepted through curated aliases, and `reuters` waits for a review. Five end-to-end tests hold the result; one reads the published version from ClickHouse through the reader views.

**Checks.** `make lint` passes. `make test`: 1,293 tests, with a coverage of 97% for the package `gbmi.er`. `make demo` passes on the demo stack with 39 end-to-end tests; the runtime image builds with RapidFuzz, and `gbmi version` runs in the image.

## News facts and the bridge (WP-06)

**The parts.** Ten dbt models with the tag `news`: four staging views over the pinned lake tables `gdelt_gkg_doc`, `gdelt_gkg_org`, `er_org_match` and `ref_company_alias`; the staging view `stg_ops__er_match_version` over the registry of match versions; `int_news__documents`, which turns the list of themes into seven flags, and `int_news__org_mentions`, which joins an organisation row to the article of the row; the facts `fct_news_document` and `fct_news_org_mention`, partition-replaced by day; and `bridge_org_company`, one row for each accepted string of the published match version. The three marts have a contract. No DAG selects the tag before WP-09.

**One list of partitions for each model, and the first build with a list (step 1; change C33, difference D77).** `requested_partitions` reads the entry of the model in the variable `model_partitions` first and the variable `partitions` second, and accepts a JSON text. With a list and without `--full-refresh`, the first build of a model holds the listed partitions only; a model which returns a row outside the list is refused, on the first build as on every later build, and no table stays. A data test names its model and reads the partitions of the run. Test T1 of spike SK3 is unchanged. Eleven new tests of the test project run for the day grain and for the month grain; ADR-006 lists the tests and records the changed rule.

**The first build on the working stack** (the toolbox of the working stack on 2026-12-01; the lake holds 33 days: 3,165,932 rows in `gdelt_gkg_doc` and 7,195,836 rows in `gdelt_gkg_org`; the list names one day, 2026-11-24; the numbers of a statement come from `system.query_log`).

| | Value |
|---|---|
| `fct_news_document` | 111,522 rows in one partition, 71,395 stories. The statement read 111,522 rows in 0.2 seconds with 139 MiB |
| `fct_news_org_mention` | 248,426 rows in one partition. The statement read 359,948 rows, the organisation rows and the articles of the one day, in 0.3 seconds with 159 MiB |
| `bridge_org_company` | 5,631 rows for 4,091 companies, the accepted strings of the version `m9214e8aafdff` |
| The dbt build: 10 models, 12 data tests, 2 unit tests | 1.4 seconds |

The filter of the day reaches both lake tables through the two views: the build of the mentions read the rows of one day of each table and not the 7.2 million rows of the larger table. The two facts of the working stack hold the one day until the mart build of WP-09 plans the other days.

**The theme flags.** The seven flags compare whole theme codes of the column `V1THEMES` (blueprint §4.2). Over the 33 days of the working stack:

| Flag | Theme code | Articles of 3,165,932 |
|---|---|---|
| `has_bankruptcy_theme` | `ECON_BANKRUPTCY` | 3,638 |
| `has_ipo_theme` | `ECON_IPO` | 17,821 |
| `has_earnings_report_theme` | `ECON_EARNINGSREPORT` | 7,012 |
| `has_outlook_cut_theme` | `ECON_CUTOUTLOOK` | 145 |
| `has_venture_capital_theme` | `WB_383_ANGEL_AND_VENTURE_CAPITAL` | 0 |
| `has_strike_theme` | `STRIKE` | 39,678 |
| `has_unemployment_theme` | `UNEMPLOYMENT` | 27,630 |

**The code for venture capital stands in no article of the 33 days,** and the theme list which GDELT serves (`LOOKUP-GKGTHEMES.TXT`, 59,315 lines, read on 2026-12-01) holds no code with the word VENTURE and no code which starts with `WB_383`. The flag is false in every row. The flag stays, because the plan lists the seven themes of the blueprint; which code of the feed names venture capital, or whether the flag goes, is an open point for the signals of phase P6. Two codes of the feed lie near the subject: `WB_344_PRIVATE_EQUITY_FUNDS` (637 articles in the 33 days) and `WB_1278_BUSINESS_ENTRY_AND_STARTUP` (334).

**The content digest of a partition** (`gbmi.warehouse.digest`; §3.3). The digest is the sum of one hash for each row over the business columns. A row is hashed as one tuple: on ClickHouse 26.8.51.4, `cityHash64` over the columns as arguments gives NULL for a row with a NULL in one column, and a sum leaves the row out, so an article without a title would not count. The hash of a tuple exists for such a row.

**The demo stack (step 6; changes C37 and C57).** The new module `tests/e2e/test_sec_news_facts.py` pins the four lake tables and builds the news models as a run of the mart build will: one list of days for each fact, the pinned snapshots and the published match version. Seven tests hold the result:

- the two facts hold the rows of the recorded hour, 240 articles and 541 organisation rows, counted from the zip files by code which shares nothing with the pipeline, with the pinned snapshot and the version of the code in the provenance columns;
- a second build replaces the day with rows of the same digest, and the rows carry the identifier of the second dbt run;
- the theme flags equal the themes of the zip files (1 article with the code for an IPO, 4 with the code for a strike, 2 with the code for unemployment);
- the bridge holds exactly the accepted strings of the published version, and a build without a variable reads the same version from the registry;
- the articles of `facebook`, `instagram`, `nvidia`, `linkedin`, `microsoft` and `mattel` in the facts, joined through the bridge, equal the articles which name each string in the zip files;
- the two unit tests of the news models pass.

`marts_build` leaves out every test with the tag `news` (change C57): the test "every company of the bridge has a current row in `dim_company`" reads a model of each group, and the run of the core models builds no news model.

**Checks.** `make lint` passes. `make test`: 1,303 tests, with a coverage of 97% for the package `gbmi.er`. `make test-dags`: 36 tests. `make integration`: 128 tests. `make demo` passes on the demo stack with 46 end-to-end tests, and a second run of the end-to-end tests on the same stack passes. `make dbt-build` (236 results) and `make docs` pass on the demo stack without a variable of a run.

## Dimensions, aggregates, events and operational marts (WP-07)

**The parts.** Four lookup seeds with an attribution file; the dimensions `dim_industry`, `dim_date`, `dim_cameo_event`, `dim_country` (tag `core`) and `dim_news_source` (tag `news`); `int_news__company_mentions` and the three aggregates `fct_company_news_daily`, `fct_company_news_story_daily` and `fct_industry_news_daily`, partition-replaced by month; the contract of `fct_gdelt_event_daily`; five more staging models over the reader views and the operational marts `ops_pipeline_runs`, `ops_dq_results`, `ops_er_metrics` and `ops_mart_freshness`. The dbt project now has 47 models and 11 seeds, and each carries exactly one of the tags `core` and `news` (change C31): a DAG test holds the rule.

**Seeds (step 1).** `tools/build_lookup_seeds.py` builds three of the files and checks the four; `dbt/seeds/ATTRIBUTION.md` names each source.

| Seed | Rows | Source |
|---|---|---|
| `cameo_event_code.csv` | 310 codes, 20 of the codes are root codes | The lookup file of GDELT, read on 2026-12-01 (12,157 bytes, as finding F24 says) |
| `fips_country.csv` | 274 codes | The lookup file of GDELT, read on 2026-12-01 (4,268 bytes). `CH` is China and `SZ` is Switzerland |
| `sic_division.csv` | 10 divisions | The SIC manual page of the U.S. Department of Labor, read on 2026-12-01. The ranges of the plan hold: A 01 to 09, B 10 to 14, C 15 to 17, D 20 to 39, E 40 to 49, F 50 to 51, G 52 to 59, H 60 to 67, I 70 to 89, J 91 to 99; major group 99 belongs to division J |
| `sic_code.csv` | 400 codes | The fallback of §3.3: the codes of the company snapshot of 2026-11-28. Of the 7,988 companies, 6,886 carry a code; 11 carry the code `0000`, which has no description and no row |

The request for the SIC page of the SEC is not sent yet: the request needs a sign-in of the owner and the hours of change C44. The seed and `dim_industry` keep the column `office`, empty until the page is recorded (change C58). The nine seeds which had no tag, the four new seeds and the five seeds of entity resolution, now carry the tag `core` with fixed column types; an empty cell of a text column is NULL in the warehouse, and the empty file `er_override.csv` loads with zero rows.

**Dimensions (step 2).** On the demo stack: `dim_industry` has 401 rows, the 400 codes and the row with the empty code for a company without a code; each code lies in one of the ten divisions. A code which a current company carries and the seed does not hold gets a row from the company data, so every current company finds an industry; a singular test holds the rule. `dim_date` has one row for each day from 2015-01-01 to 2027-12-31. `dim_cameo_event` gives each of the 310 codes its base code, its root code and the description of the root code. Every root code and every country code of the events of the recorded hour finds a row in the two dimensions.

**Aggregates (step 3).** `int_news__company_mentions` joins the mentions to the bridge and has one row for each company and article. The three aggregates read the view for the months which a run names:

- `fct_company_news_daily`: stories, articles, sources and the mean tone over the articles; `completeness_pct` is the value of `ops_slot_status_daily` for the GKG feed of the day, and NULL for a day without a row in the ledger.
- `fct_company_news_story_daily`: one row for each story of a company and day, with the title, the link, the source and the slot of the earliest article.
- `fct_industry_news_daily`: stories, articles and companies mentioned by the SIC code of the current row of each company; an article which names two companies of one industry counts once.

Each aggregate carries the newest revision and the match version of the bridge. Two facts of ClickHouse 26.8.51.4 shaped the SQL, and a comment in the model records each: a scalar subquery gives a Nullable type, which a contract refuses; and in a join, a column of the right table takes the name `table.column` when the left table has a column of the same name, and a column alias hides a table of the same name.

**Events (step 4; change C34).** `fct_gdelt_event_daily` has a contract and reads its snapshot through the macro `mart_provenance`; the tracer DAG passes the mapping `silver_snapshot_ids` with the one table `gdelt_event`. The contract declares the structure which the table has: `date Date`, three `String` codes, `events UInt64`, `mentions Int64`, `mean_tone Nullable(Float64)` and the four provenance columns, with the order `(date, action_geo_country_code, event_root_code, actor1_type1_code)` and the partition `toYYYYMM(date)`. The structure was read on the demo stack and on the working stack on 2026-12-01: both equal the contract. The reading on the host comes before the first deployment.

**Operational marts (step 5).** On the demo stack on 2026-12-01: `ops_pipeline_runs` shows the runs of 14 entry points, `ops_dq_results` 22 checks of the gates G1, G2, G3 and G6, `ops_er_metrics` one row for each publication with the decisions of the version and the evaluation which was the newest when the run published. `ops_mart_freshness` is empty until the mart build of WP-09 records a watermark. **Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.** The descriptions of `ops_er_metrics` and of its precision columns carry the same sentence.

**Tests (step 6).** Four new dbt unit tests, six for the news models in all: an article which names two strings of a company counts once; two articles with one title are one story, and the mean tone is the mean over the articles; the completeness of the day reaches the aggregate; the story takes the title of the earliest article; an article which names two companies of an industry counts once for the industry. Singular tests hold the grain of each aggregate in the partitions of the run, and compare the articles of `fct_company_news_daily` with a direct count over the mentions and the bridge. The module `tests/e2e/test_sec_news_facts.py` now builds every model with the tag `news` twice, with one list for each of the six partition-replaced models, and has 12 tests: the articles of each company and of each industry equal the counts from the zip files, the source dimension holds the 184 source names of the recorded hour, and the operational marts show the published version.

**Not measured yet.** The three aggregates were built on the recorded hour only. The 30 days of the working stack follow in WP-12, when the facts of the working stack hold every day.

**Checks.** `make lint` passes. `make test`: 1,336 tests, with a coverage of 97% for the package `gbmi.er`. `make test-dags`: 38 tests. `make integration`: 128 tests. `make demo` passes on the demo stack with 51 end-to-end tests, and a second run of the end-to-end tests on the same stack passes. `make dbt-build` (324 results) and `make docs` pass on the demo stack without a variable of a run.

## Review round trip (WP-08)

**The parts.** `gbmi.er.review` with the two commands `gbmi er export-queue` and `gbmi er import-decisions`; the setting `GBMI_ARTIFACTS_URI`; a seed folder of the demo stack; unit tests, tests on a lake and a database, and the round trip on the demo stack.

**Export (step 1).** `gbmi er export-queue --top 200` writes two files for the published match version: `review_queue_<day>_<match version>.csv` with the 200 strings which wait for a review, and `unmatched_<day>_<match version>.csv` with the 100 strings without a match, each with the most mentions in the 30 days which end on the day of the export. A file name holds no clock time. A row shows the string in the normal form and as GDELT writes the string, the decision and the stage, the best candidate of the cascade with CIK, name and score, the mentions and the articles of the 30 days, the titles of the five newest stories, and three empty columns: `review_decision`, `review_cik` and `note`.

- The mentions and the titles come from `fct_news_org_mention` and `fct_news_document`, so the export runs after a mart build.
- The decisions come from a table of the export alone, `lake.er_org_match_review`, which the export binds to the current state of the decision table. The pinned table `lake.er_org_match` of the mart builds stays as the last build left the table: an export beside a mart build changes nothing under the build.
- The title query reads the 40 newest mentions of a string at most, so a string with a million mentions costs no more than a string with forty.
- The files go to the folder of the option `--out`, or to the folder `er/` below `GBMI_ARTIFACTS_URI`. Without the setting the artifacts folder is `artifacts` below the lake root; the overlay of the host sets `artifacts` of the ops bucket, where the role of the host may read and write.

**Import (step 2).** `gbmi er import-decisions <file>` reads the rows with a decision and checks each: the decision is `accept` or `reject`; an accepted string names a CIK of the promoted alias snapshot, and a rejected string names none; the string is in the normal form and has a decision in the published match version; a string has one decision in a file. One bad row stops the import: the error names every bad row with the line, and the seed stays unchanged. The rows are appended to `er_override.csv` in the order of the strings, with the day of the round and the name of the file. A second import of one file adds no row. An older decision of a string stays in the file, and the latest row is the decision in force.

**Tests (step 3).** 22 unit tests: a made-up queue file for each check, the order and the idempotence of the rows which an import appends, and the cascade with two rows for one string, where the latest row wins. Four tests on a lake and a database: an import reaches the decision table through a new match version, a refused file changes nothing and is recorded as a failed run, and the command reports both in one line.

**Round trip on the demo stack (step 4; changes C49 and C59).** The demo stack reads the seed files of entity resolution from the folder `er-seeds` inside the lake folder of the demo, so the import of the demo changes no file of the checkout. `tests/e2e/test_sec_review_round.py` runs one round on the recorded hour:

1. The export writes the two files. The counts of the largest strings equal the counts from the zip files, and the unmatched file has 100 rows.
2. A script accepts `reuters`, which waits for a review, for the candidate which the queue names: Thomson Reuters. The import adds one row; a second import adds none.
3. One run of `gbmi er resolve` finds a new match version, decides every string again and publishes the version. The registry then holds one published version and one retired version.
4. One mart build: `bridge_org_company` holds `reuters` with the decision `accepted_override`, and `fct_company_news_daily` shows the articles of the company.
5. A second export no longer lists the string.

The demo stack keeps its override seed between two runs of the demo. On a stack on which the demo ran before, the string is not in the queue, the import is left out, and every other assertion is the same. The test of WP-05 for the same string now accepts both states: the string waits for a review, or an override accepts the string.

**Not measured yet.** The export ran on the recorded hour only. The export on the 30 days of the working stack, with the first review round on real strings, is WP-12; the export to the ops bucket follows on the host.

**Checks.** `make lint` passes. `make test`: 1,364 tests, with a coverage of 95% for the package `gbmi.er`. `make test-dags`: 38 tests. `make integration`: 128 tests. `make demo` passes from an empty demo stack with 54 end-to-end tests, and a second run of the end-to-end tests on the same stack passes. `make dbt-build` (324 results) and `make docs` pass on the demo stack without a variable of a run.

## DAGs: the mart build each hour and each day, and the runs of entity resolution (WP-09)

**The parts.** `gbmi.warehouse.build` with the tasks `plan` and `record`; the registry of the 17 marts in `gbmi.warehouse.marts`; the DAG `marts_build` with two schedules and two paths; the new DAG `er_resolve`; the command `gbmi marts status`; the setting `GBMI_MARTS_MAX_PARTITIONS`; the smoke test of the host; unit tests, tests on a database, one integration test and three end-to-end tests.

**Plan (step 1; changes C33 and C60).** The task `plan` holds the pool `silver_writer`. The task pins the lake tables of the run, reads the published match version with its newest bridge revision, decides the partitions of the run and writes one row to `ops.mart_build` for each planned partition.

- A day of a fact is stale when silver holds a newer partition version of the day than the watermark of the partition names, or when the partition has no watermark. `fct_news_document` follows `gdelt_gkg_doc`, and `fct_news_org_mention` follows both GKG tables. One run takes at most `GBMI_MARTS_MAX_PARTITIONS` days (10), the oldest first, and the same days for both facts.
- `fct_gdelt_event_daily` is built for the months with a stale day of `gdelt_event`.
- The three aggregates are built for every month with data in a daily run. In an hourly run the aggregates are built for the months which hold a day of the run or one of the trailing three days of the clock of the run.
- A mart which is rebuilt in full is planned with the one partition `all`: the SEC marts and the dimensions in a daily run, the bridge and `dim_news_source` in every run. Every mart then has a watermark, and `ops_mart_freshness` shows the age of each of the 17 marts.
- The result holds one entry in `model_partitions` for every partition-replaced model, an empty list included: dbt replaces exactly the planned partitions.

**A partition which is set aside (difference D78; change C61).** A partition which three runs planned without a recorded build is left out of the next plans, and each plan which leaves the partition out writes the failed check `mart_partition_stuck` of gate G4 to `ops.dq_result`. The count is a count of runs: a second try of the plan task does not count. A run which names a day in the parameter `partitions` builds each partition which holds the day: the day of the two facts, and the month of the events mart and of the three aggregates. With a recorded build the count of the partition starts again.

One limit of the rule: a run records nothing when one of its tasks fails, so the count rises for every partition of the run, also for a partition whose own build did not fail. After three failed runs in a row, each partition of the three runs waits for a run which names a day of the partition. `gbmi marts status` lists the partitions which are set aside for each mart.

**Record (step 2).** The task `record` runs after every dbt task of the run. For each planned partition the task reads the rows and the content digest from ClickHouse and writes the result and the watermark. The check of phase P2 reads the built partitions of a partition-replaced mart and the whole table of a mart which is rebuilt in full: each mart carries the pinned snapshot of its silver table and the version of the code of the run. A difference fails the task, and no watermark moves. A second try of the task leaves a recorded build as the build is.

**The DAG `marts_build` (step 3; change C41).** One timetable with two schedules, both UTC: minute 40 of the hours 16 to 4, and 07:00. The parameters are `mode` (`auto`, `hourly`, `daily`), `partitions` and `as_of`. The tasks: `plan`, `choose_path`, the group `dbt_core`, `join`, the group `dbt_news`, `record`.

- `dbt_core` builds the 11 seeds and the 19 models with the tag `core`: the SEC models and the dimensions. `dbt_news` builds the 28 models with the tag `news`.
- `choose_path` is a branch task in the interpreter of the package. The task returns the group `dbt_core` in a daily run and the task `join` in an hourly run; `join` runs when no task before failed and one task before succeeded.
- In the mode `auto` a run takes the daily path at 07:00, and also while no daily build is recorded: the first run of a stack builds the dimensions which an hourly run reads.
- `stg_ops__source_slot` and `ops_slot_status_daily` carry the tag `news` now: the completeness which the aggregates read is rebuilt in every run.
- A dbt task has 30 minutes and at most two retries; `plan` and `record` keep the 10 minutes of every other task.

**The DAG `er_resolve` (step 4).** One timetable with two schedules, both UTC: minute 30 of the hours 16 to 4, and 05:00. The tasks: `resolve` (pool `silver_writer`, 30 minutes), `evaluate`, `export_queue` and `summary`. The evaluation on the gold set and the export of the review queue work in the run of 05:00 and in a run which sets the parameter `evaluate`; in every other run the two tasks report that they did nothing. The parameter `promote_aliases` builds and promotes a new alias snapshot before the run. On the demo stack two runs through Airflow ended with success on 2026-12-01, each in 6 seconds: one without a parameter, and one with the parameter `evaluate`, which wrote the two queue files to the artifacts folder.

**DAG tests (step 5).** 43 tests, 5 more than before: the nine DAG ids; the two timetables with the cron expressions; the pool `silver_writer` on `plan` and on `resolve`; the order of the tasks; the model names of both groups with the prefixes `dbt_core.` and `dbt_news.`; the two wiring tasks by name; a time limit for every task; no unit-test task; no start date; no test of the group `dbt_core` reads a model with the tag `news`.

**The two paths and a run with nothing stale (steps 6 and 8; exit-gate row 10 on the recorded files).** `tests/e2e/test_sec_marts_paths.py` reads three runs of `marts_build` on the demo stack, each with the clock 2026-11-26 12:00 UTC. The numbers of the demo from an empty stack on 2026-12-01:

| Run | Tasks | Recorded builds | Seconds |
|---|---|---|---|
| The daily run | 119 with success | 17, one for each mart: the day 2026-11-25 of the two facts, the month 202611 of the events mart and of the three aggregates, and the partition `all` of the other marts | 188 |
| An hourly run at once after the daily run | 55 with success; the 64 tasks of `dbt_core` are skipped | 5: the bridge, `dim_news_source` and the month 202611 of the three aggregates. The plan lists no day of a fact | 89 |
| An hourly run after `gbmi silver build-hour` for the GKG feed of the recorded hour | 55 with success; the 64 tasks of `dbt_core` are skipped | 7: the day 2026-11-25 of the two facts, and the 5 builds of the run before | 87 |

The second run replaces no partition of a fact: each fact holds the rows of one dbt invocation, the same before and after the run. The third run lists exactly the day of the hour. After the third run the watermark of each fact names the new partition version, and the rows and the content digest of each fact equal the values before: the rebuilt hour holds the same files. `tests/e2e/test_sec_marts.py` starts the daily run with the mode `daily` and a fixed clock and reads the new task ids (change C36).

**Consistent pins (step 7; exit-gate row 11).** `plan` pins every lake table of the run under the pool `silver_writer`: no silver build and no run of entity resolution commits while the task holds the pool. For each day of the run the task then compares two numbers of the pinned tables: the sum of `org_count` of `gdelt_gkg_doc`, and the rows of `gdelt_gkg_org`. A day with two different numbers is left out of the run, and `ops.dq_result` holds the failed check `pin_consistency` of gate G4 with both numbers. A day which is left out has no row in `ops.mart_build`, so the day does not count as a failed build.

The integration test `tests/integration/warehouse/test_pin_consistency.py` builds the state on a lake and pins under table names of its own. Three files of the recorded hour are landed and built. The fourth file arrives, and the next build of the hour stops between the two commits: the lake holds the documents of four files and the organisation rows of three. The plan leaves the day out and records the failed check. After a complete build of the hour the next plan takes the day, and the check passes with 541 and 541.

On the working lake the two numbers agree for each of the 33 days from 2026-10-26 to 2026-11-27: the 3,165,932 documents count 7,195,836 organisations, and the organisation table holds 7,195,836 rows (read on 2026-12-01).

**Smoke test of the host (step 9; change C45).** In the mode of the host, `compose/smoke.sh` reads the pause state of `marts_build` and waits until no run of `marts_build` runs or waits, for 10 minutes at most. Then the script pauses the DAG and looks again. A run which started between the look and the pause ends first: the DAG is switched on again, and the wait goes on. Then the tracer runs, and `marts_build` gets the pause state back which the smoke test found: after a passed tracer, after a failed tracer, and when the script is stopped from outside. Without a free moment the smoke test fails with one message, and the tracer does not start. `tests/unit/test_smoke_host.py` runs the script in the mode of the host against a stand-in `docker`, which answers as a sound host and keeps the pause state and the runs of the DAG: 8 tests read the order of the calls.

**`gbmi marts status` (step 10).** The command reads the operational database and changes nothing: the days of the next run, the stale partitions and the partitions which are set aside for each mart, the newest watermark of each mart, the published match version, and whether a daily build is recorded.

**Tests.** `tests/unit/test_marts_plan.py`: 25 tests of the rules without a database: the mode of a run, the stale rule, the limit of days, a partition which is set aside, the months of the aggregates, and the variable of dbt. `tests/unit/test_marts.py`: 12 tests, of which two compare the registry with the dbt models: each mart names the silver table and the partition expression of its model. `tests/ledger/test_marts_build.py`: 12 tests of plan and record on a database, with a stand-in for ClickHouse: a day is built once, and a new silver version makes exactly the day stale; the limit over two runs; the builds of the facts which an aggregate names; the match version and the revision in the builds which read the bridge; a partition which is set aside, and the runs which build the partition again; the pin check; a mart from another snapshot; a second record; an empty partition; the two task entry points with their run records; the command `gbmi marts status`.

**Not measured yet.** The run times of a daily run and of an hourly run on the 30 days of the working stack, and whether 10 days fit into one run (WP-12). The two DAGs by schedule, the smoke test and the time limit of `resolve` on the host (WP-14).

**Checks.** `make lint` passes. `make test`: 1,414 tests, with a coverage of 95% for the package `gbmi.er`. `make test-dags`: 43 tests. `make integration`: 129 tests. `make demo` passes from an empty demo stack with 57 end-to-end tests, and a second run of the end-to-end tests on the same stack passes. `make dbt-build` (324 results) and `make docs` pass on the demo stack without a variable of a run.

## Demo, end-to-end tests and drills (WP-10)

**The parts.** The end-to-end modules in a fixed order; three modules which read the runs of the DAGs; the mart halves of the drills DR2 and DR8 with a hold point in the materialisation; the script of drill DR1 with three read-only commands of the package; a second job in the workflow `e2e`.

**Order of the modules (step 1; change C62).** The Makefile names the end-to-end modules, and pytest takes the modules in the order of the command line: the tracer, the GDELT DAGs, the operational models, the SEC DAGs, entity resolution, the SEC marts, the news marts, the review round trip. A unit test compares the list with the files of the folder, so a new module cannot be left out. Entity resolution runs before the SEC marts: one daily run of `marts_build` then serves the SEC module and the news module.

**The modules (steps 2 and 3).**

- `test_er.py` starts one run of the DAG `er_resolve` with the parameter `promote_aliases`, as the first run of a new stack does: the run builds and promotes the alias snapshot of the ten companies and decides each string of the recorded hour. The evaluation and the export report that they did nothing.
- `test_sec_marts.py` reads the SEC half of the daily run.
- `test_news_marts.py` reads the news half of the same run: the rows of the two facts equal the rows of the two silver tables; each of the eight marts of the news group has a watermark, and its partition carries the pinned snapshot which the watermark names; the completeness of the company aggregate equals the ledger model. Then the two hourly runs of WP-09 follow. The facts and the aggregates are built by the DAG alone; one test builds the bridge with dbt and without a variable, as `make dbt-build` does. The module runs every dbt unit test of the project, 14 tests, in one step (change C35).
- `test_review_round_trip.py` is the round of WP-08 with one run of `er_resolve` and one hourly run of `marts_build` in place of the calls of the package.

**Counts from separate code (step 4).** `fixture_counts.py` counts, from the zip files, the documents which name a string and the distinct titles of the documents, with a second statement of the title rule. A table of the test names four of the five demo companies with their strings. For each company the two numbers equal `fct_company_news_daily` and `fct_company_news_story_daily`: Mattel 3 documents in 1 story, Microsoft 4 in 3, NVIDIA 4 in 4, Meta 7 in 7. The fifth company is named by the string of the review round trip, which the test leaves out.

**A second run of the demo (step 5).** The last test of the round trip reads what a later demo must not change: the registry holds one published and one retired match version, the bridge has two revisions, and in the log of the mart builds each partition has one content digest for each match version. `make demo` passes twice in a row on one stack.

**DR2, mart half (step 6; changes C37 and C38).** `drills/dr2_crash_marts.py` works on the marts of the demo stack after `make demo`, or on a real day with `--day`; another stack is refused. The materialisation `partition_replace` holds a build at one of two points when the variable `partition_replace_hold` names the model: the hold is a query which sleeps, and its text names the model and the point. For each point the drill makes the day stale with one more silver build of the same files, plans the run with the plan task, starts dbt for `fct_news_org_mention` as a process of its own, waits until the list of the running queries shows the hold, kills the process with SIGKILL and ends the query.

- Killed before the swap: the mart shows the partition of the build before, and the new rows wait in the staging table of the killed build.
- Killed after the swap: the partition holds the rows of the new build; the watermark still names the build before, and the planned build has no result.
- In both cases the next run of `marts_build` lists the day without a parameter and ends with the rows and the content digest of the undisturbed build.

The kill is a real kill at both points: the fallback of the plan, an error at the point, was not needed. The drill has 21 checks.

**DR8, mart half (step 7).** `drills/dr8_rerun_marts.py` starts two runs of `marts_build` which name the day. For the day of the two facts and the month of the events mart and of the three aggregates, both runs recorded a build, both builds read the same silver version, match version and revision of the bridge, and the rows and the content digests are equal. The drill has 22 checks. `make drill DR=2` and `make drill DR=8` run the silver part first and then the mart half.

**DR1 (step 8; changes C39 and C63).** `drills/dr1_backfill.py` has the six phases `enqueue`, `drain`, `silver`, `marts`, `rebuild` and `assert`. The script imports the standard library only and calls the commands of the stack through a command prefix. Each phase reads the state first and does the missing work only, prints one JSON summary and stores the summary below the artifacts folder.

- Three new commands give the script its readings: `gbmi silver days` (the newest day build of each silver table for each day), `gbmi marts builds` (the newest builds of each mart partition of a range, with inputs and content digests) and `gbmi artifacts put` (a result file below the artifacts folder).
- `drain` and `silver` work in two ways: with runs of `gdelt_ingest` and one backfill of `gdelt_silver_daily`, or with the commands of the package and a fixed clock, for a stack whose GDELT DAGs stay paused. Before a backfill the phase reads the dry run and compares the logical dates with the days to build.
- `marts` leaves `er_resolve` paused, so the two builds which `assert` compares read one revision of the bridge. `rebuild` refuses to start while `er_resolve` is switched on.
- `assert` compares the two newest builds of each partition only when both read the same silver version, match version and revision of the bridge; two builds with different inputs are a problem of the phase, not a pass.

39 unit tests run the phases against a stand-in for the stack: a phase which finds the work done changes nothing; a phase which is cut continues; the phase `silver` waits for a running backfill and creates no second one; the phase `assert` refuses two builds with different inputs. On the demo stack the phases `drain`, `silver`, `marts`, `rebuild` and `assert` ran against the real commands on 2026-12-02: `marts` started one run of `er_resolve` and `rebuild` one run of `marts_build` through the command line of Airflow, and `assert` compared six partitions with equal content. The phase `assert` then failed on the completeness of the demo day, which holds 4 of 96 slots for each feed: the expected result on the recorded hour. The backfill command of Airflow and the phase `enqueue` did not run: the demo stack has no schedule, and the phase would read the live master list. Both run first in WP-12 and on the host.

**Workflow (step 9).** The job of pull request #10 took 24 minutes and 19 seconds, of which `make demo` took 11 minutes and 28 seconds. The mart halves and one more hourly run add about 8 minutes on the laptop, so the drills run in a second job of the workflow `e2e`, "make demo and the drills", which runs the demo first (change C37).

**The start of a stack.** `make up` now creates the folders `dbt/target` and `dbt/logs` on the host before the containers start. On 2026-12-02 one start right after `make reset` failed in the service `dbt-manifest`: dbt could not open its log file in `dbt/logs`, a folder which `make reset` had removed on the host seconds before. The next start, with the two folders in place, passed.

**Not measured yet.** The mart halves on a real day (WP-12, step 7). The phases of DR1 on real data: two days on the working stack (WP-12, step 6) and the 32 days on the host (WP-15).

**Checks.** `make lint` passes. `make test`: 1,474 tests, with a coverage of 95% for the package `gbmi.er`. `make test-dags`: 43 tests. `make integration`: 129 tests. `make demo` passes from an empty demo stack with 59 end-to-end tests, and a second `make demo` on the same stack passes with the same 59 tests. After the two demos the drills DR2, DR4, DR5 and DR8 pass on the same stack. `make dbt-build` (324 results) and `make docs` pass on the demo stack without a variable of a run.

## Dashboards (WP-11)

**The parts.** `monitoring/metabase/dashboards.py` with the three dashboards and their 25 questions as data; `provision.py`, which creates or replaces every question and every dashboard by name; `check.py`, which calls every question through the filters; `tests/e2e/test_dashboards.py`; the provisioning step of the Makefile behind the pipeline modules.

**One filter from end to end (step 1; change C64).** On Metabase v0.65.7.4 a question with a company variable and two date variables, a dashboard with three filters and their mappings, and calls of the question through the dashboard with two values of each filter all work, and the company filter lists the watchlist companies from a saved question. The fallbacks of the plan were not needed. A filter is a variable of the SQL in an optional clause: without a value the clause is left out. A date range is two filters, "From" and "To".

**The three dashboards (steps 2 to 4).** Every question is SQL for the user `bi` over the databases `marts` and `ops`, and reads aggregates and dimensions, never the two large news facts. Each dashboard ends with a text card with the attribution of GDELT and of the SEC.

| Dashboard | Filters | Questions |
|---|---|---|
| Watchlist: news, filings and financials (UC-1) | Company, From, To | Stories and articles by day; mean tone by day; completeness of the news feed by day; the stories with title, source, link and articles; the filings with form, date and the link to sec.gov; the newest annual revenue, net income and total assets with the change against the year before |
| Industry: news and events (UC-2) | SIC division, From, To, CAMEO root code, Country | Stories by day and division; mean tone by division; the industries with the most stories; companies mentioned by day and division; the median change of revenue by division, watchlist companies only; GDELT events by day and CAMEO root code with the description; events by country; the question "GDELT events by CAMEO root code" of phase P0 |
| Pipeline health (UC-6) | From, To | Completeness by day and feed; the days with files which are not loaded; runs and failed runs by day and entry point; the duration of the builds; quality results by gate; the decisions of the published match version with the review queue and the newest precision; the age of the newest build of each mart |

The question with the precision of entity resolution carries the limits in its description, and the health dashboard shows the same sentence as a text card: **Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.**

**Provisioning (step 5).** The script creates the four questions which list filter values, the 21 questions of the dashboards and the three dashboards with their filters and mappings, and moves the dashboard of phase P0 to the trash of Metabase; the question of phase P0 keeps its name and its two columns and is a part of the industry dashboard. A second run changes no identifier: not of a question, not of a dashboard and not of a card of a dashboard. The API of Metabase returns the cards of a dashboard in no fixed order, so the script and the check read the cards in the order of the layout.

**Check (step 6).** `python -m monitoring.metabase.check` reads the definitions and prints one JSON summary. For each dashboard: every question answers without a filter; each filter is set to two values with data, and every question which uses the filter is called through the dashboard, the way in which the page of the dashboard calls the question; a filter with a list offers both values; the two values give different results for one question or more; and one result is compared with a direct query of the user `bi`. On the recorded hour of the demo stack on 2026-12-02 the check passes: 21 questions answer, the ten filters of the three dashboards each change a question, and the three comparisons are equal (the stories of one company: 1 and 1; the events of one root code: 862 and 862; the runs since the first day: equal counts).

**Tests (step 7; change C35).** `tests/e2e/test_dashboards.py` runs last, behind the provisioning step of the Makefile: the three dashboards exist with their questions in the order of the layout, and each ends with the attribution; the check passes; the company filter offers the five watchlist companies of the demo; a second run of the provisioning changes no identifier; the total of the chart of phase P0 equals the 4,023 rows of the recorded files; the user `bi` reads `marts` and `ops` and nothing below, and changes nothing. `test_demo.py` no longer needs Metabase. 16 unit tests hold the definitions: each filter is a variable in an optional clause, each question reads a model of `marts` or `ops`, and no question reads a large fact.

**Not measured yet.** The seconds of each question on the 30 days of the working stack (WP-12, step 5) and on the host, and the memory of Metabase on the host (WP-14). Exit-gate rows 3 and 14 stay open until the check has passed on the host (WP-15).

**Checks.** `make lint` passes. `make test`: 1,490 tests, with a coverage of 95% for the package `gbmi.er`. `make test-dags`: 43 tests. `make integration`: 129 tests. `make demo` passes from an empty demo stack with 63 end-to-end tests, 56 of the pipeline and 7 of the dashboards, and a second `make demo` on the same stack passes with the same tests. `make dbt-build` (324 results) and `make docs` pass on the demo stack without a variable of a run.

## The days of the working stack: marts, review round, dashboards and drills (WP-12)

**The stack.** The working stack on the laptop holds the news from 2026-10-26 on: 33 days at the start of the work package, the last day (2026-11-27) with 72 of 96 slots, and 34 complete days after drill DR1. The files of the stack were the files of `main` after pull request #12, and after pull request #13 for the runs which follow the review round. ClickHouse ran with the two memory values of the host: a container limit of 2,000 MiB (`MEM_CLICKHOUSE=2000m`) and a server limit of 1.6 GiB (`CH_MAX_SERVER_MEMORY_USAGE=1717986918`). The schedules were off (`DAG_SCHEDULES=off`), so no run started by schedule, and the three GDELT DAGs stayed paused. Docker Desktop gives the containers 12 CPUs and 7,837 MiB. The scripts are in `benchmarks/p3_marts/`, the raw results in `benchmarks/p3_marts/results/`.

**The tables of earlier builds (change C34).** The stack held `fct_gdelt_event_daily`, `fct_news_document` and `fct_news_org_mention` from earlier builds. The names and the types of the columns of the three tables equal the contracts, so the first run replaced partitions and no table was renamed.

**The mart runs (step 2).** `run_build.py` starts one run of `marts_build` in the mode `daily` and reads the result. `docker_stats.py watch` samples the working set of each container every two seconds. From run 3 on, `cgroup_memory.py` reads the control group of the ClickHouse container and of the scheduler container once a second: the memory of the processes (the anonymous memory), the page cache, the swap, and how often the container reached its limit. Four runs built the 33 days; no day was left out, and no partition was set aside.

| Run | Days of the two facts | Seconds | Builds recorded | Statements of dbt (failed) | Largest statement | ClickHouse: highest working set, MiB | ClickHouse: memory of the processes, highest sample, MiB | ClickHouse: times at the limit | ClickHouse: highest swap, MiB | Scheduler: highest working set, MiB |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 10: 2026-10-26 to 2026-11-04 | 244 | 42 | 2,804 (0) | 935.5 MiB, the insert of `fct_news_org_mention` | 1,668 | not sampled | 183 | not sampled | 1,385 |
| 2 | 10: 2026-11-05 to 2026-11-14 | 281 | 40 | 2,832 (0) | 907.1 MiB, the insert of `fct_news_org_mention` | 1,306 | not sampled | 603 | not sampled | 1,370 |
| 3 | 10: 2026-11-15 to 2026-11-24 | 357 | 40 | 2,832 (0) | 906.6 MiB, the insert of `fct_news_org_mention` | 1,439 | 1,285 | 626 | 1.1 | 1,270 |
| 4 | 3: 2026-11-25 to 2026-11-27 | 347 | 26 | 2,832 (0) | 635.7 MiB, the insert of `fct_company_news_story_daily` | 1,777 | 1,339 | 744 | 83.3 | 1,270 |
| 5, with two CPUs for ClickHouse | 10, named: 2026-10-26 to 2026-11-04 | 420 | 42 | 2,840 (0) | 834.9 MiB, the insert of `fct_news_org_mention` | 1,399 | 1,169 | 1,232 | 11.6 | 1,303 |

- Run 1 was the first run of the stack and took the daily path with the dimensions (change C41). The times at the limit of run 1 were read at the start of run 2, and the number of run 2 is the difference to the reading after run 2.
- Runs 3 to 5 ran beside the second sampler, which starts two `docker exec` commands each second. The seconds of the runs 3 to 5 are therefore not compared with the seconds of the runs 1 and 2.
- Run 5 repeats the days of run 1 with two CPUs for the ClickHouse container (`docker update --cpus 2` and a restart; a statement then uses 2 threads, as on the host with its 2 vCPUs). The container had 12 CPUs again after the run.

**What the memory numbers say.**

1. No statement failed, and the kernel ended no process.
2. The total memory of the ClickHouse container reached the limit of 2,000 MiB in each of the runs 1 to 5. The total holds the page cache: in the three runs with the second sampler, the page cache held 424 to 767 MiB at the highest sample of the memory of the processes, and the kernel dropped page cache each time the container reached the limit. The memory of the processes peaked at 1,339 MiB, 67% of the limit. The swap of the container stayed below 84 MiB.
3. An hourly run after a restart of the container never reached the limit. The phases `marts` and `rebuild` of drill DR1 (below) each ran one hourly run for two days: the memory of the processes peaked at 948 and 966 MiB, the total stayed at 1,356 MiB or below, and the container reached the limit 0 times.
4. Two CPUs change the seconds, not the memory: the insert of `fct_news_org_mention` for ten days needs 835 MiB with 2 threads and 907 to 936 MiB with 12.
5. The memory of a statement follows the days which the statement reads.

| Statement | 1 day | 2 days | 3 days | 10 days |
|---|---:|---:|---:|---:|
| Insert of `fct_news_org_mention`, MiB | 178 | 323 | 458 | 907 to 936 |
| Insert of `fct_news_document`, MiB | 145 to 147 | 290 | 388 | 650 to 686 |

| Statement, for every month of the run | 10 days in the marts | 20 days | 28 days (November alone) | 30 days | 33 days | 34 days, after the review round |
|---|---:|---:|---:|---:|---:|---:|
| Insert of `fct_company_news_story_daily`, MiB | 309 | 465 | 536 to 539 | 590 | 636 to 644 | 847 |
| Insert of `fct_industry_news_daily`, MiB | 170 | 247 | 520 | 531 | 540 | 568 |
| Insert of `fct_company_news_daily`, MiB | 106 | 183 | 269 to 270 | 269 | 398 | 401 |

**The rule of the plan and the value of `GBMI_MARTS_MAX_PARTITIONS` (change C66).** The plan calls a run of ten days too large when the run ends with a memory error of ClickHouse or when the memory of the ClickHouse container reaches the limit, and lowers the number of days then. The second condition held in every daily run, also in run 4 with three days of the facts: the total of a container holds the page cache, and the largest statements of run 4 are the statements of the monthly aggregates, which do not depend on the number of days of the facts. A lower number of days would not change the condition. The rule therefore reads the memory of the processes: a run does not fit when a statement ends with a memory error or when the kernel ends a process. Neither happened, and `GBMI_MARTS_MAX_PARTITIONS` stays at 10. The times at the limit and the swap stay part of each measurement, also on the host (WP-14).

**A finding for WP-13: the statement of an aggregate grows with every day of news.** A daily run builds the three aggregates for every month with data, and the materialisation builds all partitions of a model with one statement. Before the review round the statement of `fct_company_news_story_daily` grew by about 14 MiB for each day of news: 309 MiB for 10 days, 636 MiB for 33 days. With the bridge after the review round the statement needs 847 MiB for 34 days. In the daily run after the review round (305 seconds, no failed statement), the statement ran beside the statement of `fct_industry_news_daily` (568 MiB), and the memory of the processes of ClickHouse peaked at 1,251 MiB; the server limit is 1,638 MiB. On the host the news grows by one day each day, so the memory of a daily run has no upper bound. WP-13 bounds the statements before the first deployment: one statement builds one partition, so a statement of an aggregate reads one month at most, and the large statements of the news marts run one after another. WP-13 then measures a daily run again with the memory values of the host.

**The size of the marts (step 2)**, read from `system.parts` after the last run, with 34 days (`mart_sizes.py`).

| Table | Rows | MiB on disk | MiB before compression | Partitions |
|---|---:|---:|---:|---:|
| `marts.bridge_org_company` | 5,772 | 0.3 | 1.5 | 1 |
| `marts.dim_cameo_event` | 310 | 0.0 | 0.0 | 1 |
| `marts.dim_company` | 18,150 | 0.8 | 4.3 | 1 |
| `marts.dim_country` | 274 | 0.0 | 0.0 | 1 |
| `marts.dim_date` | 4,748 | 0.0 | 0.4 | 1 |
| `marts.dim_industry` | 402 | 0.0 | 0.1 | 1 |
| `marts.dim_news_source` | 10,679 | 0.2 | 1.1 | 1 |
| `marts.fct_company_news_daily` | 27,246 | 0.5 | 3.7 | 2 |
| `marts.fct_company_news_story_daily` | 562,865 | 81.0 | 204.4 | 2 |
| `marts.fct_filing` | 218,367 | 8.8 | 78.6 | 1 |
| `marts.fct_filing_item` | 8,044 | 0.1 | 1.1 | 1 |
| `marts.fct_financial_fact` | 1,255,672 | 19.6 | 335.1 | 1 |
| `marts.fct_financial_metric` | 22,716 | 0.9 | 5.6 | 1 |
| `marts.fct_gdelt_event_daily` | 345,382 | 5.2 | 42.9 | 2 |
| `marts.fct_industry_news_daily` | 7,248 | 0.1 | 0.9 | 2 |
| `marts.fct_news_document` | 3,244,891 | 415.2 | 1115.9 | 34 |
| `marts.fct_news_org_mention` | 7,368,262 | 265.5 | 1299.6 | 34 |
| `ops.ops_dq_results` | 65 | 0.0 | 0.0 | 1 |
| `ops.ops_er_metrics` | 5 | 0.0 | 0.0 | 1 |
| `ops.ops_mart_freshness` | 17 | 0.0 | 0.0 | 1 |
| `ops.ops_pipeline_runs` | 28 | 0.0 | 0.0 | 1 |
| `ops.ops_slot_status_daily` | 136 | 0.0 | 0.0 | 1 |
| **Sum** | 13,101,279 | 798.3 | 3095.3 | |

**Numbers of entity resolution (step 3)** (`er_numbers.py`; 34 days; a mention is a row of `fct_news_org_mention`: one organisation string in one article).

| | Before the review round | After the review round |
|---|---:|---:|
| Published match version | `m9214e8aafdff` | `mb7d84d1970e6` |
| Strings of the bridge; companies of the bridge | 5,643; 4,098 | 5,772; 4,128 |
| Mentions | 7,368,262 | 7,368,262 |
| Mentions with an accepted string | 743,017 (10.1%) | 946,528 (12.8%) |
| Documents; documents which name an organisation | 3,244,891; 2,483,378 | 3,244,891; 2,483,378 |
| Documents with an accepted string | 528,892 (16.3% of all documents) | 634,546 (19.6%) |
| Watchlist companies with one matched mention or more | 49 of 50 | 49 of 50 |

- The watchlist company without a matched mention is USA TODAY Co., Inc., before and after the round.
- Before the round, the strings which equal an alias had 862,692 mentions, and 119,675 of the mentions (13.9%) waited in `needs_review`; the signal of the plan is 20% (§10). After the round, 10,216 such mentions wait.
- The mentions by decision before the round: `auto_accept` 743,017; `needs_review` 258,095 (119,675 through an equal alias, 138,420 through the fuzzy stage); `rejected_negative` 1,009,706; `unmatched` 5,357,444.
- **The 20 strings with the most mentions among `needs_review`, before the round, open side only:** `mcdonald` (7,850), `intel` (4,721), `washington post` (2,150), `atlanta braves` (1,073), `york mellon corp` (1,062), `novo nordisk` (1,054), `softbank` (984), `easyjet` (911), `caterpillar` (907), `eaton` (892), `united express` (830), `experian` (822), `victoria secret` (750), `novartis` (679), `united states army` (675), `asia group` (636), `yelp` (622), `playboy` (578), `charles schwab` (564), `pacific division` (559).
- **The 20 strings with the most mentions among `unmatched`, before the round, open side only:** `associated press` (85,940), `australian associated` (61,637), `bloomberg` (13,608), `xinhua` (11,792), `new york post` (10,058), `samsung` (7,330), `al jazeera` (7,169), `newsfile corp` (6,878), `champions league` (6,236), `detroit lions` (5,384), `cox media group` (5,109), `university of california` (4,979), `bharatiya janata party` (4,864), `morgan` (4,299), `venture exchange` (4,275), `pew research center` (3,576), `discovery company` (3,452), `republican national committee` (3,396), `ryanair` (3,356), `ferrari` (3,162).
- The two lists show strings of the open side only: the strings whose identifier ends with 0 to 7. The held-out half of the gold set is drawn from the other side, and no string of the other side is listed one by one (§6).

**The first real review round (step 4).** `gbmi er export-queue --top 200 --as-of 2026-11-27` wrote two files for the match version `m9214e8aafdff`: the 200 strings with the most mentions which waited for a review, and the 100 strings with the most mentions without a match. The round decided both files (change C65). `gbmi er import-decisions` checked each row and appended 300 rows to `dbt/seeds/er_override.csv`; pull request #13 brought the rows to `main`. The two decided files are in `benchmarks/p3_marts/results/review-round/`.

| File | Accepted | Rejected | Notes |
|---|---:|---:|---|
| Strings which waited for a review (200) | 113 | 87 | 108 accepted strings keep the company which the cascade proposed, and 5 name another company. By method: 69 of 80 strings with an equal alias and 44 of 120 strings of the fuzzy stage are accepted |
| Strings without a match (100) | 16 | 84 | The 16 accepted strings name 15 companies of the universe |

**Limits of the round.** The entries of the round were decided in one pass from the exported files. The decisions are not checked a second time, and the decisions come from the same source as the gold labels.

**The new match version.** After the merge, one run of `er_resolve` with the parameter `evaluate` found the new override digest, decided every string again and published the version `mb7d84d1970e6` with the bridge revision 5; the version `m9214e8aafdff` is retired. The registry of the working stack is in `er-match-versions.json`.

| | Value |
|---|---|
| Strings, each with one decision | 887,506 |
| Decisions by kind | `auto_accept` 5,643; `accepted_override` 129; `rejected_override` 171; `rejected_negative` 303; `needs_review` 14,942; `unmatched` 866,318 |
| Overrides which name a company outside the alias snapshot | 0 |
| Seconds of the run of the DAG; of the task `resolve` | 120; 102, in 5 commits |
| Peak memory of the process; highest memory of the processes of the scheduler container | 1,279 MiB; 1,453 MiB |

**The gain of the bridge.** The bridge grows from 5,643 to 5,772 strings and from 4,098 to 4,128 companies. The mentions with an accepted string grow from 743,017 to 946,528 (by 27.4%), and the documents with an accepted string from 528,892 to 634,546 (by 20.0%). The 171 rejected strings carry 575,680 mentions and leave the queue. One watchlist company takes a large part of the gain: the documents of Thomson Reuters rise from 257 to 58,775, because the round accepted the name of the news agency of the company. An article names a news agency also when the agency is the source of the article, and the counts of a company do not separate the two cases.

**The second evaluation** (version `mb7d84d1970e6`, gold set v1; precision on the gold sample, with the 95% Wilson interval).

| Variant | Half | Accepted | Correct | Errors | Precision | Recall | Wait for a review |
|---|---|---:|---:|---:|---|---|---|
| `automatic` | tuning | 19 | 19 | 0 | 1.000 (0.832 to 1.000) | 0.760 (19 of 25) | 6 of 200 |
| `automatic` | held-out | 79 | 79 | 0 | 1.000 (0.954 to 1.000) | 0.681 (79 of 116) | 31 of 200 |
| `without_lists` | tuning | 19 | 19 | 0 | 1.000 (0.832 to 1.000) | 0.760 (19 of 25) | 7 of 200 |
| `without_lists` | held-out | 79 | 79 | 0 | 1.000 (0.954 to 1.000) | 0.681 (79 of 116) | 31 of 200 |
| `effective` | tuning | 22 | 22 | 0 | 1.000 (0.851 to 1.000) | 0.880 (22 of 25) | 2 of 200 |
| `effective` | held-out | 98 | 98 | 0 | 1.000 (0.962 to 1.000) | 0.845 (98 of 116) | 13 of 200 |

**Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.**

- The variants `automatic` and `without_lists` read no override: both give the numbers of the first evaluation (section WP-05).
- With the overrides, recall rises from 0.760 to 0.880 on the tuning half and from 0.681 to 0.845 on the held-out half; 19 accepted strings of the held-out half and 3 of the tuning half come from an override, and none is an error against the gold labels. The labels and the decisions come from one source, so the variant `effective` is no second measurement from another source.
- By stratum of the held-out half, the variant `effective` accepts 84 of the 94 universe strings of `alias_equal` (77 without the overrides), 9 of 15 of `short_name` (1), 5 of 5 of `high_volume` (1) and 0 of 2 of `random`.
- The errors of the tuning half were read: none. The errors of the held-out half were counted: 0.

**Dashboards (step 5).** With Metabase on the working stack, the provisioning wrote the 25 questions and the three dashboards and moved the dashboard of phase P0 to the trash, and the check passed (`dashboard-check.json`): each of the 21 questions answers, each of the ten filters changes a question, and the three comparisons with a direct query of the user `bi` are equal. `question_seconds.py` called each question five times through its dashboard, without a filter and with the first value of every filter of the question.

| Dashboard | Questions | Highest median, seconds | Highest call, seconds | With two CPUs: highest median | With two CPUs: highest call |
|---|---:|---:|---:|---:|---:|
| Watchlist: news, filings and financials | 6 | 0.190 | 0.321 | 0.187 | 0.272 |
| Industry: news and events | 8 | 0.072 | 0.093 | 0.084 | 0.148 |
| Pipeline health | 7 | 0.068 | 0.107 | 0.045 | 0.095 |

The slowest question is "Watchlist: stories" without a filter, with a median of 0.19 seconds. Blueprint §3.4 names 2 seconds as the target for the 95th percentile on the watchlist page and the industry page; the numbers of the host follow in WP-15.

**Drill DR1 for two days (step 6).** `make drill-dr1` ran the six phases for 2026-11-27 and 2026-11-28 with the commands of the package (change C39). The phases `enqueue`, `drain` and `silver` ran with the clock `2026-11-28T23:44:00+00:00`: the newest slot which the clock expects is the last slot of 2026-11-28, so no newer file was loaded.

| Phase | Seconds | Result |
|---|---:|---|
| `enqueue` | 4 | The master list names 576 files for the two days; 216 were loaded already, and 360 rows were created and listed |
| `drain` | 37 | One ingest run verified the 360 files |
| `silver` | 56 | One day build of each silver table for each of the two days |
| `marts` | 224 | One run of `er_resolve` read the new units and added 15,291 strings to the match version; one hourly run of `marts_build` built the two days |
| `rebuild` | 154 | One run of `marts_build` named the two days |
| `assert` | 1 | 8 partitions, each with two comparable builds and one content digest; the lowest completeness of a day is 1.0 |

The summaries of the phases are in `dr1-<phase>.json`.

**DR8 on a real day (step 7).** `make drill DR=8 ARGS="--day 2026-11-04"` passed with both halves (`dr8-2026-11-04.log`). Silver: two builds of the day give equal content digests for the four tables (125,229 events, 348,557 mentions of events, 125,779 documents, 291,651 organisation rows). Marts: two runs of `marts_build` which name the day, 119 and 120 seconds, give equal rows and equal content digests for the six partitions; 22 checks pass.

**Not measured yet.** A daily run in which one statement builds one partition (WP-13). The runs by schedule, the dashboards and drill DR1 on the host (WP-14 and WP-15).

**Checks.** `make lint`, `make test` (1,491 tests) and `make redact-check` pass. The working stack is stopped.

## Host code: bounded statements, a stable mean, facts in groups and Metabase commands (WP-13)

**What the measurement of WP-12 changed in the build (changes C67 and C68).**

1. **One statement builds one partition.** The materialisation `partition_replace` built all partitions of a run with one statement. With a list of two partitions or more, the list in the SQL of the model now gives way to a list of one partition, once for each partition: the new table gets one insert for each partition, and the swap of the partitions and the two hold points of drill DR2 stay as they were. The macro `partition_list` writes the list for the filters and for the materialisation, so the materialisation finds the list by its text; a model whose SQL does not hold the list is built with one statement, as before. The SQL of a model therefore computes the rows of a partition from the rows of the same partition of its input, which holds for the two facts, the events mart and the three aggregates.
2. **The large news models run one after another.** In the news group of `marts_build`, the two facts and the three aggregates form a chain: the tests of a model end before the run of the next model starts.
3. **The mean tone is a mean of decimal numbers.** On the working stack, builds from the same inputs gave different content digests for the partitions of October of the three aggregates: two digests over five builds for `fct_company_news_daily`, two for `fct_company_news_story_daily` and three for `fct_industry_news_daily`, each time with equal rows. The cause is the mean of floats: a sum of floats depends on the order of the additions in its last digits, and ClickHouse gives the rows of a group no order. For the rows of October in two orders, the mean of the floats differed in 881 of 5,143 groups, by 0.000000000000006 at most. The macro `mean_of` adds the values as decimal numbers with nine places, which is exact, and divides once; the result differs from the mean of the floats by less than 0.000000001. The four marts with a mean tone use the macro.

**Tests of the three changes.** Four integration tests of the dbt test project count the inserts of a run: two partitions are two inserts for both grains, one partition is one insert, a first build with a list has one insert for each partition, and a model which reads its input through two filters gets one partition in both filters. An integration test runs the expression of `mean_of` in ClickHouse over the same 200,000 rows in two orders: the means are equal, the means of the floats are not, and a value which is no finite number counts as no value. A unit test keeps `avg()` out of the mart models, and a DAG test holds the chain of the five models.

**Measured again on the working stack**, with the memory values of the host and the 34 days of WP-12 (`benchmarks/p3_marts/results/`).

| Run | Seconds | Largest statement | ClickHouse: memory of the processes, highest sample, MiB | ClickHouse: times at the limit | ClickHouse: highest swap, MiB |
|---|---:|---|---:|---:|---:|
| Before: run 4 of WP-12 (three days of the facts) | 347 | 635.7 MiB, `fct_company_news_story_daily`, three months in one statement | 1,339 | 744 | 83.3 |
| Before: the daily run after the review round | 305 | 846.9 MiB, `fct_company_news_story_daily`, three months in one statement | 1,251 | 0 | 44.7 |
| After change C67: a daily run which names the ten days of run 1 | 245 | 650.8 MiB, `fct_company_news_story_daily` | 1,120 | 488 | 5.6 |
| After changes C67 and C68: a daily run without a stale day | 185 | 651 MiB, `fct_company_news_story_daily` | 1,131 | 1,635 | 4.4 |
| After changes C67 and C68: a daily run which names the ten days, with two CPUs for ClickHouse | 221 | 655.8 MiB, `fct_company_news_story_daily` | 1,048 | 1,097 | 0.4 |

- The largest insert is now one month of an aggregate: 651 to 656 MiB for the 28 days of November, in place of 847 MiB for the three months together. An insert of `fct_news_org_mention` needs 178 MiB for one day (907 to 936 MiB for ten days in one statement before), and an insert of `fct_news_document` 145 MiB.
- The largest statement of a run with ten days of the facts which is no insert is the test of the grain of `fct_news_org_mention`, which reads the ten days at once: 637 to 646 MiB. `GBMI_MARTS_MAX_PARTITIONS` bounds the statement.
- **Equal content with the new build.** The first run with change C67 rebuilt 28 partitions which earlier runs had built from the same inputs. 25 of the 28 have the content digest of the earlier build: the 20 partitions of the two facts, the two months of the events mart and the three aggregates of November. The three aggregates of October differed again, which led to change C68. With both changes, the six partitions of the aggregates have equal content digests in the build with 12 threads and in the build with 2 threads.

**Facts in groups (step 1; difference D69).** A run of the facts pipeline now works through the selected companies in groups of `GBMI_SEC_FACTS_GROUP` companies (10), in the order of their CIKs: for each group the run lands and checks the documents, replaces the facts of the group in one commit and records the commit. A run which fails in one group keeps the groups before, and the next run takes the companies which are still due. The run record of a failed run holds the rows, the bytes and the groups which the run committed. The summary lists the unit of each commit; a run of one group keeps the keys of its unit at the top. Two tests on the recorded files: five companies in groups of two are three commits with the rows of one commit; a second commit which fails leaves two companies loaded and two documents stored, and the next run loads the three companies with one request.

One full run on the working stack read the 50 stored documents of 2026-11-28 and sent no request (`benchmarks/p3_host/results/facts-in-groups-working-stack.json`): 5 groups, 1,255,672 rows, 14.4 seconds, and a peak of 1,100 MiB of resident memory in the process. The plan lowers the group size to 5 above 1,500 MiB, so the group size stays 10. The one-commit load of phase P2 held 1,883 MiB in one process on the host; the number of the host with groups follows in WP-14.

**Compose and the limits (step 2; changes C42 and C43).** A test with Compose v2.36.2, the release which the host pins, showed what change C42 needs: with `scale: 0` in the overlay, the service stays in the rendered files, `up` stops and removes a running container of the service, and a second `up` changes nothing. The overlay of the host gives the triggerer the scale 0. The five services which the host starts have limits of 6,600 MiB together; with Metabase at 1,300 MiB and a heap of 640 MiB the limits add up to 7,900 MiB while WP-14 measures Metabase, and the last deployment of the week sets the final limits. The smoke test of the host expects five long-running services and no container of the triggerer.

**Metabase commands (step 3).** `compose/host/bi-up` starts Metabase with the four Compose files, runs the provisioning and the check of the dashboards in the toolbox, and keeps the stack running: each of the three calls names one service and starts no service on which the service depends. `bi-down` stops Metabase and removes its container. Both scripts start nothing while a deployment or a start at boot runs, hold the lock of the deployments for the test only, and print no value of the environment file. `bi-up` also starts nothing on a host whose environment file does not name the deployed release. The runtime image carries the folder `monitoring`, and the check of the image imports the provisioning and the check in the environment of the package. `make host-rehearsal` runs both scripts and renders the four files with the real Compose plugin: 94 checks pass, 14 of them new.

**Commands of the laptop (steps 3 and 4).** `make host-bi-up`, `make host-bi-down` and `make host-drill PHASE=… FROM=… TO=…` start a command on the host through Systems Manager with a time limit, and ask for the status every 15 seconds. A phase of drill DR1 runs the script of the deployed release with the Python 3.12 of the host for two hours at most; the summary of the phase goes to a file on the host and is read with a second command, because Systems Manager keeps the first 24,000 characters of an output. The wait of the laptop has an end: the tool stops when Systems Manager does not take the command, after 20 questions for the status without an answer, and when the command has not ended after its limit. A lock on the host lets one phase of the drill run at a time. Tests with a stand-in `aws` read what the laptop sends and how each wait ends.

**Evidence script (step 5).** `benchmarks/p3_host/evidence.py` reads, for exit-gate rows 1, 2, 7 and 10: the rows of the two news facts for each day and the days without rows; the rows of the four GDELT silver tables for the 30 days beside the counts of phase P1; the watchlist companies with a matched mention and the rows of the five SEC marts; the completeness of each day and the loaded files whose raw lines differ from the parsed rows plus the quarantined rows; the counts of `gbmi er status` with the match versions and the scheduled runs of `er_resolve`; and for each scheduled run of `marts_build` the days of the plan beside the days which `ops.mart_build` holds. A run is one entry: the newest try of its tasks, with the number of tries. The script ran on the demo stack; the host follows in WP-15.

**Runbooks.** `docs/runbooks/backfill-days-on-the-host.md` is the draft for drill DR1 on the host. `docs/runbooks/deploy-and-roll-back.md` now says that a release which is older than an applied migration file cannot start, lists the steps before a deployment with a new migration file (change C46), and has a section on Metabase on the host.

**The second review (step 6; change C30).** The review read the open pull request before the merge: the build with its three changes, the tasks `plan` and `record`, the run of `er_resolve` with its commits, the facts load in groups, the host scripts, the smoke test, the drill script and the two runbooks. The review found no defect which stands in the way of the first deployment, eleven defects which are repaired in the pull request, and five points which stay as they are.

| Where | Defect | Repair |
|---|---|---|
| `partition_replace` | A list which names one partition twice gave two statements for the partition, so the partition held its rows twice. The plan of a run names a partition once; a list which is written by hand can name one twice | One statement for each distinct partition. A test of the dbt test project builds a list which names a partition twice |
| Facts load | A run which failed in a later group recorded no counts: the run record did not show the groups which the run had committed | After each commit the run record gets the rows, the bytes and the groups so far. The test of the failing second commit reads the record of the failed run |
| Drill DR1, phase `silver` | The check of the dry run asked for a run for every day between the first and the last day without a day build, and read every date of the output. Airflow 3.4.0 names a run only for a day which has no run and for a day whose run failed, and prints the two dates of the command above the table of the runs. After two failed days which are no neighbours, the phase would have refused to create the backfill | The phase reads the rows of the table only. The dry run has to name each day without a day build, and no day outside the days of the backfill. `benchmarks/p3_host/backfill_dry_run.py` shows the output of Airflow 3.4.0 for four states of seven runs, in a container with a database of its own (`benchmarks/p3_host/results/backfill-dry-run-airflow-3.4.0.txt`): seven rows without a run, two rows after two failed runs, no row beside a backfill which waits and after seven runs with success. The stand-in of the unit tests prints the same form |
| Drill DR1, phase `silver` | Airflow refuses a backfill while an earlier backfill of the DAG counts as running, and the scheduler closes an ended backfill up to 30 seconds late: a phase which starts directly after a backfill would have failed | The phase asks again every 15 seconds, for three minutes |
| Drill DR1, every phase | A phase paused a DAG without a look at the runs of the DAG. Airflow starts no task of a run inside a paused DAG: a scheduled run which the pause caught would not have ended | A phase waits until no run of the DAG runs or waits, pauses the DAG and looks again; for a run which came in between, the phase switches the DAG on once more. A DAG which a phase had to pause with a run inside stands in the summary |
| `tools/host.sh` | The wait for a long command had no end in two cases: Systems Manager did not take the command, or the status could not be read, for example after the sign-in had ended | The tool stops when the command is not sent, after 20 questions for the status without an answer, and when the command has not ended after its limit. The host has five minutes to take a command |
| `tools/host.sh drill` | Two phases could run on the host at one time and start the runs of each other twice | A lock on the host: a second phase ends with the exit code 75 and writes no file |
| `bi-up` | Compose could create again, or run again, a service on which Metabase or the toolbox depends. After a deployment which did not end, the environment file names the new release and `DEPLOYED` the release before: the script would have mixed the files of one release with the image of the other | Each of the three calls has `--no-deps`. The script starts nothing when the environment file does not name the deployed release |
| `bi-up`, `bi-down` | Both scripts held the lock of the deployments while they worked, for up to 30 minutes. A deployment which starts in that time ends at once with an error, after the owner has approved the deployment | The scripts test the lock and give the lock back; a second lock keeps the two scripts apart |
| Evidence script | A task which Airflow starts a second time writes a second row for its run: a run by schedule with a second try was two entries, and one of the two entries was a failed run | One entry for each run: the newest try, with the number of tries |
| Runbooks | Three statements were wrong: the phase `enqueue` fails for a slot which the master list does not name; the evidence command without the range of the backfill; "no other service starts" after a refused migration | The phase `enqueue` lists the days with such a slot and does not fail; the evidence command names the range; PostgreSQL and ClickHouse start after a refused migration, and no service of Airflow does |

The five points which stay as they are:

- The four limits `GBMI_SEC_FACTS_GROUP`, `GBMI_MARTS_MAX_PARTITIONS`, `GBMI_ER_MAX_UNITS` and `GBMI_ER_MAX_STRINGS` have their values in the package, and the host reads no parameter for the four limits. A changed value is a line of the overlay and a deployment, as for every setting of the host.
- Under change C61, three runs without a result set every partition of the three runs aside, whatever made the runs fail. A run with the parameter `partitions` builds such a partition; the runbook of WP-16 has the steps.
- The plan of a run takes the days up to `GBMI_MARTS_MAX_PARTITIONS` first and compares the two GKG tables of each day after. A day whose two tables do not agree keeps its place in every run and is never set aside; each run records the failed check `pin_consistency` for the day, and a new build of the day in silver ends the state.
- Not checked: whether Systems Manager starts a command again which a stop of the host has cut. A phase of the drill which starts a second time continues from the state of the stack, and the lock lets one phase run at a time.
- Not measured: the first start of Metabase on the host against the six minutes of its health check (WP-14).

**Checks.** Before the review: `make lint`, `make test` (1,510 tests), `make test-dags` (44 tests), `make integration` (141 tests) and `make redact-check` pass. `make demo` passes from an empty demo stack and a second time on the same stack, with 63 end-to-end tests. The four drills pass on the demo stack, DR2 and DR8 with their mart halves. `make docs`, `make dbt-build`, `make images` with the check of the runtime image, and `make host-rehearsal` (88 checks) pass.

With the repairs of the review: `make lint`, `make test` (1,525 tests), `make test-dags` (44 tests), `make integration` (143 tests), `make host-rehearsal` (94 checks) and `make redact-check` pass. `make demo` passes from an empty demo stack, with 63 end-to-end tests, and the four drills pass on the demo stack. `make docs`, `make dbt-build` and `make images` pass.

**Not measured yet.** The facts load in groups, Metabase with its first start, and the mart build on the host (WP-14); drill DR1 on the host with the runbook, with the first dry run of a backfill on the host (WP-15).

## Deployment 1 and the first runs on the host (WP-14)

The measurements of the work package are in `docs/reports/p3-host-measurements.md`. The section gives the steps, the results in short and what the first hours on the host changed.

**Before the deployment (steps 1 to 4).** The host ran release `adc6b1a` since its start of 2026-12-02 at 16:00:25 UTC, with every GDELT slot from 2026-11-27 on loaded and the circuit of the SEC closed (`benchmarks/p3_host/results/host-before-deployment-1-2026-12-03.txt`).

- **The open check of the P2 status report.** Each scheduled run of the three SEC pipelines from 2026-11-30 to 2026-12-02 ended with success. The facts task selected the companies with a new filing since their last load: none on Monday, one on Tuesday and three on Wednesday.
- **The events mart keeps its table (change C34).** The table `marts.fct_gdelt_event_daily` of the host has the eleven columns with the types of the contract of the new release, and the sorting key, the partition key and the engine of the model. No table was renamed.
- **The stops and the starts of the host** come from CloudTrail through the new script `benchmarks/p3_host/instance_events.py`. The Spot service repeats its stop call about once a minute while an interruption lasts, so the script counts a stop call which follows a start: 1 interruption on 2026-11-29, 21 on 2026-11-30, 14 on 2026-12-01 and none on 2026-12-02. The P2 host report has a new section with the numbers. The week 4 plan asks for a decision of the owner on on-demand capacity when a day has more than 8 stops (§10): the owner received the numbers on 2026-12-03. The host stays on spot capacity; 2026-12-02 and the first hours of 2026-12-03 had no interruption.
- **The copy.** One `pg_dump` of the operational database went to `backups/gbmi-2026-12-03-before-deployment-1.dump` of the ops bucket (1,320,549 bytes, eleven tables with data) at 01:16:41 UTC.
- **The pause.** `marts_build` was paused at 01:17:35 UTC, at a moment without a run.

**Deployment 1 (step 5).** The workflows `e2e` and `images` had passed for `0e423ed` on `main`. `make deploy` started the run at 01:17:55 UTC; after the approval of the owner the deployment ran on the host from 02:05:21 to 02:09:38 UTC, and the smoke test passed with 23 checks. Read back on the host: `DEPLOYED` names `0e423ed`; five running containers and no container of the triggerer; the limits 700, 500, 3,000, 2,000 and 400 MiB for the API server, the DAG processor, the scheduler, ClickHouse and PostgreSQL; eight applied migration files; nine DAGs without an import error; ClickHouse 26.8.51.4.

**First runs (step 6; change C41).**

| Run | Start (UTC) | Seconds | Result |
|---|---|---:|---|
| `er_resolve`, by hand with `promote_aliases` | 02:12:58 | 65 | Alias snapshot `a20261202b1eac7`: 26,498 aliases of 7,965 companies. Match version `ma5f18dfa2d7f`: 209,791 strings, none without a decision and none with two |
| `marts_build`, the scheduled run of the slot 01:40 | 02:15:17 | 583 | The run started when the DAG was switched on, and took the daily path, because the stack had no finished daily build: the dimensions, the SEC marts and the news marts of the seven days |
| `marts_build`, by hand in the mode `daily` | 02:25:01 | 560 | The run had waited behind the scheduled run; no day was stale |
| `er_resolve`, by schedule | 02:30:00 | 250 | Success, beside the daily mart run |
| `marts_build`, by schedule, an hourly run | 02:40:00 | 261 | Success; the 64 tasks of the core group were skipped |
| `er_resolve`, by schedule | 03:30:00 | 17 | Success |
| `marts_build`, by schedule, an hourly run | 03:40:00 | 271 | Success |

Both DAGs ran by schedule. The decisions of the first match version of the host: `auto_accept` 1,544, `accepted_override` 125, `rejected_override` 171, `rejected_negative` 270, `needs_review` 2,652, `unmatched` 205,029. The version holds the override rows of the first review round: 125 of the 129 accepted strings and all 171 rejected strings occur in the seven days of news of the host. The evaluation of the version on the host equals the laptop for the variant `automatic`: 19 of 19 accepted strings correct on the tuning half and 79 of 79 on the held-out half. Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.

**The SIC code list (change C44).** One request went to the page "Standard Industrial Classification (SIC) Code List" of the SEC at 02:22:46 UTC, from the scheduler container of the host through the fair-access client: one attempt, no probe and no redirect. The answer had the status 200 and 109,398 bytes, and the circuit stayed closed. The raw page is in `artifacts/sec/sic-code-list-2026-12-03.html` of the ops bucket. The new command `sic-from-page` of `tools/build_lookup_seeds.py` reads the table of the page: the seed `sic_code.csv` now holds the 444 codes of the page with the office and the title of each code, in place of the fallback seed of WP-07 (change C58), and the check of the tool asks for an office for every code or for none. On the demo stack `dim_industry` has an office for each of the 444 codes. The host gets the seed with the next deployment.

**The full facts load in groups (the one load by hand of the week).** `sec_xbrl_facts` with the parameter `full` ran at 02:35:04 UTC: 50 companies in 5 groups, 1,256,624 rows, 50 requests with at most 2 in one second, each with the status 200. The process peaked at 1,078 MiB, against 1,883 MiB for the load in one commit in phase P2; the group size stays 10.

**Measurement (step 7; changes C43 and C69).**

| Container | Limit of deployment 1, MiB | Measured | Final limit, MiB |
|---|---:|---|---:|
| Scheduler | 3,000 | Highest total 2,180 MiB, in the first full run of `er_resolve` | 2,400 |
| Metabase | 1,300, heap 640 | Heap 640: up to 1,244 MiB in the processes, at its limit, every function works. Heap 512: 1,054 to 1,096 MiB, and no PDF file of a dashboard | 1,300, heap 640 |
| ClickHouse | 2,000 | Highest total 1,064 MiB on seven days of news | 2,000 |
| DAG processor | 500 | At its limit 484 times in 39 minutes; 513 MiB under a lifted limit | 600 |
| API server | 700 | Highest total 397 MiB | 500 |
| PostgreSQL | 400 | Highest total 262 MiB, with Metabase | 400 |

- The final limits add up to 7,200 MiB with Metabase and to 5,900 MiB without. The last deployment of the week sets the limits (WP-17), and exit-gate row 13 stays open until the limits are read back.
- **Metabase.** `make host-bi-up` started Metabase on the host for the first time: healthy after 87 seconds, the provisioning and the check of the three dashboards passed, and every call of the 21 questions stayed below 0.4 seconds, also while an hourly mart build ran.
- **The smaller heap does not carry the export of a dashboard.** Change C43 named a heap of 512 MiB as one of two candidates. With the heap, the request for the PDF file of the watchlist dashboard got no answer in 300 seconds, and the log of Metabase shows a fatal error of the Java runtime, "OutOfMemory encountered: Java heap space". With the heap of 640 MiB the three files were written in 68, 28 and 14 seconds (`benchmarks/p3_host/dashboard_pdf.py`, the script for the files of WP-15).
- **The DAG processor** worked at its limit of 500 MiB from the first mart run on: the two DAG files with task groups of dbt read a manifest of 47 models. The limit of the running container is 800 MiB since 02:45:52 UTC, for the reading of the need.
- **CPU credits.** The first runs used 66 credits in 45 minutes, against 27 earned, and the balance fell from 864 to 825. WP-15 reads routine hours.

**A defect of a host command.** `make host-deploy-log` answered "no deployment was sent to the host yet" after the deployment. Systems Manager cuts the list of the commands into pages before the filter for the document: the first page held no deployment, and the tool read the first page only. The tool now takes the first command id of all pages; two tests with a stand-in for the AWS command cover the newest deployment behind a page without one, and three answers without a deployment.

**Checks.** `make lint`, `make test` (1,549 tests) and `make redact-check` pass. With the new seed, `make demo` passes on the demo stack with 63 end-to-end tests, and `make docs` and `make dbt-build` pass.

**Not measured yet.** No final limit is tried on the host. The mart build, a full run of `er_resolve` and the DAG processor with the 39 days after drill DR1, and the CPU credits of routine hours (WP-15).

## Drill DR1 on the host and the evidence of the MVP (WP-15)

The raw results are in `benchmarks/p3_host/results/`: the summary of each phase of the drill as the drill stored the summary in the ops bucket, the evidence files, and the readings of the memory.

**The plan of the drill and the hours of the host.** The range of the drill is 2026-10-26 to 2026-11-26: the 30 days of phase P1 and the two days before the first day which the host had loaded by itself (2026-11-27). The host runs from 16:00 to 08:00 UTC, and no phase starts between 05:00 and 07:10 UTC, the hours of the SEC jobs and of the two daily runs. The drill therefore ran in parts. Each phase reads the state first and does only the work which is left, so a later part needs no setting.

| Part | Phase | Days | Start and end (UTC) | Result |
|---|---|---|---|---|
| 1 | `enqueue` | 32 | 2026-12-03 03:50:49 to 03:50:55 | 9,216 ledger rows |
| 1 | `drain` | 32 | 2026-12-03 03:52:38 to 04:05:29 | 9,216 slots verified, none quarantined |
| 2 | `silver` | 2026-10-26 to 2026-11-06 | 2026-12-03 04:07:23 to 04:49:20 | 12 day builds |
| 3 | `rebuild` | 2026-10-26 to 2026-11-06 | 2026-12-03 07:10:06 to 07:19:53 | 2 runs of `marts_build` |
| 3 | `assert` | 2026-10-26 to 2026-11-06 | 2026-12-03 07:20:15 to 07:20:17 | 32 partitions compared, no difference |
| 4 | `silver` | 2026-11-07 to 2026-11-14 | 2026-12-03 07:20:54 to 07:41:51 | 8 day builds |
| 5 | `silver` | 2026-11-15 to 2026-11-26 | 2026-12-03 16:09:40 to 17:12:08 | 12 day builds |
| 5 | `marts` | 32 | 2026-12-03 17:23:28 to 17:45:42 | No unit unread and no stale day |
| 5 | `rebuild` | 32 | 2026-12-03 17:46:21 to 19:05:24 | 4 runs of `marts_build` |
| 5 | `assert` | 32 | 2026-12-03 19:07:22 to 19:07:24 | 72 partitions compared, no difference |

During part 5 the Spot service of AWS stopped the host seven times (finding 3). The phases `silver` and `rebuild` were started four times each; the table gives the first start and the end of each phase.

**`enqueue` and `drain` (step 2).** The phase `enqueue` created 9,216 ledger rows: 96 slots of three feeds for each of the 32 days. The master list of GDELT named every file, and no slot stayed `expected`. The phase `drain` started seven runs of `gdelt_ingest` with a batch limit of 1,500 files, each run of a full batch in 76 to 121 seconds, and the scheduled run of 03:53 took 200 files more. After the phase every one of the 9,216 slots was `verified` against the size and the MD5 hash of the master list; no slot was `quarantined`.

**`silver` (step 3).** Each part of the phase is one backfill of Airflow for `gdelt_silver_daily` with one active run at a time; the dry run named the days without a day build and no other day. The run of a date builds the day before, the three feeds one after another. The 32 day builds took 7,291 seconds together, 121.5 minutes (`silver-backfill-runs-2026-12-03.json`). A day build took 115 to 213 seconds on the host, with five exceptions: the build of 2026-10-28 with 520 seconds, which is the first finding; three builds with a stop of the host inside, with 632, 929 and 546 seconds (finding 3); and the build of 2026-11-18 with 290 seconds, whose first task waited two minutes for the pool `silver_writer` behind the hourly job after a start of the host. For each of the 30 days of phase P1, the rows of events, of mentions and of documents in silver equal the rows which phase P1 committed on the laptop for the day (`benchmarks/b2_transform/results/ledger-durations-2026-10-26-to-2026-11-24.json`); the evidence file below holds the four totals. The file `silver-days-2026-10-26-to-2026-11-26-2026-12-03.json` holds the rows and the content digest of each table for each of the 32 days.

**Finding 1: the routine job of the current day builds hours of a back-filled day.** `gdelt_silver_hourly` counts a verified slot of the trailing seven days as pending. On 2026-12-03 at 04:11 UTC the slots of 2026-11-26 from 04:00 UTC on lay inside the seven days: the run built 48 hour units, the highest number of one run, and held the pool `silver_writer` from 04:13:31 to 04:19:01 UTC. The third day build of the backfill waited for the pool and took 8 minutes 41 seconds. The run of 04:26 built the units which were left. No data is wrong: the day build of 2026-11-26 replaces the hour units of the day. The runbook now names the effect.

**The two DAGs between the parts.** `er_resolve` and `marts_build` were paused from 04:06 UTC on, at a moment without a run, for the first part of the phase `silver`. After the part both DAGs were switched on again, so the daily runs of 2026-12-03 ran by schedule:

| Run | Start (UTC) | Seconds | Result |
|---|---|---:|---|
| `er_resolve`, the run of the slot 04:30, started when the DAG was switched on | 04:53:39 | 86 | 30 units read; 258,076 strings decided |
| `er_resolve`, the daily run | 05:00:00 | 51 | 6 units read; 118,235 strings decided; the evaluation on the gold set; the export of the review queue |
| `marts_build`, the run of the slot 04:40, started when the DAG was switched on | 05:01:34 | 283 | The ten days 2026-10-26 to 2026-11-04 of the two facts, the largest number of one run |
| `marts_build`, the daily run | 07:00:00 | 526 | The days 2026-11-05, 2026-11-06, 2026-11-26 and 2026-12-03 of the two facts, the dimensions, the SEC marts and three months of the three aggregates. The day 2026-11-26 held the hour units of finding 1 |

After the two runs of `er_resolve`, each of the 587,399 distinct strings of the news of the host had exactly one decision, and no unit was unread (`gbmi er status --check` at 05:01 UTC). The three SEC jobs ran by schedule at 05:30, 06:00 and 06:30 UTC, each with success. During the daily run of `marts_build` the scheduler container rose from 967 MiB to 1,851 MiB (1,654 MiB without the page cache) under its limit of 3,000 MiB, with no event at the limit (`task-memory-marts_build-daily-by-schedule-2026-12-03.json`).

**An early second build of twelve days (step 5, first part).** Before the rest of the range was built, the phases `rebuild` and `assert` ran for the twelve days which had one build: the host stops at 08:00 UTC, and a defect of the digests on real data of the host should show before the long part of the drill. `er_resolve` was paused at 07:09:50 UTC, after the daily run of `marts_build`, and stayed paused until the last phase of the drill. The phase `rebuild` named the twelve days in two runs of `marts_build`, ten days and two days. The phase `assert` compared 32 partitions: twelve days of each of the two facts, the two months of the events mart and the two months of each of the three aggregates. For every partition the two newest builds read the same inputs and have the same number of rows and the same content digest.

**The evaluation by schedule (step 8).** The daily run of 05:00 UTC wrote six rows to `ops.er_eval_run` (`er-evaluation-by-schedule-2026-12-03.json`). The rows equal the rows of the first run of the host, and equal the rows of the working stack after the review round (section WP-12) in every count, also by stratum and by alias type: the match version `ma5f18dfa2d7f` of the host holds the override rows of the first review round: the registry row of the version carries the override digest of the version `mb7d84d1970e6` of the working stack (`benchmarks/p3_marts/results/er-match-versions.json`).

| Variant | Half | Accepted | Correct | Precision, with the 95% Wilson interval | Recall | Share in the review queue |
|---|---|---:|---:|---|---:|---:|
| `automatic` | tuning | 19 | 19 | 1.000 (0.832 to 1.000) | 0.760 | 0.030 |
| `automatic` | held-out | 79 | 79 | 1.000 (0.954 to 1.000) | 0.681 | 0.155 |
| `without_lists` | tuning | 19 | 19 | 1.000 (0.832 to 1.000) | 0.760 | 0.035 |
| `without_lists` | held-out | 79 | 79 | 1.000 (0.954 to 1.000) | 0.681 | 0.155 |
| `effective` | tuning | 22 | 22 | 1.000 (0.851 to 1.000) | 0.880 | 0.010 |
| `effective` | held-out | 98 | 98 | 1.000 (0.962 to 1.000) | 0.845 | 0.065 |

Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3. The variant `effective` counts the decisions of the review round, which come from the same source as the labels, and is no independent check.

**Finding 2: a run of `er_resolve` after a backfill needs memory for the whole unit of its date.** A run on the published version reads every row of the unit of its UTC date of `er_org_match`, adds the new decisions and replaces the unit in one commit. On a routine day the unit holds the new strings of the day: the run of 03:30 UTC added 1,297 strings and needed 381 MiB in its process. After a backfill, every string of the new days is decided on one date:

| Run of 2026-12-03 (UTC) | Strings added | Rows of the unit after the run | Peak of the process, MiB | Highest total of the scheduler container, MiB |
|---|---:|---:|---:|---:|
| 03:30, a routine hour | 1,297 | 1,297 | 381 | — |
| The slot 04:30, after 12 days of the backfill | 258,076 | 259,373 | 1,265 | 2,241 |
| 05:00 | 118,235 | 377,608 | 1,406 | 2,501 |
| The slot 16:30, after the other 20 days of the backfill | 258,122 | 635,730 | 1,929 | — |
| 17:20, a second run for the units which were left | 131,372 | 767,102 | 2,332 | 3,410, the highest of the two runs |
| The slot 18:30, a routine hour again | 3,495 | 770,597 | 2,111 | 3,177 |
| The slot 19:30, without a new string | 0 | 770,597 | 465 | — |

For the last part of the drill, the limit of the scheduler container was lifted from 3,000 MiB to 4,500 MiB with `docker update` at 17:16:55 UTC, before `er_resolve` was switched on and while Metabase was stopped. The first run of the catch-up took 25 units with 258,122 new strings, at the bound of 250,000 strings for one run (change C55), and a second run, started with `airflow dags trigger`, took the 10 units which were left. The container held at most 3,410 MiB and reached no limit. Every later run of the same UTC date which finds a new string reads the unit again: the run of the slot 18:30 added 3,495 strings, needed 2,111 MiB in its process and lifted the container from 1,079 MiB to 3,177 MiB (`task-memory-er_resolve-hourly-after-the-backfill-2026-12-03.json`). A run without a new string does not read the unit. The unit of the next UTC date starts empty. The rule for a backfill follows: the limit of the scheduler container is lifted before the catch-up and set back after the last run of the UTC date. The runbook `backfill-days-on-the-host.md` gets the rule with the documentation of the week (WP-16), and a bound for the rows of the unit of a catch-up is an open item for week 5. The numbers of each run are in `er-runs-on-the-host-2026-12-03.json`.

**The decision of every string on the host.** `benchmarks/p3_er/decide_strings.py`, which only reads, decided the 980,118 distinct strings of the 39 days of the host in 165 seconds, 5,948 strings a second, in blocks of 200,000 rows and with a peak of 1,135 MiB in its process (`decide-strings-on-the-host-2026-10-26-to-2026-12-03.json`). On the laptop the same script decided the 817,447 strings of 30 days in 50 seconds, 16,498 strings a second, with a peak of 1,291 MiB (section WP-05).

**`marts` (step 4).** `er_resolve` was switched on at 17:17 UTC, after the last day build, and read the units which waited in two runs: 25 units and 10 units, 389,494 strings together (table of finding 2). At 17:22:23 UTC `gbmi er status --check` counted 976,893 distinct strings, each with exactly one decision, and no unit which the publication had not read. `er_resolve` was paused again at 17:22 UTC, at a moment without a run. The phase `marts` then switched `marts_build` on. The 20 days 2026-11-07 to 2026-11-26 had no build. The run of the slot 16:40, which Airflow started when the DAG was switched on, built the ten days 2026-11-07 to 2026-11-16 in 328 seconds. The first run of the phase built the ten days 2026-11-17 to 2026-11-26 in 286 seconds, and the second run built 2026-12-02 and 2026-12-03, two days of the routine jobs which were stale, in 282 seconds. The run of the slot 17:40 found no stale day and replaced no partition of a fact. After the phase no day was stale and no partition was set aside. The file `mart-builds-by-run-2026-12-03.json` lists the partitions which each run of the day built.

**`rebuild` and `assert` for the 32 days (step 5).** The twelve days 2026-10-26 to 2026-11-06 had their second build since the morning. The phase `rebuild` named the other 20 days, ten days in each run. Three stops of the host fell into the phase, and the phase was started four times (finding 3). Each start read the days without a second build at that moment. A run which a stop had cut was still open at the next start and had recorded no build, so the next start named the days of the cut run again: two runs named 2026-11-07 to 2026-11-16, and two runs named 2026-11-17 to 2026-11-26. Each of the four runs ended with success, and each partition of the 20 days has three builds from the same inputs with one content digest. A second call of the phase at 19:06:18 UTC found nothing to do. The phase `assert` compared 72 partitions: 32 days of each of the two facts, the two months of the events mart and the two months of each of the three aggregates. For every partition the two newest builds read the same inputs and have the same number of rows and the same content digest, and the completeness of each of the 32 days is 1.0 (`dr1-assert-2026-10-26-to-2026-11-26-2026-12-03.json`; `mart-builds-2026-10-26-to-2026-11-26-2026-12-03.json` holds the newest builds of each partition). A pair of builds is compared when both builds read the same inputs: the same version of the silver units and, for an aggregate, the same match version and the same revision of the bridge. `er_resolve` was switched on again at 19:14 UTC; `marts_build` was switched on since the phase `marts`.

**Finding 3: the Spot service stopped the host seven times during the last part of the drill, and the work went on after each start.** Between the start of the host at 16:00:21 UTC and the end of the drill at 19:07:24 UTC, the Spot service of AWS stopped the host seven times and started the host again after 4 to 25 minutes: the host was stopped for 69 of the 187 minutes. For three of the stops the status of the Spot request was read during the stop, and named the reason each time: no Spot capacity which matches the request was available. Airflow keeps a backfill and each run in its database. After a start, the scheduler started the tasks again which the stop had cut, and the backfill went on with the next day. Ten runs were in flight at the seven stops, and each of the ten ended with success: three day builds of the backfill, one scheduled day build, three runs of `gdelt_silver_hourly` and three runs of `marts_build` of the phase `rebuild`. A phase of the drill ends when the host stops, and was started again after each start: a phase reads the state first and waits for a run which is still open. No partition was set aside: a run of `marts_build` which a stop cuts records its builds when the run ends after the start. The script `benchmarks/p3_host/runs_at_a_stop.py` reads the stops from the CloudTrail events and the runs in flight from the run list of Airflow (`runs-at-each-stop-2026-11-28-to-2026-12-03.json`).

**Evidence (step 6).** `benchmarks/p3_host/evidence.py` ran in the scheduler container of the host on 2026-12-03 at 19:50 UTC, after the drill: once for the 30 days of phase P1 (`evidence-2026-10-26-to-2026-11-24-2026-12-03.json`) and once for the 32 days of the drill (`evidence-2026-10-26-to-2026-11-26-2026-12-03.json`).

- **Days of news (exit-gate row 1).** `fct_news_document` and `fct_news_org_mention` hold rows for each of the 39 days from 2026-10-26 to 2026-12-03, without a gap: 3,719,342 documents and 8,429,953 mentions of organisations. The day 2026-12-03 was the day in progress.
- **Silver rows.** The 30 days hold 3,102,544 events, 8,235,535 mentions, 2,905,938 documents and 6,608,297 organisation rows: the counts of phase P1 on the laptop for each of the four tables. The 32 days hold 3,314,783 events, 8,748,518 mentions, 3,106,603 documents and 7,064,461 organisation rows.
- **Companies.** 49 of the 50 watchlist companies have a matched mention in the news. The five SEC marts hold 18,190 rows of companies, 233,237 filings, 8,044 filing items, 1,256,624 financial facts and 22,734 financial metrics.
- **Completeness and accounting (row 2).** The completeness of each of the 30 days is 1.0 for the three feeds together, 288 of 288 slots, and also for each of the 32 days. The accounting query counts 8,640 loaded files for the 30 days and 9,216 for the 32 days: no file has raw lines which differ from the parsed rows plus the quarantined rows, and no slot is in another state. Each of the 30 days ended more than 72 hours before the reading.
- **Entity resolution (row 7).** `gbmi er status --check`: 980,388 distinct strings in the units which the newest publication has read and 980,388 decisions in the published match version `ma5f18dfa2d7f`; no string without a decision, no string with two, no unit unread. The decisions: `auto_accept` 5,770, `accepted_override` 128, `rejected_override` 171, `rejected_negative` 303, `needs_review` 15,696, `unmatched` 958,320. The bridge holds 5,898 strings of 4,200 companies; 12.8% of the mentions and 19.5% of the documents carry an accepted string (`er-numbers-on-the-host-2026-12-03.json`). Each run checks before each commit that an accepted string names a company of the promoted alias snapshot (check `accepted_company_in_snapshot`); a failed check stops the run before the commit. `ops.dq_result` holds eight results of the check from the seven runs which added a string, each `passed` (`quality-results-of-entity-resolution-2026-12-03.json`). The promoted alias snapshot `a20261202b1eac7` holds aliases of the 7,965 companies of the SEC reference data and of no other company, so each accepted CIK is a CIK of the universe.
- **Mart builds (row 10).** For each of the nine scheduled runs of `marts_build` the days which `ops.mart_build` records as built equal the days of the plan of the run, and no run built a day outside its plan. `ops.mart_watermark` holds 17 marts.

**Dashboards on the host (step 7).** `make host-bi-up` started Metabase on the host at 19:44:41 UTC, with the 39 days in the marts. The provisioning kept the 21 questions and the three dashboards, and the check passed (`host-bi-up-after-drill-dr1-2026-12-03.log`). A second run of the check at 19:46:33 UTC passed with no problem in its list (`dashboard-check-on-the-host-after-drill-dr1-2026-12-03.json`): every question answers, each filter changes the result of a question for two values, and one result of each dashboard equals the direct query of the user `bi`.

| Dashboard | Questions | Filters, with the questions which each filter changed | Through Metabase and as the user `bi` |
|---|---:|---|---|
| Watchlist: news, filings and financials | 6 | Company 5; first day 5; last day 5 | The stories of one company: 1,375 and 1,375 |
| Industry: news and events | 8 | Division 4; first day 7; last day 7; CAMEO root code 3; country 3 | The events of one root code: 1,010,091 and 1,010,091 |
| Pipeline health | 7 | First day 5; last day 5 | The runs since 2026-10-26: 1,533 and 1,533 |

- **Seconds.** `benchmarks/p3_marts/question_seconds.py` called each of the 21 questions five times without a filter and, for the 19 questions with a filter, five times with every filter. The highest of all calls took 0.48 seconds, the list of the stories of the watchlist dashboard without a filter; the target of blueprint §3.4 is 2 seconds (`question-seconds-on-the-host-after-drill-dr1-2026-12-03.json`).
- **PDF files.** `benchmarks/p3_host/dashboard_pdf.py` wrote one file of each dashboard in 44, 31 and 13 seconds. The three files are in `artifacts/p3_dashboards/` of the ops bucket (`dashboard-pdf-files-after-drill-dr1-2026-12-03.json`).
- **Memory.** Metabase worked at its limit of 1,300 MiB: its processes held 1,149 MiB after the start with the provisioning and the first check, and 1,237 MiB after the questions and the three PDF files, and no process was ended (`container-counters-with-metabase-before-the-readings-2026-12-03.json` and `container-counters-with-metabase-after-the-readings-2026-12-03.json`). `make host-bi-down` removed the container after the readings.
- **The pipeline health dashboard (exit-gate row 14)** has seven questions: the completeness by day and feed, the days with files which are not loaded, the runs and the failed runs by day and entry point, the duration of the builds, the quality results by gate, the published match version of entity resolution, and the age of the newest build of each mart.

**Scheduled runs (step 8).** `er_resolve` has a slot at minute 30 of the hours 16 to 4 UTC and, for the daily run, at 05:00 UTC. `marts_build` has a slot at minute 40 of the same hours and, for the daily run, at 07:00 UTC. The evidence file counts the scheduled runs with success in a row at the end of the run list of each DAG: seven runs of `er_resolve`, six hourly runs and the daily run, and nine runs of `marts_build`, seven hourly runs and two runs on the daily path. Each of the 733 DAG runs of the host since 2026-11-28 ended with success.

| Slot of `er_resolve` (UTC) | Start (UTC) | Seconds | Strings decided |
|---|---|---:|---:|
| 02:30 | 02:30:00 | 250 | 0 |
| 03:30 | 03:30:00 | 17 | 1,297 |
| 04:30 | 04:53:39 | 86 | 258,076 |
| 05:00, the daily run | 05:00:00 | 51 | 118,235 |
| 16:30 | 17:17:07 | 97 | 258,122 |
| 18:30 | 19:14:17 | 26 | 3,495 |
| 19:30 | 19:37:38 | 44 | 0 |

| Slot of `marts_build` (UTC) | Start (UTC) | Seconds | Path | Days of the plan |
|---|---|---:|---|---|
| 01:40 | 02:15:17 | 583 | daily | 2026-11-27 to 2026-12-03, 7 days |
| 02:40 | 02:40:00 | 261 | hourly | 2026-12-03 |
| 03:40 | 03:40:00 | 271 | hourly | 2026-12-03 |
| 04:40 | 05:01:34 | 284 | hourly | 2026-10-26 to 2026-11-04, 10 days |
| 07:00, the daily run | 07:00:00 | 526 | daily | 2026-11-05, 2026-11-06, 2026-11-26 and 2026-12-03 |
| 16:40 | 17:24:24 | 328 | hourly | 2026-11-07 to 2026-11-16, 10 days |
| 17:40 | 17:40:08 | 302 | hourly | None: no day was stale |
| 18:40 | 18:55:27 | 287 | hourly | 2026-12-03 |
| 19:40 | 19:40:00 | 271 | hourly | 2026-12-03 |

The seconds are the seconds of the DAG run, with the wait for a pool. For each run of `marts_build`, the days which `ops.mart_build` records for the two facts equal the days of the plan. The run of the slot 01:40 took the daily path as the first run of the stack (change C41, section WP-14).

Not every slot started on time, and the day is no routine night. The slots 04:30, 16:30 and 18:30 of `er_resolve` and the slots 04:40 and 16:40 of `marts_build` started when the DAG was switched on after a part of the drill: Airflow then starts one run for the newest past slot. The slot 17:30 of `er_resolve` has no run, since the DAG was paused for the phases `marts` and `rebuild`. The slot 19:30 of `er_resolve` and the slot 18:40 of `marts_build` fell into a stop of the host and started after the start. The close-out reads the runs of a night without a drill.

The daily run of `er_resolve` wrote the evaluation (above) and the review queue of the day, `artifacts/er/review_queue_2026-12-03_ma5f18dfa2d7f.csv` in the ops bucket.

**Memory and CPU during the drill.** Section WP-14 left four readings for the work package.

- **The mart build with 39 days.** A run of `marts_build` with ten days took 278 to 328 seconds on the host, and a run with one day 261 to 287 seconds. In the 21 minutes after the start of the host at 18:51:58 UTC, which hold three runs of `marts_build`, ClickHouse worked at its limit of 2,000 MiB: the kernel took memory back 4,339 times and ended no process, and the processes of ClickHouse held 297 MiB at the reading; the rest of the total was page cache (`container-counters-after-drill-dr1-2026-12-03.json`).
- **A full decision of the strings** needs 1,135 MiB in one process on the host (above). The catch-up after a backfill needs more, which is finding 2.
- **The DAG processor** reached 601 MiB under its lifted limit of 800 MiB in the same 21 minutes. Since 19:13:50 UTC the running containers of the DAG processor and of the API server have their final limits of 600 MiB and 500 MiB for a trial. In the 15 minutes after the start of the host at 19:36:59 UTC, with the scheduled runs of the slots 19:30 and 19:40, the DAG processor reached 581 MiB and the API server 403 MiB, each without an event at its limit (`container-counters-under-two-final-limits-2026-12-03.json`). The trial goes on, and the scheduler container follows after the last run of the UTC date (finding 2); the host measurement report gets the result with the close-out.
- **CPU credits.** The host earns 36 credits an hour and holds at most 864. In the 50 minutes before the drill, with one run of `er_resolve`, one hourly run of `marts_build` and Metabase beside the GDELT jobs, the host used 27 credits and earned 30. The drill used more than the host earned: the balance fell from 826 credits at 03:00 UTC to 781 at 08:00 UTC, and from 779 at 16:10 UTC to 674 at 19:50 UTC. No surplus credit was used or charged (`cloudwatch-2026-12-03T03-to-2026-12-03T08.json`, `cloudwatch-2026-12-03T16-to-2026-12-03T20.json`). Routine hours without a drill are read for the close-out.

**The week on the host (step 9).** CloudTrail was read again on 2026-12-03 at 20:07 UTC (`instance-events-2026-11-28-to-2026-12-03-second-reading.json`). `benchmarks/p3_host/runs_at_a_stop.py` sets the 733 DAG runs of the host since 2026-11-28 (`dag-runs-of-the-host-2026-11-28-to-2026-12-03.ndjson`, read at 20:03 UTC) beside each stop (`runs-at-each-stop-2026-11-28-to-2026-12-03.json`). A run is in flight at a stop when the run had not ended at the first stop call and had started before the start which followed.

| UTC day | Stops by the schedule | Interruptions by the Spot service | Minutes from the first stop call to the start, summed | Runs in flight at an interruption |
|---|---:|---:|---:|---:|
| 2026-11-29 | 1 | 1 | 1 | 0 |
| 2026-11-30 | 1 | 21 | 151 | 1 |
| 2026-12-01 | 1 | 14 | 116 | 0 |
| 2026-12-02 | 1 | 0 | 0 | 0 |
| 2026-12-03, up to the reading | 1 | 10 | 86 | 10 |

The table leaves out one stop and start by command on 2026-11-28, a test of phase P2. All 46 interruptions began between 09:52 and 23:14 UTC, 29 of the 46 between 16:00 and 20:00 UTC. On the three nights on which the host ran from 00:00 to 08:00 UTC, 2026-12-01 to 2026-12-03, no interruption fell into the eight hours. Eleven runs were in flight at an interruption: the ten runs of finding 3, and the tracer run of a smoke test on 2026-11-30, which started two seconds after a stop call. Each of the eleven ended with success after the start. No run was in flight at a stop by the schedule.

The day 2026-12-03 was not over at the reading. The host was stopped again when CloudTrail was read: an eleventh interruption began at 20:05 UTC, and the Spot request named the reason, no Spot capacity which matches the request. The close-out counts the whole day.

The week 4 plan asks for a decision of the owner on on-demand capacity when a day has more than 8 stops (§10). The day passed the bound with the interruption of 19:19 UTC. The numbers of the day are with the owner: the interruptions, the minutes without the host, and the price of an hour of the instance, 0.0224 USD as a Spot instance of the zone and 0.0672 USD on demand (read on 2026-12-03). The decision is open, and the host stays a Spot instance until the decision.

The budget `gbmi-prod-monthly` of 30 USD a month shows 1.47 USD for December, the amount which AWS computed on 2026-12-03 at 09:16 UTC.

**Checks.** `make lint`, `make test` (1,555 tests) and `make redact-check` pass.

**Left after the work package.** Exit-gate rows 6 and 10 wait for the documentation of the week (WP-16): row 10 names ADR-006, which is provisional until then. Rows 13 and 15 wait for the last deployment of the week (WP-17). The close-out reads the runs and the CPU credits of a night without a drill, tries the final limit of the scheduler container, counts the interruptions of the whole day 2026-12-03 and states the decision on on-demand capacity.

## Documentation: data dictionary, README, decision records and runbooks (WP-16)

**The data dictionary and its check (step 1; changes C50 and C70).** `tools/docs_check.py` reads the manifest of dbt in the workflow `dbt` for every pull request, and the one file of the documentation site in `make docs`. The check fails when a model has no description, when a column which a model declares has no description, when a mart names no grain, when one of the 30 models of week 4 is missing or has other parents than the list of the check names, or when `docs/data-dictionary.md` has no row for a mart with the grain of the mart. Against the site the check also reads the catalog, which holds the columns of each table in ClickHouse: every column of a table of a mart needs a description, also a column which no model file declares. The 47 models declare 739 columns, each with a description; the two staging models of the phases P0 and P1 had declared 10 of their 51 columns. `docs/data-dictionary.md` lists the 47 models by layer and the 22 marts with the grain, the build and the partition of each, and the mode `table` of the check prints the rows of the marts. The check asks for more than WP-16 step 1 names (change C70).

**README (step 2).** The README has the structure of blueprint §15.3: the headline, the block "Key numbers", one architecture diagram, the four interesting parts with links to the decision records, the demo, the links, the data model with the grain of each fact, the limits and the attribution. Each key number names its date and the report which holds the number; a number without a report is left out (blueprint §15.6): the freshness of the news has no row. One line states the method and the limits of the gold labels, and `tests/unit/test_compliance.py` still finds the five attribution strings.

**Decision records (step 3).**

- **ADR-008** (entity resolution: a cascade of fixed rules, a versioned bridge and an advisory gate) is new. The record has ten parts of the decision, nine alternatives, and the evidence of the laptop and of the host. The status is "accepted for version 1, with an advisory gate until P6" since 2026-12-03.
- **ADR-006** (partition replacement) gains the parts which phase P3 built: one statement for each partition, the plan with the rows of `ops.mart_build`, the record with the content digest and the watermark, the aggregates by month, the rule for a partition which is set aside, and the decimal mean. The record is accepted since 2026-12-03, with the second build of drill DR1 on the host as the last piece of evidence.
- **ADR-011** (cloud topology and cost controls) gains the interruptions by the Spot service of the first week and the amount which the budget shows for December. The record stays provisional until the cost report of phase P4.
- The index names the status of each record.

**Runbooks (step 4).** Three runbooks in the template of blueprint §15.4. `backfill-days-on-the-host.md` has its final form after drill DR1: a backfill in parts between the fixed hours of the host, the lifted limit of the scheduler container for the catch-up of entity resolution, the stops of the host by the Spot service, the effect of the hourly silver job, the durations of the phases for 32 days, and the recovery after a stop of the host during a phase. `mart-build-failed-or-stale.md` follows the mart halves of the drills DR2 and DR8: a failed run, a planned build without a result, a day which the plan left out and a partition which is set aside, and how to build each again. `review-round-and-match-version.md` describes one review round from the export of the two files to the new match version, and states the limits of a round.

**Checks.** `make lint`, `make test` (1,571 tests, 16 of the tests for the check in `tests/unit/test_docs_check.py`) and `make redact-check` pass. `make docs` builds the site on the demo stack, and the check passes for the site and for the manifest: 47 models with 739 described columns, 22 marts with a grain, 30 models of week 4 with their parents. `tools/site_check.py` finds no value of the 15 private variables of the stack in the one file of the site.

**Left after the work package.** Exit-gate row 10 holds with the work package. Exit-gate row 6 waits for one reading after the merge: the workflow `e2e` publishes the site for a push to `main`, and the close-out reads the address of the site. Rows 13 and 15 wait for the last deployment of the week (WP-17).
