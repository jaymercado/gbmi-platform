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
| 1 | Thirty consecutive days of GDELT data and the SEC data of the 50 watchlist companies are queryable in the marts on the AWS host. The 30 days are 2026-10-26 to 2026-11-24, the window of phase P1, and every day from 2026-11-25 to the day before the reading follows without a gap | Open | — |
| 2 | The completeness is at least 99.5% for each of the 30 days, for the three feeds together, and the accounting is 100% | Open | — |
| 3 | The watchlist dashboard and the industry dashboard answer the use cases UC-1 and UC-2 with working filters. The MVP shows the news, the filings and the financial metrics of UC-1; the signals of UC-1 belong to P6 (BP §3.3, FR-13) | Open | — |
| 4 | Drill DR1 (the 30-day backfill) passes on the host, and drill DR2 (kill and rerun) passes, each with identical checksums | Open | — |
| 5 | `make demo` runs from end to end on the recorded files in CI, with entity resolution, the news marts and the three dashboards | Open | — |
| 6 | The data dictionary is published, and the README states the measured volume and runtime | Open | — |
| 7 | Entity resolution v1 runs by schedule on the host: alias dictionary (SEC names, former names, curated aliases of the 50 watchlist companies), negative list, cascade and review queue. Each distinct organisation string of the units of `gdelt_gkg_org` which the newest publication has read has exactly one decision in the published match version, and each accepted CIK is a CIK of the universe | Open | — |
| 8 | The gold set v1 holds at least 400 labelled strings (BP §11.2 asks for at least 200) in a tuning half and a held-out half, and the first precision measurement is recorded | Open | — |
| 9 | The review round trip works: export of the queue, decisions in the file, import, pull request, new match version, changed bridge | Open | — |
| 10 | The incremental contract of BP §7.7 is complete: `ops.mart_watermark` exists; an hourly run builds the stale days of the two facts, at most 10 days in one run, and no other day; a run without a stale day replaces no partition of a fact; ADR-006 is accepted | Open | — |
| 11 | One mart build reads `gdelt_gkg_doc` and `gdelt_gkg_org` in the same state | Open | — |
| 12 | The mart halves of the drills DR2 and DR8 pass | Open | — |
| 13 | Metabase is measured on the host; the memory limits of the services which run at the same time add up to at most 7,200 MiB after the last deployment; the full load of the SEC facts works in groups of companies | Open | — |
| 14 | The pipeline health dashboard v1 shows the completeness, the runs, the quality results of the gates G1 to G3, the numbers of entity resolution and the age of each mart | Open | — |
| 15 | ADR-008 exists; three runbooks exist (backfill of days on the host; mart build failed or stale; review round and match version); the two new silver tables have a contract file; the version pins are re-verified on the start date; the five workflows are green on `main` after the last merge; `make redact-check` passes; the last commit of the week is deployed | Open | — |

## Work packages

The order is the order of the week 4 plan (§6). Changes C47 and C48 give WP-12 and WP-17 two pull requests each.

| WP | Subject | Start | End | Pull request | State |
|---|---|---|---|---|---|
| 01 | Start: checks, pins, plan in the repository | 2026-12-01 | 2026-12-01 | #2 | Done |
| 02 | Operational tables, the unit of fixed values, stable dbt selections | 2026-12-01 | 2026-12-01 | #3 | Done |
| 03 | Normal form, alias dictionary and seeds | — | — | — | Open |
| 04 | Gold set v1: second sheet and labels | — | — | — | Open |
| 05 | Cascade, fuzzy stage, match version, run and evaluation | — | — | — | Open |
| 06 | dbt: news facts and the bridge | — | — | — | Open |
| 07 | dbt: dimensions, aggregates, events and operational marts | — | — | — | Open |
| 08 | Review round trip | — | — | — | Open |
| 09 | DAGs: `marts_build` each hour and each day, `er_resolve` | — | — | — | Open |
| 10 | Demo, end-to-end tests and drills | — | — | — | Open |
| 11 | Dashboards | — | — | — | Open |
| 12 | The 30 days on the laptop | — | — | — | Open |
| 13 | Host code: facts in groups, limits, Metabase commands | — | — | — | Open |
| 14 | Deployment and first runs on the host | — | — | — | Open |
| 15 | Drill DR1 and the evidence of the MVP on the host | — | — | — | Open |
| 16 | Documentation: dictionary, README, decision records, runbooks | — | — | — | Open |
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
| `0006_entity_resolution.sql` | `ops.er_alias_snapshot` (one row for each alias snapshot, with the counts and a state), `ops.er_match_version` (the hashed inputs and a state), `ops.er_publication` (the bridge revision, the Iceberg snapshot, the decisions by kind and the newest partition version of `gdelt_gkg_org` which the run has read), `ops.er_eval_run` (one row for each variant and half) | A second promoted snapshot and a second published version (two partial unique indexes); a state without the matching times; a change or a deletion of a publication or of an evaluation; a precision outside 0 to 1, a precision without an accepted string, an interval which does not hold the observed value; more correct strings than accepted strings; an unknown variant, half or verdict |
| `0007_mart_watermark.sql` | `ops.mart_build` (one row for each planned build of a partition: the mode of the run, the reason, the inputs, and the result) and `ops.mart_watermark` (the newest build of each partition of a model) | A change of the inputs of a build; a second result for a build; a result which is not whole; a deletion of a row of the log; a watermark which names no build |
| `0008_reader_views.sql` | Six views with plain column types: `ops.v_pipeline_run`, `ops.v_dq_result`, `ops.v_er_match_version`, `ops.v_er_publication`, `ops.v_er_eval_run`, `ops.v_mart_watermark` | — |

The files apply to a database in the state of phase P2 with rows, and a second run applies nothing (`tests/ledger/test_p3_schema.py`, 62 tests: each constraint with one refused row or more). On the demo stack `gbmi db status` lists eight applied files. `gbmi.ops.er` and `gbmi.ops.watermarks` read and write the rows (13 tests): a promotion retires the snapshot before in the same transaction, a publication of a version retires the version before, and a result moves the watermark of the partition in the same transaction.

**The read of a view from ClickHouse (finding F10).** ClickHouse 26.8.51.4 reads each of the six views through the function `postgresql()` and the named collection `pg_ops`, as the role `gbmi_ro` (`tests/integration/warehouse/test_reader_views.py`, 7 tests). A `jsonb` column which the view casts to text arrives as `Nullable(String)` with the text of the document. `bigint` arrives as `Int64`, `integer` as `Int32`, `double precision` as `Float64` and `timestamptz` as `DateTime64(6)`. Every column of a view arrives as `Nullable`: the staging models of WP-07 cast the key columns. The fallback of the plan (plain tables in place of the views) is not needed.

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

**Checks.** `make lint` passes. `make test`: 1,044 tests (951 at the start of the week), with a coverage of 98% for the gate. `make demo` passes on the demo stack with the tag selections and the eight migration files: 272 seconds, 31 end-to-end tests.
