# GBMI Platform

An entity-resolved company-intelligence lakehouse. The platform ingests GDELT 2.0 news metadata and SEC EDGAR filings, links the organisation names found in news to SEC registrants, and serves dimensional models to a dashboard. The design goal: one person runs the platform for about USD 30 a month.

## Status

**Phase P2 — SEC ingestion and first deployment — is done; the tag `p2` marks the commit.** The platform runs on one AWS host. Seven scheduled jobs land GDELT files and SEC EDGAR data, check the data behind quality gates and commit the rows to nine Apache Iceberg tables on S3. dbt builds the marts in ClickHouse. No organisation name is linked to a company yet: entity resolution is phase P3.

```text
GDELT files → ledger (each expected file)   → bronze (verified zips)        → silver (Iceberg, four tables) ─┐
SEC EDGAR   → client (at most 8 requests a second, request log, circuit)                                     ├→ ClickHouse (pinned read) → dbt marts
            → ledger (each expected object) → bronze (JSON and index files) → silver (Iceberg, five tables) ─┘
                              run by Airflow 3.4 on one AWS host, with the lake on S3 and the catalog in Glue
```

| | |
|---|---|
| What runs | Seven DAGs on the host. GDELT: `gdelt_ingest` and `gdelt_silver_hourly` every 15 minutes, `gdelt_silver_daily` at 16:25 UTC. SEC: `sec_filings` at 05:30, `sec_reference_daily` at 06:00, `sec_xbrl_facts` at 06:30. `marts_build` at 07:00. `make demo` runs each DAG once on recorded files, twelve GDELT files and the SEC files of five companies, and checks the result end to end |
| The SEC data | One snapshot row a day for each of the 7,988 companies of the ticker file of the SEC, and 6,489 former names. The daily form index since 2026-10-26: 23 files with 127,763 rows. For a watchlist of 50 companies: 96,326 filings and 1,255,672 financial facts. Five marts: `dim_company`, `fct_filing`, `fct_filing_item`, `fct_financial_fact` and `fct_financial_metric`. The company dimension holds the history of a name from former-name data: "Facebook Inc" until 2021-10-27 and "Meta Platforms, Inc." afterwards. A fact carries the moment at which the public could know the fact, so a query can ask for the state of a past day |
| Fair access to the SEC | One client sends every request: at most 8 requests in any second, a declared user agent, a log of each request, and a circuit which stops every request after a block. The host sent 177 requests in the first two days, at most 7 in any second, and the SEC blocked none. See [ADR-015](docs/adr/015-sec-fair-access.md) |
| On AWS | One `t4g.large` spot instance (arm64, 8 GB) in `us-east-1`, reachable only through Session Manager: no inbound rule and no key pair. A schedule stops the host at 08:00 UTC and starts the host at 16:00 UTC. Terraform holds the network, the roles, the host and six alarms. See [ADR-011](docs/adr/011-cloud-topology-and-cost-controls.md) |
| Delivered by a pipeline | A merge to `main` builds one image for the commit. `make deploy` starts a deployment, which waits for an approval in GitHub; the host then starts the release and runs a smoke test with 20 checks. A pull request runs `terraform plan` with a read-only role. See the [runbook](docs/runbooks/deploy-and-roll-back.md) |
| Proven on the host | On 2026-11-29 the two GDELT jobs ran for 8 hours and 10 minutes without a person, 35 of 35 runs each, and every scheduled SEC run ended with success at the first try. Every row, every run record and every log line carries the Git commit of the release as the pipeline version. See the [P2 status report](docs/reports/p2-sec-and-deployment.md) |
| Measured on the host | [Host measurement report](docs/reports/p2-host-measurements.md): the six containers use 2.2 GiB at rest; one GKG day builds in 77 seconds; the CPU credit balance grows during a day; a commit to an Iceberg table on S3 takes 2.4 seconds in the median. The host stays a `t4g.large` |
| Proven on 30 real days | Phase P1, on the laptop: the 8,640 GDELT files of 2026-10-26 to 2026-11-24 (12.9 GB) are in silver. Completeness is 100% for each day. Accounting is 100%: 14,395,666 raw lines = parsed rows + quarantined rows. A second build of a day gives the same checksum. See the [P1 status report](docs/reports/p1-gdelt-production.md), the [quarantine and reconciliation report](docs/reports/p1-quarantine-reconciliation.md) and the [benchmark report v1](docs/reports/benchmark-v1.md) |
| Failure drills | Four scripts (`make drill`): a crash during the silver commit, a corrupt file, a rerun of a day, and a source which throttles the client (the SEC, on recorded files). Four [runbooks](docs/runbooks/) say what to do when the pipeline reports a problem and how to deploy and roll back |
| Decided | Seven [decision records](docs/adr/), each with evidence. The three records of phase P2: [ADR-010](docs/adr/010-airflow-packaging.md) (Airflow packaging), [ADR-011](docs/adr/011-cloud-topology-and-cost-controls.md) (cloud topology and cost controls) and [ADR-015](docs/adr/015-sec-fair-access.md) (fair access to the SEC) |
| Documented | The dbt documentation with the lineage of the 19 models: <https://jaymercado.github.io/gbmi-platform/>. The [data dictionary](docs/data-dictionary.md) lists the models by layer. Nine [contract files](docs/contracts/) describe the silver tables |
| Labelled | The first 200 organisation strings of the entity-resolution gold set. Each string has one label, set on 2026-11-26; the labels are not reviewed. See the [labelling README](config/labelling/README.md) for the method and the limits |
| Not done yet | No organisation name is linked to a company. No dashboard runs on the host: Metabase runs in the demo only. The host has alarms for the machine and no alert for a failed pipeline run. On the host, new GDELT files often arrive up to an hour late (see "Limits of the slice") |

The host holds real data of a few days, not a production service. Entity resolution is phase P3 of the [blueprint](GLOBAL_BUSINESS_MARKET_INTELLIGENCE_PROJECT_BLUEPRINT.md). The plan of the week is [WEEK_3_IMPLEMENTATION_PLAN.md](WEEK_3_IMPLEMENTATION_PLAN.md).

## Run the demo

Requirements: Docker with 8 GB of memory or more, [uv](https://docs.astral.sh/uv/) and GNU Make. No cloud account is needed, and the demo sends no request to the SEC. The demo has run on macOS on Apple silicon, on Linux in the workflow `e2e` of each pull request and, in a container rehearsal, on Linux on arm64.

```bash
make setup   # virtual environments, Git hooks, and a .env with generated secrets
make demo    # start the demo stack, run the pipeline on the recorded files, build the marts and the chart, check the result
```

The first run pulls four images and builds one. A later run of `make demo` takes about four minutes. After a pass:

| | |
|---|---|
| Dashboard | <http://127.0.0.1:3000> — sign in with `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` from `.env` |
| Airflow | <http://127.0.0.1:8080> — user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Stop | `make down STACK=gbmi-demo` keeps the data of the demo; `make reset STACK=gbmi-demo` removes the data |

`make demo` runs on a separate stack, the demo stack (Compose project `gbmi-demo`, lake `data/demo/lake`). The working stack (`make up`, Compose project `gbmi`, lake `data/lake`) holds real data. Both stacks publish the same ports, so one stack runs at a time, and a command names the demo stack with `STACK=gbmi-demo`.

Other commands (`make help` lists every target):

```bash
make lint test      # ruff, mypy, sqlfluff, lock files; unit, ledger, transformation and contract tests (the ledger tests use the PostgreSQL of the running stack)
make up smoke       # start the core profile of the working stack and check the stack
make test-dags      # the DAG tests, with the interpreter of Airflow inside the image; needs a running stack
make integration    # the integration tests against the running stack: the three spikes, the ingestion, the silver build and the SEC pipelines
make drill DR=2     # a failure drill on the recorded files: 2 (crash during the silver commit), 4 (corrupt file), 5 (the SEC throttles the client), 8 (rerun of a day)
make bench B=4      # a benchmark on the real days of the working stack: 1 (ingestion), 2 (transformation), 4 (storage)
make docs           # the dbt documentation as one file in site/, after make demo
make psql SQL="SELECT state, count(*) FROM ops.source_slot GROUP BY state"   # one SQL statement on the ledger database
make integration-aws  # the Glue/S3 halves of the tests; needs an AWS sign-in (infra/terraform/README.md)
make tf-check       # Terraform format, validate, tflint and checkov, with no AWS access
```

Four runbooks: [a slot is quarantined or overdue](docs/runbooks/gdelt-slot-quarantined-or-overdue.md), [a silver build failed, or silver holds wrong data](docs/runbooks/silver-build-failed-or-wrong-data.md), [the circuit of the SEC is open or locked](docs/runbooks/sec-circuit-open.md), and [deploy and roll back](docs/runbooks/deploy-and-roll-back.md).

## Deploy to the AWS host

The commands need an AWS sign-in and the Session Manager plugin of the AWS CLI; [infra/terraform/README.md](infra/terraform/README.md) has the steps. The host runs from 16:00 to 08:00 UTC.

```bash
make deploy           # start the workflow deploy for the head of main; the deployment waits for an approval in GitHub
make host-deploy-log  # the status and the output of the newest deployment on the host
make host-status      # the instance, the agent, the deployed release and the services
make host-forward     # the Airflow screen of the host on http://127.0.0.1:18080, through Session Manager
make host-shell       # a shell on the host, through Session Manager
make plan             # terraform plan for both configurations
```

A deployment needs three things: the commit is a commit of `main`, the workflow `images` has pushed the image of the commit, and a person approves the deployment in the environment `prod` of the repository. The host refuses every other commit. The [runbook](docs/runbooks/deploy-and-roll-back.md) has the steps of a deployment, of a roll-back and of the first start of a new host.

## Run the pipeline on real data on a laptop

The working stack runs the three GDELT DAGs on the live GDELT files. Read the runbook for [silver builds](docs/runbooks/silver-build-failed-or-wrong-data.md) before the first run: the order of the steps matters.

```bash
make up                                                                    # the working stack
make toolbox CMD="gbmi gdelt enqueue --from <first day> --to <last day>"   # one ledger row for each expected file of a range of closed UTC days
make toolbox CMD="gbmi ledger status --from <first day> --to <last day>"   # the state of each file, by feed and day
```

Then unpause the DAGs in Airflow. `gdelt_ingest` downloads and verifies the listed files. The command `airflow backfill create` builds each closed day with `gdelt_silver_daily`; the runbook has the arguments. `gdelt_silver_hourly` builds the files of the current day. The [P1 status report](docs/reports/p1-gdelt-production.md) shows the same steps for 30 days, with the times. One day of the three feeds has about 430 MB of zip files.

**The working stack sends no request to the SEC.** The SEC counts the requests of one user over every machine, so the AWS host is the one sender since the first deployment. The SEC source of the working stack is `off` in the Makefile, and the SEC DAGs of the working stack fail fast. The demo stack reads recorded files.

## How the platform is built

| Layer | What | Where |
|---|---|---|
| Ledgers | One row for each expected GDELT file, with seven states and twelve guarded transitions; the completeness of a day comes from the ledger. One row for each expected SEC object, with the same rules. One row for each request to the SEC | `src/gbmi/ledger/`, `src/gbmi/ops/`, `db/postgres/migrations/` |
| Ingestion | A GDELT file is verified against the size and the MD5 hash of the GDELT file list and stored unchanged; a rerun downloads nothing. An SEC object goes through one client with a limiter, a circuit and a request log | `src/gbmi/sources/gdelt/`, `src/gbmi/sources/sec/` |
| Silver | Each row is checked field by field before the cast to a type; a bad row goes to quarantine with a reason; a unit is replaced in one Iceberg commit after an audit. A unit is one hour or one day of GDELT, one day of the SEC index, or the rows of a set of companies | `src/gbmi/transforms/`, `src/gbmi/quality/`, `src/gbmi/lake/` |
| Warehouse | ClickHouse reads a table pinned to one Iceberg metadata file, so a build never sees a table in the middle of a write. On AWS, ClickHouse reads the lake with a role which cannot write | `src/gbmi/warehouse/` |
| Marts and operational models | dbt models with contracts; a large fact is rebuilt one partition at a time; the company dimension has validity intervals, and eight dbt unit tests cover the intervals and the as-of logic | `dbt/` |
| Orchestration | Airflow 3.4 with LocalExecutor: seven scheduled DAGs and the tracer DAG; one image, three isolated Python environments (Airflow, `gbmi`, dbt); dbt runs through Cosmos | `dags/`, `docker/airflow/`, `compose/` |
| Delivery | One Compose file for the laptop and an overlay for the host; one image for each commit of `main`; a deployment with an approval, a smoke test and a way back | `compose/`, `.github/workflows/` |
| Infrastructure | Terraform for AWS: state, CI identities, two buckets, the Glue database, a budget, the network, the roles, the host with its schedule, and the alarms | `infra/terraform/` |
| Proof | Failure drills, benchmarks with raw results, reports | `drills/`, `benchmarks/`, `docs/reports/` |

The decision records, each with evidence, are in [docs/adr](docs/adr/).

## Limits of the slice

- **Two sources which are not linked yet.** News and companies meet in phase P3. The marts of phase P2 hold SEC data only, beside the events mart of phase P0.
- **A watchlist of 50 companies.** The filing detail and the financial facts cover 50 companies. The full load of the facts holds every row in memory at once and needs 1.8 GiB; the load has to work in groups before the watchlist grows ([host measurement report](docs/reports/p2-host-measurements.md)).
- **One host, 16 hours a day.** The host is stopped from 08:00 to 16:00 UTC, and the jobs catch up after the start. The host is one spot instance: AWS can stop the host at any time, and the host starts again when capacity is back.
- **New GDELT files can arrive late on the host.** A cache between AWS and the file server of GDELT answers "not found" for a new file for up to an hour, when another client asked for the file name too early. On 2026-11-29 the 95th percentile from the listing of a file to silver was 48 minutes on the host; the target of the blueprint is 45 minutes. No file is lost: the next run asks again.
- **No backup of the operational database.** The ledgers live in PostgreSQL on the disk of the host. Backups come in phase P4. The disk outlives the instance.
- **No alert for a failed pipeline run.** The six alarms watch the machine: status, CPU, memory, disk, CPU credits and the schedule. A failed gate writes a log line and a row in `ops.dq_result`. Monitoring of the pipelines comes in phase P4.
- **The routine jobs look back seven days.** A file which arrives for an older day, or a file which the source does not serve for an older day, needs the steps of a runbook. The repair queue of phase P4 closes the gap.

## About this repository

The platform was built with AI-assisted development tools.

The repository holds the state of the project at the end of phase P2 in one commit. The reports and the plans name commit ids, the tags `p0` and `p1`, image tags, and the numbers of pull requests and workflow runs. Each of the ids refers to the internal development history of the project, which is not public.

## Data sources and attribution

- **GDELT.** The platform uses data from [The GDELT Project](https://www.gdeltproject.org/), which permits unrestricted use and redistribution with a citation and a link to the GDELT website. Only GDELT metadata, article titles and URLs are stored; no article text is fetched or kept. The files under `tests/fixtures/gdelt/` are GDELT files: the Events and Mentions files are redistributed unchanged, and each of the four GKG files holds the first 60 records of the real file ([ATTRIBUTION.md](tests/fixtures/gdelt/ATTRIBUTION.md)).
- **SEC EDGAR.** The platform uses public data from the EDGAR system of the [U.S. Securities and Exchange Commission](https://www.sec.gov/). The platform is not affiliated with the SEC and not endorsed by the SEC. Automated access declares a user agent and stays below the published request limit of the SEC. The files under `tests/fixtures/sec/` are copies of public EDGAR files, shortened for the tests ([ATTRIBUTION.md](tests/fixtures/sec/ATTRIBUTION.md)).

See [NOTICE](NOTICE) for the full attribution text.

## Licence

Code is licensed under the [Apache License 2.0](LICENSE).
