# GBMI Platform

An entity-resolved company-intelligence lakehouse. The platform ingests GDELT 2.0 news metadata and SEC EDGAR filings, links the organisation names found in the news to SEC registrants, and answers on three dashboards what the news, the filings and the financial metrics say about a company or an industry. The design goal: one person runs the platform for about USD 30 a month.

## Status

**Phase P3 — entity resolution v1, news marts and dashboards, the MVP — is in its last steps: the pipelines, the marts and the dashboards of the MVP run on one AWS host.** Eight scheduled jobs land GDELT files and SEC EDGAR data, check the data behind quality gates, commit the rows to eleven Apache Iceberg tables on S3, decide each organisation string of the news under a versioned match, and build the marts in ClickHouse with dbt. The [P3 status report](docs/reports/p3-entity-resolution-and-mvp.md) has the exit gate of the phase with the evidence of each row.

## Key numbers

Each number is measured. The report behind a number names the script and the raw result.

| | Number | Measured | Report |
|---|---|---|---|
| News on the host | 39 consecutive UTC days from 2026-10-26: 3,719,342 articles and 8,429,953 organisation mentions in the marts | 2026-12-03 | [P3 status report](docs/reports/p3-entity-resolution-and-mvp.md), section WP-15 |
| Files tracked | One ledger row for each expected GDELT file: 9,216 files for the 32 days of the backfill, each verified against the size and the MD5 hash of the GDELT file list. The 30 days of 2026-10-26 to 2026-11-24 are 8,640 files with 14,395,666 raw lines | 2026-12-03; 2026-11-27 | Section WP-15; [P1 status report](docs/reports/p1-gdelt-production.md) |
| Completeness | 100% for each of the 32 days from 2026-10-26 to 2026-11-26, over the three feeds; accounting 100%: every raw line is a parsed row or a quarantined row | 2026-12-03 | Section WP-15 |
| Companies | 7,965 companies of the ticker file of the SEC, each with the history of its names; a watchlist of 50 companies with 233,237 filings and 1,256,624 financial facts | 2026-12-03 | Sections WP-14 and WP-15 |
| Entity resolution | 980,388 distinct organisation strings, each with exactly one decision in the published match version; 5,898 strings are linked to 4,200 companies; 12.8% of the mentions belong to a linked company; 49 of the 50 watchlist companies have a matched mention | 2026-12-03 | Section WP-15 |
| Precision and recall | On the held-out half of the gold set: 79 of 79 automatically accepted strings are correct (95% interval 95.4% to 100%), and the recall is 68.1%; with the decisions of the first review round, 98 of 98 and 84.5%. Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3 | 2026-12-03 | Sections WP-05, WP-12 and WP-15 |
| Backfill | Drill DR1 brought 32 days from the files of GDELT to the marts on the host: 9,216 files verified in 13 minutes, and 32 day builds of silver in 122 minutes of build time. A second build of each of the 72 mart partitions gave the same content digest | 2026-12-03 | Section WP-15 |
| Scheduled runs | Each of the 733 runs of the nine DAGs on the host from 2026-11-28 to 2026-12-03 ended with success, also the eleven runs which a stop of the host cut | 2026-12-03 | Section WP-15 |
| Dashboards | Three dashboards with 21 questions; on the host with 39 days of news, each call of a question took less than 0.5 seconds | 2026-12-03 | Section WP-15 |
| Memory | The measurement on the host gives memory limits for the six containers which add up to 7,200 MiB, on a host with 7,808 MiB of memory | 2026-12-03 | [P3 host measurement report](docs/reports/p3-host-measurements.md) |
| Cost | The AWS budget shows USD 1.47 for December up to 2026-12-03, against USD 30 a month | 2026-12-03 | Section WP-15 |

## Architecture

```text
GDELT files → ledger (each expected file)   → bronze (verified zips)        → silver (Iceberg, four tables) ─┐
SEC EDGAR   → client (at most 8 requests a second, request log, circuit)                                     │
            → ledger (each expected object) → bronze (JSON and index files) → silver (Iceberg, five tables) ─┤
                                                                                                             │
alias dictionary (SEC names, former names, curated aliases) ─┐                                               │
organisation strings of the news → cascade of fixed rules ───┴→ match version (Iceberg, two tables) ─────────┤
                                                                                                             ↓
                                   ClickHouse (pinned read of each table) → dbt marts → Metabase (three dashboards)

                 run by Airflow 3.4 on one AWS host, with the lake on S3 and the catalog in Glue
```

1. **Ingestion.** A ledger holds one row for each file which a source should serve. A job downloads a file, verifies the file against the list of the source and stores the file unchanged.
2. **Silver.** A job parses the files of one hour or one day, checks each row, moves a bad row to quarantine with a reason, and replaces the unit in one Iceberg commit after an audit.
3. **Entity resolution.** A job reads the organisation strings of the new units and decides each string once under a match version: accepted with a company, sent to the review queue, rejected, or unmatched.
4. **Marts.** ClickHouse reads each table pinned to one snapshot. dbt builds the dimensions, the facts and the aggregates; a run replaces only the days whose inputs changed.
5. **Dashboards.** Metabase reads the marts: one dashboard for a company of the watchlist, one for an industry, one for the health of the pipelines.

## What is interesting here

| Part | In short | Decision record |
|---|---|---|
| A ledger with a state machine | One row for each expected file, seven states and twelve guarded transitions. The completeness of a day is a count over the ledger, not an estimate | [ADR-007](docs/adr/007-ledger-state-machine-and-completeness.md) |
| Pinned reads and partition replacement | A mart build reads every table at one snapshot and replaces whole partitions. A second build from the same inputs gives the same content digest, and drills prove the property after a killed build | [ADR-006](docs/adr/006-incremental-contract-partition-replacement.md), [ADR-004](docs/adr/004-iceberg-glue-local-backend.md) |
| Versioned entity resolution | A match version is the hash of every input of the decisions. A review round adds rows to a seed in a pull request and gives a new version; the bridge of the marts changes with the version, and an evaluation on a gold set runs before each publication | [ADR-008](docs/adr/008-entity-resolution-cascade-and-versioned-bridge.md) |
| One small host with fair access and cost controls | One spot instance with 8 GB runs every job for 16 hours a day. One client sends every request to the SEC under the published limit, with a circuit which stops after a block | [ADR-011](docs/adr/011-cloud-topology-and-cost-controls.md), [ADR-015](docs/adr/015-sec-fair-access.md), [ADR-010](docs/adr/010-airflow-packaging.md) |

The comparison of the routine engine with Spark is work of phase P5 (blueprint §11).

## Run the demo

Requirements: Docker with 8 GB of memory or more, [uv](https://docs.astral.sh/uv/) and GNU Make. No cloud account is needed, and the demo sends no request to the SEC. The demo has run on macOS on Apple silicon, on Linux in the workflow `e2e` of each pull request and, in a container rehearsal, on Linux on arm64.

```bash
make setup   # virtual environments, Git hooks, and a .env with generated secrets
make demo    # start the demo stack, run every pipeline on the recorded files, build the marts and the dashboards, check the result
```

`make demo` runs each DAG once on recorded files: twelve GDELT files and the SEC files of five companies. The run resolves the organisation strings, builds the marts, provisions the three dashboards and checks the result with 63 end-to-end tests. The first run pulls four images and builds one. In the workflow `e2e`, `make demo` took 11 minutes and 28 seconds for the pull request of the DAGs (P3 status report, section WP-10). After a pass:

| | |
|---|---|
| Dashboards | <http://127.0.0.1:3000> — sign in with `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` from `.env` |
| Airflow | <http://127.0.0.1:8080> — user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Stop | `make down STACK=gbmi-demo` keeps the data of the demo; `make reset STACK=gbmi-demo` removes the data |

`make demo` runs on a separate stack, the demo stack (Compose project `gbmi-demo`, lake `data/demo/lake`). The working stack (`make up`, Compose project `gbmi`, lake `data/lake`) holds real data. Both stacks publish the same ports, so one stack runs at a time, and a command names the demo stack with `STACK=gbmi-demo`.

Other commands (`make help` lists every target):

```bash
make lint test      # ruff, mypy, sqlfluff, lock files; unit, ledger, transformation and contract tests (the ledger tests use the PostgreSQL of the running stack)
make up smoke       # start the core profile of the working stack and check the stack
make test-dags      # the DAG tests, with the interpreter of Airflow inside the image; needs a running stack
make integration    # the integration tests against the running stack
make drill DR=2     # a failure drill on the recorded files: 2 (kill and rerun, silver and marts), 4 (corrupt file), 5 (the SEC throttles the client), 8 (rerun of a day, silver and marts)
make bench B=4      # a benchmark on the real days of the working stack: 1 (ingestion), 2 (transformation), 4 (storage)
make docs           # the dbt documentation as one file in site/, with the check of the data dictionary, after make demo
make psql SQL="SELECT state, count(*) FROM ops.source_slot GROUP BY state"   # one SQL statement on the ledger database
make integration-aws  # the Glue/S3 halves of the tests; needs an AWS sign-in (infra/terraform/README.md)
make tf-check       # Terraform format, validate, tflint and checkov, with no AWS access
```

## Links

| | |
|---|---|
| Data dictionary | The dbt documentation with the lineage of the 47 models: <https://jaymercado.github.io/gbmi-platform/>. [docs/data-dictionary.md](docs/data-dictionary.md) lists the models by layer and the grain of each mart |
| Status reports | [P3: entity resolution and the MVP](docs/reports/p3-entity-resolution-and-mvp.md), [P2: SEC and deployment](docs/reports/p2-sec-and-deployment.md), [P1: GDELT in production form](docs/reports/p1-gdelt-production.md), [P0: walking skeleton](docs/reports/p0-walking-skeleton.md) |
| Measurements | [Host measurements of P3](docs/reports/p3-host-measurements.md) and [of P2](docs/reports/p2-host-measurements.md), [benchmark report v1](docs/reports/benchmark-v1.md), [quarantine and reconciliation](docs/reports/p1-quarantine-reconciliation.md) |
| Evaluation of entity resolution | The sections WP-05, WP-12 and WP-15 of the P3 status report; the method and the limits of the labels in the [labelling README](config/labelling/README.md) |
| Decision records | Eight records, each with evidence: [docs/adr](docs/adr/) |
| Runbooks | Seven: [a slot is quarantined or overdue](docs/runbooks/gdelt-slot-quarantined-or-overdue.md), [a silver build failed, or silver holds wrong data](docs/runbooks/silver-build-failed-or-wrong-data.md), [the circuit of the SEC is open or locked](docs/runbooks/sec-circuit-open.md), [deploy and roll back](docs/runbooks/deploy-and-roll-back.md), [backfill a range of days on the host](docs/runbooks/backfill-days-on-the-host.md), [a mart build failed or a mart is stale](docs/runbooks/mart-build-failed-or-stale.md), [a review round and a new match version](docs/runbooks/review-round-and-match-version.md) |
| Contracts | Eleven [contract files](docs/contracts/) describe the silver tables |
| Plans | The [blueprint](GLOBAL_BUSINESS_MARKET_INTELLIGENCE_PROJECT_BLUEPRINT.md) and the plan of each week; the newest is [WEEK_4_IMPLEMENTATION_PLAN.md](WEEK_4_IMPLEMENTATION_PLAN.md) |

The cost report and the SLO report are work of phase P4.

## Data model

The marts are a star schema in ClickHouse. A dimension is rebuilt in full; a large fact is replaced one partition at a time.

| Fact | Grain | Partition |
|---|---|---|
| `fct_news_document` | one row per article | one UTC day |
| `fct_news_org_mention` | one row per organisation string and article | one UTC day |
| `fct_company_news_daily` | one row per company and UTC day | one month |
| `fct_company_news_story_daily` | one row per company, UTC day and story | one month |
| `fct_industry_news_daily` | one row per SIC code and UTC day | one month |
| `fct_gdelt_event_daily` | one row per UTC day, action country, CAMEO root code and first-actor type | one month |
| `fct_filing` | one row per filing and filer | none |
| `fct_filing_item` | one row per filing, filer and item | none |
| `fct_financial_fact` | one row per company, concept, unit, period and filing | none |
| `fct_financial_metric` | one row per company, metric, kind of period, period and unit | none |

The dimensions: `dim_company` (one row per company and validity interval: "Facebook Inc" until 2021-10-27 and "Meta Platforms, Inc." afterwards), `dim_industry`, `dim_news_source`, `dim_country`, `dim_cameo_event` and `dim_date`. `bridge_org_company` holds one row for each accepted organisation string of the published match version and joins the news to the companies. A fact of the SEC carries the moment at which the public could know the fact, so a query can ask for the state of a past day. Five operational marts feed the pipeline health dashboard.

## How the platform is built

| Layer | What | Where |
|---|---|---|
| Ledgers | One row for each expected GDELT file, with seven states and twelve guarded transitions; the completeness of a day comes from the ledger. One row for each expected SEC object, with the same rules. One row for each request to the SEC | `src/gbmi/ledger/`, `src/gbmi/ops/`, `db/postgres/migrations/` |
| Ingestion | A GDELT file is verified against the size and the MD5 hash of the GDELT file list and stored unchanged; a rerun downloads nothing. An SEC object goes through one client with a limiter, a circuit and a request log | `src/gbmi/sources/gdelt/`, `src/gbmi/sources/sec/` |
| Silver | Each row is checked field by field before the cast to a type; a bad row goes to quarantine with a reason; a unit is replaced in one Iceberg commit after an audit | `src/gbmi/transforms/`, `src/gbmi/quality/`, `src/gbmi/lake/` |
| Entity resolution | A normal form of an organisation string; an alias dictionary from the names and the former names of the SEC and from curated aliases; a cascade of fixed rules with an exact stage and a fuzzy stage; a match version for each set of inputs; an evaluation on a gold set; a review queue whose decisions return as rows of a seed | `src/gbmi/er/`, `dbt/seeds/er_*.csv`, `config/labelling/` |
| Warehouse | ClickHouse reads a table pinned to one Iceberg metadata file, so a build never sees a table in the middle of a write. On AWS, ClickHouse reads the lake with a role which cannot write | `src/gbmi/warehouse/` |
| Marts and operational models | dbt models with contracts; a large fact is rebuilt one partition at a time, and a watermark records which inputs each partition has read; the company dimension has validity intervals | `dbt/` |
| Dashboards | Three Metabase dashboards, written as code and provisioned by a script; a check calls each question with two values of each filter | `monitoring/metabase/` |
| Orchestration | Airflow 3.4 with LocalExecutor: eight scheduled DAGs and the tracer DAG; one image, three isolated Python environments (Airflow, `gbmi`, dbt); dbt runs through Cosmos | `dags/`, `docker/airflow/`, `compose/` |
| Delivery | One Compose file for the laptop and an overlay for the host; one image for each commit of `main`; a deployment with an approval and a smoke test | `compose/`, `.github/workflows/` |
| Infrastructure | Terraform for AWS: state, CI identities, two buckets, the Glue database, a budget, the network, the roles, the host with its schedule, and the alarms | `infra/terraform/` |
| Proof | Failure drills, benchmarks with raw results, reports | `drills/`, `benchmarks/`, `docs/reports/` |

## The AWS host

One `t4g.large` spot instance (arm64, 8 GB) in `us-east-1`, reachable only through Session Manager: no inbound rule and no key pair. A schedule stops the host at 08:00 UTC and starts the host at 16:00 UTC. The commands need an AWS sign-in and the Session Manager plugin of the AWS CLI; [infra/terraform/README.md](infra/terraform/README.md) has the steps.

```bash
make deploy           # start the workflow deploy for the head of main; the deployment waits for an approval in GitHub
make host-deploy-log  # the status and the output of the newest deployment on the host
make host-status      # the instance, the agent, the deployed release and the services
make host-bi-up       # start Metabase on the host, provision the dashboards and check each question; make host-bi-down stops Metabase
make host-forward     # the Airflow screen of the host on http://127.0.0.1:18080, through Session Manager
make host-drill PHASE=enqueue FROM=2026-10-26 TO=2026-11-26   # one phase of the backfill drill DR1
make plan             # terraform plan for both configurations
```

A deployment needs three things: the commit is a commit of `main`, the workflow `images` has pushed the image of the commit, and a person approves the deployment in the environment `prod` of the repository. The host then starts the release and runs a smoke test with 23 checks. The [runbook](docs/runbooks/deploy-and-roll-back.md) has the steps.

**The laptop sends no request to the SEC.** The SEC counts the requests of one user over every machine, so the AWS host is the one sender. The SEC source of the working stack is `off`, and the demo stack reads recorded files.

## Limits and non-goals

- **Entity resolution v1 matches names.** A string is linked when the string equals a name, a former name or a curated alias of a company, or when the fuzzy stage finds one close name. A brand or a subsidiary is linked only through a curated alias or a decision of a review round. On the host 15,696 strings wait in the review queue, and 958,320 of the 980,388 strings have no match (2026-12-03).
- **The gold labels are not reviewed.** One source made the labels of both sheets, the curated lists and the review decisions, so a label, a list row and a decision can share an error; the precision gate is advisory in P3 ([labelling README](config/labelling/README.md)).
- **A watchlist of 50 companies.** The filing detail and the financial facts cover 50 companies; the news is linked to every company of the ticker file of the SEC.
- **One host, 16 hours a day.** The host is stopped from 08:00 to 16:00 UTC, and the jobs catch up after the start. The host is one spot instance: AWS can stop the host at any time, and the host starts again when capacity is back. From 2026-11-29 to 2026-12-03 at 20:00 UTC AWS interrupted the host 46 times, for 1 to 36 minutes each time; each run which an interruption cut ended with success after the start.
- **New GDELT files can arrive late on the host.** A cache between AWS and the file server of GDELT answers "not found" for a new file for up to an hour, when another client asked for the file name too early. No file is lost: the next run asks again.
- **The routine jobs look back seven days.** Older days need the backfill runbook. After a backfill, the catch-up of entity resolution needs a lifted memory limit for the rest of the UTC day (rule 7 of the runbook).
- **No backup of the operational database, and no alert for a failed pipeline run.** The ledgers live in PostgreSQL on the disk of the host; the pipeline health dashboard shows a failed run, and nothing sends a message. Backups and alerts are work of phase P4.
- **Non-goals.** The platform stores GDELT metadata, article titles and URLs, and no article text. The platform gives no investment advice. The signals of the use case UC-1 and the mining models are work of phase P6.

## About this repository

The platform was built with AI-assisted development tools.

The first commit of the repository holds the state of the project at the end of phase P2. The reports and the plans of the phases P0 to P2 name commit ids, the tags `p0` and `p1`, image tags, and the numbers of pull requests and workflow runs; each of the ids refers to the earlier development history of the project, which is not public. From phase P3 on, a commit id, a pull request number and a workflow run refer to this repository.

## Data sources and attribution

- **GDELT.** The platform uses data from [The GDELT Project](https://www.gdeltproject.org/), which permits unrestricted use and redistribution with a citation and a link to the GDELT website. Only GDELT metadata, article titles and URLs are stored; no article text is fetched or kept. The files under `tests/fixtures/gdelt/` are GDELT files: the Events and Mentions files are redistributed unchanged, and each of the four GKG files holds the first 60 records of the real file ([ATTRIBUTION.md](tests/fixtures/gdelt/ATTRIBUTION.md)).
- **SEC EDGAR.** The platform uses public data from the EDGAR system of the [U.S. Securities and Exchange Commission](https://www.sec.gov/). The platform is not affiliated with the SEC and not endorsed by the SEC. Automated access declares a user agent and stays below the published request limit of the SEC. The files under `tests/fixtures/sec/` are copies of public EDGAR files, shortened for the tests ([ATTRIBUTION.md](tests/fixtures/sec/ATTRIBUTION.md)).

See [NOTICE](NOTICE) for the full attribution text.

## Licence

Code is licensed under the [Apache License 2.0](LICENSE).
