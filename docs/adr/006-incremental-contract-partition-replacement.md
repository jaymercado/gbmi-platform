# ADR-006 — Incremental contract: partition replacement

| | |
|---|---|
| **Date** | 2026-11-25; changed on 2026-12-01 (one list for each model, and the first build with a list) and on 2026-12-02 (one statement for each partition; the plan, the record and the watermarks); accepted on 2026-12-03 |
| **Status** | **Accepted** on 2026-12-03 — the materialisation, the watermarks and the builds of the aggregates are implemented, tested and measured on the laptop, and drill DR1 on the AWS host gave every partition of 32 days a second build with the same content digest (week 4 plan, WP-15) |
| **Sources** | Blueprint §5.6, §7.7; week 1 plan WP-08; week 4 plan §3.3 (differences D62, D77 and D78; changes C33, C60, C61, C67 and C68) |
| **Related** | TD-08 (blueprint §6.2); risk R2; the drills DR1, DR2 and DR8; the runbooks `docs/runbooks/mart-build-failed-or-stale.md` and `docs/runbooks/backfill-days-on-the-host.md` |

## Context

Large facts cannot be rebuilt in full every hour. The blueprint's contract for them is: the orchestrating task decides which partitions are stale, dbt builds exactly those partitions, and each one is replaced as a whole, atomically (blueprint §7.7). `delete+insert` is excluded because it is two non-atomic steps, and `append` because it duplicates on rerun.

The blueprint preferred the dbt-clickhouse adapter's `insert_overwrite` strategy, which is marked experimental, and named a fallback in case it failed the build-twice test of phase P0: a small custom materialisation that performs the same steps explicitly.

## Decision

Partition-replaced models use the custom materialisation **`partition_replace`** (`dbt/macros/materializations/partition_replace.sql`).

1. The requested partitions reach dbt as a list of partition values such as `[202611]` or `['2026-11-25']`. Two variables carry lists: `model_partitions`, a mapping from the name of a model to the list of the model, and `partitions`, one list for every model of a run. The entry of a model in `model_partitions` comes first.
2. A model restricts its input with `requested_partitions_filter(<partition expression>)`.
3. The materialisation builds the model into a staging table with the target's structure, refuses to continue if that table holds rows outside the requested partitions, and then issues `ALTER TABLE target REPLACE PARTITION ID … FROM staging` for every partition that the staging table holds **and** every requested partition that exists in the target.
4. A build without a list and `--full-refresh` build the whole table; a full refresh is swapped in with an atomic table exchange. The first build of a model takes the list like every later build: with a list and without `--full-refresh`, the new table holds the listed partitions only.
5. A data test of a partition-replaced model reads the partitions of the run: the test calls `requested_partitions_filter(<partition expression>, '<model name>')`. Inside a data test the node of the run is the test, so the test names the model. Without a list the test reads the whole table.

### What changed on 2026-12-01

Until phase P3 one variable, `partitions`, held one list for a whole run, and the first build of a model ignored the list and built the whole table. Phase P3 builds several partition-replaced models in one run, each with a list of its own, on stacks which hold many days before the first build of a news fact exists.

- **One list for each model.** With one list for a run, a fact by day and an aggregate by month could not be built in one run. The variable `partitions` stays for the tracer DAG.
- **The first build takes the list** (week 4 plan, difference D77). The first hourly run on a stack with 33 days would otherwise build every day in one statement, whatever limit the run has. A model which returns a row outside the list is refused on the first build as in every later build, and no table stays.
- **A data test reads the partitions of the run** (difference D62). A uniqueness test over a whole fact would read every month in every hourly run. `make dbt-build` and `make demo` pass no list for the test and read the whole table.
- **A list which is no list stops the build:** a text which is no JSON, a mapping, or one value in place of a list.

### The plan, the record and the watermarks (phase P3)

The DAG `marts_build` gives the materialisation its lists and keeps the proof of each build (`gbmi.warehouse.build`).

6. **One statement builds one partition** (change C67). With a list of two partitions or more, the materialisation replaces the list in the compiled SQL of the model with a list of one partition, once for each distinct partition: the staging table gets one insert for each partition. A model therefore computes the rows of a partition from the rows of the same partition of its input. A model whose SQL does not hold the list is built with one statement.
7. **The task `plan` decides the partitions, and `ops.mart_build` holds each decision.** A day of a news fact is stale when silver holds a newer partition version of the day than the watermark of the partition names, or when the partition has no watermark. One run takes at most 10 stale days, the oldest first. The plan pins the tables of the lake under the pool `silver_writer` and writes one row for each planned partition, with the inputs of the build: the silver version; for a mart which reads the bridge, the match version of entity resolution and the revision of the bridge; and, for an aggregate, the newest build of each fact which the month reads.
8. **The task `record` writes the result and the watermark.** The task reads the rows and the **content digest** of each planned partition from ClickHouse: the digest is the sum of one hash for each row over the business columns, so the order of the rows does not matter. The task writes the result to `ops.mart_build` once, and the copy of the newest build to `ops.mart_watermark`. A run which fails writes no watermark: the next run plans the same partitions again.
9. **An aggregate is replaced by month.** A daily run builds the three news aggregates for every month with data. An hourly run builds the months which hold a day of the run or one of the trailing three days of the clock of the run. A mart which is rebuilt in full has the one partition `all` and a watermark like every other mart.
10. **A partition which three runs planned without a recorded build is set aside** (difference D78, change C61). A plan leaves the partition out and writes a failed check; a run which names a day of the partition builds the partition again.
11. **A measure of a mart is exact.** The mean tone of a mart is a mean of decimal numbers (change C68): two builds from the same inputs then give the same content digest, whatever order the rows of a group arrive in.

## Alternatives considered

| Alternative | Why it was not chosen |
|---|---|
| One statement for every partition of a run (the materialisation until 2026-12-01) | The statement of an aggregate grew with every day of news: 847 MiB for the three months of 34 days, on a host whose ClickHouse may use 1.6 GiB. With one statement for a partition the largest insert is one month, 651 MiB |
| A mean of floats for the tone | A sum of floats depends on the order of the additions in its last digits, and ClickHouse gives the rows of a group no order: two builds from the same inputs had different content digests for the aggregates of October. The check of drill DR1, two builds with one digest, could not hold |
| The adapter's `insert_overwrite` strategy (dbt-clickhouse 1.10.4) | It replaces only the partitions present in the new data. A partition whose rebuild returns no rows keeps its old rows — test T4. In this platform that case is real: a slot that is re-parsed and quarantined, or a correction that removes rows, must empty its partition |
| `delete+insert` | Two non-atomic steps; readers can see a partition half-deleted |
| `append` | Duplicates rows on every rerun |
| Full rebuild with an atomic table exchange for every model | Correct and simple, and still the default for small tables (blueprint §7.6). Too slow for facts that grow by millions of rows a month |

## Consequences

- **Easier:** a rerun of any partition is idempotent and an emptied input empties its partition. The same materialisation serves hourly and daily builds.
- **Harder:** the project owns the Jinja of the materialisation and of the partition macros, which depend on the adapter's internal macros (`get_create_table_as_sql`, `exchange_tables_atomic`). An adapter upgrade has to be checked against the SK3 suite, which is why the `dbt` workflow is set to run that suite on every pull request.
- **Harder since phase P3:** a partition-replaced model has to compute the rows of a partition from the rows of the same partition of its input. A run records nothing when one of its tasks fails, so the count of the set-aside rule rises for every partition of a failed run.
- **Accepted:** a run that fails between building the staging table and replacing the partitions leaves that staging table behind. It does no harm — the next run uses a new name — and removing such tables is planned for phase P4. Replacing several partitions is not atomic as a whole; a rerun repairs a partial replacement.
- **Watch:** the stock strategy stays in the suite as a strict expected failure. If a later adapter release makes T4 pass, the suite fails and this decision is revisited.

## Evidence

`tests/integration/dbt/test_sk3_partition_replace.py`, run against ClickHouse 26.8.46.6 with dbt-core 1.12.7 and dbt-clickhouse 1.10.4 on 2026-11-25, for a model partitioned by day and one partitioned by month:

| Test | `insert_overwrite` | `partition_replace` |
|---|---|---|
| T1 first build | Pass | Pass |
| T2 identical rebuild gives the same count and checksum per partition | Pass | Pass |
| T3 only the requested partition changes | Pass | Pass |
| T4 a partition whose input became empty ends empty | **Fail** | Pass |
| T5 a failed replace leaves the target unchanged | Not run | Pass |
| T6 a full refresh equals the incremental result | Not run | Pass |

Details are in `docs/reports/p0-spikes.md`, section SK3.

The rules of 2026-12-01 have eleven more tests in the same file, each for both grains, run against ClickHouse 26.8.51.4 with the same versions of dbt on 2026-12-01:

| Test | Result |
|---|---|
| A first build with a list holds the listed partitions only; the next run completes the table | Pass |
| A first build with an empty list creates an empty table | Pass |
| A first build with a list and `--full-refresh` builds every partition | Pass |
| A first build of a model which ignores the list is refused, and no table stays | Pass |
| The entry of a model in `model_partitions` comes before the variable `partitions` | Pass |
| A model without an entry takes the variable `partitions`; without both, the run fails | Pass (two tests) |
| The mapping may arrive as a JSON text | Pass |
| An entry which is no list stops the build | Pass |
| Two models take two different lists in one dbt run | Pass |
| A data test reads the partitions of the run, and the whole table without a list | Pass |

On the working stack of the laptop, with 33 days in the lake (3,165,932 rows in `gdelt_gkg_doc`, 7,195,836 rows in `gdelt_gkg_org`), the first build of `fct_news_document` and of `fct_news_org_mention` with a list of one day read the rows of the one day of each lake table and created tables with the one partition (`docs/reports/p3-entity-resolution-and-mvp.md`, section WP-06).

### Phase P3 on the laptop

The plan, the record and the drills, from the P3 status report (`docs/reports/p3-entity-resolution-and-mvp.md`, sections WP-09, WP-10, WP-12 and WP-13):

| What | Result |
|---|---|
| One statement for a partition (change C67), tests of the dbt test project | Two partitions are two inserts for both grains; a first build with a list has one insert for each partition; a partition which a list names twice is built once |
| The same change, measured on the working stack with 34 days and the memory values of the host | The largest insert falls from 847 MiB (three months of an aggregate) to 651 MiB (one month); an insert of `fct_news_org_mention` from 907 to 936 MiB for ten days to 178 MiB for one day |
| Equal content after the change | 25 of 28 partitions which earlier runs had built from the same inputs keep their content digest; the three aggregates of October differed, which led to change C68 |
| The decimal mean (change C68) | Over the same 200,000 rows in two orders the means are equal, and the means of the floats are not. A build with 12 threads and a build with 2 threads give equal content digests for the six partitions of the aggregates |
| Drill DR2, mart half | A dbt process is killed before the swap and after the swap of a partition. In both cases the next run plans the day by itself and ends with the rows and the content digest of an undisturbed build (21 checks) |
| Drill DR8, mart half | Two runs which name one day give equal rows and equal content digests for the six partitions of the day: on the recorded day of the demo, and on the real day 2026-11-04 (22 checks) |
| Drill DR1 for two days on the working stack | After the phases `marts` and `rebuild`, each of the 8 partitions has two comparable builds with one content digest |
| The rules of the plan | 25 unit tests without a database: the mode of a run, the stale rule, the limit of days, the months of the aggregates and the set-aside rule; ledger tests of the plan and of the record against PostgreSQL |

### Phase P3 on the AWS host

The runs by schedule and drill DR1 on the host, from the P3 status report (`docs/reports/p3-entity-resolution-and-mvp.md`, section WP-15), with the raw results under `benchmarks/p3_host/results/`:

| What | Result |
|---|---|
| A first build with a list on real data | The first run of `marts_build` on the host created the two news facts from a list of seven days, 2026-11-27 to 2026-12-03: `ops.mart_build` records the seven days for the run and no other day |
| The hourly runs by schedule | Seven hourly runs by schedule on 2026-12-03, each with success. For each run the days which `ops.mart_build` records equal the days of the plan: ten days in each of two runs after a backfill (284 and 328 seconds), one day in four runs (261 to 287 seconds), and no day in one run, which replaced no partition of a fact |
| The daily run by schedule | The daily run of 07:00 UTC on 2026-12-03 built four days of the two facts, the dimensions, the SEC marts and three months of the three aggregates in 526 seconds |
| Drill DR1, the second build | The phase `assert` compared 72 partitions of the 32 days: 64 day partitions of the two facts, the two months of the events mart and six months of the three aggregates. The two newest builds of each partition read the same inputs and have the same number of rows and the same content digest. Three stops of the host fell into the phase `rebuild`: the cut runs ended after the start, and the partitions of 20 days have three builds with one content digest |
| The memory of the builds | A run with ten days took 278 to 328 seconds. ClickHouse works at its limit of 2,000 MiB during such runs: in 21 minutes with three runs the kernel took memory back 4,339 times and ended no process |

## Status

**Accepted** on 2026-12-03. The record started as the draft that blueprint §16.4 asks for when a spike takes its fallback. The materialisation is decided on the evidence above. The lists for each model and the first build with a list are implemented and tested since 2026-12-01; the plan, the record, the watermarks and the builds of the aggregates since 2026-12-02 (blueprint §7.7, items 2, 5 and 7). The last piece of evidence came with drill DR1 on the AWS host: the second build of every partition of the 32 days, with one content digest for each pair of builds (week 4 plan, WP-15). The stock strategy `insert_overwrite` stays in the test suite as a strict expected failure (Consequences).
