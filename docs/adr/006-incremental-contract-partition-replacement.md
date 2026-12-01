# ADR-006 — Incremental contract: partition replacement

| | |
|---|---|
| **Date** | 2026-11-25; changed on 2026-12-01 (one list for each model, and the first build with a list) |
| **Status** | **Provisional** (draft) — the materialisation is decided and tested; watermarks and rebuilt aggregates are added in phase P3 |
| **Sources** | Blueprint §5.6, §7.7; week 1 plan WP-08; week 4 plan §3.3 (differences D62 and D77) |
| **Related** | TD-08 (blueprint §6.2); risk R2 |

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

## Alternatives considered

| Alternative | Why it was not chosen |
|---|---|
| The adapter's `insert_overwrite` strategy (dbt-clickhouse 1.10.4) | It replaces only the partitions present in the new data. A partition whose rebuild returns no rows keeps its old rows — test T4. In this platform that case is real: a slot that is re-parsed and quarantined, or a correction that removes rows, must empty its partition |
| `delete+insert` | Two non-atomic steps; readers can see a partition half-deleted |
| `append` | Duplicates rows on every rerun |
| Full rebuild with an atomic table exchange for every model | Correct and simple, and still the default for small tables (blueprint §7.6). Too slow for facts that grow by millions of rows a month |

## Consequences

- **Easier:** a rerun of any partition is idempotent and an emptied input empties its partition. The same materialisation serves hourly and daily builds.
- **Harder:** the project owns about 150 lines of Jinja that depend on the adapter's internal macros (`get_create_table_as_sql`, `exchange_tables_atomic`). An adapter upgrade has to be checked against the SK3 suite, which is why the `dbt` workflow is set to run that suite on every pull request.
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

## Status

**Provisional.** This is the draft that blueprint §16.4 asks for when a spike takes its fallback. The materialisation is decided on the evidence above. The record becomes *accepted* in phase P3, when the watermark table and the rule for aggregates that are rebuilt in full (blueprint §7.7, items 2, 5 and 7) are implemented and tested. The lists for each model and the first build with a list are implemented and tested since 2026-12-01; the watermarks and the aggregates follow in the same phase.
