# Runbook: a review round, and a new match version of entity resolution

| | |
|---|---|
| **Pipeline** | PL-6, the DAG `er_resolve` and the commands `gbmi er …` (blueprint §8.8; week 4 plan §3.3) |
| **Written** | 2026-12-02, phase P3, work package WP-16 |
| **Proved by** | `tests/e2e/test_review_round_trip.py` (one round on the demo stack), `tests/unit/test_er_review.py`, `tests/ledger/test_er_review.py`, `tests/unit/test_er_seed_files.py`, and the first review round on the working stack (P3 status report, section WP-12) |

Entity resolution gives each organisation string of the news one **decision**: `auto_accept`, `accepted_override`, `rejected_negative`, `rejected_override`, `needs_review` or `unmatched`. Only the first two link a string to a company: the mart `bridge_org_company` holds one row for each accepted string. The words of the runbook:

- The **match version** names the inputs of the decisions: a text of 13 characters, the letter `m` and 12 hexadecimal characters of a hash over the promoted alias snapshot, the negative list, the ambiguity list, the decisions in force of the override seed, the review threshold and three version constants of the code. One match version is published at a time. Equal inputs give an equal match version.
- A **publication** is one run of `er_resolve` which wrote decisions: one row of `ops.er_publication`, with the **revision of the bridge**, which rises with each publication.
- A **review round** turns strings which wait into decisions: two exported files, three filled columns, an import into the seed `dbt/seeds/er_override.csv`, and a pull request.
- The **cascade** decides in a fixed order: a string of the negative list is rejected; a string with an override takes the decision of the override; a string which equals an alias is accepted when the alias is not ambiguous, and waits for a review otherwise; every other string goes through the fuzzy stage, which accepts nothing without a review.

Every command of the runbook runs in the repository folder. `make toolbox CMD="…"` runs a `gbmi` command inside the stack, and `make psql SQL="…"` runs one SQL statement on the operational database. Both commands act on the working stack; add `STACK=gbmi-demo` for the demo stack.

**Limits of a review round.** The entries of a round are decided in one pass from the exported file. The decisions are not checked a second time, and the decisions come from the same source as the gold labels. Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3. The evaluation variant `automatic` runs without the overrides, so a review round cannot raise the number of the gate.

## Symptom

One of the following is true.

- Strings with many mentions wait for a review: the column `review_queue` of the question "Health: entity resolution, the published match version" of the pipeline health dashboard, or `needs_review` in the answer of `gbmi er status`.
- A company of the watchlist shows no news, and articles name the company.
- A company shows news of another organisation.
- A pull request changed a seed of entity resolution, and a stack still shows the match version of before.
- A run of `er_resolve` failed.

## Detection

```bash
# The promoted alias snapshot, the published match version and the newest publication with
# the counts by decision. The option --check also reads the lake: the strings of the news
# without a decision and with two decisions, and the units which no run has read.
make toolbox CMD="gbmi er status --check"

# Every match version with its state: building, published or retired.
make psql SQL="SELECT match_version, state, alias_snapshot_id, review_threshold, er_logic_version, created_at, published_at, retired_at FROM ops.er_match_version ORDER BY created_at"

# The five newest publications.
make psql SQL="SELECT publication_id, match_version, bridge_revision, run_kind, strings_added, auto_accept, accepted_override, rejected_negative, rejected_override, needs_review, unmatched, published_at FROM ops.er_publication ORDER BY publication_id DESC LIMIT 5"

# The newest evaluation of each match version: three variants for each half of the gold set.
make psql SQL="SELECT match_version, variant, half, gold_strings, accepted, correct, precision_observed, precision_low, recall, review_queue_rate, verdict, evaluated_at FROM ops.er_eval_run WHERE evaluation_id IN (SELECT max(evaluation_id) FROM ops.er_eval_run GROUP BY match_version) ORDER BY evaluated_at, variant, half"

# The failed runs of the last two days, with the error.
make psql SQL="SELECT started_at, entry_point, run_id, left(error, 300) AS error FROM ops.pipeline_run WHERE status = 'failed' AND entry_point LIKE 'er.%' AND started_at > now() - interval '2 days' ORDER BY started_at"
```

## Diagnosis

Each finding has one kind of change. Every change is a row of a seed file in `dbt/seeds/` and reaches a stack through a pull request.

| Finding | Change | What the change does |
|---|---|---|
| A string of a queue file names one company of the universe | `accept` with the CIK of the company in the queue file (recovery A) | The string gets the decision `accepted_override` and a row of the bridge |
| A string of a queue file names no company of the universe | `reject` in the queue file (recovery A) | The string gets the decision `rejected_override` and leaves the queue |
| A string which the cascade accepted names another organisation | A file with one row for the string and `reject`, imported like a queue file (recovery A, from step 3). When several organisations carry the name of the alias: one row of `er_ambiguous_alias.csv` | The override rejects the one string. The row of the ambiguity list sends every string which equals the alias to the review |
| A string is no name of an organisation: a common word, or a piece of a sentence | One row of `er_negative_list.csv` | The string gets the decision `rejected_negative`. The negative list comes first in the cascade: an override cannot accept the string afterwards |
| A short name, a brand or a subsidiary of a company is missing as an alias | One row of `er_curated_alias.csv`, and a new alias snapshot (recovery B) | Every string which equals the alias is accepted, unless the row marks the alias as ambiguous |
| A rule decides wrongly: the threshold, the normal form or a stage of the cascade | A change of the code which raises `ER_LOGIC_VERSION`, with the measurements of the evaluation | Not a part of the runbook: a pull request with tests |
| A run of `er_resolve` failed with `AuditError` or `ResolveError` | A check before the commit failed: a string with two decisions, or an accepted CIK outside the promoted alias snapshot. Nothing was committed | Read the problem in `ops.dq_result`. An override which names a company outside the snapshot is left out by the cascade and counted; the other causes are defects of the code |

## Recovery steps

### A. A review round

1. **Export.** The export reads the mentions and the titles from the marts, so a mart build comes first. The command writes two files: the strings which wait for a review, and half as many strings without a match, each with the most mentions in the 30 days up to the day of `--as-of`.

   ```bash
   make toolbox CMD="gbmi er export-queue --top 200 --as-of 2026-11-27 --out data/tmp/review-round"
   ```

   The answer names the two files. A file name holds the kind of the file, the day and the match version, for example `review_queue_2026-11-27_m9214e8aafdff.csv`. On the host the run of `er_resolve` at 05:00 UTC writes the two files each day to the prefix `artifacts/er/` of the ops bucket.

2. **Decide.** A row shows the string, the decision of the cascade, the candidate company with its CIK and its name, the score, the mentions, the documents and five titles. The review fills three columns for each string which gets a decision: `review_decision` with `accept` or `reject`, `review_cik` with the CIK of an accepted string, and `note` with one line of reason. A row without a decision is no part of the import. The rules for a label in `config/labelling/README.md` (section "How to label") hold for a decision too: `accept` only when the titles show that the string names the one company.

3. **Import.** The command checks the file and appends the decisions to `dbt/seeds/er_override.csv` of the checkout. One bad row stops the import, and the seed stays as the seed was; the message names each bad line.

   ```bash
   make toolbox CMD="gbmi er import-decisions data/tmp/review-round/review_queue_2026-11-27_m9214e8aafdff.csv --reviewed-on 2026-12-02"
   ```

   | Message of the import | Meaning |
   |---|---|
   | `the decision is accept or reject, not …` | Another word stands in `review_decision` |
   | `an accepted string names a CIK, digits only`, `a rejected string names no CIK`, `a CIK without a decision` | The two columns do not fit together |
   | `… is not a string in the normal form` | The column `org_string_norm` was changed. The column is the key of a decision and stays as exported |
   | `… has more than one decision` | One string has two rows with a decision in the file |
   | `… has no decision in the published match version` | The file belongs to another stack, or the string is new since the export |
   | `the CIK … is no company of the promoted alias snapshot` | The company is outside the universe of the snapshot |

4. **Pull request.** The pull request holds the new rows of `er_override.csv` and the two filled files as the record of the round. `tests/unit/test_er_seed_files.py` reads the seed: every row names its file, a file decides a string once, and no row decides a string of the negative list. An older decision of a string stays in the seed as history, and the latest row of a string is the decision in force.

5. **The new match version.** The decisions in force are an input of the match version, so the next run of `er_resolve` finds a new match version: the run decides every string again, evaluates the version on the gold set, publishes the version and retires the version of before.

   - On the laptop, after the merge, with the files of `main`: `make toolbox CMD="gbmi er resolve"`, or one run of the DAG `er_resolve`.
   - On the host the seeds are a part of the image: the new match version comes with the deployment of the merge commit (runbook [deploy and roll back](deploy-and-roll-back.md)), in the first run of `er_resolve` after the deployment.

6. **The marts.** Every run of `marts_build` builds `bridge_org_company` again. An hourly run builds the aggregates of each month which holds a day of the run or one of the three days before the run; the daily run builds the aggregates of every month with data. So the news of an accepted string reaches every month with the next daily run, or with one run by hand in the mode `daily` (runbook [a mart build failed](mart-build-failed-or-stale.md), recovery A).

### B. A new alias, and a new alias snapshot

A row of `er_curated_alias.csv` takes effect only in a new alias snapshot, and matching reads the promoted snapshot only. After the merge of the row, start one run of `er_resolve` with the parameter `promote_aliases`: the run builds and promotes a snapshot from the newest SEC snapshot and from the seed, and then finds a new match version.

```bash
# On the laptop.
docker compose --project-name gbmi --project-directory . --env-file .env -f compose/compose.yaml exec airflow-scheduler \
  airflow dags trigger er_resolve --conf '{"promote_aliases": true}'

# On the host (make host-shell), after the deployment of the merge commit.
sudo docker exec gbmi-airflow-scheduler-1 airflow dags trigger er_resolve --conf '{"promote_aliases": true}'
```

A new snapshot also takes every change of the SEC data since the snapshot of before: new names, and names which became former names. Read the counts of the new snapshot in `gbmi er status` before the next step.

### C. Take a decision back

Two ways lead back.

- **One string.** Append a row with the other decision for the string, through a file with one row and recovery A from step 3. The latest row wins.
- **A whole round.** Revert the commit of the round. The inputs then equal the inputs of the match version of before: the run publishes the retired version again and decides only the strings which that version does not hold.

## Verification

- `gbmi er status --check` names the new match version. `strings_without_a_decision` and `strings_with_two_decisions` are 0, and `units_not_read_yet` falls to 0 with the next runs.
- The counts `accepted_override` and `rejected_override` of the newest publication equal the decisions in force of the seed whose strings occur in the news of the stack.
- `ops.er_eval_run` holds six rows for the new match version. The rows of the variant `automatic` equal the rows of the version of before when only the override seed changed.
- The rows of `marts.bridge_org_company` equal `auto_accept` plus `accepted_override` of the newest publication.
- The next scheduled runs of `er_resolve` and of `marts_build` end with success.

## Prevention

- A seed changes through a pull request only, and the unit tests read every seed file.
- A full run needs time and memory. On the laptop the full run after the first review round decided 887,506 strings: the task `resolve` took 102 seconds, with a peak of 1,279 MiB in the process (P3 status report, section WP-12). A run takes the pool `silver_writer`, so no mart plan pins the lake while the decisions change.
- On the host the scheduler container has a limit of 2,400 MiB, and a full run of the size above needs about 2,100 MiB in the container (P3 host measurement report). After a full run, read `peak_memory_mib` in the result of the task `resolve` and the counters of the container (`benchmarks/p2_host/container_counters.py`). When the kernel ended the task for memory (`out_of_memory_kills` above 0), stop Metabase, lift the limit of the scheduler container as the runbook [backfill of days on the host](backfill-days-on-the-host.md) does (Recovery steps, "The limit of the scheduler container"), and let the next run of `er_resolve` decide the strings.
- The match version has no part which follows the Git commit: a deployment which changes no input decides no string again.
- An override is the last resort for one string. A name which many strings share belongs into the curated aliases or onto one of the two lists, where one row decides every string of the name.
