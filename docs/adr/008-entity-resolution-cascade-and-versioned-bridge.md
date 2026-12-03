# ADR-008 — Entity resolution: a cascade of fixed rules, a versioned bridge and an advisory gate

| | |
|---|---|
| **Date** | 2026-12-02; the evidence of the AWS host added on 2026-12-03 |
| **Status** | **Accepted for version 1, with an advisory gate until P6**, on 2026-12-03: decided and measured on the laptop on 2026-12-02, and run by schedule on the AWS host since 2026-12-03 |
| **Sources** | Blueprint §3.4, §4.4, §5.6, §7.4 and §8.8; week 4 plan §3.3, differences D56, D58, D63, D64, D70 and D72, changes C29, C55, C56 and C65; findings F16 and F21 of the week 4 plan |
| **Related** | The runbooks `docs/runbooks/review-round-and-match-version.md` and `docs/runbooks/backfill-days-on-the-host.md`; the contracts `docs/contracts/ref_company_alias.yaml` and `docs/contracts/er_org_match.yaml`; the labelling rules in `config/labelling/README.md`; ADR-006 (partition replacement) |

## Context

The news of the platform comes from the GDELT Global Knowledge Graph. GDELT names the organisations of an article as strings: lower-case names as GDELT extracted the names, without an identifier. One day holds about 63,000 distinct strings, and 30 days hold about 817,000. Most strings name no company of the platform: public bodies, places, sports teams, common words and pieces of sentences.

The companies of the platform are the **universe**: the 7,988 companies of the SEC snapshot, each with a CIK, a name and former names. 50 of the companies are the watchlist. The dashboards show the news of a company and of an industry (use cases UC-1 and UC-2), so each string needs an answer to one question: which company of the universe does the string name, if any.

Four forces shape the answer.

- **A wrong link is worse than a missing link.** A wrong link puts the news of another organisation on the page of a company. The blueprint ranks precision before recall (§13).
- **A build has to be repeatable.** A mart partition which is built twice from the same inputs has to hold the same rows (ADR-006). The answer for a string therefore cannot depend on the moment of the run.
- **A decision has to be explainable and reviewable.** A reader of a dashboard can ask why a string belongs to a company, and a wrong decision needs a way to be corrected which leaves a record.
- **The means are small.** The host has 2 vCPUs and 7.8 GiB of memory for the whole stack, and the gold set has 400 labelled strings.

Four points need a decision: how a string is matched to a company; when a match counts without a review; how decisions are versioned and reach the marts; and what the measurement on the gold set may decide.

## Decision

**1. One decision for each string, by a cascade of four stages in a fixed order** (`gbmi.er.cascade`).

| Stage | Rule | Decision |
|---|---|---|
| 1. Negative list | The string stands in the curated seed `er_negative_list.csv` | `rejected_negative` |
| 2. Override | The seed `er_override.csv` holds a review decision for the string; the latest row of a string wins | `accepted_override` or `rejected_override` |
| 3. Equal alias | The string equals an alias of the dictionary: first in its normal form, and only when no alias equals the normal form, in its base form (the name without the words of a legal form) | `auto_accept` when the alias is not ambiguous; `needs_review` otherwise |
| 4. Fuzzy | The best of at most 10 candidates has a score at the review threshold (92) or above | `needs_review`; `unmatched` below the threshold |

The fuzzy stage never accepts: a candidate of the fuzzy stage is a proposal for a review. The cascade is a set of pure functions: the same inputs give the same decision.

**2. The aliases are a promoted snapshot.** `gbmi er build-aliases` builds the silver table `ref_company_alias` from the newest SEC snapshot, the former names and the curated seed `er_curated_alias.csv`: the name, the base form of the name, the former name, the base form of the former name, and the curated alias. Matching reads the promoted snapshot only, and a snapshot is promoted on purpose: a daily change of the SEC data changes no decision by itself (difference D72).

**3. An alias is ambiguous for one of five reasons, and an ambiguous alias is never accepted without a review** (difference D56, stricter than the blueprint): more than one company of the snapshot holds the alias; the alias stands on the curated seed `er_ambiguous_alias.csv`; the alias is a base form of one word and is no curated alias; the alias comes from a former name; the curated seed marks the alias. In effect, a full SEC name is accepted when one company holds the name, a base form when one company holds the form and the form has two words or more, and a one-word name only through the curated seed.

**4. A brand or a subsidiary is an alias only through the curated seed.** A row names the owner, and its note names a public page which states the owner and the day of the reading. A name enters the seed when the first gold sheet or the profile of the open side shows the name.

**5. The match version names the inputs of the decisions.** The version is the letter `m` and 12 hexadecimal characters of a hash over the promoted alias snapshot, the negative list, the ambiguity list, the decisions in force of the override seed, the review threshold and three version constants of the code. The Git commit is no part of the hash (difference D58). The registry `ops.er_match_version` holds each version with its inputs and a state; one version is published. A run whose inputs equal a retired version publishes the retired version again.

**6. Decisions live in the lake, and the marts read a bridge.** The decision table `er_org_match` holds one row for each string and match version: the decision, the method, the alias, the score and up to three candidates as evidence. The mart `bridge_org_company` holds one row for each accepted string of the published version. A news aggregate joins the mentions to the bridge, and each recorded build of a news aggregate names the match version and the revision of the bridge among its inputs.

**7. A review round corrects decisions through the override seed.** `gbmi er export-queue` writes the strings with the most mentions which wait for a review or have no match; `gbmi er import-decisions` checks a filled file and appends the decisions to the seed; the change reaches a stack through a pull request. No review decision is copied into the gold set.

**8. The gold set measures, and in version 1 the measurement advises.** The gold set v1 has 400 labelled strings in two halves: the tuning half and the held-out half. `gbmi er evaluate` computes three variants for each half: `automatic` (the overrides are off), `without_lists` (the two curated lists are off too) and `effective`. The number of the gate is the variant `automatic`, so a review round cannot raise the number (difference D70). A full run refuses a publication when the precision on the tuning half is below 0.80 on 20 accepted strings or more. The gate of the blueprint on the held-out half (§3.4) is advisory until the gold set of phase P6: the gate asks for 150 accepted strings, and the held-out half holds 116 strings which name a company of the universe (difference D63).

**9. The strings have two sides.** A string whose identifier ends with 0 to 7 is on the open side: the profile and the tuning read the open side, and a curated list takes a string only from the open side or from the first gold sheet. The second sheet of the gold set is drawn from the other side, without the strings of the first sheet. The errors of the held-out half are counted and not read one by one.

**10. A run is bounded.** An incremental run reads at most 48 units of `gdelt_gkg_org` and stops taking units at 250,000 new strings. A full run of a new match version writes the decisions in blocks of 200,000 rows (change C55). One bound is missing: a run on the published version replaces the decisions of its UTC date as one unit and holds the unit in memory. After a backfill, the unit of one date holds every new string of the back-filled days (Consequences).

## Alternatives considered

| Alternative | Why it lost |
|---|---|
| The fuzzy stage accepts a candidate above a threshold | Without a guard, the one word "apple" scores 100 against "apple hospitality reit" in both directions (finding F16). Even with the length guard, a high score is no proof that a string names the company: precision comes first, so every fuzzy candidate waits for a review |
| The rule of the blueprint for an equal alias: accept unless several companies share the alias | A one-word name such as "Target", "Express" or "Shell" is often a common word, and a former name can belong to another organisation today. The stricter rule costs recall, which the evidence below states |
| A score for every pair of a string and an alias | One day has 63,307 distinct strings, and the dictionary has 26,596 aliases. Blocking in DuckDB (the same first word, or the rarest character 3-grams of the string) leaves at most 10 candidates for a string: 30 days of strings are decided in 50 seconds |
| A matcher which is trained on labelled pairs | 400 labelled strings from one source are too few to train and to test a matcher, and a decision of such a matcher has no rule which a review can read. The cascade stays the baseline against which a later matcher is measured |
| The Git commit as a part of the match version | A deployment which changes no rule would decide every string again and would rebuild every news aggregate |
| A scheduled build and promotion of the alias snapshot | A new name or a new former name of the SEC data would change decisions without a review of the counts of the snapshot |
| The overrides inside the number of the gate | The review decisions and the gold labels come from one source: with the overrides the number rises, and the rise is no second measurement |
| A binding gate in phase P3 | The held-out half cannot reach the 150 accepted strings of the gate. A gate which cannot pass would block every publication; a gate which is quietly lowered would promise more than the labels can carry |
| One whole match version in the memory of a run | The first full run held 2,425 MiB in one process, more than a task of the host may use, and the number grows with every day of news |

## Consequences

- **Easier.** Every decision has a reason which a row shows: the method, the alias, the score and the candidates. A full run is cheap: 887,506 strings in 102 seconds on the laptop. Equal inputs give an equal match version, so a second build of a mart partition reads the same bridge and gives the same content digest.
- **Harder.** A one-word name and a former name wait for a review unless a curated alias names the string, and 14,942 strings wait after the first review round. Brands and subsidiaries need curation, one row for each name. A new match version makes every news aggregate stale, and the daily run rebuilds every month with data.
- **Given up.** Recall. After the first review round, 12.8% of the mentions and 19.6% of the documents of 34 days link to a company. The platform shows the news which names a company by a name the dictionary knows, and no more.
- **A limit of the source which the decision does not remove.** An article names a news agency also when the agency is the source of the article. After the review round accepted the name of the news agency of Thomson Reuters, the documents of the company rose from 257 to 58,775: the counts of a company do not separate an article about the company from an article of the agency.
- **A limit which the host showed.** The decisions of one UTC date are one unit of the decision table, and a run replaces the unit as a whole. In a routine hour the unit is small: a run which added 1,297 strings needed 381 MiB in its process. After the backfill of drill DR1, the runs of one date decided 770,597 strings, and the largest run held 2,332 MiB in its process (`docs/reports/p3-entity-resolution-and-mvp.md`, section WP-15). The backfill runbook lifts the memory limit of the scheduler container for the catch-up. A unit to which a run can append is an open item of phase P4.
- **A limit of the measurement.** Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3. A label, a list row and a decision can share an error, and the variant `effective` is no second measurement from another source. The precision below is the precision on the gold sample: the strata have different sampling rates, so the number describes the sample and not every string of the news.

## Evidence

Every number stands in the P3 status report (`docs/reports/p3-entity-resolution-and-mvp.md`), with the raw results under `benchmarks/`. The first table comes from the working stack of the laptop (sections WP-03, WP-04, WP-05 and WP-12), the second table from the AWS host (sections WP-14 and WP-15).

| What | Result |
|---|---|
| The promoted alias snapshot (`a20261128c782b1`) | 26,596 aliases for 7,988 companies; 13,190 aliases are ambiguous: 11,552 from a former name, 2,503 of one word, 114 shared by companies, 3 marked in the seed |
| The curated seeds | 303 rows of the negative list, 11 of the ambiguity list, 70 curated aliases: 56 short names, 8 brands and 6 subsidiaries |
| The fuzzy stage on 30 days | 817,447 distinct strings in 49.6 seconds, with a peak of 1,291 MiB in the process |
| The first full run (version `m9214e8aafdff`, 33 days) | 872,215 strings, each with one decision: 5,631 `auto_accept`, 15,039 `needs_review`, 303 `rejected_negative`, 851,242 `unmatched`; 69.7 seconds |
| Bounded memory (change C55) | The full run in blocks peaks at 1,522 MiB in place of 2,425 MiB; the full run after the review round at 1,279 MiB |
| The first evaluation, variant `automatic` | Tuning half: 19 accepted, 19 correct, precision 1.000 (0.832 to 1.000), recall 0.760. Held-out half: 79 accepted, 79 correct, precision 1.000 (0.954 to 1.000), recall 0.681 |
| The two curated lists | Without the two lists, the accepted strings and the errors of both halves stay the same: the lists carry no accepted string of the gold sample |
| The cost of the stricter rule in recall | On the held-out half the cascade accepts 77 of the 94 universe strings of the stratum `alias_equal`, 1 of 15 of `short_name`, 1 of 5 of `high_volume` and 0 of 2 of `random` |
| The first review round (300 entries, change C65) | 129 accepted and 171 rejected. The bridge grows from 5,643 to 5,772 strings; the mentions with an accepted string from 743,017 to 946,528 of 7,368,262; 49 of the 50 watchlist companies have a matched mention |
| The second evaluation (version `mb7d84d1970e6`) | `automatic`: unchanged. `effective`: recall 0.880 on the tuning half and 0.845 on the held-out half, with no error against the gold labels |
| A returned input | A run which returned to the threshold 92 published the retired version again and decided no string a second time |
| Tests | The unit tests of `gbmi.er` (coverage 95%), the ledger tests of the run and of the review, and the end-to-end modules of the demo for the run of entity resolution, for the news marts with the bridge, and for the review round trip |

### On the AWS host

| What | Result |
|---|---|
| The first match version of the host (`ma5f18dfa2d7f`, 2026-12-03) | The alias snapshot `a20261202b1eac7` holds 26,498 aliases of 7,965 companies. The first run decided 209,791 strings of seven days of news in 65 seconds, each with one decision: 1,544 `auto_accept`, 125 `accepted_override`, 171 `rejected_override`, 270 `rejected_negative`, 2,652 `needs_review` and 205,029 `unmatched` |
| The override rows of the first review round | 125 of the 129 accepted strings and all 171 rejected strings occur in the seven days of news of the host |
| The runs by schedule | Seven scheduled runs in a row with success on 2026-12-03, six hourly runs and the daily run of 05:00 UTC; a run took 17 to 250 seconds |
| The check of the decisions (`gbmi er status --check`) | With 39 days of news on 2026-12-03: 980,388 distinct strings in the units which the newest publication has read, each with exactly one decision; none without a decision, none with two, no unit unread |
| The evaluation by schedule (the daily run of 05:00 UTC on 2026-12-03) | The six rows equal the rows of the laptop after the review round in every count, also by stratum and by alias type. `automatic`: 19 of 19 accepted strings correct on the tuning half and 79 of 79 on the held-out half (precision 1.000, 0.954 to 1.000; recall 0.681). `effective`: recall 0.880 and 0.845 |
| The catch-up after the backfill of drill DR1 | Four runs decided the 765,805 new strings of the 32 back-filled days, 51 to 97 seconds for a run. The largest run needed 2,332 MiB in its process, and the scheduler container held at most 3,410 MiB under a limit which was lifted to 4,500 MiB |
| The bridge and the watchlist | The bridge holds 5,898 strings of 4,200 companies. 12.8% of the mentions and 19.5% of the documents carry an accepted string, and 49 of the 50 watchlist companies have a matched mention |

Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.

## Status

**Accepted for version 1, with an advisory gate until P6**, on 2026-12-03. The decision holds for version 1 of entity resolution, and the evidence of the AWS host is in the record. Three points are open and have a phase:

- a unit of the decision table to which a run can append, so the memory of a catch-up after a backfill is bounded, in phase P4;
- a review of the gold labels, and the gold set of 800 strings with a labelling from a second source, in phase P6: only then can the gate bind;
- a matcher which accepts more than an equal alias, measured against the cascade on the larger gold set.
