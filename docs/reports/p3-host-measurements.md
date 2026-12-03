# P3 host measurements

| | |
|---|---|
| **Phase** | P3, week 4, work package WP-14 (week 4 plan §3.3 "Memory on the host", changes C42, C43 and C69; exit-gate row 13) |
| **Measured** | 2026-12-03 from 02:05 to 04:00 UTC, on the AWS host: a `t4g.large` spot instance in `us-east-1d` with 2 vCPUs, 7,808 MiB of memory and 2 GiB of swap |
| **Later readings** | 2026-12-03 from 16:00 to 21:50 UTC, during and after drill DR1, with 39 days of news: the section "The final limits beside the readings with 39 days" |
| **Release** | `0e423ed`, deployed on 2026-12-03 at 02:09 UTC (deployment 1 of the week). ClickHouse 26.8.51.4, Airflow 3.4.0, Metabase v0.65.7.4 |
| **Data of the host** | The GDELT days from 2026-11-27 on, seven days with the current day; the SEC data of 7,965 companies and of the 50 watchlist companies |
| **Raw results** | `benchmarks/p3_host/results/`; the last section lists each file |

The report answers one question of the week 4 plan: do the services of the MVP fit the host, and which memory limits does the last deployment of the week set. A **limit** is the memory limit of a container. The **memory of the processes** of a container is its anonymous memory; the **page cache** is the memory of the files which the container read or wrote, and the kernel takes the page cache back when memory is short. A container is **at its limit** when the kernel had to take memory back because the total reached the limit; the counter of the control group counts each time.

## The answer in short

1. **The stack of the MVP fits the host.** With Metabase running, the host had 3.8 to 4.2 GiB of memory available. No process was ended by the kernel. The host moved 50 MiB to its swap file in the minutes in which Metabase sat at its limit beside a mart build and the downloads of a backfill.
2. **The scheduler container needs 2,180 MiB at its highest point**, in the first full run of `er_resolve`. The final limit is 2,400 MiB. The catch-up of `er_resolve` after a backfill needs more, 3,410 MiB after drill DR1, and runs under a lifted limit.
3. **The full load of the SEC facts in groups needs 1,078 MiB in its process**, against 1,883 MiB for the load in one commit in phase P2. The group size stays 10.
4. **Metabase keeps its heap of 640 MiB and its limit of 1,300 MiB.** With a heap of 512 MiB the processes of Metabase held 1,054 to 1,096 MiB, and the check of the dashboards and every question passed. The export of a dashboard as a PDF file then ended with a fatal error of the Java runtime: the heap was full. With 640 MiB the three PDF files were written, and the container sits at its limit of 1,300 MiB while Metabase works.
5. **The DAG processor needs more than 500 MiB.** The container reached its limit 484 times in the first 39 minutes of the release. Under a lifted limit of 800 MiB its highest total was 513 MiB in the first hour and 601 MiB during drill DR1. The final limit is 600 MiB, and the API server, which peaked at 397 MiB, gives the memory: its limit falls from 700 to 500 MiB. On trial at 600 MiB the container reaches the limit for moments, in which the kernel takes back page cache; no memory of a process moved to the swap file.
6. **The first runs used the CPU credits faster than the host earns them:** 66 credits in 45 minutes, against 27 earned. The balance fell from 864 to 825 credits. In the 50 minutes which followed, with one hourly run of each DAG and Metabase, the host used 27 credits and earned 30. Drill DR1 used more than the host earned; a night of routine hours is read for the close-out.

## Deployment 1

| | |
|---|---|
| Approved and started | 2026-12-03 02:05:21 UTC |
| Ended | 02:09:38 UTC, after 4 minutes 17 seconds on the host |
| Migration files | 0006, 0007 and 0008 applied; `gbmi db status` lists eight applied files |
| Smoke test | 23 of 23 checks passed: among them "the host runs no triggerer", the tracer DAG on one live hour, and the pause state of `marts_build`, which the smoke test gives back |
| After the deployment | Five running containers with the image of the release, no container of the triggerer, nine DAGs without an import error. `er_resolve` was paused, as every new DAG is; `marts_build` was paused before the deployment and stayed paused |
| Before the deployment | A copy of the operational database in the ops bucket (`backups/gbmi-2026-12-03-before-deployment-1.dump`, 1,320,549 bytes): the deployment cannot be taken back (change C46). The events mart of the host had the columns and the keys of the new contract (change C34), so no table was renamed |

The limits which deployment 1 set, read with `docker inspect`: API server 700 MiB, DAG processor 500 MiB, scheduler 3,000 MiB, ClickHouse 2,000 MiB, PostgreSQL 400 MiB. The five limits add up to 6,600 MiB. With Metabase at 1,300 MiB the sum is 7,900 MiB during the measurement, above the 7,200 MiB of the rule: the exception of change C43.

## The first runs

| Run | Start (UTC) | Seconds | Result |
|---|---|---:|---|
| `er_resolve`, by hand with `promote_aliases` | 02:12:58 | 65 | The alias snapshot `a20261202b1eac7` (26,498 aliases of 7,965 companies) and the first match version of the host, `ma5f18dfa2d7f`: 209,791 strings, each with one decision; no string without a decision and none with two |
| `marts_build`, the run of the slot 01:40 by schedule | 02:15:17 | 583 | The first run of the stack took the daily path (change C41): the dimensions, the SEC marts and the news marts of the seven days |
| `marts_build`, by hand in the mode `daily` | 02:25:01 | 560 | A second daily run: no stale day, the dimensions and the aggregates again |
| `er_resolve`, the run of 02:30 by schedule | 02:30:00 | 250 | An incremental run beside the daily mart run |
| `sec_xbrl_facts`, by hand with `full` | 02:35:04 | 108 | 50 companies in 5 groups, 1,256,624 rows, 50 requests, at most 2 in one second, no block |
| `marts_build`, the run of 02:40 by schedule | 02:40:00 | 261 | An hourly run: 55 tasks ran, and the 64 tasks of the core group were skipped |
| `er_resolve`, the run of 03:30 by schedule | 03:30:00 | 17 | An incremental run with no other run beside |
| `marts_build`, the run of 03:40 by schedule | 03:40:00 | 271 | An hourly run, with Metabase and its questions beside |

The decisions of the first match version: `auto_accept` 1,544; `accepted_override` 125; `rejected_override` 171; `rejected_negative` 270; `needs_review` 2,652; `unmatched` 205,029. The version holds the override rows of the first review round (exit-gate row 9): 125 of the 129 accepted strings and each of the 171 rejected strings occur in the news of the host. The evaluation of the version on the host gives the numbers of the laptop: variant `automatic`, tuning half 19 accepted and 19 correct, held-out half 79 accepted and 79 correct, precision 1.000 (0.954 to 1.000) on the gold sample of the held-out half. Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.

## Each container at rest and at the peak

The counters of each container, read with `benchmarks/p2_host/container_counters.py`. "Highest" is the highest total since the start of the container at 02:05 UTC. All values in MiB.

| Container | Limit | In use at rest, 02:44 UTC | Memory of the processes at rest | Highest | Times at the limit |
|---|---:|---:|---:|---:|---:|
| `airflow-scheduler` | 3,000 | 1,225 | 1,091 | 2,180 | 0 |
| `clickhouse` | 2,000 | 487 | 278 | 1,064 | 0 |
| `airflow-apiserver` | 700 | 392 | 323 | 397 | 0 |
| `airflow-dag-processor` | 500; 800 from 02:45 UTC on | 295 | 268 | 500; 513 under the limit of 800 | 484, each under the limit of 500 |
| `postgres` | 400 | 86 | 37 | 93; 262 with Metabase | 0 |
| `metabase`, heap 640 MiB | 1,300 | 1,292 | 1,180 | 1,300 | 426 |
| `metabase`, heap 512 MiB | 1,300 | 1,247 | 1,054 | 1,251 | 0 |

The host at 02:48 UTC, with Metabase: 4,002 MiB available, 3,856 MiB of page cache, no swap in use. At 03:55 UTC, with Metabase at its limit after three PDF files and with an ingest run of 1,500 files of a backfill: 3,850 MiB available and 50 MiB of swap in use. The highest memory use of the host from 16:00 to 03:00 UTC was 46.2% (CloudWatch agent).

## The large tasks

`benchmarks/p2_host/task_memory.py` ran inside the scheduler container during each task and read the memory of the container and of each new process every 0.2 seconds.

| Task | Seconds of the task or of the run | Peak of the process | Scheduler container: start, peak | At the limit |
|---|---:|---:|---|---:|
| `er_resolve`, the first full run: 209,791 strings | 58 | 1,101 MiB | 925 MiB, 2,179 MiB | 0 |
| `er_resolve`, one hourly run by schedule | 17 | 381 MiB | 957 MiB, 1,277 MiB | 0 |
| `sec_xbrl_facts`, a full load in 5 groups | 105 | 1,078 MiB | 942 MiB, 2,062 MiB | 0 |
| `marts_build`, the first two daily runs | 583 and 560 | 560 MiB (the task `record`) | 928 MiB, 1,878 MiB | 0 |
| `marts_build`, one hourly run by schedule | 261 | 527 MiB (the task `record`) | 948 MiB, 1,841 MiB | 0 |
| `marts_build`, one hourly run by schedule, with Metabase and its questions beside | 271 | 470 MiB (the task `record`) | 961 MiB, 1,846 MiB | 0 |

- **The scheduler container holds about 820 MiB of process memory before a task starts**: the scheduler, the executor and its workers. A task adds its own process, and a task of dbt adds a worker of about 270 MiB.
- **The facts load in groups.** Phase P2 measured 1,883 MiB in the process and 2,626 MiB in the container for the load in one commit. With groups of 10 companies the process peaks at 1,078 MiB, which equals the measurement on the laptop (1,100 MiB). The plan lowers the group size to 5 above 1,500 MiB: the group size stays 10.
- **The mart build needs little memory in ClickHouse on the seven days of the host:** the container peaked at 1,064 MiB and did not reach its limit. On the 34 days of the laptop, with one statement for a partition, the processes of ClickHouse peaked at 1,048 to 1,131 MiB (P3 status report, section WP-13). The 32 days of drill DR1 give the number of the host (WP-15).
- **A mart run is slower than on the laptop**, where a daily run of ten days took 185 to 245 seconds: the two vCPUs of the host run the tasks of dbt, each with a new worker process, one after another.

## Metabase on the host

Metabase ran in three forms: with the heap and the limit of the release; with a heap of 512 MiB, set through the variable `METABASE_JAVA_OPTS`; and with the smaller heap under a limit of 1,200 MiB, set for the running container with `docker update`.

| | Heap 640 MiB, limit 1,300 MiB (the release) | Heap 512 MiB, limit 1,300 MiB | Heap 512 MiB, limit 1,200 MiB |
|---|---|---|---|
| Start of the container to healthy | 87 seconds, the first start on the host, with the migration of the Metabase database; 112 seconds for a later start beside an ingest run of a backfill | 71 seconds | The container of the column before |
| Check of the dashboards | Passed | Passed | Passed |
| The highest of all question calls | 0.19 seconds | 0.27 seconds | 0.33 seconds, while an hourly mart build ran |
| Memory of the processes | 1,180 MiB after the questions; 1,244 MiB after the PDF files | 1,054 MiB | 1,060 to 1,096 MiB |
| Times at the limit | 426 after the check and the questions; 1,579 for a second container after its start and the three PDF files | 0 | 21 at rest; no more during the questions and the mart build; 406 after the check and the request for a PDF file |
| One PDF file of each dashboard | Written in 68, 28 and 14 seconds: 459, 465 and 315 kB | Not tried | Failed. The request for the first file got no answer in 300 seconds |

- `make host-bi-up` took 143 seconds from the command to "Metabase is up", with the pull of the image, the provisioning (25 seconds) and the check (21 seconds). The health check allows six minutes for a start.
- `benchmarks/p3_marts/question_seconds.py` called each of the 21 questions of the three dashboards five times without a filter and five times with every filter. Every call stayed below the target of 2 seconds of blueprint §3.4, in each of the three forms.
- The check of the dashboards (exit-gate rows 3 and 14) passed on the host in each form: every question answers, each filter changes the questions of the filter, and the comparison through Metabase equals the direct query of the user `bi`.
- **The heap decides the export.** Metabase renders the PDF file of a dashboard on the server (`benchmarks/p3_host/dashboard_pdf.py` asks for the files). With the heap of 512 MiB the log of Metabase shows a fatal error of the Java runtime during the first file, "OutOfMemory encountered: Java heap space". The error is an error of the heap, which the limit of the container does not change. With the heap of 640 MiB the three files were written while an ingest run of the backfill used the CPU of the host.
- **With the heap of 640 MiB the container is at its limit while Metabase works.** The processes hold up to 1,244 MiB of the 1,300 MiB, the kernel takes the page cache of the container back, and 0.2 MiB went to swap. Phase P0 measured the same on the laptop: with a heap of 640 MiB, Metabase held 1,108 MiB and sat at a limit of 1,200 MiB (`docs/reports/p0-memory.md`).

Metabase therefore keeps the values of the release: a limit of 1,300 MiB and a heap of 640 MiB.

## The DAG processor

The DAG processor parses the nine DAG files in a loop. Two of the files build task groups of dbt from the manifest of the 47 models.

| | |
|---|---|
| Limit of the release | 500 MiB, set by change C28 of week 3 after a measured need of 354 MiB |
| At 02:14 UTC, before the first mart run | Highest total 490 MiB, 0 times at the limit |
| At 02:34 UTC | Highest total 500 MiB, 114 times at the limit |
| At 02:44 UTC | 484 times at the limit; memory of the processes 268 MiB, page cache 9 MiB; no process ended by the kernel |
| From 02:45:52 UTC on | The limit of the running container is 800 MiB (`docker update`), to measure the need without the limit |
| At 03:50 UTC, after 64 minutes under the limit of 800 MiB | Highest total 513 MiB; 290 to 325 MiB in use between two parses; no further time at the limit |

The container works at 500 MiB, and the kernel takes its memory back several times a minute. The final limit is 600 MiB. The reading under the lifted limit went on until 2026-12-03 at 19:13:50 UTC; the section "The final limits beside the readings with 39 days" has the later readings.

## CPU and CPU credits

The host earns 36 CPU credits an hour and can hold 864.

| Period (UTC) | Mean CPU use | Credits used | Credits earned | Balance at the end |
|---|---:|---:|---:|---:|
| 2026-12-02 17:00 to 2026-12-03 01:00, the release of phase P2 | 14.2% | about 17 an hour | 36 an hour | 864, the maximum |
| 2026-12-03 02:10 to 02:50, deployment 1 and the first runs | 69.5% | 65.7 | 27 | 825 |
| 2026-12-03 03:00 to 03:50, one hourly run of `er_resolve` and one of `marts_build`, with Metabase | 29.6% | 27.1 | 30 | 828 |
| 2026-12-03 03:50 to 08:00, drill DR1 (parts 1 to 4), the SEC jobs and the two daily runs | 38.0% | 196.1 | 150 | 781 |
| 2026-12-03 16:10 to 19:55, drill DR1 (part 5), with nine stops of the host | 59.2% in the 28 periods with a reading | 172.6 in the 28 periods | — | 674 |

The 45 minutes hold work which a routine hour does not have: the first full run of `er_resolve`, two daily mart runs, a full facts load and the first start of Metabase. One hourly mart run used both vCPUs for about four minutes. The third row is the nearest to a routine hour so far: one run of `er_resolve` and one of `marts_build` beside the GDELT jobs, with Metabase, used about as many credits as the host earned. The last two rows hold drill DR1 (status report, section WP-15). CloudWatch has no reading for a period of five minutes which a stop of the host cuts: the last row counts 28 of 45 periods, so its credits are a lower bound, and the balance is the firm number. The balance of a night of routine hours is read for the close-out. No surplus credit was used or charged.

## The planned limits beside the measured values

| Container | Limit of deployment 1 | Planned final limit (§3.3, change C43) | Measured | Final limit (change C69) |
|---|---:|---:|---|---:|
| `airflow-scheduler` | 3,000 | 2,400, or 2,300 beside Metabase with a heap of 640 | Highest total 2,180 MiB | 2,400 |
| `metabase` | 1,300, heap 640 | 1,200 with a heap of 512, or 1,300 with a heap of 640 | Heap 640: up to 1,244 MiB in the processes, at the limit of 1,300 MiB, every function works. Heap 512: 1,054 to 1,096 MiB in the processes, and no PDF file of a dashboard | 1,300, heap 640 |
| `clickhouse` | 2,000 | 2,000 | Highest total 1,064 MiB on seven days | 2,000 |
| `airflow-dag-processor` | 500 | 500 | At the limit 484 times in 39 minutes; highest total 513 MiB under a limit of 800 MiB | 600 |
| `airflow-apiserver` | 700 | 700 | Highest total 397 MiB | 500 |
| `postgres` | 400 | 400 | Highest total 262 MiB, with Metabase | 400 |
| Sum with Metabase | 7,900 | 7,200 | | 7,200 |
| Sum without Metabase | 6,600 | 6,000 | | 5,900 |

The rule of the plan stays: the limits of the services which run at the same time add up to at most 7,200 MiB, which leaves 600 MiB for the system. Change C43 named two pairs for the scheduler and Metabase, each with 3,600 MiB together. The measurement asks for the larger value of both: Metabase needs the heap of 640 MiB for the export of a dashboard and then 1,300 MiB, and the scheduler container peaked 220 MiB below 2,400 MiB with seven days of news. The pair gets 3,700 MiB, and the API server gives the memory: its limit falls by 200 MiB, 100 MiB for the pair and 100 MiB for the DAG processor (change C69).

The last deployment of the week sets the final limits. WP-15 read the highest values again after drill DR1, with 39 days of news in the marts. The next section sets the readings beside the final limits: no value of the table changes.

## The final limits beside the readings with 39 days

Drill DR1 brought the news of the host from seven days to 39 days (P3 status report, section WP-15). The table sets the readings of the drill and of the hours after the drill beside each final limit. Every time is a UTC time of 2026-12-03, and every value is in MiB. A reading without another word is the highest total of the container since its start.

| Container | Final limit | Readings with 39 days of news | Result |
|---|---:|---|---|
| `airflow-scheduler` | 2,400 | The daily run of `marts_build` at 07:00: 1,851. One hourly run of `er_resolve` and one of `marts_build` in the 32 minutes after the start of the host at 20:32:46: 1,943. The decision of the 980,118 strings in a script which only reads: 1,135 in its process, against 1,101 for the first full run with 209,791 strings. The catch-up of `er_resolve` after the backfill: 3,410, under a lifted limit of 4,500 | The limit is above each routine reading. The catch-up after a backfill runs under a lifted limit (runbook `backfill-days-on-the-host.md`, rule 7) |
| `clickhouse` | 2,000 | 2,002, and 4,339 times at the limit, in the 21 minutes after a start with three mart runs; 297 in the processes at the reading; no process ended | The kernel takes page cache back at the limit. The limit stays |
| `airflow-dag-processor` | 600 | 601 under the lifted limit of 800. Under the final limit, since 19:13:50: 581 and no time at the limit in the 15 minutes after the start of 19:36:59; 600 and 119 times at the limit in the 32 minutes after the start of 20:32:46 | The limit stays (below) |
| `airflow-apiserver` | 500 | 418 under the limit of 700. Under the final limit, since 19:13:50: 403 and 413 after the same two starts, and no time at the limit | The limit stays |
| `postgres` | 400 | 246 with Metabase, 200 without | The limit stays |
| `metabase` | 1,300, heap 640 | At the limit while the dashboards are checked and read, as with seven days; up to 1,237 in the processes; 49 MiB of the host in the swap file | The limit stays |

**The DAG processor at 600 MiB.** The counters of the control group of the container were read at 21:05, 33 minutes after the start of the container (`dag-processor-at-the-final-limit-2026-12-03.txt`). The container had been at the limit 119 times, each time between 20:43 and 21:04. In the 119 times the kernel took back 5,560 pages, 22 MiB; no memory of a process was in the swap file, and the processes of the container had waited 6 milliseconds for memory in all. In a sample of 150 seconds with a reading every half second, the total moved between 397 and 503 MiB: 256 to 361 MiB in the processes, 117 MiB of page cache and 24 to 26 MiB of kernel memory. In the first two minutes after the next start of the host, at 21:45:45, the total rose to 504 MiB without a time at the limit. With 500 MiB the container was at its limit several times a minute. With 600 MiB the container reaches the limit for moments, at a cost which the counters put at some milliseconds. The limit stays 600 MiB.

**The scheduler container** keeps the lifted limit of 4,500 MiB until the end of the UTC date of the catch-up (status report, section WP-15, finding 2). The last deployment of the week creates the container with 2,400 MiB, and the status report has the reading after the deployment.

**A full run of `er_resolve`** happens only under a new match version, so no full run with the strings of 39 days exists on the host. A full run writes its decisions in blocks of 200,000 rows, and its process grows slowly with the number of strings: 1,101 MiB for 209,791 strings on the host, 1,279 MiB for 887,506 strings on the laptop (status report, section WP-12). The processes of the scheduler container hold about 820 MiB before a task starts, so a full run of such a size needs about 2,100 MiB in the container, 300 MiB below the limit. The runbook `review-round-and-match-version.md` names the reading after a full run and the step when the container reaches its limit.

## Limits of the report

- One run of each kind, on seven days of news. The 32 days of drill DR1 and the runs by schedule of several days follow in WP-15.
- The measurement of Metabase lasted some minutes for each form, with one caller. Several dashboards which are open at once are not measured. The PDF files show seven days of news.
- The DAG processor ran for 64 minutes under the lifted limit before the reading.
- The first full run of `er_resolve` decided 209,791 strings. A full run after the drill decides the strings of 39 days; on the laptop a full run of 887,506 strings peaked at 1,279 MiB in the process.
- The counters of a container count from the start of the container. Deployment 1 started every container at 02:05 UTC.
- No final limit was tried during the measurement of deployment 1: the containers had the limits of deployment 1, and the DAG processor the lifted limit. Since 2026-12-03 at 19:13:50 UTC the running containers of the DAG processor and of the API server have their final limits for a trial. The scheduler container keeps a lifted limit until the end of the UTC date of the catch-up after drill DR1, and gets its final limit with the last deployment; the status report has the reading after the deployment.
- A full run of `er_resolve` with the strings of 39 days is not measured on the host: a full run happens only under a new match version.

## Raw results

Every file is in `benchmarks/p3_host/results/` and carries the date 2026-12-03 in its name. The folder also holds the files of drill DR1 and of the evidence of the MVP; the status report names each of the files in its section WP-15.

| File | Content | Made with |
|---|---|---|
| `host-before-deployment-1-…txt` | The state of the host before the deployment, the structure of the events mart against the contract, the runs of the SEC pipelines since 2026-11-30, the copy of the database | Commands through Systems Manager |
| `deployment-1-…txt` | The output of deployment 1 with the 23 checks of the smoke test | `make host-deploy-log` |
| `er-first-run-on-the-host-…txt` | `gbmi er status --check`, the runs, the rows of the evaluation | Commands on the host |
| `task-memory-er_resolve-first-run-…json`, `task-memory-er_resolve-hourly-by-schedule-…json`, `task-memory-sec_xbrl_facts-full-load-in-groups-…json`, `task-memory-marts_build-first-two-daily-runs-…json`, `task-memory-marts_build-hourly-by-schedule-…json`, `task-memory-marts_build-hourly-with-metabase-…json` | The memory of the scheduler container and of each new process during a task, with a point every five seconds | `benchmarks/p2_host/task_memory.py` |
| `container-counters-…json` (13 files) | The counters of each container and of the host before and after each step | `benchmarks/p2_host/container_counters.py` |
| `host-bi-up-…log`, `question-seconds-on-the-host-…json`, `metabase-heap-512-…txt`, `dashboard-check-on-the-host-heap-512-…json`, `question-seconds-on-the-host-heap-512-during-a-mart-build-…json` | The first start of Metabase with the provisioning and the check; the seconds of each question; the measurement with the smaller heap | `make host-bi-up`, `benchmarks/p3_marts/question_seconds.py`, `monitoring/metabase/check.py` |
| `metabase-pdf-export-…txt` | The export of the dashboards as PDF files with both heaps: the limit of 1,200 MiB, the failed request with the lines of the log, the three files with the heap of 640 MiB, and the counters of the container at each step | `benchmarks/p3_host/dashboard_pdf.py`, commands on the host |
| `dag-processor-limit-…txt` | The counters of the DAG processor and the lifted limit | Commands on the host |
| `container-counters-under-two-final-limits-…json`, `container-counters-under-two-final-limits-second-reading-…json`, `dag-processor-at-the-final-limit-…txt` | The counters of each container with the DAG processor and the API server under their final limits, at 19:51 and at 21:04 UTC; the control group of the DAG processor at its final limit, with two samples of the memory | `benchmarks/p2_host/container_counters.py`, commands on the host |
| `cloudwatch-2026-12-02T16-to-2026-12-03T03.json`, `cloudwatch-2026-12-03T03-to-2026-12-03T08.json`, `cloudwatch-2026-12-03T16-to-2026-12-03T20.json` | CPU use, CPU credits, memory, swap and disk of the host in periods of five minutes | `benchmarks/p2_host/cloudwatch_metrics.py` |
| `instance-events-2026-11-28-to-2026-12-03.json`, `instance-events-2026-11-28-to-2026-12-03-second-reading.json` | Each stop and start of the host from CloudTrail, with the interruptions by the Spot service for each day; the second reading is of 20:07 UTC | `benchmarks/p3_host/instance_events.py` |
| `runs-at-each-stop-2026-11-28-to-2026-12-03.json`, `dag-runs-of-the-host-2026-11-28-to-2026-12-03.ndjson` | The DAG runs in flight at each stop of the host, and the run list of Airflow | `benchmarks/p3_host/runs_at_a_stop.py`; `airflow dags list-runs` for each DAG |
