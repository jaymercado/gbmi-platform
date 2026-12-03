# P2 host measurements

The blueprint estimates the memory of the AWS host (§9.1) and names risk R4: "The 8 GB burstable host runs out of memory or CPU credits" (§12). Phases P0 and P1 measured the laptop only. The report gives the measurements of the host on its first full day, puts the estimates of the blueprint beside the measured values and answers risk R4 (week 3 plan, WP-13; exit-gate row 12).

| | |
|---|---|
| Measured on | 2026-11-29, a Sunday, from 08:00 to 17:30 UTC |
| Host | One EC2 instance of the type `t4g.large` (2 vCPUs, arm64), a spot instance in the zone `us-east-1d`. 7,808 MiB of memory, a swap file of 2,048 MiB, a disk of 50 GB. Amazon Linux 2023 (release 2023.12.20261127, kernel 6.18), Docker Engine 25.0.18 |
| Stack | The release of the commit `66cd70bfb268f7ccfb459ed955e4a4fa41d777e6`: Airflow 3.4.0 (local executor, `parallelism=4`, API server with one worker), PostgreSQL 17 and ClickHouse 26.8.49. The lake is S3 with the Glue catalog. The tasks run inside the scheduler container |
| Memory limits of the day | API server 700 MiB, scheduler 2,000 MiB, DAG processor 400 MiB, triggerer 400 MiB, PostgreSQL 400 MiB, ClickHouse 2,000 MiB with a server limit of 1.6 GiB: together 5,900 MiB. Metabase was not started on the host |
| The day | The schedule started the host at 08:00:20 UTC. Every scheduled run of the day ended with success at the first try: 35 runs each of `gdelt_ingest` and `gdelt_silver_hourly` from 08:01 to 16:11, `gdelt_silver_daily` at 08:25, `sec_filings` at 08:30, `sec_reference_daily` at 09:30, `sec_xbrl_facts` at 10:30 and `marts_build` at 11:45. The measurements by hand ran from 16:23 to 17:30 UTC |
| Scripts | `benchmarks/p2_host/` (new), `benchmarks/b2_transform/rebuild_day.py`, `benchmarks/p0_memory_probe/docker_stats.py` and `benchmarks/p1_backfill/latency.py`. No script is part of the image: a script ran with the Python of the host, or reached the Python of a container on standard input |
| Raw results | `benchmarks/p2_host/results/`. The last section names the file behind each number |

**How to read the numbers.** Sizes are binary: 1 GiB is 1,024 MiB. Every time is UTC. The memory of a container has three parts:

- The *anonymous* part is the memory of the processes. The kernel can move anonymous memory to the swap file, and cannot drop anonymous memory.
- The *file* part is the page cache: copies of the files which the container read or wrote. The kernel drops page cache when memory is short.
- The *swap* part is anonymous memory which the kernel moved to the swap file.

The *working set* is the number of `docker stats`: the memory in use without the page cache which is not active. The *highest value since the start* is the counter `memory.peak` of the control group of a container, page cache included. The *times at the limit* is the line `max` of the file `memory.events`: how often the memory of the container reached the limit, so that the kernel had to drop page cache or move memory to the swap file. The *resident memory* of a process is the part of its memory which is in RAM.

## The answer to risk R4

**The host stays a `t4g.large`.** The host has enough CPU credits and enough memory. Two memory limits inside the host were too low, and both limits change with the next deployment.

| Question | Measured on 2026-11-29 |
|---|---|
| Does the host run out of CPU credits? | No. The credit balance rose from 150.7 to 273.0 between 08:05 and 16:25 UTC. The host used 21.6 credits an hour and earned 36. The host built no surplus credit, and AWS charged no surplus credit |
| Does the host run out of memory? | No. The highest memory use of the host was 42.1% of 7,808 MiB, at 09:30 UTC. At rest, 5.5 GiB were available. The kernel killed no process for memory |
| Is a container too small? | Yes: the scheduler container, for one task. The full load of the SEC facts needs 2.6 GiB in the scheduler container, and the limit was 2,000 MiB. The task ended with success each time, with a part of its memory in the swap file. The DAG processor reached its limit of 400 MiB 1,206 times |
| The change | The limit of the scheduler container rises from 2,000 to 3,000 MiB, and the limit of the DAG processor from 400 to 500 MiB (`compose/compose.prod.yaml`). The six limits then add up to 7,000 MiB. The change costs no money |

The fallback of the blueprint, a `t4g.xlarge` on a shorter schedule, is not needed. The section "What phase P3 has to decide" names four open points.

## The budget of the blueprint beside the measurement

The estimates are the column "AWS host" of the blueprint (§9.1). "At rest" is the working set after ten quiet minutes.

| Component | Estimate of the blueprint | Limit on 2026-11-29 | At rest | Highest measured value |
|---|---|---|---|---|
| Airflow, four processes | 2.0 GB | 3,500 MiB for the four containers, the task processes included | 1,797 MiB: API server 376, scheduler 850, DAG processor 213, triggerer 358 | Without a task, the scheduler container held about 0.8 GiB of anonymous memory, in RAM and in the swap file together |
| PostgreSQL | 0.4 GB | 400 MiB | 103 MiB | 186 MiB since the start, page cache included |
| ClickHouse | 2.0 GB | 2,000 MiB | 360 MiB | 1,304 MiB since the start, page cache included. The working set reached 864 MiB during a mart build; the largest query of the day used 646 MiB |
| Task processes | 1.5 GB | inside the scheduler container | none | **1,883 MiB** for the one process of the full facts load. 757 MiB for the build of one GKG day. About 730 MiB for the dbt processes of a mart build. 361 MiB for the reference task of a bulk day |
| Operating system, Docker, page cache | 1.0 GB | none | About 0.6 GiB without the page cache; the page cache held 1.8 GiB | not measured |
| Metabase, on demand | 1.0 GB | 1,300 MiB | not started | not measured on the host |
| Total | 6.9 GB without Metabase | 5,900 MiB | 2,259 MiB in the six containers; 2.1 GiB of the host in use | 3.2 GiB of the host in use (42.1%) |

Two places where the measurement corrects the blueprint:

- **One task process needs more than the 1.5 GB of all task processes.** The full facts load holds 1.8 GiB in one process.
- **The total is a ceiling, not the use.** At the highest point of the day the host used less than half of its memory.

The figure for the operating system is computed: the memory of the host in use at 17:11 UTC (2,164 MiB) minus the memory of the six containers without page cache (1,534 MiB).

## Each container at rest and at the peak

The first four number columns are the working set in MiB. The three last columns are counters of the control groups at 17:11 UTC, about nine hours after the start of the containers.

| Container | Limit | At rest | Highest sample during a mart build | Highest sample during the build of two GKG days | Highest value since the start | Times at the limit | In the swap file |
|---|---:|---:|---:|---:|---:|---:|---:|
| `airflow-apiserver` | 700 | 376 | 380 | 376 | 408 | 0 | 0 |
| `airflow-scheduler` | 2,000 | 850 | 1,345 | 1,374 | 2,004 | 50,232 | 472 |
| `airflow-dag-processor` | 400 | 213 | 264 | 254 | 400 | 1,206 | 78 |
| `airflow-triggerer` | 400 | 358 | 360 | 358 | 400 | 65 | 1 |
| `clickhouse` | 2,000 | 360 | 864 | 361 | 1,304 | 0 | 0 |
| `postgres` | 400 | 103 | 116 | 106 | 186 | 0 | 0 |
| **Sum** | 5,900 | 2,259 | 3,328 | | | | |

- *At rest* is the median of five samples, 30 seconds apart, from 16:49:10 to 16:51:24. The three GDELT DAGs were paused since 16:23, and the last task had ended at 16:39.
- *A mart build* is the run of `marts_build` by hand from 17:12:24 to 17:15:34, with a sample every two seconds. The three GDELT DAGs ran beside the build.
- *The build of two GKG days* is the run of `gdelt_silver_daily` for the days 2026-11-27 and 2026-11-28 from 16:30 to 16:34, with a sample about every eight seconds.
- **The scheduler container** reached its limit 50,232 times in nine hours. 47,030 of the times lie before 16:31. One run of the facts task by hand added 3,202 times, and 47,030 plus 3,202 is the whole count: the builds of the GKG days from 16:31 to 16:39, the reference task without the archive and the mart build added nothing. The swap file of the host shows the same two moments: the use rose from 3.8% to 6.7% at 09:30, when the reference task loaded the archive of 1.58 GB, and from 6.7% to 27.0% at 10:30, when the facts task ran.
- **The DAG processor** reached its limit 1,206 times before 16:31, and not once between 16:31 and 17:15, while the limit was still 400 MiB. The report cannot say when the 1,206 times happened.
- **The triggerer** stands at its limit because of its page cache: 290 MiB of anonymous memory and 84 MiB of page cache at 17:11. The kernel drops page cache without a cost for the process.

## The large tasks

### The build of one GKG day

`rebuild_day.py` ran the operator command `gbmi silver build-day --day 2026-11-27 --feed gkg` three times inside the scheduler container, from 16:35 to 16:39, with the three GDELT DAGs paused. The day 2026-11-27, a Friday, is the larger one of the two closed days on the host: 96 files with 80,766 lines, which give 80,766 document rows and 179,586 organisation rows. Each run reproduced the content checksum of the version before.

| GKG day in the scheduler container | Host, 2026-11-27 (median, lowest to highest) | Laptop, 2026-11-04 (benchmark report v1) |
|---|---|---|
| Raw lines of the day | 80,766 | 125,779 |
| Wall-clock seconds | 77.3 (77.3 to 83.4) | 20.5 |
| CPU seconds | 37.0 (36.9 to 37.3) | 23.4 |
| Peak resident memory of the process | 751 MiB (750 to 757) | 1,008 MiB |
| Peak anonymous memory of the container | 1,270 MiB (1,267 to 1,277) | 1,232 MiB |
| Peak memory of the container, page cache included | 1,595 MiB (1,589 to 1,603) | 1,878 MiB |
| Raw lines for each second | 1,044 | 6,133 (computed: 125,779 lines in 20.51 seconds) |

The two columns measure two different days, so the comparison is by line. One line costs 0.46 milliseconds of CPU on the host and 0.19 milliseconds on the laptop: for the build, one vCPU of the host does 0.4 times the work of one core of the laptop. On the host the build waits as long as the build computes: 77 seconds of wall clock for 37 CPU seconds. The build on the host reads the 96 files from S3 and writes to S3; the build on the laptop reads and writes local files. The limit of the scheduler container was never reached during a build of a GKG day.

**The same build as tasks of the daily DAG.** `airflow backfill create` ran `gdelt_silver_daily` for the two closed days from 16:30:23 to 16:34:22.

| Day | Events | Mentions | GKG | The task `build_gkg` |
|---|---|---|---|---|
| 2026-11-27 | 88,137 rows in 16.0 s | 200,308 rows in 17.0 s (3,836 duplicate rows dropped) | 80,766 documents and 179,586 organisation rows in 82.4 s | 85.0 s |
| 2026-11-28 | 62,526 rows in 16.5 s | 140,885 rows in 16.3 s (2,176 duplicate rows dropped) | 57,522 documents and 124,215 organisation rows in 65.7 s | 68.3 s |

The time limit of a build task is 30 minutes. The scheduled run of 08:25 had built the day 2026-11-28 from the files which the host held in the morning; the backfill command ran the same run again, with all 288 files of the day.

### The full load of the SEC facts

The facts task takes every watchlist company on a Sunday and in the first run: 50 facts documents with 188 MB, which give 1,255,672 rows in one commit. On a weekday the task takes the companies with a new report only.

| Run of `sec_xbrl_facts` | Limit of the scheduler container | Seconds of the pipeline run, from the run record | Resident memory of the task process | Anonymous memory of the container at the peak | Times at the limit during the run | Swap of the container |
|---|---:|---:|---:|---:|---:|---|
| 10:30, by the schedule, with 50 requests to the SEC | 2,000 MiB | 78.4 | not measured | not measured | not measured | The swap use of the host rose by 416 MiB |
| 16:51, by hand | 2,000 MiB | 72.3 | 1,653 MiB, and 77 MiB in the swap file | 1,927 MiB | 3,202 | Rose from 332 to 692 MiB |
| 17:16, by hand, with the limit lifted | 3,600 MiB | 66.3 | **1,883 MiB**, nothing in the swap file | 2,155 MiB, and 471 MiB which lay in the swap file from before | 0 | Unchanged |

The two runs by hand sent no request to the SEC: the facts documents of the day were in bronze, and the request log held 177 rows before and after each run. For the third run, the limit of the running container was lifted for eleven minutes with `docker update` and set back to 2,000 MiB afterwards.

**What the full facts load needs.** The anonymous memory of the scheduler container, in RAM and in the swap file together, reached 2,626 MiB (2,155 + 471). With the page cache the container held 2,585 MiB in RAM. With a limit of 2,000 MiB the kernel moves a part of the task itself to the swap file; the task still ends with success, about 6 seconds later (72.3 seconds against 66.3 seconds).

### The reference task of a bulk day

On a Sunday and in the first run, the reference task loads the archive `submissions.zip` and reads the submissions document of every company.

| Run of `sec_reference_daily` | Seconds of the pipeline run, from the run record | What the run did | Memory |
|---|---:|---|---|
| 09:30, by the schedule | 1,122 | The archive of 1,578,485,771 bytes in 15.0 seconds; 7,988 documents copied to S3 one by one; 7,988 documents read; one snapshot with 7,988 companies and 6,489 former names | The highest memory use of the host on the day: 42.1%. The swap use of the host rose by 60 MiB. No number for the process |
| 16:53, by hand, without the archive | 762 | 7,988 documents read from S3 and the same snapshot built again; no request to the SEC | The task process held 361 MiB of resident memory; the anonymous memory of the container reached 612 MiB; the container did not reach its limit |

The run by hand did not load the archive, because the archive of the day was loaded already. So the memory of the process during the download and during the copy of the members is not measured. The download writes the archive to a temporary file in the container, so the 1.58 GB go through the page cache of the container. One facts run gives about 3,200 times at the limit. So most of the 47,030 times before 16:31 come from another task, and the reference task with the archive is the one other task of the morning which filled the container. The report cannot split the count further.

**The time.** The reference task of a bulk day takes 19 minutes on the host and took 2.8 minutes on the laptop (166.5 seconds, status report of P2). The download is seven times faster on the host: 15.0 seconds against 106.4 seconds. The rest of the task is slower on the host, because each of the 7,988 documents is one write to S3 and one read from S3, one after the other. The time limit of the task is 90 minutes.

### The mart build

`marts_build` ran twice on the day: at 11:45 by the schedule (181 seconds) and at 17:12 by hand (189 seconds). Each run has 43 tasks and builds the five SEC marts from 1.26 million fact rows.

- The anonymous memory of the scheduler container rose by 729 MiB, to 1,061 MiB. 136 processes started during the run; no process held more than 195 MiB.
- ClickHouse reached a working set of 864 MiB. The largest query of each run used 646 MiB and 642 MiB (`system.query_log`).
- The CPU of the host reached its highest five-minute value of the day during the scheduled run: 94.9% at 11:45.
- No container reached its limit during the run by hand.

## The two limits which change

| Container | Old limit | Measured need | New limit |
|---|---:|---|---:|
| `airflow-scheduler` | 2,000 MiB | 2,626 MiB of anonymous memory during the full facts load, and about 200 MiB of page cache | 3,000 MiB |
| `airflow-dag-processor` | 400 MiB | The limit was reached 1,206 times, and 78 MiB lie in the swap file. In ten minutes with a lifted limit (17:15 to 17:25) the container needed at most 312 MiB in RAM, 354 MiB of anonymous memory with the swap part | 500 MiB |

The four other limits stay: no measurement speaks against the four limits. The six limits add up to 7,000 MiB. The host has 7,808 MiB, and the operating system with Docker needs about 0.6 GiB.

500 MiB is the limit of the DAG processor on the laptop stack. 3,000 MiB is the measured need of the scheduler container with a margin of 0.2 GiB.

**Not verified.** No task ran under the new limits: the limits come into force with the next deployment. The first full facts load after the deployment is the scheduled run of Sunday, 2026-12-06, at 10:30 UTC. The check afterwards, on the host as root:

```bash
python3.12 /opt/gbmi/releases/"$(cat /opt/gbmi/DEPLOYED)"/benchmarks/p2_host/container_counters.py
```

The line `times_at_limit` of the scheduler container shows whether the container reached the new limit since its start.

## CPU and CPU credits

CloudWatch, five-minute values from 08:00 to 16:25 UTC, the whole period in which only scheduled runs worked.

| Measure | Value |
|---|---|
| CPU use, mean of the period | 17.8% of the two vCPUs. The mean of each hour lies between 16.2% and 19.9% |
| CPU use, highest five-minute maximum | 94.9% at 11:45 (the mart build); 90.1% at 08:00 (the start of the stack and the files of the night) |
| CPU credit balance | 150.7 at 08:05 and 273.0 at 16:25: 122.2 credits more in 8 hours and 20 minutes |
| CPU credits used | 181.7 in 101 five-minute values: 21.6 an hour |
| Surplus credits | 0 in every value |
| Charged surplus credits | 0 in every value |

One CPU credit is one vCPU at 100% for one minute. AWS documents for a `t4g.large`: 36 credits earned an hour, a ceiling of 864 credits and a baseline of 30% for each vCPU. The two measured series agree: 122.2 credits more and 181.7 credits used give about 36 credits earned an hour. The instance has the credit mode `unlimited`: after the balance is used up, the instance can use surplus credits, and AWS can charge for surplus credits. The alarm `surplus-credits` of the host watches the surplus balance.

**What the numbers mean.** The host uses 60% of the credits which the host earns. The balance grows by about 14 credits an hour. The work of the host can grow by two thirds before the balance stops growing.

## The latency on the live source

`latency.py` read three times for each of the 102 files of the 34 slots from 08:00 to 16:15 UTC. Each cell gives the median and the 95th percentile; the last column gives the longest time.

| Feed | Files | From the upload by GDELT to `listed` | From `listed` to `verified` | From `listed` to the silver commit | Longest time to silver |
|---|---:|---|---|---|---:|
| Events (`export`) | 34 | 260 s / 289 s | 1,800 s / 3,601 s | 1,984 s / 3,785 s | 4,452 s |
| Mentions | 34 | 260 s / 289 s | 0.9 s / 1.4 s | 193 s / 275 s | 649 s |
| GKG | 34 | 265 s / 294 s | 1.2 s / 3,601 s | 196 s / 3,790 s | 3,791 s |
| All feeds | 102 | 261 s / 289 s | 1.2 s / 2,703 s | 197 s / 2,891 s | 4,452 s |
| All feeds on the laptop, phase P1 | 75 | 200 s / 220 s | 0.3 s / 1.8 s | 181 s / 187 s | 192 s |

- **A file which the source hands out is in silver about as fast as on the laptop.** The median from `listed` to the silver commit is 197 seconds on the host and 181 seconds on the laptop. The three minutes are the schedule: the ingest job runs at minute 8 and the silver job at minute 11.
- **Two freshness targets of the blueprint were not met on the host on 2026-11-29.** From `listed` to `verified`: 45 minutes at the 95th percentile; the target is 10 minutes (§8.3). From `listed` to the silver commit: 48 minutes at the 95th percentile; the target is 45 minutes (§3.4). The cause is the next point.
- **Many new export files and GKG files answered "not found" for up to an hour.** 26 of the 34 export files and 13 of the 34 GKG files were verified more than ten minutes after the listing. No mentions file was late. The late files arrived in groups: 12 export files at minute 38 of an hour and 9 at minute 23.
- **No file was lost.** A slot whose file answers "not found" stays `listed`, and the next run asks again. All 102 files of the period are loaded.
- **The longest time holds a pause.** The three GDELT DAGs were paused for the measurements from 16:23 to 17:07. The two last export files of the period were loaded at 17:07, with the first run after the pause.

### A cache answers "not found" before the file exists

The facts, read on 2026-11-29 (`gdelt-not-found-probe-2026-11-29.txt`):

1. At 17:20:20 the newest export file, `20261129171500.export.CSV.zip`, answered the host with the status 404. The answer carried the headers `date: Sun, 29 Nov 2026 16:52:12 GMT`, `age: 1688`, `cache-control: public, max-age=3600` and `via: 1.1 google`.
2. At 17:20:24 the same address answered the laptop with the status 200 and the file, with the header `last-modified: Sun, 29 Nov 2026 17:03:30 GMT`.
3. So the answer "not found" of the host is eleven minutes older than the file. A cache of Google stored the answer at 16:52:12 and keeps the answer for 3,600 seconds.
4. The platform did not send the request of 16:52:12. The three GDELT DAGs were paused from 16:23 to 17:07, and the ingest asks only for a file which the listing of GDELT names; the ledger shows the first listing of the file at 17:08:04.
5. A request with a query string, a request with the header `Cache-Control: no-cache` and a request over IPv4 got the same stored answer.
6. At 17:21 the address `https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/20261129171500.export.CSV.zip` answered the host with the status 200 and the 47,200 bytes of the file.
7. At 16:26 three export files answered the host with the status 404 and the laptop with the status 200 in the same minute, while the three mentions files of the same slots answered both machines with the status 200.

**The reading of the facts.** Another client asks for the name of the next export file before GDELT uploads the file. The cache which serves the host stores the answer "not found" for one hour, and every client behind the same cache gets the stored answer. The laptop reaches the file server through another cache.

**Not verified.** Who sends the early requests. Whether the second address always shows a file which the first address hides: the second address is one request on one day, and the second address has a cache of its own.

## The commit on S3

Each partition version records the duration of its commit: the load of the table from the Glue catalog and the Iceberg commit, for the try which succeeded.

| Tables | Commits | Median | 95th percentile | Longest |
|---|---:|---:|---:|---:|
| The four GDELT tables | 179 | 2.4 s | 3.3 s | 3.9 s |
| `gdelt_event` | 34 | 2.3 s | 2.9 s | 3.1 s |
| `gdelt_mention` | 53 | 2.5 s | 3.5 s | 3.5 s |
| `gdelt_gkg_doc` | 46 | 2.5 s | 3.3 s | 3.6 s |
| `gdelt_gkg_org` | 46 | 2.3 s | 3.2 s | 3.9 s |
| The five SEC tables | 33 | 1.6 s | 4.5 s | 4.8 s |
| `sec_xbrl_fact`, 50 data files in one commit | 3 | 4.5 s | 4.8 s | 4.8 s |

The counts hold every commit of the host until 17:26 UTC, the commits of the measurements by hand included.

## The archive of the SEC, and the disk

- **Download.** The host loaded the 1,578,485,771 bytes of `submissions.zip` in 15.0 seconds at 09:30:03: 100 MiB in a second. The laptop needed 106.4 seconds on 2026-11-28.
- **Disk.** The disk of 50 GB was 19.8% full at 08:00 and 22.9% full at 09:30, while the task held the archive as a temporary file. After the task the disk was 20.0% full.

## What phase P3 has to decide

1. **Metabase on the host.** With Metabase (limit 1,300 MiB) the seven limits add up to 8,300 MiB, and the host has 7,808 MiB. The use is far below the limits: 2.2 GiB in the six containers at rest, and 3.2 GiB of the host at the highest point of the day, both without Metabase. Before Metabase runs on the host, phase P3 measures Metabase on the host and lowers a limit. Three candidates, each with its number of 2026-11-29: stop the triggerer, which no DAG uses yet (limit 400 MiB, 358 MiB in use); lower the limit of ClickHouse (limit 2,000 MiB, highest value 1,304 MiB with page cache, largest query 646 MiB); or take point 2 first.
2. **The memory of the full facts load.** One process holds 1.8 GiB (1,883 MiB) for 1.26 million rows of 50 companies, which is 1.5 KiB for each row. The final configuration of the blueprint has a watchlist of 500 companies (§3.6), and a set of more than 200 companies is one unit of the whole table (change C15 of the week 3 plan): ten times the rows do not fit in the memory of the host in one piece. The facts load has to commit the companies in groups, or keep fewer copies of the rows, before the watchlist grows. With such a load the limit of the scheduler container can go back to 2,000 MiB.
3. **The late export files and GKG files.** The two freshness targets of the blueprint are not met on the host while a cache answers "not found" for new files. A candidate: when a listed file answers with the status 404, ask the second address once. The candidate needs a measurement over several days before a decision.
4. **The reference task of a bulk day takes 19 minutes** each Sunday, because the task writes and reads 7,988 documents one after the other. The task is far below its time limit of 90 minutes. Requests to S3 in parallel would shorten the task.

## After the period of the report: the interruptions by the Spot service

The report covers 2026-11-29 from 08:00 to 17:30 UTC, and the Spot service did not stop the host in the period. The section was added in phase P3 (week 4 plan, WP-14). The numbers come from the events `StopInstances` and `StartInstances` of CloudTrail, read on 2026-12-03 with `benchmarks/p3_host/instance_events.py`.

An **interruption** is a stop of the running instance by the Spot service. The Spot service repeats the stop call about once a minute until the instance starts again: the table counts the stop calls which follow a start, not every stop call.

| Day (UTC) | The host runs by the schedule | Interruptions | Seconds without the host for one interruption | Without the host on the day |
|---|---|---:|---|---:|
| 2026-11-29 | 08:00 to 24:00 | 1, at 18:11:16 | 66 | 66 seconds |
| 2026-11-30 | 08:00 to 08:00 of the next day: the new hours of the host began on the day | 21, from 09:52 to 22:13 | 110 to 2,058 | 9,081 seconds, 2.5 hours |
| 2026-12-01 | 16:00 to 08:00 of the next day | 14, from 16:17 to 23:14 | 147 to 2,154 | 6,947 seconds, 1.9 hours |
| 2026-12-02 | 16:00 to 08:00 of the next day | 0 | | |

- **2026-11-29.** The Spot service stopped the instance at 18:11:16 UTC, after the last measurement of the report, and started the instance again at 18:12:22 UTC. No number of the report changes.
- **2026-11-30.** The first six interruptions, until 14:55 UTC, are fact F13 of the week 4 plan; fifteen more followed until 22:13 UTC. The first run of the deployment of the day failed during an interruption (P2 status report).
- **A start by the schedule can fail.** On 2026-11-30 the Spot service had stopped the instance at 15:57:58 UTC, and the start call of the schedule at 16:00:20 UTC was refused (`IncorrectSpotRequestState`); the Spot service started the instance at 16:01:30 UTC. On 2026-12-01 the start call of 16:00:20 UTC found no capacity (`InsufficientInstanceCapacity`), and the second call of the schedule, at 16:01:20 UTC, started the instance.
- **What the numbers add to the answer to risk R4.** The memory and the CPU credits of the host were enough on the measured day. The capacity of the zone was not always there: on two of the five days the host was away for up to 36 minutes at a time. After each start the unit of the host starts the deployed release, and the routine jobs look back seven days, so an interruption delays a run and loses no data. A long step, such as a deployment or a backfill, has to be able to start again (week 4 plan, §3.3).

The P3 host report and the P3 status report count the interruptions of each day of week 4.

## Limits of the report

- **One day.** The live period is one Sunday. A Sunday is the heaviest day of the SEC pipelines (the archive and the full facts load) and a light day of GDELT. The GKG day of the three builds is a Friday with 80,766 lines; the largest GKG day of the benchmark window has 125,779 lines.
- **One SEC task beside a GDELT build is not measured** (difference D49 of the week 3 plan). The sum of the two measured peaks is 1,883 MiB for the facts process and 757 MiB for the build of a GKG day. By the schedule the two tasks lie two hours apart; the two tasks can meet when the host starts late on a Sunday.
- **Not measured:** Metabase on the host; the process of the reference task during the download and the copy of the archive; any task under the new limits; a day with the four task slots of Airflow busy at the same time.
- **The tools use the host.** The memory sampler reads the control group and every process of a container five times a second, and `docker stats` took about two seconds for each sample. The seconds of the task runs by hand hold the cost of the tools.
- **CloudWatch.** The values are five-minute statistics. The agent of the host sends the memory, the swap and the disk once a minute.

## Raw results

Every file lies in `benchmarks/p2_host/results/`.

| File | Content | Made with |
|---|---|---|
| `evidence-2026-11-29.json` | The ledger, the request log, the object ledger, the tables and the marts of the host at 16:24, after the scheduled runs and before the measurements by hand | `benchmarks/p2_host/evidence.py` |
| `evidence-2026-11-29-after-the-manual-steps.json` | The same reading at 17:26 | `benchmarks/p2_host/evidence.py` |
| `host-evidence-commands-2026-11-29.txt` | The output of `gbmi sec requests max-burst`, `gbmi sec objects` and `gbmi sec circuit status` on the host, and the runs of the day in the Airflow of the host | The three commands and two queries |
| `instance-state-history-2026-11-29.txt` | Each start and stop of the instance since its creation, from CloudTrail | `aws cloudtrail lookup-events` |
| `cloudwatch-2026-11-29.json` | The nine series of the sections on CPU, memory, swap and disk | `benchmarks/p2_host/cloudwatch_metrics.py` |
| `docker-stats-at-rest-2026-11-29.json`, `docker-stats-marts-build-2026-11-29.json` | The working set of each container at rest and during the mart build | `benchmarks/p0_memory_probe/docker_stats.py` |
| `docker-stats-backfill-2026-11-29.log` | One line of `docker stats` about every eight seconds during the build of the two GKG days | A loop around `docker stats` |
| `container-counters-2026-11-29T1631.txt`, `…T1711.json`, `…T1717-limits-lifted.json`, `…T1725-limits-lifted.json`, `…T1726.json` | The counters of the control group of each container, and the swap of the host, at five moments | `benchmarks/p2_host/container_counters.py`; the first file by single commands |
| `rebuild-2026-11-27-host.json` | The three builds of the GKG day | `benchmarks/b2_transform/rebuild_day.py` |
| `task-memory-sec_xbrl_facts-2026-11-29.json`, `task-memory-sec_xbrl_facts-limit-3600-2026-11-29.json`, `task-memory-sec_reference_daily-2026-11-29.json`, `task-memory-marts_build-2026-11-29.json`, `task-memory-dag-processor-limit-800-2026-11-29.json` | The memory of a container and of its new processes, five times a second, during one run | `benchmarks/p2_host/task_memory.py` |
| `task-durations-2026-11-29.txt` | The day units of the two GKG days, and the durations of the tasks and runs which the report names | Four queries |
| `latency-2026-11-29.json` | The three latencies of the 102 files | `benchmarks/p1_backfill/latency.py` |
| `gdelt-not-found-probe-2026-11-29.txt` | The answers of the GDELT file server to the host and to the laptop | `curl` |
| `benchmarks/p3_host/results/instance-events-2026-11-28-to-2026-12-03.json` | Each stop and start of the instance from 2026-11-28 to 2026-12-03, with the caller and the result of each call, and the interruptions of each day. The file of the section which was added in phase P3 | `benchmarks/p3_host/instance_events.py` |
