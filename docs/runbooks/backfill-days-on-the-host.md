# Runbook: backfill a range of days on the AWS host (drill DR1)

| | |
|---|---|
| **Pipelines** | PL-1, PL-2 and PL-7 with entity resolution: the DAGs `gdelt_ingest`, `gdelt_silver_daily`, `er_resolve` and `marts_build`, driven by `drills/dr1_backfill.py` (blueprint §9.8; week 4 plan §3.3) |
| **Written** | 2026-12-02 as a draft (phase P3, work package WP-13); corrected on 2026-12-03 after the backfill of 32 days on the host (work packages WP-15 and WP-16) |
| **Proved by** | The backfill of the 32 days from 2026-10-26 to 2026-11-26 on the host on 2026-12-03 (P3 status report, section WP-15; the summary of each phase is in `benchmarks/p3_host/results/`). `tests/unit/test_dr1_backfill.py` (each phase against a stand-in for the stack), `tests/unit/test_host_tool.py` (the command of the laptop), and one run of the six phases for two days on the working stack of the laptop (section WP-12) |

A **backfill** brings a range of past UTC days from the files of GDELT to the marts. The drill script does the work in six **phases**. Each phase reads the state of the stack first and does the missing work only, so a phase which was cut starts again and continues. The words of the runbook:

- The **range** is the first and the last day of the backfill, for example `2026-10-26` to `2026-11-26`. The phases `enqueue` and `drain` name the whole range. The phases `silver`, `rebuild` and `assert` can name a part of the range (rule 6). The phase `marts` reads the whole stack, whatever range the command names.
- The **summary** of a phase is one JSON document: the status (`done`, `nothing_to_do` or `failed`), the error and the facts which the phase read. The script stores each summary below `artifacts/drills/` of the ops bucket.
- A **comparable pair** is two recorded builds of one mart partition which read the same inputs: the same silver version and, for a mart which reads the bridge, the same match version and the same revision of the bridge. The three news aggregates read the bridge; a fact by day and the events mart do not.

Every command of the runbook runs on the laptop, in the repository folder, unless the text says "on the host". The commands need a sign-in: `aws login --remote --profile gbmi-login` (see `infra/terraform/README.md`).

## The rules

1. **One phase at a time, in the order of the table below.** A phase has two hours. A phase which reaches its limit, or which a stop of the host cuts, is started again with the same command. A lock on the host keeps a second phase away while one runs: the command of the second phase ends with the exit code 75 and changes nothing.
2. **No deployment while a phase runs**, and no phase while a deployment runs: a deployment restarts the scheduler, which ends the runs of the phase.
3. **No phase starts between 05:00 and 07:10 UTC.** The three SEC jobs and the daily run of `marts_build` own the hours.
4. **The host stops at 08:00 UTC.** A phase which the stop cuts continues after the next start of the host. The phase `silver` builds a day in 2 to 3.5 minutes: name a part of the range which ends before the stop (rule 6).
5. **`er_resolve` stays paused from the phase `marts` to the phase `assert`.** A new publication between two builds changes the revision of the bridge, and the two builds of an aggregate are then no comparable pair.
6. **A backfill can run in parts.** The phases `silver`, `rebuild` and `assert` take a part of the range, so that each part fits between the fixed hours of the host. Between two parts both DAGs can be switched on: `er_resolve` then decides the strings of the days which have a day build, and `marts_build` builds the days, ten in one run. Before the next part of the phase `silver`, pause both DAGs again (Diagnosis, step 1). On 2026-12-03 the phase `silver` ran in three parts: 12, 8 and 12 days.
7. **The catch-up of `er_resolve` needs memory for every string which is decided on the UTC date of the catch-up.** A run on the published match version reads every row of the unit of its UTC date of the decision table, adds the new decisions and replaces the unit. After a backfill, each new string of the back-filled days is decided on the date of the catch-up, and every later run of the same date which finds a new string reads the whole unit again. On 2026-12-03 the unit held 770,597 rows after the catch-up: the largest run needed 2,332 MiB in its process, and a later hourly run which added 3,495 strings needed 2,111 MiB, against 381 MiB in a routine hour. A run without a new string does not read the unit. The first twelve days of the backfill brought 258,076 new strings and the scheduler container to 2,241 MiB. Before the phase `marts` of a backfill of more than five days, less than half of the twelve days, stop Metabase and lift the limit of the scheduler container; the limit of the release comes back after the first run of `er_resolve` of the next UTC date (Recovery steps, "The limit of the scheduler container").
8. **A stop of the host by the Spot service cuts a phase and loses no work.** The host is a Spot instance: AWS can stop the host at any time and starts the host again when capacity is free (ADR-011). Airflow keeps a backfill and each run in its database. After a start, the scheduler starts the tasks again which the stop cut: the backfill of the phase `silver` goes on with the next day, and a run of `er_resolve` or of `marts_build` which was inside ends by itself. Start the command of the phase again after the start (Recovery steps, "The host was stopped during a phase"). On 2026-12-03 the Spot service stopped the host seven times during the last part of the backfill: the phases `silver` and `rebuild` were started four times each, ten runs had a stop inside, and each of the ten runs ended with success.

## How long a backfill takes

Measured on 2026-12-03 on the host (`t4g.large`, 2 vCPUs), for the 32 days from 2026-10-26 to 2026-11-26.

| Phase | Work | Measured |
|---|---|---|
| `enqueue` | 9,216 ledger rows: 96 slots of three feeds for each day | 6 seconds |
| `drain` | 9,216 files | 13 minutes: seven runs of `gdelt_ingest`, a run with 1,500 files in 76 to 121 seconds |
| `silver` | 32 day builds, the three feeds of a day one after another | 2 to 3.5 minutes for a day; 122 minutes for the 32 day builds together |
| `marts` | Four runs of `er_resolve` for 765,805 new strings; four runs of `marts_build` for the first build of the 32 days, ten days in one run | 51 to 97 seconds for a run of `er_resolve`; about 5 minutes for a run of `marts_build` with ten days (284 to 328 seconds) |
| `rebuild` | A second build of each partition, ten days in one run of `marts_build` | 278 seconds for a run with ten days, without a stop of the host |
| `assert` | 72 partitions compared | 2 seconds |

## Symptom

- The marts of the host hold no rows for days which GDELT still serves: after the first deployment of a phase, or after the host was stopped for more than seven days. The routine jobs look back seven days.
- `gbmi marts status` on the host shows no watermark for the days, and `gbmi ledger status` shows no slot for the days.

## Detection

```bash
# The host runs, and the release is the one which holds the drill script.
make host-status
```

On the host (`make host-shell`; a command of Docker needs `sudo` there), for the range of the backfill:

```bash
sudo docker exec gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/gbmi ledger status --from 2026-10-26 --to 2026-11-26
sudo docker exec gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/gbmi silver days --from 2026-10-26 --to 2026-11-26
sudo docker exec gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/gbmi marts status
```

The first command shows the slots of each day by state, the second the days with a day build of each silver table, and the third the stale days and the partitions which are set aside.

## Diagnosis

Before the first phase, on the host:

1. **The DAGs.** Pause `er_resolve` and `marts_build`: the daily builds of the phase `silver` hold the pool `silver_writer`, which the two DAGs need too. Pause a DAG at a moment at which the DAG has no run which runs or waits: Airflow starts no task of a run inside a paused DAG, so such a run does not end before the DAG is switched on again. The two list commands of a DAG have to show no run before the pause.

   ```bash
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags list-runs er_resolve --state running
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags list-runs er_resolve --state queued
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags pause er_resolve
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags list-runs marts_build --state running
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags list-runs marts_build --state queued
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags pause marts_build
   ```

2. **A published match version.** `gbmi er status` names a match version. Without one, the phase `marts` stops: start one run of `er_resolve` with the parameter `promote_aliases` first.
3. **No partition is set aside.** `gbmi marts status` lists no partition below `set_aside`. A partition which is set aside stops the phase `marts`: build the partition with the parameter `partitions` first.
4. **The clock.** Read rules 3 and 4, and start a phase only when the phase can end before 05:00 UTC or starts after 07:10 UTC.
5. **The hourly silver job.** `gdelt_silver_hourly` builds hour units for the verified slots of its trailing seven days. When the range of the backfill reaches into the seven days, the job builds up to 48 hour units of the newest days of the range in one run and holds the pool `silver_writer` for about five minutes; a day build of the backfill waits for the pool. No data is wrong: the day build of a day replaces the hour units of the day. On 2026-12-03 one day build waited 5.5 minutes.

## Recovery steps

Each phase is one command of the laptop. The command starts the script of the deployed release on the host through Systems Manager, asks for the status every 15 seconds, and prints the last lines of the progress and the summary of the phase.

```bash
make host-drill PHASE=enqueue FROM=2026-10-26 TO=2026-11-26
```

| Phase | What the phase does | The phase fails when |
|---|---|---|
| `enqueue` | Reads the master list of GDELT and creates the ledger rows of the range | A command of the phase fails. A slot which the master list does not name does not fail the phase: the slot stays `expected`, and the summary lists the days with such a slot below `days_with_a_slot_which_is_still_expected`. Read the list before the phase `drain`: the phase `assert` counts each of the slots against the completeness of its day |
| `drain` | Runs `gdelt_ingest` with a batch limit of 1,500 files until no slot of the range is `listed` | A slot is `quarantined`, or two runs in a row bring no progress: decide each slot with the runbook [a slot is quarantined or overdue](gdelt-slot-quarantined-or-overdue.md), then start the phase again |
| `silver` | Creates one backfill of `gdelt_silver_daily`, from the first to the last day of the named range without a day build of every table, and waits for the runs. Airflow creates a run for a day which has no run and for a day whose run failed; a day whose run succeeded gets no second run. A dry run comes first: the dry run has to name each day without a day build, and no day outside the days of the backfill. A backfill which runs already is not created a second time | Days stay without a day build: read the runs of `gdelt_silver_daily` and the runbook [a silver build failed](silver-build-failed-or-wrong-data.md), then start the phase again; a failed run of the backfill is built again. The dry run names no run for a day without a day build: a run of the day exists which succeeded, runs or waits; the summary names the day, and one run of `gdelt_silver_daily` which names the day with the parameter `day` builds the day |
| `marts` | Runs `er_resolve` until the publication has read every unit, and leaves `er_resolve` paused. Then runs `marts_build` until no day of a fact and no month of the events mart is stale: the first run of a stack in the mode `daily`, each later run in the mode `hourly`. The phase pauses a DAG only at a moment at which no run of the DAG runs or waits | No match version is published, a partition is set aside, or a run fails: the summary names the cause |
| `rebuild` | Names each day of a fact, and one day of each month of an aggregate or of the events mart, which has no comparable pair of builds, ten days in one run of `marts_build`. The phase makes one pass: a partition whose two newest builds read different inputs after the pass needs the phase once more | `er_resolve` is switched on: pause the DAG, then start the phase again |
| `assert` | Compares the two newest builds of each mart partition of the range, and reads the completeness of each day | A partition has fewer than two builds, the two builds read different inputs, the two builds differ in rows or in the content digest, or a day has a completeness below 99.5% |

After the phase `assert` has passed, on the host:

```bash
sudo docker exec gbmi-airflow-scheduler-1 airflow dags unpause er_resolve
sudo docker exec gbmi-airflow-scheduler-1 airflow dags unpause marts_build
```

### The limit of the scheduler container

The limit of the release for the scheduler container is the value `mem_limit` of the service in `compose/compose.prod.yaml`: 2,400 MiB with the final limits of phase P3 (week 4 plan, change C69). The limit is enough for a routine run, and too little for the catch-up of rule 7. Before the phase `marts`, on the laptop and then on the host:

```bash
# On the laptop: Metabase does not run during the catch-up.
make host-bi-down
```

```bash
# On the host: the limit of the running container, with the swap limit in the same command.
sudo docker update --memory 4500m --memory-swap 9000m gbmi-airflow-scheduler-1
```

The task `resolve` of a run of `er_resolve` returns the peak of its process as `peak_memory_mib`. On 2026-12-03 the container held at most 3,410 MiB under the lifted limit of 4,500 MiB.

The lifted limit stays until the first run of `er_resolve` of the next UTC date has ended: the unit of the new date starts empty. Then, on the host:

```bash
# The limit of the release and twice the limit: 2400m and 4800m with the final limits of phase P3.
sudo docker update --memory 2400m --memory-swap 4800m gbmi-airflow-scheduler-1
sudo docker inspect -f '{{.HostConfig.Memory}}' gbmi-airflow-scheduler-1
```

A deployment creates the container again with the limit of the release: do not deploy between the catch-up and the end of its UTC date. A stop and a start of the host keep the container and its lifted limit: read the limit with the `docker inspect` command below after a start.

### The host was stopped during a phase

The command of the laptop loses the phase: the script of the phase ends with the host, and the lock of the phase is gone after the start. Then:

1. Wait for the start. `make host-status` shows the host and the release again.
2. Read the two DAGs on the host. A DAG which the cut phase had switched on stays switched on: after a cut phase `rebuild`, `marts_build` is switched on. `er_resolve` has to be paused before the phases `rebuild` and `assert` (rule 5).

   ```bash
   sudo docker exec gbmi-airflow-scheduler-1 airflow dags list
   ```

3. Start the command of the phase again. The phase reads the state and waits for a run which is still inside: a run which the stop cut ends after the start, and its builds are recorded. A phase `rebuild` which starts while a cut run is still open names the days of the cut run again: the days then have three builds, and the phase `assert` compares the two newest.
4. A lifted limit of the scheduler container stays through a stop and a start ("The limit of the scheduler container").

A run of `marts_build` which fails after a start records no build, and each partition of the run then has one more planned run without a build. After three such runs a partition is set aside: build the partition with the parameter `partitions` (runbook [a mart build failed or a mart is stale](mart-build-failed-or-stale.md)).

### A phase was cut

Start the same command again. The phase `drain` continues with the slots which are still `listed`; the phase `silver` waits for a backfill which still runs and builds only the days which are left; the phases `marts` and `rebuild` plan from the watermarks and from the recorded builds.

### A DAG was paused with a run inside

A phase which reaches its limit while a run of a DAG still runs pauses the DAG anyway, when the phase found the DAG paused. The summary then names the DAG and its runs below `dags_paused_with_a_run_inside`. The runs go on when the DAG is switched on again: the next phase which needs the DAG switches the DAG on, and the two commands after the phase `assert` do the same.

### The command of the laptop ends before the phase

Systems Manager keeps the phase running when the laptop loses the connection or the sign-in ends. The command of the laptop then ends by itself, after 20 questions for the status without an answer, and names the id of the command on the host. Read the summary of the phase on the host:

```bash
sudo cat /tmp/gbmi-dr1-<phase>.json
sudo tail -n 40 /tmp/gbmi-dr1-<phase>.log
```

The progress file holds a few lines for a phase. The runs of the DAG show the progress of the phase `silver`: `airflow dags list-runs gdelt_silver_daily`, where the run of a day carries the id `backfill__<the day after>T16:25:00+00:00`.

## Verification

- The summary of the phase `assert` has the status `done`: `partitions_compared` equals `partitions`, `lowest_completeness` is 0.995 or more, and `problems` is empty.
- The evidence script reads the rows of the two news facts for each day, the rows of the four silver tables of the range and the planned and the built days of each run, on the host:

  ```bash
  cd /opt/gbmi/releases/"$(cat /opt/gbmi/DEPLOYED)"
  sudo docker exec -i gbmi-airflow-scheduler-1 /opt/venvs/gbmi/bin/python - --from 2026-10-26 --to 2026-11-26 < benchmarks/p3_host/evidence.py > /tmp/gbmi-evidence.json
  ```

  The two options name the range of the backfill. Without the two options the script reads the 30 days of phase P1.

- Both DAGs are switched on again, and the next scheduled run of each ends with success.
- The limit of the scheduler container is the limit of the release again: the `docker inspect` command above prints 2516582400 for a limit of 2,400 MiB.

## Prevention

- The routine jobs look back seven days: a stop of the host of up to seven days needs no backfill. A longer stop needs the runbook.
- A file which GDELT no longer serves for an old day stays `listed`. After a check of the master list, an operator confirms the slot as missing with a note ([a slot is quarantined or overdue](gdelt-slot-quarantined-or-overdue.md)); the completeness of the day then counts the slot as confirmed missing.
- The unit of a catch-up is not bounded yet: a unit of the decision table to which a run can append is an open item of the P3 status report (phase P4). Until then rule 7 applies to every backfill.
