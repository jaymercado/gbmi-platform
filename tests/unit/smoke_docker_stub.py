"""A stand-in for docker in the test of the smoke test (test_smoke_host.py).

The stand-in answers each call as a sound host would. A JSON file keeps a small state: the
pause state of the DAG marts_build, the runs which the next looks find, the state of the tracer
run, and the calls for the two DAGs in order.
"""

import json
import os
import sys
from pathlib import Path
from typing import NoReturn

arguments = sys.argv[1:]
line = " ".join(arguments)
path = Path(os.environ["STUB_STATE"])
state = json.loads(path.read_text(encoding="utf-8"))


def done(code: int = 0, text: str | None = None, error: str | None = None) -> NoReturn:
    if text is not None:
        print(text)
    if error is not None:
        print(error, file=sys.stderr)
    path.write_text(json.dumps(state), encoding="utf-8")
    sys.exit(code)


def after(flag: str) -> str:
    return arguments[arguments.index(flag) + 1]


def airflow(command: list[str]) -> NoReturn:
    kind, dag = " ".join(command[:2]), (command[2] if len(command) > 2 else "")
    if kind == "dags list-import-errors":
        done(text="[]")
    if kind == "pools list":
        pools = ("default_pool", "sec_api", "silver_writer", "heavy")
        done(text=json.dumps([{"pool": pool, "slots": "1"} for pool in pools]))
    if dag == "marts_build" and kind == "dags details":
        state["calls"].append("details")
        if state.get("details_exit"):
            done(state["details_exit"])
        paused = "True" if state["paused"] else "False"
        done(text=json.dumps([{"dag_id": dag, "is_paused": paused, "is_stale": "False"}]))
    if dag == "marts_build" and kind == "dags list-runs":
        which = after("--state")
        state["calls"].append(f"list-runs {which}")
        number = state[which].pop(0) if state[which] else 0
        runs = [
            {"dag_id": dag, "run_id": f"run-{index}", "state": which} for index in range(number)
        ]
        done(text=json.dumps(runs))
    if dag == "marts_build" and kind in ("dags pause", "dags unpause"):
        state["calls"].append(command[1])
        state["paused"] = kind == "dags pause"
        done()
    if dag == "tracer_gdelt_events":
        note = " while marts_build is paused" if state["paused"] else ""
        state["calls"].append(f"tracer {command[1]}{note}")
        done(text=state["tracer"] if kind == "dags state" else None)
    done(64, error=f"unexpected call of airflow: {line}")


def clickhouse(query: str) -> NoReturn:
    if query == "SELECT version()":
        done(text="26.8.51.4")
    if query == "SHOW DATABASES":
        names = ["default", "lake", "staging", "intermediate", "marts", "ops", "seeds"]
        done(text="\n".join(names))
    if query == "SHOW ROLES":
        done(text="\n".join(["dbt_rw", "bi_ro", "pipeline_rw"]))
    if query.startswith("INSERT INTO FUNCTION s3("):
        with_role = "role_arn" in query
        refusal = "is not authorized to perform: s3:PutObject" if with_role else "ACCESS_DENIED"
        done(1, error=f"Code: 497. DB::Exception: {refusal}")
    if query.startswith("SELECT count() FROM postgresql("):
        done(text="9")
    done(text="1")


if "airflow" in arguments:
    airflow(arguments[arguments.index("airflow") + 1 :])
if f" {line} ".find(" ps ") >= 0:
    if "{{.Health}}" in line:
        state.setdefault("health_asked", []).append(arguments[-1])
        done(text="healthy")
    if "{{.ExitCode}}" in line:
        done(text="0")
    done()
if "printenv" in arguments:
    values = {"GBMI_TASK_RETRIES": "3", "GBMI_PIPELINE_VERSION": os.environ["GBMI_RELEASE"]}
    done(text=values[arguments[-1]])
if "clickhouse-client" in arguments:
    clickhouse(after("--query"))
if "psql" in arguments:
    if "pg_database" in after("-c"):
        done(text="\n".join(["postgres", "airflow", "gbmi", "metabase"]))
    done(text=os.environ["STUB_MIGRATION"])
done()
