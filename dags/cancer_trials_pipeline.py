"""Airflow DAG: AACT -> Bronze -> dbt (Silver + Gold + tests) -> run record.

Same steps as run_pipeline.py, but each step is its own Airflow task, so you can
see, retry and rerun them one by one in the Airflow UI.

    extract  ->  source_freshness  ->  dbt_build  ->  record_run

Trigger options (Airflow UI: "Trigger DAG" -> parameters):
    mode = incremental   only studies changed since the watermark (default, daily schedule)
    mode = full          re-extract everything (--full-refresh)
    mode = backfill      re-extract studies updated since `since` (YYYY-MM-DD)
"""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param, TriggerRule

# Paths inside the container (docker-compose.yml mounts the project folder here)
PROJECT_DIR = os.environ.get("PIPELINE_PROJECT_DIR", "/opt/project")
VENV_BIN = os.environ.get("PIPELINE_VENV_BIN", "/opt/pipeline_venv/bin")
STEP_TASKS = ["extract", "source_freshness", "dbt_build"]


# ---------------------------------------------------------------
# Step 1: extract. The mode decides which flags extract.py gets.
# ---------------------------------------------------------------
EXTRACT_CMD = f"""
set -euo pipefail
cd "{PROJECT_DIR}"
{{% if params.mode == 'backfill' and not params.since %}}
echo "mode=backfill needs a 'since' date (YYYY-MM-DD)" >&2
exit 1
{{% endif %}}
"{VENV_BIN}/python" src/extract.py{{% if params.mode == 'full' %}} --full-refresh{{% elif params.mode == 'backfill' %}} --since "{{{{ params.since }}}}"{{% endif %}}
"""

# ---------------------------------------------------------------
# Step 2: is the data fresh enough to build on? (rules in transform/models/sources.yml)
#   warn  -> exit code 0, the run continues; the warning is in this task's log
#   error -> exit code 1, dbt_build does not run, Silver/Gold keep yesterday's state
# ---------------------------------------------------------------
FRESHNESS_CMD = f"""
set -euo pipefail
cd "{PROJECT_DIR}/transform"
"{VENV_BIN}/dbt" source freshness --profiles-dir .
"""

# ---------------------------------------------------------------
# Step 3: dbt build = seed + run + test in dependency order.
# A failed test stops the models that depend on it (Gold is not built on bad Silver).
# ---------------------------------------------------------------
DBT_CMD = f"""
set -euo pipefail
cd "{PROJECT_DIR}/transform"
"{VENV_BIN}/dbt" build --profiles-dir .
"""


# ---------------------------------------------------------------
# Step 4: write one line per run to logs/run_history.jsonl
# (same file run_pipeline.py writes, so local and Airflow runs sit side by side)
# ---------------------------------------------------------------
def record_run(ti, dag_run, params, **_):
    states = ti.get_task_states(
        dag_id=dag_run.dag_id, task_ids=STEP_TASKS, run_ids=[dag_run.run_id]
    ).get(dag_run.run_id, {})

    steps = [{"name": t, "status": str(states.get(t))} for t in STEP_TASKS]
    failed = [s["name"] for s in steps if s["status"] != "success"]

    started = dag_run.start_date
    record = {
        "started_at": started.isoformat(timespec="seconds") if started else None,
        "mode": params["mode"],
        "orchestrator": "airflow",
        "run_id": dag_run.run_id,
        "steps": steps,
        "status": "failed" if failed else "success",
        "duration_s": round((datetime.now(timezone.utc) - started).total_seconds(), 1) if started else None,
    }
    log_dir = Path(PROJECT_DIR) / "logs"
    log_dir.mkdir(exist_ok=True)
    with open(log_dir / "run_history.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")
    print(json.dumps(record, indent=2))

    # This task always runs (trigger_rule=all_done). Without this raise, the DAG run
    # would show "success" even when extract or dbt failed, because record_run is the
    # last task and Airflow judges the run by its last tasks.
    if failed:
        raise RuntimeError(f"pipeline failed at: {', '.join(failed)}")


with DAG(
    dag_id="cancer_trials_pipeline",
    description="AACT -> Bronze -> dbt Silver/Gold -> run record",
    schedule="0 7 * * *",                       # daily 07:00 Berlin; AACT refreshes once a day
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Berlin"),
    catchup=False,                              # watermark decides what to load, not the run date
    max_active_runs=1,                          # DuckDB allows one writer at a time
    default_args={
        "retries": 1,                           # extract.py already retries per table; this is a 2nd safety net
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
    },
    params={
        "mode": Param("incremental", enum=["incremental", "full", "backfill"],
                      description="incremental = since watermark; full = everything; backfill = since a date"),
        # optional: null allowed, so the UI does not force a value for incremental/full runs
        "since": Param(None, type=["null", "string"], format="date",
                       description="Only for mode=backfill: YYYY-MM-DD (leave empty otherwise)"),
    },
    tags=["capstone", "aact", "dbt"],
) as dag:

    extract = BashOperator(task_id="extract", bash_command=EXTRACT_CMD)

    # no retry: stale source data will still be stale 5 minutes later
    source_freshness = BashOperator(task_id="source_freshness", bash_command=FRESHNESS_CMD, retries=0)

    # no retry: a failed dbt test will fail again with the same data
    dbt_build = BashOperator(task_id="dbt_build", bash_command=DBT_CMD, retries=0)

    record = PythonOperator(
        task_id="record_run",
        python_callable=record_run,
        trigger_rule=TriggerRule.ALL_DONE,
        retries=0,
    )

    extract >> source_freshness >> dbt_build >> record
