# ADR-0006: Orchestration with Airflow standalone in Docker

- **Status:** Accepted (2026-12-08)
- **中文:** [0006-airflow-standalone-docker_zh.md](0006-airflow-standalone-docker_zh.md)

## Context

Until week 3 the pipeline ran with `python run_pipeline.py`. We need daily scheduling, retries, visible per-step status and logs, and a setup a reviewer can start with one command. Everything runs on one laptop.

## Decision

- **Apache Airflow 3** in Docker Compose: one `postgres` container (Airflow metadata only) and one `airflow` container running `airflow standalone` (scheduler, API server/UI, DAG processor, triggerer) with the LocalExecutor.
- The project folder is mounted at `/opt/project`; the DAG calls the existing `src/extract.py` and `dbt`, no logic is duplicated.
- The pipeline's Python packages live in a **separate virtualenv** (`/opt/pipeline_venv`) inside the image, because Airflow pins different versions of SQLAlchemy and pandas.
- DAG `cancer_trials_pipeline`: `extract → source_freshness → dbt_build → record_run`, daily 07:00 Europe/Berlin, `catchup=False` (the watermark decides what to load, not the run date), `max_active_runs=1` (DuckDB single writer).
- Retries: `extract` 1 retry after 5 min (on top of 3 per-table retries in the script); `source_freshness` and `dbt_build` no retry (same data gives the same result).
- `record_run` always runs, appends to `logs/run_history.jsonl`, and then fails if an earlier step failed, so the DAG run is not shown as successful.
- In the container dbt uses 2 threads and DuckDB a 2 GB memory limit (spills to disk), after an out-of-memory failure (F1).

## Alternatives considered

| Option | Why not |
|---|---|
| Cron / Windows Task Scheduler + `run_pipeline.py` | No UI, no per-step retries, no run history beyond our own file |
| Full Airflow Compose (separate scheduler, API server, workers, Celery, Redis) | Production-like but heavy for one laptop (memory) |
| Dagster / Prefect | Good options; Airflow is the most widely used orchestrator in data engineering job postings |
| Install dbt into Airflow's own environment | Dependency conflicts (SQLAlchemy, pandas) |

## Consequences

- One command starts everything (`docker compose up -d`); runs, retries and logs are visible in the UI.
- Runs only while the laptop and Docker are on; a missed run is caught up once.
- `standalone` starts all components together; the first task after a start can fail before the API server is ready and recovers on retry (F2). Not for production.
- No alerting yet: failures are visible in the UI and `run_history.jsonl` only.
- 2 threads make `dbt build` ~25 % slower (24 s → 30 s) in exchange for stability.
- Production path: same image on a server or managed Airflow, separate components with health checks, object storage for Bronze, failure alerts.
