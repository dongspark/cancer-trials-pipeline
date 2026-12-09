# Failure log and drills (Week 3)

Raw evidence collected while testing the pipeline. Source material for `runbook.md`.
F = failure that happened by itself, D = deliberate drill.

---

## F1 - dbt runs out of memory in Docker (2026-12-08)

| | |
|---|---|
| Symptom | Airflow: `dbt_build` red, `record_run` red. `run_history.jsonl`: status failed. |
| Detection | Airflow task log only shows `exit code 1`. Real cause in `transform/logs/dbt.log`: `IO Error: Could not read from file ".../studies/...parquet": Cannot allocate memory` in `silver_studies`. |
| Impact | `dbt build` skipped 40 downstream models/tests. Gold kept the previous run's tables, no bad data published. |
| Root cause | dbt ran 4 threads, DuckDB had no memory limit; together with Airflow the container ran out of memory. |
| Fix | `profiles.yml`: threads and `memory_limit` from env vars; Docker sets `DBT_THREADS=2`, `DUCKDB_MEMORY_LIMIT=2GB` (DuckDB spills to disk instead of crashing). dbt_build ~24 s -> ~30 s. |
| Recovery | Rerun. Safe: Bronze is append-only, Silver/Gold are rebuilt in full. |

## F2 - first task fails right after the laptop wakes up (2026-12-09)

| | |
|---|---|
| Symptom | Scheduled 07:00 run started at ~09:56 (laptop was off), `extract` orange "up for retry". |
| Detection | `pipeline.log` empty for today, so extract.py never started. `docker compose logs airflow`: `httpx.ConnectError: [Errno 111] Connection refused` at 08:56:53 UTC; API server only came up at 08:56:48. |
| Root cause | `airflow standalone` starts scheduler and API server together; the scheduler queued the task before the Task Execution API was ready. |
| Impact | None. Failed before any file was written; watermark unchanged. |
| Recovery | Automatic: Airflow retry after 5 min succeeded. |
| Proper fix (production) | Run scheduler, API server and workers as separate services with health checks. Documented as a known limitation of the local setup. |

## D1 - extract interrupted halfway (2026-12-09)

**How:** triggered an incremental run, marked `extract` as failed in the Airflow UI ~10 s in (Airflow sends SIGTERM).

**Observed (before fix)**

| Check | Result |
|---|---|
| Watermark | unchanged (2026-12-08) - OK |
| Tables finished before the kill (5 of 12) | written to Bronze with load_id 20261209_092531 - OK, Silver picks the latest load per study |
| Table being written (conditions) | folder `_incomplete_20261209_092531` left behind - NOT OK |
| pipeline.log | stops at `conditions part=1`, no failure line - NOT OK |
| run_history.jsonl | extract failed, later steps upstream_failed - OK |
| dbt reads the leftover? | No: sources read `<table>/<load_date>/*.parquet` only, the leftover is one level deeper |

**Root cause:** Python dies immediately on SIGTERM, so the `except` cleanup and logging never ran.

**Fix (`src/extract.py`)**
1. SIGTERM is turned into an exception: normal error path runs, the batch folder is removed, one line `run=failed load_id=... table=... error=... watermark_unchanged=...` is logged.
2. At the start of every run, leftover `_incomplete_*` folders are removed (covers SIGKILL / power loss, which cannot be caught).

Verified with a fake database (SIGTERM during `conditions`): old leftover removed, new batch folder removed, error line written, no watermark written, non-zero exit.

**Recovery run (after fix)**

| Check | Result |
|---|---|
| Leftover folder | removed: `cleanup removed_leftover=conditions/load_date=2026-12-09/_incomplete_20261209_092531` |
| New load | all 12 tables, load_id 20261209_092806 |
| Watermark | 2026-12-08 -> 2026-12-08 (AACT had no newer updates; correct) |
| Duplicates | none: `dbt build` PASS=93, incl. unique tests on Silver/Gold and row-count checks |
| Partial load 092531 | stays in Bronze (append-only), superseded by 092806 in Silver |
