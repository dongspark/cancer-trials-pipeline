# Runbook

> 中文版: [runbook_zh.md](runbook_zh.md)

How to operate the pipeline day to day, and what to do when a run fails.
Every failure case below was seen in a real run or reproduced on purpose; the evidence is in [failure_drills.md](failure_drills.md).

---

## 1. Where to look

| What | Where | Use it for |
|---|---|---|
| Airflow UI | http://localhost:8081, DAG `cancer_trials_pipeline` | Which run and which task failed; task logs per attempt |
| Run history | `logs/run_history.jsonl` (one JSON line per run, local and Airflow) | Status of every step of every run, mode, duration |
| Extract log | `logs/pipeline.log` | Per table: rows, batches, retries, watermark, `run=failed` line with the table and error |
| dbt log | `transform/logs/dbt.log` | The real error behind a red `dbt_build` / `source_freshness` (Airflow only shows `exit code 1`) |
| Airflow service log | `docker compose logs airflow --since 30m` | Problems of Airflow itself (startup, executor) |
| Freshness results | `transform/target/sources.json` | Newest timestamp per source and the thresholds used |
| Row-count history | table `pipeline_row_counts` | Size of 11 key tables after every dbt run |
| Invalid records | table `quarantine_records` | Rule, severity, trial, record id and the bad value |
| Watermark | `data/state/watermark.json` | Which `last_update_posted_date` the next incremental run starts from |

Rule of thumb: **Airflow tells you *where* it failed, the project logs tell you *why*.**

---

## 2. Routine operations

All commands from the project root.

### Start and stop Airflow

| Task | Command |
|---|---|
| Start (first time, or after `requirements.txt` / `Dockerfile` changed) | `docker compose up -d --build` |
| Start | `docker compose up -d` |
| Stop (history is kept in Docker volumes) | `docker compose down` |
| Follow the Airflow log | `docker compose logs -f airflow` |

The DAG runs daily at 07:00 Europe/Berlin. A run missed while the laptop was off is started once when Airflow comes back (not one run per missed day).

### Trigger a run

Airflow UI → `cancer_trials_pipeline` → **Trigger**, parameter `mode`:

| mode | When |
|---|---|
| `incremental` (default) | Normal runs. Studies changed since the watermark plus all their child rows. |
| `backfill` + `since = YYYY-MM-DD` | Re-extract studies updated since a date, e.g. after a bug fix in extract. Watermark never moves backwards. |
| `full` | Re-extract everything (~15 min, ~13.6 M rows). Use rarely, e.g. to pick up rows deleted in AACT. |

### Without Airflow

| Task | Command |
|---|---|
| Whole pipeline | `python run_pipeline.py` (same flags: `--full-refresh`, `--since`) |
| Only freshness | `cd transform && dbt source freshness` |
| Only Silver/Gold + tests | `cd transform && dbt build` |
| Look at a table | `cd transform && dbt show --select gold_burden_gap` |

**Never run a local pipeline while an Airflow run is active.** DuckDB allows one writer; the second one fails with a lock error.

### Run a dbt command inside the Airflow container

```bash
docker compose exec airflow bash -c "cd /opt/project/transform && /opt/pipeline_venv/bin/dbt source freshness --profiles-dir ."
```

---

## 3. A run failed: triage

1. Airflow UI: find the first red task of the run.
2. Go to the matching section:

| First red task | Section |
|---|---|
| `extract` (or orange *up for retry*) | 4.1 |
| `source_freshness` | 4.2 |
| `dbt_build` | 4.3 |
| only `record_run` | 4.4 |
| nothing runs at all | 4.5 |

3. After the fix, trigger an `incremental` run. **Reruns are always safe:** Bronze is append-only, Silver keeps only the latest load per study, Silver/Gold are rebuilt in full, and the watermark only moves after a fully successful extract.

---

## 4. Playbooks

### 4.1 `extract` failed

**a) Orange "up for retry" right after the laptop/Docker started** (F2)
- Check: `pipeline.log` has no line for this run; `docker compose logs airflow` shows `httpx.ConnectError: [Errno 111] Connection refused`.
- Cause: the scheduler queued the task before Airflow's API server was up (`airflow standalone` starts both together).
- Action: none. The retry 5 minutes later succeeds.

**b) Connection to AACT failed**
- Check: `pipeline.log` → `status=retry ... error=...`, then `status=failed attempts=3`.
- Causes: AACT down or in maintenance, no internet, wrong or expired credentials in `.env`.
- Action: `python src/test_connection.py`. Fix `.env` if needed (restart Airflow afterwards: `docker compose up -d`, the container reads `.env` at start). If AACT is down, wait and rerun.

**c) Run was interrupted** (task marked failed, timeout, container stopped) (D1)
- Check: `pipeline.log` → `run=failed load_id=... table=<table> error=received signal 15 (SIGTERM) watermark_unchanged=...`.
- State: tables finished before the interruption are in Bronze (harmless, superseded by the next load); the table being written was cleaned up; watermark unchanged.
- Action: rerun. If the process was killed hard (power loss, `kill -9`), a folder `_incomplete_<load_id>` can remain. dbt never reads it, and the next run removes it (`cleanup removed_leftover=...`).

### 4.2 `source_freshness` failed (D2)

- Check: task log or `dbt.log` → `ERROR STALE freshness of bronze.studies`; details in `target/sources.json`.
- Meaning: the newest `last_update_posted_date` in AACT is more than 7 days old. Silver/Gold were **not** rebuilt; the dashboard still shows the last good state.
- Action:
  1. Check the AACT website for announced outages.
  2. If AACT is just late: do nothing, the next scheduled run continues automatically.
  3. If the data is known to be fine and must be published anyway: raise `error_after` in `transform/models/sources.yml` for one run, run, then change it back.
- Warnings (`WARN`, task stays green): `_extracted_at` older than 2 days (our extract did not run) or AACT data older than 3 days (normal after weekends and holidays). Look at it if it repeats.

### 4.3 `dbt_build` failed

First find the real error: `transform/logs/dbt.log`, search for `ERROR` or `FAIL`. The Airflow log only ends with `exit code 1`.

| Message in dbt.log | Meaning | Action |
|---|---|---|
| `Cannot allocate memory` (F1) | DuckDB ran out of memory in the container | Rerun. If it repeats: lower `DUCKDB_MEMORY_LIMIT` / `DBT_THREADS` in `docker-compose.yml`, or give Docker Desktop more memory |
| `Could not set lock on file ... warehouse.duckdb` | Another process writes to DuckDB (local run, DBeaver, a notebook) | Close the other process, rerun |
| `FAIL ... unique_...` or `relationships_...` (D4) | Structural problem: duplicate key or orphan rows. Usually an incomplete or doubled extract | See the failing rows: `dbt test --select <test name> --store-failures`, then `dbt show --inline "select * from main_dbt_test__audit.<test name>"`. Look the keys up in the Silver table: its `_load_id` column names the Bronze load they came from. Fix or archive them, rerun (or `mode=backfill` from the last good day). Do not loosen the test |
| `FAIL ... assert_row_count_no_sudden_drop` | A key table lost > 10 % rows since the last run | Compare in `pipeline_row_counts`. Look for an incomplete extract or a changed filter. If the drop is real and expected, rerun with `--vars '{row_count_max_drop_pct: 50}'` once |
| `FAIL ... assert_no_empty_tables` | A Silver/Gold table is empty | Almost always an upstream filter or source problem; check the model's input tables |
| `WARN ... assert_row_count_no_sudden_growth` | A table grew > 10 % | Expected after a backfill or full refresh; otherwise look at what was added |
| `WARN ... assert_quarantine_volume_is_normal` | One rule quarantined > 100 records | Check `quarantine_records` grouped by rule; a flood means AACT changed a format |

What is protected: dbt skips only the models downstream of the failed test, so the affected Gold tables keep their last good version. **Limitation:** the model that failed its own test was already rebuilt, so Silver can contain the bad rows until the next successful run (see D4).

### 4.4 Only `record_run` is red

`record_run` always runs. It fails on purpose when an earlier step failed, so that the whole run shows as failed; the first red task is the real problem. If `record_run` is the *only* failed task, it could not write `logs/run_history.jsonl` (check the task log), and the data itself is fine.

### 4.5 Nothing runs

| Check | Fix |
|---|---|
| Docker Desktop running? | Start it ("Start when you sign in" in Docker settings helps) |
| `docker compose ps` shows `airflow` up? | `docker compose up -d` |
| DAG switch on (not paused)? | Turn it on in the UI |
| Runs waiting (grey)? | Only one run at a time (`max_active_runs=1`, DuckDB has one writer); they start when the current run ends |
| UI not reachable on 8081? | Port in use: set `AIRFLOW_PORT=8082` in `.env`, `docker compose up -d` |
| DAG missing in the UI? | DAG import error: `docker compose logs airflow | grep -i error` |

---

## 5. Invalid records

Invalid values (coordinates out of range, minimum age above maximum age, ...) do **not** stop the run. They are listed in `quarantine_records` and excluded from the Gold tables they would distort (D3).

```bash
cd transform
dbt show --inline "select rule_name, severity, count(*) from quarantine_records group by all"
dbt show --inline "select * from quarantine_records where rule_name = 'facility_coordinates_out_of_range'"
```

Silver keeps the value as delivered, so the source can always be compared with what Gold shows.

---

## 6. Maintenance

| Item | Why | What to do |
|---|---|---|
| `data/warehouse.duckdb` grows (3.5 GB on 2026-12-09) | Silver/Gold are rebuilt every run; DuckDB reuses freed space but the file does not shrink | If it keeps growing: stop Airflow, delete the file, `dbt build` recreates it from Bronze (note: `pipeline_row_counts` history is lost) |
| Bronze keeps every load | Append-only by design | Occasionally: `mode=full`, then archive older `load_date=` folders |
| Rows deleted in AACT stay in old Bronze loads | Incremental only sees changed studies | A `mode=full` run now and then |
| Drill data | `scripts/make_drill_records.py` | `--remove` moves it to `data/_drill_archive/` |
