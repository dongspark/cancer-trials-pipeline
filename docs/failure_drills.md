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

## D2 - source data is stale (2026-12-09)

**How:** temporarily set the `bronze.studies` freshness `error_after` from 7 days to 1 hour
(newest `last_update_posted_date` = 2026-12-08, so the check must fail), then triggered an incremental run.
Threshold restored to 7 days right after the drill (not committed).

| Check | Result |
|---|---|
| `extract` | success: Bronze got load 20261209_093449, watermark unchanged (2026-12-08) |
| `source_freshness` | failed: `ERROR STALE freshness of bronze.studies` in dbt.log, exit code 1 |
| `dbt_build` | upstream_failed: did not run |
| Silver / Gold | untouched: `warehouse.duckdb` last modified 09:29:05 UTC before and after the drill |
| `run_history.jsonl` | extract success, source_freshness failed, dbt_build upstream_failed, status failed |

**What it shows**
- Stale source data stops the run *before* Silver/Gold are rebuilt; the dashboard keeps showing the last good state instead of silently presenting old data as new.
- Bronze still receives the extract. Design choice: raw data is cheap to keep and the extract itself was correct; the gate protects the curated layers.
- Detection: red `source_freshness` task in Airflow; the task log names the stale source.
- Recovery: nothing to repair. When AACT catches up, the next scheduled run passes the gate and rebuilds Silver/Gold. If AACT stays stale on purpose (outage announced), a run can be forced by raising the threshold for one run.

## D3 - invalid records arrive (2026-12-09)

**How:** `python scripts/make_drill_records.py` writes two fake trials (NCT99999901/02, ids 9999999xx)
into `data/bronze/<table>/load_date=drill/`, then an incremental Airflow run.

| Record | Problem | Expected | Result |
|---|---|---|---|
| NCT99999901, site 999999901 (Berlin) | none | in Gold recruiting map | in `gold_recruiting_sites` |
| NCT99999901, site 999999902 | latitude 999 | quarantined, not in Gold | `quarantine_records`: `facility_coordinates_out_of_range`, `lat 999.0, lon 13.4`; not in Gold |
| NCT99999902 | min age 65 > max age 18 | whole trial quarantined | `quarantine_records`: `min_age_greater_than_max_age`, `min 65.0 y > max 18.0 y`; no site in Gold |

- Run status: all green, `dbt build` PASS=93. Bad values do not stop the pipeline; they are isolated.
- Silver keeps the records as delivered (latitude 999.0 is visible in `silver_facilities`), so nothing is lost and the source data can be compared with what Gold shows.
- Investigation: `quarantine_records` gives rule, severity, trial, record id and the offending values in one row. `python scripts/make_drill_records.py --check` prints it.
- The quarantine volume test (warn above 100 records per rule) did not fire for 2 records, as intended.

## D4 - duplicate key arrives (2026-12-09)

**How:** `python scripts/make_drill_records.py --duplicate` adds a second file in the same drill load that
repeats site 999999901, then an incremental Airflow run.

| Check | Result |
|---|---|
| `dbt_build` | failed: `FAIL 1 unique_silver_facilities_facility_id` (`Got 1 result`) - PASS=77 ERROR=1 SKIP=15 |
| Skipped | `gold_recruiting_sites`, `pipeline_row_counts` and their tests: Gold recruiting map keeps the previous good version |
| Not skipped | `gold_zombie_trials`, `gold_burden_gap` etc. do not depend on facilities, so they were rebuilt normally |
| `run_history.jsonl` | dbt_build failed, status failed |

**What it shows**
- A broken key is not something to quarantine (which of the two rows is right?), so it stops the affected part of the pipeline.
- dbt blocks only the models downstream of the failed test, not the whole project.
- **Limitation found:** dbt builds a model first and tests it afterwards, so `silver_facilities` itself *did* contain the duplicate after this run. Gold was protected, Silver was not. Acceptable here (the dashboard reads Gold only, Silver is rebuilt in full on the next run). Stricter option: write-audit-publish (build into a staging table, test, then swap).

**Recovery**
`python scripts/make_drill_records.py --remove` moved all drill files to `data/_drill_archive/` (nothing deleted),
then an incremental run: all green, `dbt build` PASS=93, duplicate gone from Silver, recruiting map rebuilt.

## D5 - changed and new records arrive (2026-12-09)

**How:** first drill load (`make_drill_records.py`), Airflow run; then a second, newer load
(`make_drill_records.py --update`) shaped like an incremental extract: every changed or new study comes with all of its child rows. Airflow run, then `--check`.

| Study | First load | Second load | Expected | Result after second run |
|---|---|---|---|---|
| NCT99999901 | RECRUITING, sites 999999901 (Berlin) + 999999902 (latitude 999) | **changed:** COMPLETED, only site 999999901 (site 999999902 removed by the sponsor) | new status; removed site gone from Silver and quarantine; trial gone from recruiting map | `silver_studies`: COMPLETED, 2026-12-09. `silver_facilities`: only 999999901, `_load_id` = second load. Coordinates rule no longer in `quarantine_records`. Not in `gold_recruiting_sites` |
| NCT99999902 | RECRUITING, min age 65 > max 18 | **not delivered** (unchanged) | keep first version | still RECRUITING, site 999999903 from `_load_id` = first load, still quarantined |
| NCT99999903 | - | **new:** RECRUITING, site 999999904 (Munich) | appears in recruiting map | in `silver_studies` and `gold_recruiting_sites` |

Both runs: all green, `dbt build` PASS=93.

**What it shows**
- "Latest load per study" (ADR-0001) works per study: a changed study is fully replaced, an unchanged study keeps its older load, a new study is added.
- Deleted child rows disappear because the extract delivers *all* child rows of a changed study (ADR-0004); with "only changed child rows" the removed site would have stayed in Silver forever.
- Quarantine follows the data: when the bad record is gone, so is its quarantine entry.

**Issue found and fixed**
In the test run before the drill, `assert_row_count_no_sudden_drop` failed: `quarantine_records` went from 2 to 1 rows (-50 %). Fewer quarantined records is good news, not a failure, so `quarantine_records` is now excluded from the drop check (growth is still covered by the quarantine volume test).

Also fixed in the drill script: `--remove` now archives into a new timestamped folder, so a second drill never overwrites (or, on Windows, fails on) files from an earlier one.
