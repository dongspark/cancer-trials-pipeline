# Cancer Clinical Trials Data Pipeline

> 中文版: [docs/README_zh.md](docs/README_zh.md)

A batch data pipeline that turns the public ClinicalTrials.gov registry (via the AACT database) and GLOBOCAN cancer statistics into analysis-ready tables about oncology drug development.

It answers three questions (the MVP):

| # | Question | Gold table |
|---|---|---|
| 1 | Which oncology trials are recruiting right now, where, and for whom? | `gold_recruiting_sites` |
| 2 | Which cancers kill many people but get few trials? | `gold_burden_gap` |
| 3 | Which trials have gone silent ("zombie trials"), and which sponsors have most of them? | `gold_zombie_trials`, `gold_zombie_by_sponsor_class` |

Intended users: patients looking for a trial, and research institutions comparing R&D activity.

---

## Architecture

```mermaid
flowchart LR
    A[(AACT<br/>PostgreSQL<br/>ClinicalTrials.gov)] -->|src/extract.py<br/>incremental, batched| B[Bronze<br/>Parquet files<br/>data/bronze/]
    G[GLOBOCAN 2024<br/>CSV, downloaded by hand] --> E[data/external/]
    B -->|dbt source| S[Silver<br/>cleaned, typed,<br/>one row per entity]
    E -->|dbt source| S
    R[Seeds<br/>reviewable rules<br/>transform/seeds/] --> S
    S -->|dbt| Q[quarantine_records]
    S -->|dbt| Gd[Gold<br/>3 MVP marts]
    Gd --> D[Dashboard<br/>next step]
```

| Layer | Built by | Stored in | Content |
|---|---|---|---|
| Bronze | `src/extract.py` | `data/bronze/<table>/load_date=YYYY-MM-DD/*.parquet` | Raw AACT rows, append-only, plus `_extracted_at`, `_load_id`, `_source` |
| Silver | dbt | `data/warehouse.duckdb` | Latest version of each study, standard types, derived flags, oncology classification, cancer-site mapping |
| Gold | dbt | `data/warehouse.duckdb` | The three MVP marts |

The pipeline runs daily in **Airflow (Docker)**: `extract → source_freshness → dbt_build → record_run`. Full architecture, data model and orchestration: [docs/architecture.md](docs/architecture.md).

**Tech stack:** Python 3.14 · pandas · SQLAlchemy/psycopg2 · Parquet (pyarrow) · DuckDB · dbt Core 1.12 with dbt-duckdb · Apache Airflow 3 · Docker Compose · Git/GitHub

---

## Data sources

| Source | What | Access | Licence / terms |
|---|---|---|---|
| [AACT](https://aact.ctti-clinicaltrials.org/) (CTTI) | Daily copy of ClinicalTrials.gov in PostgreSQL | Free account required | Public registry data; follow the AACT and ClinicalTrials.gov terms of use |
| [GLOBOCAN 2024, Cancer Today](https://gco.iarc.who.int/today) (IARC/WHO) | Estimated new cases and deaths by cancer site, World, both sexes, all ages | Manual CSV download | Non-commercial use with citation; cite as given on the IARC website |

GLOBOCAN figures are **model-based estimates**, not counts. The project uses them to compare cancer sites with each other, not as exact case numbers.

---

## Repository structure

```
cancer-trials-pipeline/
├── config/config.yaml          tables and columns to extract, batch size
├── src/
│   ├── extract.py              AACT -> Bronze (incremental, batched, retries, logging)
│   ├── init_watermark.py       one-off: create the watermark from existing Bronze data
│   ├── test_connection.py      check the AACT connection
│   └── check_bronze.py         quick look at Bronze row counts
├── run_pipeline.py             runs extract + freshness + dbt build without Airflow, writes run history
├── dags/                       Airflow DAG cancer_trials_pipeline
├── docker/airflow/Dockerfile   Airflow image + separate virtualenv for the pipeline
├── docker-compose.yml          postgres (Airflow metadata) + Airflow standalone
├── scripts/                    make_drill_records.py: inject bad records for failure drills
├── transform/                  dbt project
│   ├── models/sources.yml      Bronze and external sources
│   ├── models/silver/          Silver models, quarantine, unit test
│   ├── models/gold/            MVP marts
│   ├── seeds/                  rule tables (oncology rules, cancer-site mapping)
│   ├── macros/                 reusable SQL (latest rows per study, age in years)
│   ├── models/monitoring/      pipeline_row_counts: row counts of key tables per run
│   └── tests/                  custom data tests (quarantine volume, row-count drop/growth, empty tables)
├── data/                       not in Git: bronze/, external/, state/, warehouse.duckdb
├── logs/                       not in Git: pipeline.log, run_history.jsonl
├── docs/                       architecture, runbook, failure log (EN + ZH)
│   └── adr/                    architecture decision records
├── .env.example                variables you must set
└── requirements.txt            pinned Python packages
```

---

## Setup

1. **Clone and create a virtual environment**
   ```bash
   git clone https://github.com/dongspark/cancer-trials-pipeline.git
   cd cancer-trials-pipeline
   python -m venv .venv
   # Windows PowerShell:  .venv\Scripts\Activate.ps1
   # macOS / Linux:       source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Credentials.** Create a free AACT account, then copy `.env.example` to `.env` and fill in your user name and password. `.env` is in `.gitignore` and must never be committed.
   ```bash
   cp .env.example .env
   python src/test_connection.py      # prints the number of studies
   ```

3. **GLOBOCAN files.** On IARC Cancer Today choose *Display = Cancer*, *Population = World*, *Both sexes*, ages *0–85+*, *Group colorectum* on, *Include NMSC* off. Export the table as CSV once for *Incidence* and once for *Mortality*, and save them as:
   ```
   data/external/globocan_2024_world_incidence.csv
   data/external/globocan_2024_world_mortality.csv
   ```

---

## Run

### With Airflow (scheduled, recommended)

```bash
docker compose up -d --build      # first start builds the image
```

Open http://localhost:8081, switch on DAG `cancer_trials_pipeline`. It runs daily at 07:00 Europe/Berlin; **Trigger** starts a run now with `mode` = `incremental`, `full` or `backfill` (+ `since`). `docker compose down` stops it. Operations and troubleshooting: [docs/runbook.md](docs/runbook.md).

### Without Airflow

Run everything from the project root. Do not run it while an Airflow run is active (DuckDB allows one writer).

| Command | What it does |
|---|---|
| `python run_pipeline.py` | Incremental run: extract studies changed since the last watermark (plus all their child rows), then `dbt build`. The first run without a watermark is a full load (~15 min, ~13.6 M rows). |
| `python run_pipeline.py --full-refresh` | Ignore the watermark and re-extract everything |
| `python run_pipeline.py --since 2026-11-01` | Backfill: re-extract studies updated since a date. The watermark never moves backwards. |
| `cd transform && dbt build` | Rebuild Silver and Gold and run all tests without extracting |
| `cd transform && dbt show --select gold_burden_gap` | Preview a table |

AACT refreshes once a day and only reflects US working-day updates, so a daily run on Tuesday–Saturday is enough.

---

## Tests and data quality

`dbt build` runs every check and stops downstream models when an upstream test fails.

| Kind | Examples |
|---|---|
| Data tests (68) | `nct_id` unique and not null; accepted values for status and phase; no orphan child rows (`relationships`); every MeSH anchor in the cancer-site mapping exists |
| Unit test (1) | `silver_mesh_cancer_type`: the deepest MeSH anchor wins, and tree levels only match at a dot |
| Threshold test | Warns when one rule quarantines more than 100 records |
| Source freshness | `dbt source freshness` before `dbt build`: AACT data older than 3 days warns, older than 7 days stops the run; our own extract older than 2 days warns |
| Volume checks | `pipeline_row_counts` stores row counts of 11 key tables per run; a drop > 10 % or an empty table fails, growth > 10 % warns |
| Quarantine | `quarantine_records` lists invalid records with rule and severity. `quarantine` rows are excluded from the marts; `warn` rows are kept and listed |

---

## Reliability

| Situation | Behaviour |
|---|---|
| Extract fails in the middle of a table | Batches are written to a temporary folder and only published when the whole table succeeded, so Bronze never holds half a table |
| AACT connection drops | Each table is retried up to 3 times (30 s, 60 s wait) |
| Any step fails | `run_pipeline.py` stops, returns a non-zero exit code and records the failure; dbt does not run on a failed extract |
| Pipeline is run again | Bronze keeps every load (append-only); Silver keeps the latest load per study, so reruns never create duplicates |
| Watermark | Stored in `data/state/watermark.json`; updated only after all tables succeeded; taken from the data, not from today's date |
| Run is interrupted (stopped task, timeout, container stop) | SIGTERM is handled: the table being written is cleaned up and a `run=failed` line names the table; leftovers from hard kills are removed by the next run |
| Source data is stale | The run stops before Silver/Gold are rebuilt; the last good state stays |
| Invalid values / broken keys | Invalid values are quarantined and the run continues; broken keys stop only the affected Gold tables |
| Scheduling | Airflow retries `extract` once after 5 min; one run at a time; a run missed while the laptop was off is caught up once |

**Logs:** `logs/pipeline.log` (every step with time, level, rows, duration) and `logs/run_history.jsonl` (one JSON line per run with mode, status and step durations).

**Investigating a failed run:** see [docs/runbook.md](docs/runbook.md). In short: the Airflow UI or the last line of `logs/run_history.jsonl` shows the failed step; `logs/pipeline.log` (extract) or `transform/logs/dbt.log` (dbt) shows why. Fix the cause and rerun; the watermark was not moved, so nothing is skipped. Every failure path was tested on purpose, see [docs/failure_drills.md](docs/failure_drills.md).

---

## Known limitations

- **GLOBOCAN values are estimates.** Uncertainty is larger for countries with weak cancer registration.
- **Keyword-only oncology trials have no cancer site.** About 16 k oncology trials are found only by free-text keywords and have no MeSH term, so they are not counted in `gold_burden_gap`.
- **Head and neck cancers are probably under-counted** in `gold_burden_gap`: many trials use the general MeSH term *Head and Neck Neoplasms*, which sits above the specific sites (larynx, oral cavity, pharynx).
- **Trials with several cancer sites count once per site** in `gold_burden_gap`; site counts must not be summed.
- **Deleted records:** if a study, or all child rows of a study, disappear from AACT, older Bronze loads still contain them. A periodic `--full-refresh` limits this.
- **Melanoma** is mapped through the MeSH term *Melanoma*, which also includes non-skin melanomas.

**Operational**

- **Runs on one laptop.** Scheduled runs only happen while the laptop and Docker are on; a missed run is caught up once.
- **No alerting.** Failures are visible in the Airflow UI and `logs/run_history.jsonl` only.
- **`airflow standalone`** starts all components together; the first task after a start can fail before the API server is ready and recovers on retry. Not for production.
- **Silver can hold bad rows after a failed test.** dbt builds a model before testing it; Gold is protected, Silver is fixed by the next good run. Write-audit-publish would close this.
- **Memory vs speed.** In Docker, dbt uses 2 threads and DuckDB a 2 GB limit to avoid out-of-memory failures; `dbt build` is ~25 % slower.
- **Storage grows.** Bronze keeps every load and Silver scans all of them; `warehouse.duckdb` does not shrink after rebuilds (3.5 GB on 2026-12-09). Needs periodic compaction.
- **Thresholds are first guesses** (freshness 3/7 days, row counts ±10 %) and need tuning with more run history.

## Next steps

- Dashboard on the Gold tables
- Bronze on object storage (S3)
- Alerts on failed runs
- Map keyword-only trials to cancer sites from the condition text
- Optional: why-stopped classification, CAR-T deep dive
