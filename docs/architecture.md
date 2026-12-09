# Architecture

> 中文版: [architecture_zh.md](architecture_zh.md)

Batch pipeline that turns the ClinicalTrials.gov registry (AACT) and GLOBOCAN 2024 into analysis-ready tables about oncology drug development. Decisions and their trade-offs are in [adr/](adr/README.md); operations in [runbook.md](runbook.md).

---

## 1. Overview

```mermaid
flowchart LR
    subgraph src[Sources]
        A[(AACT<br/>PostgreSQL<br/>daily copy of ClinicalTrials.gov)]
        G[GLOBOCAN 2024<br/>CSV, manual download]
    end

    subgraph docker[Docker Compose on one machine]
        AF[Airflow 3 standalone<br/>scheduler + UI + LocalExecutor]
        PG[(postgres<br/>Airflow metadata)]
        AF --- PG
    end

    subgraph proj[Project folder, mounted at /opt/project]
        X[src/extract.py]
        B[Bronze<br/>Parquet, append-only<br/>data/bronze/]
        E[data/external/]
        subgraph dbt[dbt + DuckDB  data/warehouse.duckdb]
            S[Silver<br/>latest version per study,<br/>typed, classified]
            Q[quarantine_records]
            GO[Gold<br/>MVP marts]
            M[pipeline_row_counts]
        end
        L[logs/<br/>pipeline.log<br/>run_history.jsonl]
    end

    D[Dashboard<br/>week 4]

    AF -->|triggers| X
    AF -->|triggers| dbt
    A -->|incremental, batched| X --> B
    G --> E
    B --> S
    E --> S
    S --> Q
    S --> GO
    Q -->|excluded records| GO
    GO --> M
    GO --> D
    X --> L
    AF --> L
```

| Layer | Built by | Stored in | Grain / content |
|---|---|---|---|
| Bronze | `src/extract.py` | `data/bronze/<table>/load_date=YYYY-MM-DD/*.parquet` | Raw AACT rows as received, every load kept, plus `_extracted_at`, `_load_id`, `_source` |
| Silver | dbt | `warehouse.duckdb` | One current version per entity, standard types, derived flags, oncology classification, cancer-site mapping, quarantine |
| Gold | dbt | `warehouse.duckdb` | One table per question, ready for the dashboard |
| Monitoring | dbt | `warehouse.duckdb` | Row counts of key tables per run |

---

## 2. Orchestration

```mermaid
flowchart LR
    T([daily 07:00 Berlin<br/>or manual trigger]) --> X[extract<br/>retry 1x after 5 min]
    X --> F[source_freshness<br/>stale source = stop]
    F --> B[dbt_build<br/>seeds, models, tests]
    B --> R[record_run<br/>always runs]
    X -. failed .-> R
    F -. failed .-> R
```

| Task | Command | On failure |
|---|---|---|
| `extract` | `python src/extract.py [--full-refresh \| --since DATE]` | Watermark unchanged, nothing downstream runs |
| `source_freshness` | `dbt source freshness` | Silver/Gold not rebuilt, last good state stays |
| `dbt_build` | `dbt build` | Only models downstream of the failed test are skipped |
| `record_run` | appends to `logs/run_history.jsonl` | Fails on purpose if an earlier task failed, so the run shows as failed |

Settings: `catchup=False` (the watermark decides what to load), `max_active_runs=1` (DuckDB has one writer). Trigger parameter `mode` = `incremental` / `full` / `backfill` + `since`. `python run_pipeline.py` runs the same steps without Airflow. See [ADR-0006](adr/0006-airflow-standalone-docker.md).

---

## 3. Extract (AACT → Bronze)

- 12 tables, columns listed in `config/config.yaml`, read in batches of 100,000 rows.
- **Incremental:** studies with `last_update_posted_date >= watermark` and all child rows of those studies; `mesh_terms` (reference table) in full every time. [ADR-0004](adr/0004-watermark-incremental-extract.md)
- **All-or-nothing per table:** batches go to `_incomplete_<load_id>/` and are moved into place only when the table is complete.
- **Retries:** 3 attempts per table on connection errors (wait 30 s, 60 s).
- **Interruptions:** SIGTERM is turned into a normal error (cleanup + `run=failed` log line); leftovers from hard kills are removed at the start of the next run.
- **Watermark** (`data/state/watermark.json`): written only after all tables succeeded, never moves backwards.

---

## 4. Data model

### Silver

| Model | Grain | Notes |
|---|---|---|
| `silver_studies` | 1 row per study | Status, phase, dates, phase groups, `is_withheld` and other flags |
| `silver_designs` | 1 per study | Primary purpose |
| `silver_eligibilities` | 1 per study | Criteria, gender, age limits converted to years |
| `silver_lead_sponsors` | 1 per study | Lead sponsor and agency class |
| `silver_conditions` | study × condition | Free-text conditions |
| `silver_browse_conditions` | study × MeSH term | `mesh-list` (direct) and `mesh-ancestor` |
| `silver_interventions` | study × intervention | Drug, device, procedure ... |
| `silver_countries` | study × country | `removed` flag |
| `silver_facilities` | study × site | Site status, city, country, coordinates |
| `silver_mesh_terms` | MeSH term × tree number | Reference vocabulary |
| `silver_study_oncology` | 1 per study | `is_oncology` by MeSH (C04, minus excluded branches) or keyword; rules in seeds |
| `silver_mesh_cancer_type` | 1 per MeSH term | Maps a term to a GLOBOCAN cancer site; deepest anchor wins (unit-tested) |
| `silver_trial_cancer_type` | oncology trial × cancer site | Bridge table; count distinct trials, never sum across sites |
| `silver_globocan` | 1 per cancer site | New cases and deaths, World 2024 |
| `quarantine_records` | record × rule | Invalid or suspicious records, `severity` = `quarantine` / `warn` |

Silver keeps **all study types** ([ADR-0003](adr/0003-filter-study-type-in-gold.md)) and the latest load per study ([ADR-0001](adr/0001-bronze-append-only-parquet.md)).
`intervention_other_names` is extracted to Bronze but not modelled yet.

### Gold

| Model | Grain | Question |
|---|---|---|
| `gold_recruiting_sites` | open oncology trial × open site | MVP 1: where can a patient join a trial now, and who is eligible? All study types; quarantined trials and sites excluded |
| `gold_burden_gap` | 1 per GLOBOCAN cancer site | MVP 2: share of trials vs share of deaths (`research_gap_index`); interventional only |
| `gold_zombie_trials` | 1 per interventional oncology trial | MVP 3: zombie tier (unknown status, silent > 2 years, overdue > 1 year) |
| `gold_zombie_by_sponsor_class` | 1 per sponsor class | MVP 3 summary |
| `gold_trials_by_status` | study type × status | Overview counts |

### Seeds (reviewable rules)

`ref_onc_keyword_patterns`, `ref_onc_mesh_branch_exclusions` (oncology classification) and `dim_cancer_type_mesh` (MeSH anchors per GLOBOCAN site). Rules live in CSV files so they can be reviewed without reading SQL.

---

## 5. Data quality

| Level | Checks | Effect |
|---|---|---|
| Quarantine | Coordinates out of range, min age > max age (quarantine); completion before start, start before 1950 (warn) | Run continues; records listed and excluded from affected Gold tables |
| Stop | Unique, not null, relationships and accepted values on Silver/Gold keys and codes; 1 unit test; empty tables; row-count drop > 10 %; AACT data older than 7 days | Downstream models skipped; run failed |
| Warn | Row-count growth > 10 %, > 100 quarantined records per rule, AACT data older than 3 days, our extract older than 2 days | Logged, run continues |

`dbt build` runs 93 nodes: 21 models, 3 seeds, 68 data tests and 1 unit test; `dbt source freshness` checks 12 sources. Rationale in [ADR-0005](adr/0005-data-quality-severity-levels.md). All levels were exercised in drills D2–D4 ([failure_drills.md](failure_drills.md)).

---

## 6. Observability

| Question | Answer in |
|---|---|
| Did today's run succeed? Which step failed? | Airflow UI; `logs/run_history.jsonl` |
| Why did extract fail, which table, how many rows? | `logs/pipeline.log` |
| Why did dbt fail? | `transform/logs/dbt.log` |
| Is the source up to date? | `transform/target/sources.json` |
| How do table sizes develop? | `pipeline_row_counts` |
| Which records are invalid? | `quarantine_records` |

---

## 7. Deployment and configuration

| Item | How |
|---|---|
| Containers | `docker-compose.yml`: `postgres:16` + image `cancer-trials-airflow:local` (Airflow 3.3.2, Python 3.12) |
| Python environments | Airflow's own + `/opt/pipeline_venv` from `requirements.txt` (avoids dependency conflicts) |
| Secrets | AACT credentials in `.env` (git-ignored), passed with `env_file`, never baked into the image (`.dockerignore`) |
| Resources | Container: dbt 2 threads, DuckDB 2 GB memory limit. Local defaults: 4 threads, 4 GB |
| Ports | Airflow UI on `localhost:8081` (`AIRFLOW_PORT` in `.env`) |
| Data | `data/` and `logs/` are mounted from the project folder and git-ignored |

---

## 8. Limits and path to production

| Today | Production |
|---|---|
| One laptop, runs only while it is on | Server or managed Airflow |
| `airflow standalone`, all components in one container | Separate scheduler, API server, workers with health checks |
| Bronze on local disk | Object storage (S3), same layout ([ADR-0001](adr/0001-bronze-append-only-parquet.md)) |
| DuckDB file, one writer | Same dbt project on a cloud warehouse, or DuckDB/MotherDuck reading from S3 |
| Failures visible in UI and logs only | Alerts (email / Slack) on failed runs |
| Silver model can hold bad rows after a failed test | Write-audit-publish |

The full list of known limitations is in the [README](../README.md#known-limitations).
