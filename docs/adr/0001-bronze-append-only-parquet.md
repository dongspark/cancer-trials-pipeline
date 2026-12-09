# ADR-0001: Bronze is append-only Parquet; Silver picks the latest load per study

- **Status:** Accepted (2026-12-02). Storage location may change, see Consequences.
- **中文:** [0001-bronze-append-only-parquet_zh.md](0001-bronze-append-only-parquet_zh.md)

## Context

AACT is a daily copy of ClinicalTrials.gov in PostgreSQL. Trials change over time (status, sites, dates), and the pipeline extracts them repeatedly. We need a raw layer that keeps what was received, survives interrupted runs and reruns, and can be rebuilt from without asking AACT again.

## Decision

- Bronze is **Parquet files on disk**, one folder per table and extract day:
  `data/bronze/<table>/load_date=YYYY-MM-DD/<load_id>_partNNNN.parquet`.
- Bronze is **append-only**. Every run writes a new load; nothing is updated or deleted.
- Every row gets lineage columns: `_extracted_at`, `_load_id`, `_source`.
- A table is written to `_incomplete_<load_id>/` first and moved into place only when all its batches succeeded (all-or-nothing per table).
- Silver keeps, for each study, **all rows of the newest load that contains that study** (macro `latest_rows_per_study`). For child tables (sites, conditions...) this is the complete current set of rows of that study.

## Alternatives considered

| Option | Why not |
|---|---|
| Overwrite Bronze with the newest data (upsert) | Loses history; a failed run can leave a half-updated table; needs a database with merge support |
| Load straight into DuckDB tables | Raw data then lives inside one 3.5 GB file that is rebuilt often; Parquet is open, portable and can move to object storage unchanged |
| CSV instead of Parquet | No types, larger, slower to read |

## Consequences

- **Reruns are safe.** A rerun only adds another load; Silver still picks one version per study, so no duplicates (shown in drill D1).
- **Interrupted runs are harmless** to readers: incomplete folders sit one level deeper than dbt reads.
- **Bronze grows with every run**, and Silver scans all loads (contributed to the out-of-memory failure F1). Needs occasional compaction or archiving of old loads.
- **Rows deleted in AACT** remain in older loads; a periodic full refresh removes them from Silver.
- **Storage location:** Bronze is local today. Moving it to object storage (S3) is planned as a nice-to-have; the folder layout and file format stay the same, so only the paths in `config.yaml` and `sources.yml` change. That move will get its own ADR.
