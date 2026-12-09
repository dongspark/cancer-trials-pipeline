# ADR-0002: dbt + DuckDB for the Silver and Gold layers

- **Status:** Accepted (2026-12-01)
- **中文:** [0002-dbt-duckdb-transformation_zh.md](0002-dbt-duckdb-transformation_zh.md)

## Context

Silver and Gold are SQL transformations over ~13.6 M Bronze rows (12 AACT tables) plus two small GLOBOCAN CSV files. The project runs on one laptop, must be reproducible by a reviewer, and needs tests and lineage. The author's strength is SQL.

## Decision

- **DuckDB** as the analytical engine and warehouse (`data/warehouse.duckdb`). It reads Parquet directly, so Bronze needs no load step.
- **dbt Core with dbt-duckdb** for all transformations: models in SQL, rules as seeds (reviewable CSV), tests in YAML/SQL, one `dbt build` runs models and tests in dependency order.

## Alternatives considered

| Option | Why not |
|---|---|
| Spark / PySpark | Built for clusters; for ~14 M rows it adds JVM setup and overhead without benefit |
| PostgreSQL as warehouse | A server to run and maintain; slower for large analytical scans; Parquet would need loading first |
| pandas scripts | Logic hidden in Python, no built-in tests, lineage or documentation; harder to review |
| Cloud warehouse (BigQuery, Snowflake) | Cost and accounts for a local capstone; not needed at this size |

## Consequences

- One file, zero servers: easy to set up and to demo.
- Tests, lineage and docs come with dbt; `dbt build` stops downstream models when a test fails.
- **Single writer:** only one process may write to DuckDB at a time (`max_active_runs=1` in Airflow; no local run during an Airflow run).
- **Memory-bound on one machine:** needed explicit limits in Docker (see ADR-0006).
- The SQL is portable: moving to a cloud warehouse later mostly means another dbt adapter.
