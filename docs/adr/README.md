# Architecture Decision Records / 架构决策记录

One file per decision: context, decision, alternatives, consequences. A decision is not edited later; a new ADR supersedes it.
每个决定一篇：背景、决定、其他方案、后果。已有的决定不修改，改变时写新的 ADR 取代它。

| # | Decision | 决定 | Status |
|---|---|---|---|
| [0001](0001-bronze-append-only-parquet.md) | Bronze is append-only Parquet; Silver picks the latest load per study | Bronze 用只追加的 Parquet；Silver 取每个试验的最新 load | Accepted |
| [0002](0002-dbt-duckdb-transformation.md) | dbt + DuckDB for Silver and Gold | Silver 和 Gold 用 dbt + DuckDB | Accepted |
| [0003](0003-filter-study-type-in-gold.md) | Keep all study types; filter only in Gold | 保留所有试验类型，只在 Gold 层过滤 | Accepted |
| [0004](0004-watermark-incremental-extract.md) | Incremental extract with a watermark from the data | 基于数据水位线的增量抽取 | Accepted |
| [0005](0005-data-quality-severity-levels.md) | Bad data: quarantine, stop or warn | 坏数据分三级：隔离、停止、警告 | Accepted |
| [0006](0006-airflow-standalone-docker.md) | Airflow standalone in Docker | Docker 里的 Airflow standalone | Accepted |
