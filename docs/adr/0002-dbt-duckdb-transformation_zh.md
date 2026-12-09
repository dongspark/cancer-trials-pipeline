# ADR-0002：Silver 和 Gold 层用 dbt + DuckDB

- **状态：** 已采纳（2026-12-01）
- **English:** [0002-dbt-duckdb-transformation.md](0002-dbt-duckdb-transformation.md)

## 背景

Silver 和 Gold 是对约 1360 万行 Bronze 数据（12 张 AACT 表）和两个小的 GLOBOCAN CSV 文件做的 SQL 转换。项目在一台笔记本上运行，评审人要能复现，还需要测试和血缘关系。作者最擅长的是 SQL。

## 决定

- 分析引擎和数据仓库用 **DuckDB**（`data/warehouse.duckdb`）。它能直接读取 Parquet，Bronze 不需要额外的加载步骤。
- 所有转换都用 **dbt Core + dbt-duckdb**：模型用 SQL 写，规则做成 seed（可审查的 CSV），测试写在 YAML/SQL 里，一条 `dbt build` 按依赖顺序运行所有模型和测试。

## 考虑过的其他方案

| 方案 | 为什么没选 |
|---|---|
| Spark / PySpark | 为集群设计；对约 1400 万行来说，只会增加 JVM 配置和开销，没有收益 |
| PostgreSQL 做数据仓库 | 要运行和维护一个服务；大规模分析扫描更慢；Parquet 还得先加载进去 |
| pandas 脚本 | 逻辑藏在 Python 里，没有内置的测试、血缘和文档，评审困难 |
| 云数据仓库（BigQuery、Snowflake） | 对本地毕业项目来说有费用和账号成本；这个数据量用不上 |

## 后果

- 一个文件、零服务器：容易安装，也容易演示。
- dbt 自带测试、血缘和文档；测试失败时 `dbt build` 会停止下游模型。
- **只有一个写入者：** 同一时间只能有一个进程写 DuckDB（Airflow 里 `max_active_runs=1`；Airflow 运行时不能在本地运行）。
- **受限于单机内存：** 在 Docker 里需要显式限制内存（见 ADR-0006）。
- SQL 是可移植的：以后迁移到云数据仓库，主要只需要换一个 dbt adapter。
