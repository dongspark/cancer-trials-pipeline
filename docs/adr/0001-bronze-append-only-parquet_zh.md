# ADR-0001：Bronze 用只追加的 Parquet；Silver 取每个试验的最新 load

- **状态：** 已采纳（2026-12-02）。存储位置之后可能会变，见"后果"。
- **English:** [0001-bronze-append-only-parquet.md](0001-bronze-append-only-parquet.md)

## 背景

AACT 是 ClinicalTrials.gov 每天更新的 PostgreSQL 副本。试验的状态、站点、日期都会变化，管道会反复抽取它们。我们需要一个原始数据层：保留收到的原样数据，能承受中断和重跑，并且不用再次访问 AACT 就能从它重建下游。

## 决定

- Bronze 是**磁盘上的 Parquet 文件**，每张表、每个抽取日期一个目录：
  `data/bronze/<表名>/load_date=YYYY-MM-DD/<load_id>_partNNNN.parquet`。
- Bronze **只追加**。每次运行写入一个新的 load，从不更新或删除。
- 每一行都带上血缘字段：`_extracted_at`、`_load_id`、`_source`。
- 一张表先写到 `_incomplete_<load_id>/` 目录，所有批次都成功后才移到正式位置（每张表全有或全无）。
- Silver 对每个试验保留**包含该试验的最新一次 load 里的全部行**（宏 `latest_rows_per_study`）。对子表（站点、疾病等）来说，这就是该试验当前完整的一组记录。

## 考虑过的其他方案

| 方案 | 为什么没选 |
|---|---|
| 用最新数据覆盖 Bronze（upsert） | 丢失历史；运行失败可能留下更新了一半的表；需要支持 merge 的数据库 |
| 直接加载进 DuckDB 表 | 原始数据会和一个经常重建的 3.5 GB 文件绑在一起；Parquet 是开放格式，可以原样搬到对象存储 |
| 用 CSV 代替 Parquet | 没有类型信息，文件更大，读取更慢 |

## 后果

- **重跑是安全的。** 重跑只会多一个 load，Silver 仍然只取每个试验的一个版本，不会产生重复（演练 D1 已验证）。
- **中断的运行不会影响读取：** 半成品目录比 dbt 读取的层级更深一层。
- **Bronze 每次运行都在增长**，而 Silver 要扫描全部 load，这也是内存不足故障（F1）的原因之一。需要定期压缩或归档旧的 load。
- **AACT 里被删除的记录**会留在旧的 load 里；需要定期做一次全量刷新，才能把它们从 Silver 里清掉。
- **存储位置：** Bronze 目前在本地。计划作为加分项迁移到对象存储（S3）；目录结构和文件格式不变，只需要修改 `config.yaml` 和 `sources.yml` 里的路径。迁移时会单独写一篇 ADR。
