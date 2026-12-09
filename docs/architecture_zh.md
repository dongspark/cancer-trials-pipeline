# 架构

> English version: [architecture.md](architecture.md)

一条批处理管道：把 ClinicalTrials.gov 的试验登记数据（AACT）和 GLOBOCAN 2024 整理成可以直接分析的肿瘤药物研发数据表。各项决定及其取舍见 [adr/](adr/README.md)，运维操作见 [runbook_zh.md](runbook_zh.md)。

---

## 1. 总览

```mermaid
flowchart LR
    subgraph src[数据源]
        A[(AACT<br/>PostgreSQL<br/>ClinicalTrials.gov 每日副本)]
        G[GLOBOCAN 2024<br/>CSV，手动下载]
    end

    subgraph docker[单机上的 Docker Compose]
        AF[Airflow 3 standalone<br/>调度器 + 界面 + LocalExecutor]
        PG[(postgres<br/>Airflow 元数据)]
        AF --- PG
    end

    subgraph proj[项目目录，挂载到 /opt/project]
        X[src/extract.py]
        B[Bronze<br/>Parquet，只追加<br/>data/bronze/]
        E[data/external/]
        subgraph dbt[dbt + DuckDB  data/warehouse.duckdb]
            S[Silver<br/>每个试验的最新版本，<br/>统一类型、完成分类]
            Q[quarantine_records<br/>隔离表]
            GO[Gold<br/>MVP 数据集市]
            M[pipeline_row_counts<br/>行数监控]
        end
        L[logs/<br/>pipeline.log<br/>run_history.jsonl]
    end

    D[看板<br/>第四周]

    AF -->|触发| X
    AF -->|触发| dbt
    A -->|增量、分批| X --> B
    G --> E
    B --> S
    E --> S
    S --> Q
    S --> GO
    Q -->|排除的记录| GO
    GO --> M
    GO --> D
    X --> L
    AF --> L
```

| 层 | 由谁构建 | 存储位置 | 粒度 / 内容 |
|---|---|---|---|
| Bronze | `src/extract.py` | `data/bronze/<表名>/load_date=YYYY-MM-DD/*.parquet` | 原样保存的 AACT 数据，保留每一次 load，并附加 `_extracted_at`、`_load_id`、`_source` |
| Silver | dbt | `warehouse.duckdb` | 每个实体一个当前版本；统一类型；派生标记；肿瘤分类；癌种映射；隔离表 |
| Gold | dbt | `warehouse.duckdb` | 每个问题一张表，可以直接给看板用 |
| 监控 | dbt | `warehouse.duckdb` | 每次运行后关键表的行数 |

---

## 2. 编排

```mermaid
flowchart LR
    T([每天柏林时间 07:00<br/>或手动触发]) --> X[extract<br/>5 分钟后重试 1 次]
    X --> F[source_freshness<br/>源数据过期则停止]
    F --> B[dbt_build<br/>seeds、模型、测试]
    B --> R[record_run<br/>每次都运行]
    X -. 失败 .-> R
    F -. 失败 .-> R
```

| 任务 | 命令 | 失败时 |
|---|---|---|
| `extract` | `python src/extract.py [--full-refresh \| --since 日期]` | 水位线不变，下游都不运行 |
| `source_freshness` | `dbt source freshness` | 不重建 Silver/Gold，保持上一次的正确状态 |
| `dbt_build` | `dbt build` | 只跳过失败测试下游的模型 |
| `record_run` | 追加写入 `logs/run_history.jsonl` | 前面有任务失败时故意报错，让整次运行显示为失败 |

设置：`catchup=False`（加载什么由水位线决定）；`max_active_runs=1`（DuckDB 只有一个写入者）。触发参数 `mode` = `incremental` / `full` / `backfill` + `since`。`python run_pipeline.py` 在不用 Airflow 时执行同样的步骤。见 [ADR-0006](adr/0006-airflow-standalone-docker_zh.md)。

---

## 3. 抽取（AACT → Bronze）

- 12 张表，字段列表在 `config/config.yaml` 里，每批读取 10 万行。
- **增量：** 抽取 `last_update_posted_date >= 水位线` 的试验，以及这些试验的全部子表记录；参考表 `mesh_terms` 每次全量抽取。[ADR-0004](adr/0004-watermark-incremental-extract_zh.md)
- **每张表全有或全无：** 批次先写到 `_incomplete_<load_id>/`，整张表完成后才移到正式位置。
- **重试：** 遇到连接错误时，每张表最多尝试 3 次（等待 30 秒、60 秒）。
- **中断：** SIGTERM 会被转成普通错误（清理半成品并写一行 `run=failed` 日志）；强制终止留下的残留，在下一次运行开始时清理。
- **水位线**（`data/state/watermark.json`）：只在全部表都成功后才写入，永远不会往回退。

---

## 4. 数据模型

### Silver

| 模型 | 粒度 | 说明 |
|---|---|---|
| `silver_studies` | 每个试验 1 行 | 状态、阶段、日期、阶段分组、`is_withheld` 等标记 |
| `silver_designs` | 每个试验 1 行 | 主要目的 |
| `silver_eligibilities` | 每个试验 1 行 | 入组标准、性别、换算成年的年龄限制 |
| `silver_lead_sponsors` | 每个试验 1 行 | 主申办方及其机构类别 |
| `silver_conditions` | 试验 × 疾病 | 自由文本的疾病名称 |
| `silver_browse_conditions` | 试验 × MeSH 术语 | `mesh-list`（直接映射）和 `mesh-ancestor`（上级术语） |
| `silver_interventions` | 试验 × 干预措施 | 药物、器械、手术等 |
| `silver_countries` | 试验 × 国家 | `removed` 标记 |
| `silver_facilities` | 试验 × 站点 | 站点状态、城市、国家、坐标 |
| `silver_mesh_terms` | MeSH 术语 × 树号 | 参考词表 |
| `silver_study_oncology` | 每个试验 1 行 | `is_oncology`：通过 MeSH（C04，去掉排除的分支）或关键词判断；规则在 seeds 里 |
| `silver_mesh_cancer_type` | 每个 MeSH 术语 1 行 | 把术语映射到 GLOBOCAN 癌种；层级最深的锚点优先（有单元测试） |
| `silver_trial_cancer_type` | 肿瘤试验 × 癌种 | 桥接表；按试验去重计数，不能跨癌种相加 |
| `silver_globocan` | 每个癌种 1 行 | 2024 年全球新发病例数和死亡数 |
| `quarantine_records` | 记录 × 规则 | 非法或可疑的记录，`severity` = `quarantine` / `warn` |

Silver 保留**所有试验类型**（[ADR-0003](adr/0003-filter-study-type-in-gold_zh.md)），并对每个试验取最新的一次 load（[ADR-0001](adr/0001-bronze-append-only-parquet_zh.md)）。
`intervention_other_names` 已经抽取到 Bronze，但还没有建模。

### Gold

| 模型 | 粒度 | 回答的问题 |
|---|---|---|
| `gold_recruiting_sites` | 开放中的肿瘤试验 × 开放中的站点 | MVP 1：患者现在可以在哪里参加试验？谁符合条件？包含所有试验类型；排除被隔离的试验和站点 |
| `gold_burden_gap` | 每个 GLOBOCAN 癌种 1 行 | MVP 2：试验占比与死亡占比的对比（`research_gap_index`）；只含干预性试验 |
| `gold_zombie_trials` | 每个干预性肿瘤试验 1 行 | MVP 3：僵尸等级（状态未知、超过 2 年没有更新、超期 1 年以上） |
| `gold_zombie_by_sponsor_class` | 每个申办方类别 1 行 | MVP 3 汇总 |
| `gold_trials_by_status` | 试验类型 × 状态 | 总览统计 |

### Seeds（可审查的规则表）

`ref_onc_keyword_patterns`、`ref_onc_mesh_branch_exclusions`（肿瘤分类规则）和 `dim_cancer_type_mesh`（每个 GLOBOCAN 癌种对应的 MeSH 锚点）。规则放在 CSV 文件里，不读 SQL 也能审查。

---

## 5. 数据质量

| 级别 | 检查内容 | 效果 |
|---|---|---|
| 隔离 | 坐标超出范围、最小年龄 > 最大年龄（隔离）；完成日期早于开始日期、开始日期早于 1950 年（警告） | 运行继续；记录被列出，并从受影响的 Gold 表中排除 |
| 停止 | Silver/Gold 主键和代码字段上的唯一、非空、关联关系、取值范围测试；1 个单元测试；空表；行数减少超过 10%；AACT 数据超过 7 天 | 跳过下游模型；运行标记为失败 |
| 警告 | 行数增长超过 10%、某条规则隔离超过 100 条记录、AACT 数据超过 3 天、我们的抽取超过 2 天 | 写入日志，运行继续 |

`dbt build` 共运行 93 个节点：21 个模型、3 个 seed、68 个数据测试和 1 个单元测试；`dbt source freshness` 检查 12 个数据源。设计理由见 [ADR-0005](adr/0005-data-quality-severity-levels_zh.md)。所有级别都在演练 D2–D4 中验证过（[failure_drills.md](failure_drills.md)）。

---

## 6. 可观测性

| 问题 | 去哪里找答案 |
|---|---|
| 今天的运行成功了吗？哪一步失败了？ | Airflow 界面；`logs/run_history.jsonl` |
| 抽取为什么失败？哪张表？多少行？ | `logs/pipeline.log` |
| dbt 为什么失败？ | `transform/logs/dbt.log` |
| 源数据是最新的吗？ | `transform/target/sources.json` |
| 各张表的大小怎么变化？ | `pipeline_row_counts` |
| 哪些记录是非法的？ | `quarantine_records` |

---

## 7. 部署和配置

| 事项 | 做法 |
|---|---|
| 容器 | `docker-compose.yml`：`postgres:16` + 镜像 `cancer-trials-airflow:local`（Airflow 3.3.2，Python 3.12） |
| Python 环境 | Airflow 自己的环境 + 按 `requirements.txt` 安装的 `/opt/pipeline_venv`（避免依赖冲突） |
| 密钥 | AACT 账号密码放在 `.env` 里（已被 git 忽略），通过 `env_file` 传入容器，从不打包进镜像（`.dockerignore`） |
| 资源 | 容器内：dbt 2 个线程，DuckDB 内存上限 2 GB。本地默认：4 个线程，4 GB |
| 端口 | Airflow 界面在 `localhost:8081`（可在 `.env` 里用 `AIRFLOW_PORT` 修改） |
| 数据 | `data/` 和 `logs/` 从项目目录挂载进容器，并被 git 忽略 |

---

## 8. 局限和上生产的路径

| 现在 | 生产环境 |
|---|---|
| 一台笔记本，只有开机时才运行 | 服务器或托管的 Airflow |
| `airflow standalone`，所有组件在一个容器里 | 调度器、API 服务、worker 分开部署，并配置健康检查 |
| Bronze 在本地磁盘 | 对象存储（S3），目录结构不变（[ADR-0001](adr/0001-bronze-append-only-parquet_zh.md)） |
| DuckDB 文件，只有一个写入者 | 同一个 dbt 项目跑在云数据仓库上，或者用 DuckDB/MotherDuck 直接读 S3 |
| 失败只能在界面和日志里看到 | 运行失败时发送告警（邮件 / Slack） |
| 测试失败后 Silver 模型里可能含有坏数据 | write-audit-publish |

完整的已知局限列表见 [README](README_zh.md#已知局限)。
