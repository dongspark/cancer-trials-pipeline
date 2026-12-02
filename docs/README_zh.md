# 癌症临床试验数据管道

> English version: [README.md](../README.md)

一个批处理数据管道：把公开的 ClinicalTrials.gov 试验登记数据（通过 AACT 数据库获取）和 GLOBOCAN 癌症统计数据，整理成可以直接用于分析的肿瘤药物研发数据表。

它回答三个问题（MVP）：

| # | 问题 | Gold 表 |
|---|---|---|
| 1 | 现在有哪些肿瘤试验在招募？在哪里、招什么样的患者？ | `gold_recruiting_sites` |
| 2 | 哪些癌症死亡人数多，但试验很少？ | `gold_burden_gap` |
| 3 | 哪些试验已经“失联”（僵尸试验）？哪类申办方最多？ | `gold_zombie_trials`、`gold_zombie_by_sponsor_class` |

目标用户：寻找试验的患者，以及比较研发活动的研究机构。

---

## 架构

```mermaid
flowchart LR
    A[(AACT<br/>PostgreSQL<br/>ClinicalTrials.gov)] -->|src/extract.py<br/>增量、分批| B[Bronze<br/>Parquet 文件<br/>data/bronze/]
    G[GLOBOCAN 2024<br/>手动下载的 CSV] --> E[data/external/]
    B -->|dbt source| S[Silver<br/>清洗、统一类型<br/>一个实体一行]
    E -->|dbt source| S
    R[Seeds<br/>可审查的规则表<br/>transform/seeds/] --> S
    S -->|dbt| Q[quarantine_records<br/>隔离表]
    S -->|dbt| Gd[Gold<br/>3 个 MVP mart]
    Gd --> D[看板<br/>下一步]
```

| 层 | 由谁生成 | 存在哪里 | 内容 |
|---|---|---|---|
| Bronze | `src/extract.py` | `data/bronze/<表名>/load_date=YYYY-MM-DD/*.parquet` | AACT 原始数据，只追加，带 `_extracted_at`、`_load_id`、`_source` 三个来源标签列 |
| Silver | dbt | `data/warehouse.duckdb` | 每个试验的最新版本、统一的数据类型、派生标记、肿瘤判定、癌种映射 |
| Gold | dbt | `data/warehouse.duckdb` | 3 个 MVP 结果表 |

**技术栈：** Python 3.14 · pandas · SQLAlchemy/psycopg2 · Parquet（pyarrow）· DuckDB · dbt Core 1.12 + dbt-duckdb · Git/GitHub

---

## 数据来源

| 来源 | 内容 | 获取方式 | 许可 / 使用条款 |
|---|---|---|---|
| [AACT](https://aact.ctti-clinicaltrials.org/)（CTTI） | ClinicalTrials.gov 的每日 PostgreSQL 副本 | 需要免费注册账号 | 公开登记数据；遵守 AACT 和 ClinicalTrials.gov 的使用条款 |
| [GLOBOCAN 2024，Cancer Today](https://gco.iarc.who.int/today)（IARC/WHO） | 全球、男女合计、全年龄段、按癌种的估算新发病例数和死亡数 | 手动下载 CSV | 非商业用途，需注明出处；引用格式以 IARC 网站为准 |

GLOBOCAN 的数字是**模型估算值**，不是实际统计数。本项目用它比较不同癌种之间的相对负担，不作为精确的病例数使用。

---

## 仓库结构

```
cancer-trials-pipeline/
├── config/config.yaml          要抽取的表和字段、每批行数
├── src/
│   ├── extract.py              AACT → Bronze（增量、分批、重试、日志）
│   ├── init_watermark.py       一次性脚本：用已有的 Bronze 数据初始化 watermark
│   ├── test_connection.py      测试 AACT 连接
│   └── check_bronze.py         快速查看 Bronze 行数
├── run_pipeline.py             依次运行抽取和 dbt build，记录运行历史
├── transform/                  dbt 项目
│   ├── models/sources.yml      Bronze 和外部数据源
│   ├── models/silver/          Silver 模型、隔离表、单元测试
│   ├── models/gold/            MVP 结果表
│   ├── seeds/                  规则表（肿瘤判定规则、癌种映射）
│   ├── macros/                 可复用的 SQL（每个试验取最新一批、年龄换算成岁）
│   └── tests/                  自定义数据测试（隔离数量阈值）
├── data/                       不进 Git：bronze/、external/、state/、warehouse.duckdb
├── logs/                       不进 Git：pipeline.log、run_history.jsonl
├── docs/adr/                   架构决策记录
├── .env.example                需要配置的环境变量
└── requirements.txt            固定版本的 Python 包
```

---

## 环境搭建

1. **下载代码，建虚拟环境**
   ```bash
   git clone https://github.com/dongspark/cancer-trials-pipeline.git
   cd cancer-trials-pipeline
   python -m venv .venv
   # Windows PowerShell:  .venv\Scripts\Activate.ps1
   # macOS / Linux:       source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **配置账号。** 注册一个免费的 AACT 账号，把 `.env.example` 复制成 `.env`，填上用户名和密码。`.env` 已经在 `.gitignore` 里，绝对不能提交。
   ```bash
   cp .env.example .env
   python src/test_connection.py      # 会打印试验总数
   ```

3. **GLOBOCAN 文件。** 在 IARC Cancer Today 页面选择：*Display = Cancer*，*Population = World*，*Both sexes*，年龄 *0–85+*，打开 *Group colorectum*，关闭 *Include NMSC*。分别在 *Incidence*（发病）和 *Mortality*（死亡）下导出 CSV，保存为：
   ```
   data/external/globocan_2024_world_incidence.csv
   data/external/globocan_2024_world_mortality.csv
   ```

---

## 运行

所有命令都在项目根目录下运行。

| 命令 | 作用 |
|---|---|
| `python run_pipeline.py` | 增量运行：抽取上次 watermark 之后有更新的试验（及其全部子表行），然后运行 `dbt build`。没有 watermark 时的第一次运行是全量加载（约 15 分钟，约 1,360 万行） |
| `python run_pipeline.py --full-refresh` | 忽略 watermark，全部重新抽取 |
| `python run_pipeline.py --since 2026-11-01` | 回填：重新抽取指定日期之后有更新的试验。watermark 不会倒退 |
| `cd transform && dbt build` | 不抽取，只重建 Silver 和 Gold 并运行所有测试 |
| `cd transform && dbt show --select gold_burden_gap` | 预览一张表 |

AACT 每天刷新一次，而且只反映美国工作日的更新，所以每周二到周六每天运行一次就够了。

---

## 测试和数据质量

`dbt build` 会运行所有检查；上游测试失败时，下游模型不会继续构建。

| 类型 | 例子 |
|---|---|
| 数据测试（62 个） | `nct_id` 唯一且非空；状态和阶段只能是规定的值；子表没有孤儿记录（`relationships`）；癌种映射里的每个 MeSH 词都真实存在 |
| 单元测试（1 个） | `silver_mesh_cancer_type`：最深的 MeSH 锚点优先；树编号只在“.”处分层匹配 |
| 阈值测试 | 某条规则隔离的记录超过 100 条时发出警告 |
| 隔离表 | `quarantine_records` 列出无效记录、触发的规则和严重程度。`quarantine` 级别的记录会被排除出结果表；`warn` 级别的保留，只做记录 |

---

## 可靠性

| 情况 | 管道的行为 |
|---|---|
| 抽取某张表时中途失败 | 各批数据先写进临时文件夹，整张表成功后才放到正式位置，Bronze 里不会出现半张表 |
| AACT 连接断开 | 每张表最多重试 3 次（分别等待 30 秒、60 秒） |
| 任一步骤失败 | `run_pipeline.py` 停止运行、返回非 0 退出码并记录失败；抽取失败时不会运行 dbt |
| 重复运行 | Bronze 保留每一次加载（只追加）；Silver 对每个试验取最新一批，所以重跑不会产生重复数据 |
| Watermark | 存在 `data/state/watermark.json`；所有表都成功后才更新；取数据里的最大日期，而不是今天的日期 |

**日志：** `logs/pipeline.log`（每一步的时间、级别、行数、耗时）和 `logs/run_history.jsonl`（每次运行一行 JSON：运行模式、状态、各步骤耗时）。

**排查失败的运行：** 先看 `logs/run_history.jsonl` 最后一行，找到失败的步骤；再在 `logs/pipeline.log` 里搜索 `ERROR`。解决问题后重新运行 `python run_pipeline.py` 即可：watermark 没有更新，不会漏掉数据。

---

## 已知局限

- **GLOBOCAN 是估算值。** 癌症登记不完善的国家，估算的不确定性更大。
- **只靠关键词识别的肿瘤试验没有癌种。** 约 1.6 万个肿瘤试验只能通过疾病文字的关键词识别、没有 MeSH 词，所以没有计入 `gold_burden_gap`。
- **头颈部癌症在 `gold_burden_gap` 里可能被低估。** 很多试验使用笼统的 MeSH 词 *Head and Neck Neoplasms*，它位于喉、口腔、咽这些具体部位的上一层。
- **涉及多个癌种的试验，在每个癌种下各计一次。** 不同癌种的试验数不能相加。
- **已删除的记录：** 如果某个试验或它的全部子表行从 AACT 消失，旧的 Bronze 批次里仍然有它们。定期运行 `--full-refresh` 可以减少这个问题。
- **黑色素瘤**通过 MeSH 词 *Melanoma* 映射，其中也包括非皮肤部位的黑色素瘤。

## 下一步

- 基于 Gold 表做看板
- 用 Airflow 和 Docker 做编排
- 根据疾病文字，给只靠关键词识别的试验映射癌种
- 加分项：终止原因分类、CAR-T 专题
