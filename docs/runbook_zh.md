# 运维手册（Runbook）

> English version: [runbook.md](runbook.md)

日常怎么操作这条管道，以及运行失败时该怎么做。
下面每一种故障都在真实运行中出现过，或者被刻意复现过，证据见 [failure_drills.md](failure_drills.md)。

---

## 1. 去哪里看

| 看什么 | 在哪里 | 用来做什么 |
|---|---|---|
| Airflow 界面 | http://localhost:8081，DAG `cancer_trials_pipeline` | 哪次运行、哪个任务失败了；每次尝试的任务日志 |
| 运行记录 | `logs/run_history.jsonl`（每次运行一行 JSON，本地运行和 Airflow 运行都在这里） | 每次运行每个步骤的状态、模式、耗时 |
| 抽取日志 | `logs/pipeline.log` | 每张表的行数、批次、重试、水位线；失败时有一行 `run=failed`，写明是哪张表、什么错误 |
| dbt 日志 | `transform/logs/dbt.log` | `dbt_build` 或 `source_freshness` 变红的真正原因（Airflow 只显示 `exit code 1`） |
| Airflow 服务日志 | `docker compose logs airflow --since 30m` | Airflow 自身的问题（启动、执行器） |
| 新鲜度结果 | `transform/target/sources.json` | 每个数据源的最新时间戳和使用的阈值 |
| 行数历史 | 表 `pipeline_row_counts` | 每次 dbt 运行后 11 张关键表的行数 |
| 非法记录 | 表 `quarantine_records` | 规则、严重级别、试验编号、记录编号和错误值 |
| 水位线 | `data/state/watermark.json` | 下一次增量运行从哪个 `last_update_posted_date` 开始 |

经验法则：**Airflow 告诉你在哪里失败，项目日志告诉你为什么失败。**

---

## 2. 日常操作

所有命令都在项目根目录运行。

### 启动和停止 Airflow

| 操作 | 命令 |
|---|---|
| 启动（第一次，或者改了 `requirements.txt` / `Dockerfile` 之后） | `docker compose up -d --build` |
| 启动 | `docker compose up -d` |
| 停止（运行历史保存在 Docker volume 里，不会丢） | `docker compose down` |
| 实时查看 Airflow 日志 | `docker compose logs -f airflow` |

DAG 每天柏林时间 07:00 运行。电脑关机时错过的运行，会在 Airflow 恢复后补跑**一次**，不会每错过一天就补一次。

### 手动触发

Airflow 界面 → `cancer_trials_pipeline` → **触发**，参数 `mode`：

| mode | 什么时候用 |
|---|---|
| `incremental`（默认） | 日常运行。抽取水位线之后有变化的试验，以及它们的全部子表记录 |
| `backfill` + `since = YYYY-MM-DD` | 重新抽取某个日期之后更新过的试验，比如修复了抽取脚本的 bug 之后。水位线永远不会往回退 |
| `full` | 全部重新抽取（约 15 分钟，约 1360 万行）。很少用，比如要清掉 AACT 里已经删除的记录 |

### 不用 Airflow

| 操作 | 命令 |
|---|---|
| 运行整条管道 | `python run_pipeline.py`（参数相同：`--full-refresh`、`--since`） |
| 只检查新鲜度 | `cd transform && dbt source freshness` |
| 只重建 Silver/Gold 并测试 | `cd transform && dbt build` |
| 查看一张表 | `cd transform && dbt show --select gold_burden_gap` |

**Airflow 有运行正在进行时，绝对不要同时在本地运行管道。** DuckDB 同一时间只允许一个写入者，第二个会因为锁冲突而失败。

### 在 Airflow 容器里运行 dbt 命令

```bash
docker compose exec airflow bash -c "cd /opt/project/transform && /opt/pipeline_venv/bin/dbt source freshness --profiles-dir ."
```

---

## 3. 运行失败了：先分诊

1. 在 Airflow 界面里，找到这次运行中**第一个**变红的任务。
2. 跳到对应的章节：

| 第一个变红的任务 | 章节 |
|---|---|
| `extract`（或者橙色的"等待重试"） | 4.1 |
| `source_freshness` | 4.2 |
| `dbt_build` | 4.3 |
| 只有 `record_run` 是红的 | 4.4 |
| 根本没有运行 | 4.5 |

3. 修复后，触发一次 `incremental` 运行。**重跑永远是安全的**：Bronze 只追加；Silver 对每个试验只保留最新一次 load；Silver/Gold 每次整表重建；水位线只在抽取完全成功后才推进。

---

## 4. 处理手册

### 4.1 `extract` 失败

**a) 电脑或 Docker 刚启动时出现橙色"等待重试"**（F2）
- 怎么确认：`pipeline.log` 里没有这次运行的任何记录；`docker compose logs airflow` 里有 `httpx.ConnectError: [Errno 111] Connection refused`。
- 原因：`airflow standalone` 同时启动调度器和 API 服务，调度器在 API 服务准备好之前就把任务放进了队列。
- 处理：不用管。5 分钟后的重试会成功。

**b) 连接 AACT 失败**
- 怎么确认：`pipeline.log` 里先出现 `status=retry ... error=...`，然后是 `status=failed attempts=3`。
- 可能的原因：AACT 宕机或维护中、没有网络、`.env` 里的账号密码错误或已过期。
- 处理：运行 `python src/test_connection.py`。需要的话修改 `.env`，然后重启 Airflow（`docker compose up -d`），因为容器只在启动时读取 `.env`。如果是 AACT 宕机，等它恢复后重跑。

**c) 运行被中断**（任务被手动标记失败、超时、容器停止）（D1）
- 怎么确认：`pipeline.log` 里有 `run=failed load_id=... table=<表名> error=received signal 15 (SIGTERM) watermark_unchanged=...`。
- 当前状态：中断前已经完成的表留在 Bronze 里（无害，会被下一次 load 取代）；正在写的那张表已经清理；水位线没变。
- 处理：重跑。如果进程是被强制终止的（断电、`kill -9`），可能会留下 `_incomplete_<load_id>` 目录。dbt 不会读它，下一次运行开始时会自动清理（日志里有 `cleanup removed_leftover=...`）。

### 4.2 `source_freshness` 失败（D2）

- 怎么确认：任务日志或 `dbt.log` 里有 `ERROR STALE freshness of bronze.studies`，详细数据在 `target/sources.json`。
- 含义：AACT 里最新的 `last_update_posted_date` 已经超过 7 天。Silver/Gold **没有**被重建，看板仍然显示上一次的正确数据。
- 处理：
  1. 去 AACT 网站看有没有公告停机。
  2. 如果只是 AACT 更新晚了：什么都不用做，下一次定时运行会自动继续。
  3. 如果确认数据没问题，必须发布：临时调大 `transform/models/sources.yml` 里的 `error_after`，跑一次，再改回去。
- 警告（`WARN`，任务仍然是绿色）：`_extracted_at` 超过 2 天，说明我们的抽取没有跑；或者 AACT 数据超过 3 天，周末和节假日后这很正常。如果反复出现，再去查。

### 4.3 `dbt_build` 失败

先找到真正的错误：打开 `transform/logs/dbt.log`，搜索 `ERROR` 或 `FAIL`。Airflow 日志最后只会显示 `exit code 1`。

| dbt.log 里的信息 | 含义 | 处理 |
|---|---|---|
| `Cannot allocate memory`（F1） | 容器里的 DuckDB 内存不够 | 重跑。如果反复出现：在 `docker-compose.yml` 里调低 `DUCKDB_MEMORY_LIMIT` / `DBT_THREADS`，或者给 Docker Desktop 分配更多内存 |
| `Could not set lock on file ... warehouse.duckdb` | 有别的进程正在写 DuckDB（本地运行、DBeaver、notebook） | 关掉那个进程，重跑 |
| `FAIL ... unique_...` 或 `relationships_...`（D4） | 结构性问题：主键重复或孤儿记录，通常是抽取不完整或者被写了两次 | 查看失败的行：`dbt test --select <测试名> --store-failures`，然后 `dbt show --inline "select * from main_dbt_test__audit.<测试名>"`。拿这些主键去 Silver 表里查，`_load_id` 列会告诉你它们来自哪一次 Bronze load。修复或归档这些文件后重跑（或者从最后一个正常的日期开始 `mode=backfill`）。不要放宽测试 |
| `FAIL ... assert_row_count_no_sudden_drop` | 某张关键表比上次少了超过 10% | 在 `pipeline_row_counts` 里对比。检查是不是抽取不完整，或者过滤条件被改了。如果减少是真实且符合预期的，用 `--vars '{row_count_max_drop_pct: 50}'` 跑一次 |
| `FAIL ... assert_no_empty_tables` | 某张 Silver/Gold 表是空的 | 几乎都是上游的过滤条件或数据源出了问题，检查这个模型的输入表 |
| `WARN ... assert_row_count_no_sudden_growth` | 某张表增长了超过 10% | 补跑或全量刷新之后属于正常；否则看看新增了什么 |
| `WARN ... assert_quarantine_volume_is_normal` | 某条规则隔离了超过 100 条记录 | 在 `quarantine_records` 里按规则分组查看。数量突然暴增，通常是 AACT 改了数据格式 |

受保护的范围：dbt 只会跳过失败测试**下游**的模型，所以受影响的 Gold 表会保持上一次的正确版本。**局限：** 测试失败的那个模型本身已经被重建了，所以在下一次成功运行之前，Silver 里可能含有坏数据（见 D4）。

### 4.4 只有 `record_run` 是红的

`record_run` 每次都会运行。如果前面的步骤失败了，它会**故意**报错，让整次运行显示为失败，这时第一个红色任务才是真正的问题。如果 `record_run` 是**唯一**失败的任务，说明它没能写入 `logs/run_history.jsonl`（看它的任务日志），数据本身没有问题。

### 4.5 根本没有运行

| 检查 | 处理 |
|---|---|
| Docker Desktop 在运行吗？ | 启动它（在 Docker 设置里打开"登录时自动启动"会更省心） |
| `docker compose ps` 显示 `airflow` 在运行吗？ | `docker compose up -d` |
| DAG 开关打开了吗（不是暂停状态）？ | 在界面里打开 |
| 有运行在排队（灰色）？ | 同一时间只允许一个运行（`max_active_runs=1`，DuckDB 只有一个写入者），当前运行结束后它们会自动开始 |
| 8081 端口打不开界面？ | 端口被占用：在 `.env` 里设置 `AIRFLOW_PORT=8082`，然后 `docker compose up -d` |
| 界面里找不到 DAG？ | DAG 导入出错：`docker compose logs airflow | grep -i error` |

---

## 5. 非法记录

非法值（坐标超出范围、最小年龄大于最大年龄等）**不会**让运行停下。它们会被列在 `quarantine_records` 里，并从会被它们扭曲的 Gold 表中排除（D3）。

```bash
cd transform
dbt show --inline "select rule_name, severity, count(*) from quarantine_records group by all"
dbt show --inline "select * from quarantine_records where rule_name = 'facility_coordinates_out_of_range'"
```

Silver 保留原始值，所以随时可以把源数据和 Gold 里展示的内容对照着看。

---

## 6. 维护

| 事项 | 原因 | 怎么做 |
|---|---|---|
| `data/warehouse.duckdb` 不断变大（2026-12-09 时 3.5 GB） | Silver/Gold 每次都整表重建；DuckDB 会复用释放的空间，但文件本身不会变小 | 如果一直在长：停掉 Airflow，删除这个文件，`dbt build` 会从 Bronze 重新生成（注意：`pipeline_row_counts` 的历史会丢失） |
| Bronze 保留每一次 load | 只追加是有意的设计 | 偶尔跑一次 `mode=full`，然后把旧的 `load_date=` 目录归档 |
| AACT 里删除的记录还留在旧的 Bronze load 里 | 增量只能看到有变化的试验 | 隔一段时间跑一次 `mode=full` |
| 演练数据 | `scripts/make_drill_records.py` | 用 `--remove` 移到 `data/_drill_archive/` |
