# ADR-0006：用 Docker 里的 Airflow standalone 做编排

- **状态：** 已采纳（2026-12-08）
- **English:** [0006-airflow-standalone-docker.md](0006-airflow-standalone-docker.md)

## 背景

第三周之前，管道靠 `python run_pipeline.py` 手动运行。我们需要每天定时运行、自动重试、能看到每个步骤的状态和日志，还要让评审人用一条命令就能启动。所有东西都跑在一台笔记本上。

## 决定

- 用 Docker Compose 运行 **Apache Airflow 3**：一个 `postgres` 容器（只存 Airflow 自己的元数据），一个 `airflow` 容器运行 `airflow standalone`（调度器、API 服务和界面、DAG 处理器、triggerer），执行器用 LocalExecutor。
- 项目目录挂载到 `/opt/project`；DAG 直接调用现有的 `src/extract.py` 和 `dbt`，不重复写任何逻辑。
- 管道依赖装在镜像里的**独立 virtualenv**（`/opt/pipeline_venv`）中，因为 Airflow 锁定了不同版本的 SQLAlchemy 和 pandas。
- DAG `cancer_trials_pipeline`：`extract → source_freshness → dbt_build → record_run`，每天柏林时间 07:00 运行；`catchup=False`（加载什么由水位线决定，与运行日期无关）；`max_active_runs=1`（DuckDB 只有一个写入者）。
- 重试：`extract` 5 分钟后重试 1 次（脚本内部对每张表还有 3 次重试）；`source_freshness` 和 `dbt_build` 不重试（数据不变，结果也不会变）。
- `record_run` 每次都会运行，追加写入 `logs/run_history.jsonl`；如果前面有步骤失败，它会主动报错，避免整次运行被显示为成功。
- 发生过一次内存不足的故障（F1）之后，容器里的 dbt 改用 2 个线程，DuckDB 的内存上限设为 2 GB（超出时写到磁盘）。

## 考虑过的其他方案

| 方案 | 为什么没选 |
|---|---|
| Cron / Windows 任务计划程序 + `run_pipeline.py` | 没有界面，没有按步骤的重试，除了我们自己的文件之外没有运行历史 |
| 完整的 Airflow Compose（调度器、API 服务、worker 分开，加 Celery、Redis） | 更接近生产环境，但对一台笔记本来说太重（内存） |
| Dagster / Prefect | 都是不错的选择；Airflow 在数据工程岗位的招聘要求里最常见 |
| 把 dbt 装进 Airflow 自己的环境 | 依赖冲突（SQLAlchemy、pandas） |

## 后果

- 一条命令就能启动全部服务（`docker compose up -d`）；运行、重试和日志都能在界面里看到。
- 只有笔记本和 Docker 开着时才会运行；错过的运行会补跑一次。
- `standalone` 同时启动所有组件；启动后的第一个任务可能在 API 服务准备好之前失败，重试后恢复（F2）。不适合生产环境。
- 还没有告警：失败只能在界面和 `run_history.jsonl` 里看到。
- 用 2 个线程让 `dbt build` 慢了约 25%（24 秒 → 30 秒），换来的是稳定。
- 上生产的路径：同一个镜像部署到服务器或托管的 Airflow；组件分开部署并配置健康检查；Bronze 放到对象存储；加上失败告警。
