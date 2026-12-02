import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine

# ---------------------------------------------------------------
# 1. 读取 .env（账号密码）和 config.yaml（抽哪些表、哪些字段）
# ---------------------------------------------------------------
# 项目根目录 = 这个文件所在文件夹（src）的上一层
PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

with open(PROJECT_ROOT / "config" / "config.yaml", encoding="utf-8") as f:
    config = yaml.safe_load(f)
# ---------------------------------------------------------------
# 2. 配置数据库连接（和 test_connection.py 完全一样）
# ---------------------------------------------------------------
engine = create_engine(
    f"postgresql+psycopg2://{os.getenv('AACT_USER')}:{os.getenv('AACT_PASSWORD')}"
    f"@{os.getenv('AACT_HOST')}:{os.getenv('AACT_PORT')}/{os.getenv('AACT_DB')}"
)

# ---------------------------------------------------------------
# 3. 本次运行的批次信息：同一次运行里，所有表共用同一个 load_id
# ---------------------------------------------------------------
now = datetime.now(timezone.utc)
load_id = now.strftime("%Y%m%d_%H%M%S")   # 例如 20261201_175300
load_date = now.strftime("%Y-%m-%d")      # 例如 2026-12-01
schema = config["source"]["schema"]       # ctgov
bronze_path = PROJECT_ROOT / config["bronze_path"]    # data/bronze


def extract_table(table, columns):
    """把一张 AACT 表按指定字段抽出来，加上来源标签，存成 Parquet。"""

    # 4. 按配置里的字段拼出 SQL，例如：
    #    SELECT nct_id, study_type, ... FROM ctgov.studies
    sql = f"SELECT {', '.join(columns)} FROM {schema}.{table}"

    # 5. 去 AACT 执行查询，结果放进一张 DataFrame（内存里的表格）
    df = pd.read_sql(sql, engine)

    # 6. 加上 3 个来源标签列
    df["_extracted_at"] = now                     # 什么时候抽的
    df["_load_id"] = load_id                      # 属于哪一次运行
    df["_source"] = f"aact.{schema}.{table}"      # 从哪张表来的

    # 7. 按日期建文件夹，例如 data/bronze/studies/load_date=2026-12-01/
    out_dir = Path(bronze_path) / table / f"load_date={load_date}"
    out_dir.mkdir(parents=True, exist_ok=True)

    # 8. 存成 Parquet 文件，文件名就是 load_id
    out_file = out_dir / f"{load_id}.parquet"
    df.to_parquet(out_file, index=False)

    print(f"{table}: {len(df)} rows -> {out_file}")


# ---------------------------------------------------------------
# 9. 依次处理 config.yaml 里列出的每一张表（现在只有 studies）
# ---------------------------------------------------------------
for table, spec in config["tables"].items():
    extract_table(table, spec["columns"])