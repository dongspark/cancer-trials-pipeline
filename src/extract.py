import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# 项目根目录 = 这个文件所在文件夹（src）的上一层
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------
# 1. 读取 .env（账号密码）和 config.yaml（抽哪些表、哪些字段）
# ---------------------------------------------------------------
load_dotenv(PROJECT_ROOT / ".env")

with open(PROJECT_ROOT / "config" / "config.yaml", encoding="utf-8") as f:
    config = yaml.safe_load(f)

# ---------------------------------------------------------------
# 2. 配置数据库连接
# ---------------------------------------------------------------
engine = create_engine(
    f"postgresql+psycopg2://{os.getenv('AACT_USER')}:{os.getenv('AACT_PASSWORD')}"
    f"@{os.getenv('AACT_HOST')}:{os.getenv('AACT_PORT')}/{os.getenv('AACT_DB')}"
)

# ---------------------------------------------------------------
# 3. 本次运行的批次信息：同一次运行里，所有表共用同一个 load_id
# ---------------------------------------------------------------
now = datetime.now(timezone.utc)
load_id = now.strftime("%Y%m%d_%H%M%S")            # 例如 20261202_160000
load_date = now.strftime("%Y-%m-%d")               # 例如 2026-12-02
schema = config["source"]["schema"]                # ctgov
bronze_path = PROJECT_ROOT / config["bronze_path"] # 项目根目录/data/bronze
chunk_size = config.get("chunk_size", 100_000)     # 每批读多少行


def extract_table(table, columns):
    """分批抽取一张 AACT 表，每批存成一个 Parquet 文件。
    全部成功后才把文件放到正式位置；中途失败则不留下半截数据。"""

    # 4. 按配置里的字段拼出 SQL
    sql = f"SELECT {', '.join(columns)} FROM {schema}.{table}"

    # 5. 正式文件夹 + 临时文件夹
    #    先把所有批次写进临时文件夹，全部写完再搬到正式文件夹
    out_dir = bronze_path / table / f"load_date={load_date}"
    tmp_dir = out_dir / f"_incomplete_{load_id}"
    tmp_dir.mkdir(parents=True, exist_ok=True)

    total_rows = 0
    n_parts = 0

    try:
        # 6. stream_results=True：让数据库一批一批地把结果发过来，
        #    而不是一次性把几百万行全部塞进内存
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql(text(sql), conn, chunksize=chunk_size):
                n_parts += 1

                # 7. 每一批都加上 3 个来源标签列
                chunk["_extracted_at"] = now
                chunk["_load_id"] = load_id
                chunk["_source"] = f"aact.{schema}.{table}"

                # 8. 每一批存成一个文件：20261202_160000_part0001.parquet
                part_file = tmp_dir / f"{load_id}_part{n_parts:04d}.parquet"
                chunk.to_parquet(part_file, index=False)

                total_rows += len(chunk)
                print(f"  {table}: part {n_parts}, {total_rows} rows so far", flush=True)

    except BaseException:
        # 9. 中途出错（包括按了 Ctrl+C）：删掉临时文件夹，然后把错误继续抛出去，
        #    让整个程序以失败状态结束（run_pipeline.py 和以后的 Airflow 靠这个判断失败）
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise

    # 10. 全部批次都成功了：把文件从临时文件夹搬到正式文件夹，再删掉临时文件夹
    for part_file in tmp_dir.iterdir():
        part_file.rename(out_dir / part_file.name)
    tmp_dir.rmdir()

    print(f"{table}: {total_rows} rows in {n_parts} file(s) -> {out_dir}", flush=True)


# ---------------------------------------------------------------
# 11. 依次处理 config.yaml 里列出的每一张表
# ---------------------------------------------------------------
for table, spec in config["tables"].items():
    extract_table(table, spec["columns"])