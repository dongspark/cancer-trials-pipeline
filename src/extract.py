"""Extract AACT tables into the Bronze layer (Parquet).

Modes
  incremental (default)   only studies updated since the last watermark, plus all
                          their child rows; first run without a watermark = full load
  --full-refresh          ignore the watermark and extract everything
  --since YYYY-MM-DD      backfill: re-extract studies updated since that date
"""
import argparse
import json
import logging
import os
import shutil
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STATE_FILE = PROJECT_ROOT / "data" / "state" / "watermark.json"
LOG_DIR = PROJECT_ROOT / "logs"

MAX_ATTEMPTS = 3          # connection errors: try each table up to 3 times
RETRY_WAIT_SECONDS = 30   # wait 30 s, then 60 s before the next attempt

log = logging.getLogger("extract")


# ---------------------------------------------------------------
# Logging: same lines on screen and in logs/pipeline.log
# ---------------------------------------------------------------
def setup_logging():
    LOG_DIR.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8"),
        ],
    )


# ---------------------------------------------------------------
# Interrupted runs (found in failure drill A, 2026-12-09)
# ---------------------------------------------------------------
def raise_on_sigterm(signum, frame):
    """Airflow stops a task (timeout, "mark as failed", container stop) with SIGTERM.
    By default Python then dies on the spot: no cleanup, no log line. Turning SIGTERM
    into an exception lets the normal error path run: the batch folder of the table
    being written is removed and the failure is logged."""
    raise SystemExit(f"received signal {signum} (SIGTERM), stopping extract")


def remove_leftover_batches(bronze_path):
    """A hard kill (SIGKILL, power loss) cannot be caught, so a folder
    _incomplete_<load_id> can still be left behind. dbt never reads it (it only reads
    <table>/<load_date>/*.parquet, one level deep), but it is garbage: remove it at
    the start of the next run."""
    for leftover in sorted(Path(bronze_path).glob("*/*/_incomplete_*")):
        shutil.rmtree(leftover, ignore_errors=True)
        log.warning("cleanup removed_leftover=%s", leftover.relative_to(bronze_path))


# ---------------------------------------------------------------
# Watermark: the newest last_update_posted_date already in Bronze
# ---------------------------------------------------------------
def read_watermark():
    if not STATE_FILE.exists():
        return None
    return json.loads(STATE_FILE.read_text(encoding="utf-8"))["last_update_posted_date"]


def write_watermark(value, load_id):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps({
        "last_update_posted_date": value,
        "load_id": load_id,
        "written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }, indent=2), encoding="utf-8")


# ---------------------------------------------------------------
# SQL: full table, or only the studies changed since the watermark
# ---------------------------------------------------------------
def build_sql(schema, table, columns, since, table_is_incremental):
    sql = f"SELECT {', '.join(columns)} FROM {schema}.{table}"
    if since is None or not table_is_incremental:
        return sql, {}
    if table == "studies":
        return sql + " WHERE last_update_posted_date >= :since", {"since": since}
    # child tables: ALL rows of every changed study, so removed rows (e.g. a closed site) disappear too
    return (sql + f" WHERE nct_id IN (SELECT nct_id FROM {schema}.studies"
                  f" WHERE last_update_posted_date >= :since)"), {"since": since}


def extract_table(engine, table, sql, params, ctx):
    """Extract one table in batches. Files go to a temporary folder first and are
    moved to the final folder only when every batch succeeded (all-or-nothing).
    Returns (row count, newest last_update_posted_date seen or None)."""
    out_dir = ctx["bronze_path"] / table / f"load_date={ctx['load_date']}"
    tmp_dir = out_dir / f"_incomplete_{ctx['load_id']}"
    tmp_dir.mkdir(parents=True, exist_ok=True)

    total_rows, n_parts, newest = 0, 0, None
    started = time.time()
    try:
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql(text(sql), conn, params=params, chunksize=ctx["chunk_size"]):
                n_parts += 1
                if "last_update_posted_date" in chunk.columns:
                    m = pd.to_datetime(chunk["last_update_posted_date"], errors="coerce").max()
                    if pd.notna(m):
                        newest = max(newest, m.date().isoformat()) if newest else m.date().isoformat()

                chunk["_extracted_at"] = ctx["now"]
                chunk["_load_id"] = ctx["load_id"]
                chunk["_source"] = f"aact.{ctx['schema']}.{table}"
                chunk.to_parquet(tmp_dir / f"{ctx['load_id']}_part{n_parts:04d}.parquet", index=False)

                total_rows += len(chunk)
                log.info("table=%s part=%d rows_so_far=%d", table, n_parts, total_rows)
    except BaseException:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise

    for part_file in tmp_dir.iterdir():
        part_file.rename(out_dir / part_file.name)
    tmp_dir.rmdir()

    log.info("table=%s status=done rows=%d files=%d duration_s=%.1f",
             table, total_rows, n_parts, time.time() - started)
    return total_rows, newest


def extract_with_retry(engine, table, sql, params, ctx):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return extract_table(engine, table, sql, params, ctx)
        except OperationalError as error:
            if attempt == MAX_ATTEMPTS:
                log.error("table=%s status=failed attempts=%d error=%s", table, attempt, error.orig)
                raise
            wait = RETRY_WAIT_SECONDS * attempt
            log.warning("table=%s status=retry attempt=%d wait_s=%d error=%s",
                        table, attempt, wait, error.orig)
            time.sleep(wait)


def main():
    parser = argparse.ArgumentParser(description="Extract AACT tables into Bronze")
    parser.add_argument("--full-refresh", action="store_true", help="ignore the watermark, extract everything")
    parser.add_argument("--since", help="backfill: re-extract studies updated since YYYY-MM-DD")
    args = parser.parse_args()

    setup_logging()
    signal.signal(signal.SIGTERM, raise_on_sigterm)
    load_dotenv(PROJECT_ROOT / ".env")
    with open(PROJECT_ROOT / "config" / "config.yaml", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    engine = create_engine(
        f"postgresql+psycopg2://{os.getenv('AACT_USER')}:{os.getenv('AACT_PASSWORD')}"
        f"@{os.getenv('AACT_HOST')}:{os.getenv('AACT_PORT')}/{os.getenv('AACT_DB')}"
    )

    now = datetime.now(timezone.utc)
    ctx = {
        "now": now,
        "load_id": now.strftime("%Y%m%d_%H%M%S"),
        "load_date": now.strftime("%Y-%m-%d"),
        "schema": config["source"]["schema"],
        "bronze_path": PROJECT_ROOT / config["bronze_path"],
        "chunk_size": config.get("chunk_size", 100_000),
    }

    # decide the mode
    old_watermark = read_watermark()
    if args.since:
        mode, since = "backfill", args.since
    elif args.full_refresh:
        mode, since = "full", None
    else:
        since = old_watermark
        mode = "incremental" if since else "full"

    log.info("run=start load_id=%s mode=%s since=%s", ctx["load_id"], mode, since)
    remove_leftover_batches(ctx["bronze_path"])
    run_started = time.time()
    newest = None

    current_table = None
    try:
        for table, spec in config["tables"].items():
            current_table = table
            sql, params = build_sql(ctx["schema"], table, spec["columns"], since, spec.get("incremental", True))
            _, table_newest = extract_with_retry(engine, table, sql, params, ctx)
            if table == "studies":
                newest = table_newest
    except BaseException as error:
        # one clear line saying where and why the run stopped; the watermark is NOT moved,
        # so the next run re-extracts everything since the old watermark
        log.error("run=failed load_id=%s table=%s error=%s watermark_unchanged=%s",
                  ctx["load_id"], current_table, error, old_watermark)
        raise

    # move the watermark only after ALL tables succeeded, and never backwards
    if newest:
        new_watermark = max(newest, old_watermark) if old_watermark else newest
        write_watermark(new_watermark, ctx["load_id"])
        log.info("watermark old=%s new=%s", old_watermark, new_watermark)
    else:
        log.info("watermark unchanged=%s (no changed studies)", old_watermark)

    log.info("run=done load_id=%s mode=%s duration_s=%.1f", ctx["load_id"], mode, time.time() - run_started)


if __name__ == "__main__":
    main()
