"""Run the whole pipeline: extract (AACT -> Bronze), check source freshness,
then dbt build (Silver + Gold + tests + row-count checks).

  python run_pipeline.py                      incremental run (default)
  python run_pipeline.py --full-refresh       re-extract everything
  python run_pipeline.py --since 2026-11-01   backfill from a date

Every run appends one JSON line to logs/run_history.jsonl.
"""
import argparse
import json
import logging
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
TRANSFORM_DIR = PROJECT_ROOT / "transform"
LOG_DIR = PROJECT_ROOT / "logs"

log = logging.getLogger("pipeline")


def main():
    parser = argparse.ArgumentParser(description="Run the cancer trials pipeline")
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--since", help="backfill from YYYY-MM-DD")
    args = parser.parse_args()

    LOG_DIR.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8"),
        ],
    )

    extract_cmd = [sys.executable, str(PROJECT_ROOT / "src" / "extract.py")]
    if args.full_refresh:
        extract_cmd.append("--full-refresh")
    if args.since:
        extract_cmd += ["--since", args.since]

    # (name, command, working folder)
    steps = [
        ("extract",          extract_cmd,                     PROJECT_ROOT),
        ("source freshness", ["dbt", "source", "freshness"],  TRANSFORM_DIR),   # stale data -> stop
        ("dbt build",        ["dbt", "build"],                TRANSFORM_DIR),
    ]

    run = {
        "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "mode": "full" if args.full_refresh else ("backfill" if args.since else "incremental"),
        "steps": [],
    }
    run_started = time.time()
    exit_code = 0

    for name, command, workdir in steps:
        log.info("step=%s status=start", name)
        step_started = time.time()
        result = subprocess.run(command, cwd=workdir)
        duration = round(time.time() - step_started, 1)
        status = "success" if result.returncode == 0 else "failed"
        run["steps"].append({"name": name, "status": status,
                             "exit_code": result.returncode, "duration_s": duration})

        if result.returncode != 0:
            log.error("step=%s status=failed exit_code=%d duration_s=%.1f", name, result.returncode, duration)
            exit_code = result.returncode
            break   # stop: never build Silver/Gold on top of a failed extract
        log.info("step=%s status=success duration_s=%.1f", name, duration)

    run["status"] = "success" if exit_code == 0 else "failed"
    run["duration_s"] = round(time.time() - run_started, 1)
    with open(LOG_DIR / "run_history.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(run) + "\n")

    log.info("pipeline status=%s duration_s=%.1f", run["status"], run["duration_s"])
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
