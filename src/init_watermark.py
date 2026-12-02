"""One-off: create data/state/watermark.json from the data already in Bronze,
so the next run can be incremental without a 15-minute full re-extract."""
import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
studies = (PROJECT_ROOT / "data" / "bronze" / "studies" / "*" / "*.parquet").as_posix()
state_file = PROJECT_ROOT / "data" / "state" / "watermark.json"

newest = duckdb.sql(
    f"select max(last_update_posted_date) from read_parquet('{studies}', union_by_name = true)"
).fetchall()[0][0]

state_file.parent.mkdir(parents=True, exist_ok=True)
state_file.write_text(json.dumps({
    "last_update_posted_date": str(newest)[:10],
    "load_id": "initialised_from_bronze",
    "written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
}, indent=2), encoding="utf-8")
print(f"watermark set to {str(newest)[:10]} -> {state_file}")
