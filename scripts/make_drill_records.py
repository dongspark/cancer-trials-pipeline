"""Failure drill C: write a few deliberately bad records into Bronze.

Two fake trials (NCT999999xx, no real trial uses these ids):
  NCT99999901  oncology, recruiting, 2 sites: one normal, one with latitude 999 (invalid)
  NCT99999902  oncology, recruiting, minimum age 65 > maximum age 18 (invalid)
With --duplicate a third file repeats site 999999901 in the same load (a duplicate key).

Files go to data/bronze/<table>/load_date=drill/ so they are easy to find and remove:
  python scripts/make_drill_records.py               write the bad records
  python scripts/make_drill_records.py --duplicate   also write the duplicate site
  python scripts/make_drill_records.py --check       show what Silver/Gold did with the drill records
  python scripts/make_drill_records.py --remove      move all drill files to data/_drill_archive/
"""
import argparse
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
ARCHIVE = ROOT / "data" / "_drill_archive"
LOAD_ID = "20991231_000000_drill"      # sorts after every real load_id
NOW = datetime.now(timezone.utc)


def rows(table, records):
    df = pd.DataFrame(records)
    df["_extracted_at"] = NOW
    df["_load_id"] = LOAD_ID
    df["_source"] = f"drill.{table}"
    return df


def write(table, records, name="part0001"):
    out = BRONZE / table / "load_date=drill"
    out.mkdir(parents=True, exist_ok=True)
    rows(table, records).to_parquet(out / f"{LOAD_ID}_{name}.parquet", index=False)
    print(f"wrote {table}/load_date=drill/{LOAD_ID}_{name}.parquet ({len(records)} rows)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duplicate", action="store_true")
    parser.add_argument("--remove", action="store_true")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()

    if args.check:
        import duckdb
        con = duckdb.connect(str(ROOT / "data" / "warehouse.duckdb"), read_only=True)
        for title, sql in [
            ("quarantine_records", "select rule_name, severity, nct_id, record_id, details from quarantine_records where nct_id like 'NCT999999%' order by 1"),
            ("gold_recruiting_sites", "select nct_id, facility_id, facility_name from gold_recruiting_sites where nct_id like 'NCT999999%' order by 2"),
            ("silver_facilities", "select nct_id, facility_id, facility_name, latitude from silver_facilities where nct_id like 'NCT999999%' order by 2"),
        ]:
            print(f"\n--- {title}")
            print(con.sql(sql))
        return

    if args.remove:
        for folder in sorted(BRONZE.glob("*/load_date=drill")):
            target = ARCHIVE / folder.parent.name
            target.mkdir(parents=True, exist_ok=True)
            for f in folder.iterdir():
                shutil.move(str(f), target / f.name)
            print(f"moved {folder.relative_to(ROOT)} -> {target.relative_to(ROOT)}")
        return

    t1, t2 = "NCT99999901", "NCT99999902"
    upd = date(2026, 12, 8)
    write("studies", [
        {"nct_id": t, "study_type": "INTERVENTIONAL", "overall_status": "RECRUITING", "phase": "PHASE2",
         "brief_title": f"DRILL record {t} - not a real trial", "start_date": date(2026, 1, 1),
         "last_update_posted_date": upd, "study_first_posted_date": date(2026, 1, 1)}
        for t in (t1, t2)])
    write("designs", [{"id": 999999901, "nct_id": t1, "primary_purpose": "TREATMENT"},
                      {"id": 999999902, "nct_id": t2, "primary_purpose": "TREATMENT"}])
    write("sponsors", [{"id": 999999901, "nct_id": t1, "lead_or_collaborator": "lead", "name": "DRILL SPONSOR", "agency_class": "OTHER"},
                       {"id": 999999902, "nct_id": t2, "lead_or_collaborator": "lead", "name": "DRILL SPONSOR", "agency_class": "OTHER"}])
    write("conditions", [{"id": 999999901, "nct_id": t1, "name": "Breast Cancer", "downcase_name": "breast cancer"},
                         {"id": 999999902, "nct_id": t2, "name": "Breast Cancer", "downcase_name": "breast cancer"}])
    write("eligibilities", [
        {"id": 999999901, "nct_id": t1, "gender": "ALL", "minimum_age": "18 Years", "maximum_age": "75 Years"},
        {"id": 999999902, "nct_id": t2, "gender": "ALL", "minimum_age": "65 Years", "maximum_age": "18 Years"}])  # BAD: min > max
    write("calculated_values", [
        {"id": 999999901, "nct_id": t1, "minimum_age_num": 18, "minimum_age_unit": "Years", "maximum_age_num": 75, "maximum_age_unit": "Years"},
        {"id": 999999902, "nct_id": t2, "minimum_age_num": 65, "minimum_age_unit": "Years", "maximum_age_num": 18, "maximum_age_unit": "Years"}])
    sites = [
        {"id": 999999901, "nct_id": t1, "name": "DRILL Site Berlin", "status": "RECRUITING", "city": "Berlin",
         "country": "Germany", "latitude": 52.52, "longitude": 13.40},
        {"id": 999999902, "nct_id": t1, "name": "DRILL Site Bad Coordinates", "status": "RECRUITING", "city": "Berlin",
         "country": "Germany", "latitude": 999.0, "longitude": 13.40},                                   # BAD: latitude
        {"id": 999999903, "nct_id": t2, "name": "DRILL Site Hamburg", "status": "RECRUITING", "city": "Hamburg",
         "country": "Germany", "latitude": 53.55, "longitude": 9.99},
    ]
    write("facilities", sites)
    if args.duplicate:
        write("facilities", [sites[0]], name="part0002")                                                  # BAD: duplicate key


if __name__ == "__main__":
    main()
