"""Failure drill C: write a few deliberately bad records into Bronze.

Two fake trials (NCT999999xx, no real trial uses these ids):
  NCT99999901  oncology, recruiting, 2 sites: one normal, one with latitude 999 (invalid)
  NCT99999902  oncology, recruiting, minimum age 65 > maximum age 18 (invalid)
With --duplicate a third file repeats site 999999901 in the same load (a duplicate key).

With --update a SECOND, newer load arrives, as the incremental extract would deliver it
(changed and new studies, each with ALL of its child rows):
  NCT99999901  changed: status RECRUITING -> COMPLETED, the bad-coordinates site 999999902 is gone
  NCT99999903  new: recruiting, one site 999999904 (Munich)
  NCT99999902  not in the new load (unchanged), so Silver must keep its first version

Files go to data/bronze/<table>/load_date=drill/ so they are easy to find and remove:
  python scripts/make_drill_records.py               write the bad records
  python scripts/make_drill_records.py --duplicate   also write the duplicate site
  python scripts/make_drill_records.py --update      write a newer load (changed + new study)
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
LOAD_ID = "20991231_000000_drill"          # sorts after every real load_id
UPDATE_LOAD_ID = "20991231_000001_drill"   # second, newer drill load (--update)
NOW = datetime.now(timezone.utc)


def rows(table, records, load_id):
    df = pd.DataFrame(records)
    df["_extracted_at"] = NOW
    df["_load_id"] = load_id
    df["_source"] = f"drill.{table}"
    return df


def write(table, records, name="part0001", load_id=LOAD_ID):
    out = BRONZE / table / "load_date=drill"
    out.mkdir(parents=True, exist_ok=True)
    rows(table, records, load_id).to_parquet(out / f"{load_id}_{name}.parquet", index=False)
    print(f"wrote {table}/load_date=drill/{load_id}_{name}.parquet ({len(records)} rows)")


def write_update():
    """Second load: what an incremental extract delivers after NCT99999901 changed and
    NCT99999903 was registered. Every changed/new study comes with ALL its child rows."""
    if not (BRONZE / "studies" / "load_date=drill" / f"{LOAD_ID}_part0001.parquet").exists():
        raise SystemExit("run the script without options first (first drill load missing)")
    t1, t3 = "NCT99999901", "NCT99999903"
    upd = date(2026, 12, 9)
    kw = {"load_id": UPDATE_LOAD_ID}
    write("studies", [
        {"nct_id": t1, "study_type": "INTERVENTIONAL", "overall_status": "COMPLETED", "phase": "PHASE2",   # CHANGED
         "brief_title": f"DRILL record {t1} - not a real trial", "start_date": date(2026, 1, 1),
         "primary_completion_date": date(2026, 12, 1), "completion_date": date(2026, 12, 1),
         "last_update_posted_date": upd, "study_first_posted_date": date(2026, 1, 1)},
        {"nct_id": t3, "study_type": "INTERVENTIONAL", "overall_status": "RECRUITING", "phase": "PHASE1",   # NEW
         "brief_title": f"DRILL record {t3} - not a real trial", "start_date": date(2026, 12, 1),
         "last_update_posted_date": upd, "study_first_posted_date": upd}], **kw)
    write("designs", [{"id": 999999901, "nct_id": t1, "primary_purpose": "TREATMENT"},
                      {"id": 999999904, "nct_id": t3, "primary_purpose": "TREATMENT"}], **kw)
    write("sponsors", [{"id": 999999901, "nct_id": t1, "lead_or_collaborator": "lead", "name": "DRILL SPONSOR", "agency_class": "OTHER"},
                       {"id": 999999904, "nct_id": t3, "lead_or_collaborator": "lead", "name": "DRILL SPONSOR", "agency_class": "OTHER"}], **kw)
    write("conditions", [{"id": 999999901, "nct_id": t1, "name": "Breast Cancer", "downcase_name": "breast cancer"},
                         {"id": 999999904, "nct_id": t3, "name": "Lung Cancer", "downcase_name": "lung cancer"}], **kw)
    write("eligibilities", [
        {"id": 999999901, "nct_id": t1, "gender": "ALL", "minimum_age": "18 Years", "maximum_age": "75 Years"},
        {"id": 999999904, "nct_id": t3, "gender": "ALL", "minimum_age": "18 Years", "maximum_age": "80 Years"}], **kw)
    write("calculated_values", [
        {"id": 999999901, "nct_id": t1, "minimum_age_num": 18, "minimum_age_unit": "Years", "maximum_age_num": 75, "maximum_age_unit": "Years"},
        {"id": 999999904, "nct_id": t3, "minimum_age_num": 18, "minimum_age_unit": "Years", "maximum_age_num": 80, "maximum_age_unit": "Years"}], **kw)
    write("facilities", [
        # NCT99999901: site 999999902 (bad coordinates) was removed by the sponsor -> not in the new load
        {"id": 999999901, "nct_id": t1, "name": "DRILL Site Berlin", "status": "COMPLETED", "city": "Berlin",
         "country": "Germany", "latitude": 52.52, "longitude": 13.40},
        {"id": 999999904, "nct_id": t3, "name": "DRILL Site Munich", "status": "RECRUITING", "city": "Munich",
         "country": "Germany", "latitude": 48.14, "longitude": 11.58}], **kw)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duplicate", action="store_true")
    parser.add_argument("--update", action="store_true")
    parser.add_argument("--remove", action="store_true")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()

    if args.update:
        write_update()
        return

    if args.check:
        import duckdb
        con = duckdb.connect(str(ROOT / "data" / "warehouse.duckdb"), read_only=True)
        for title, sql in [
            ("silver_studies", "select nct_id, overall_status, last_update_posted_date from silver_studies where nct_id like 'NCT999999%' order by 1"),
            ("quarantine_records", "select rule_name, severity, nct_id, record_id, details from quarantine_records where nct_id like 'NCT999999%' order by 1"),
            ("gold_recruiting_sites", "select nct_id, facility_id, facility_name from gold_recruiting_sites where nct_id like 'NCT999999%' order by 2"),
            ("silver_facilities", "select nct_id, facility_id, facility_name, site_status, latitude, _load_id from silver_facilities where nct_id like 'NCT999999%' order by 2"),
        ]:
            print(f"\n--- {title}")
            print(con.sql(sql))
        return

    if args.remove:
        # one archive folder per removal, so files from earlier drills are never overwritten
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        for folder in sorted(BRONZE.glob("*/load_date=drill")):
            target = ARCHIVE / stamp / folder.parent.name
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
