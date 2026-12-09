# ADR-0004: Incremental extract with a watermark taken from the data

- **Status:** Accepted (2026-12-02)
- **中文:** [0004-watermark-incremental-extract_zh.md](0004-watermark-incremental-extract_zh.md)

## Context

A full extract of the 12 tables takes ~15 minutes (~13.6 M rows). AACT is refreshed once a day and only a few thousand studies change per day. A study change can also remove child rows (e.g. a site closes).

## Decision

- **Watermark** = newest `studies.last_update_posted_date` already in Bronze, stored in `data/state/watermark.json`.
- An incremental run extracts studies with `last_update_posted_date >= watermark` (inclusive, so a day that was only partly published is read again) and **all child rows of those studies**, not only changed child rows.
- Small reference tables (`mesh_terms`) are always extracted in full (`incremental: false`).
- The watermark is **taken from the data, not from today's date**, is written **only after all tables succeeded**, and **never moves backwards**.
- Modes: `incremental` (default), `--since YYYY-MM-DD` (backfill), `--full-refresh`.

## Alternatives considered

| Option | Why not |
|---|---|
| Always full extract | Simple, but 15 min and ~13.6 M rows every day for a few thousand changes |
| Watermark = run date | Breaks if AACT is late or a run is skipped: changes published later with an older date would be missed |
| Only changed child rows | Cannot see deleted child rows; Silver would keep closed sites forever |
| CDC / logical replication | AACT is a public read-only database; not available |

## Consequences

- Daily runs take about a minute instead of 15.
- Inclusive `>=` re-reads the last day; harmless because Silver de-duplicates by load (ADR-0001).
- A failed or interrupted run leaves the watermark unchanged, so the next run re-reads everything needed (drill D1).
- Studies deleted entirely from AACT are not seen by incremental runs; a periodic full refresh is needed.
