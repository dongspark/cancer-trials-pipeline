# ADR-0005: Three ways to handle bad data: quarantine, stop, warn

- **Status:** Accepted (2026-12-09)
- **中文:** [0005-data-quality-severity-levels_zh.md](0005-data-quality-severity-levels_zh.md)

## Context

AACT is registry data entered by thousands of sponsors. Some records are wrong (coordinates out of range, minimum age above maximum age). Other problems mean the pipeline itself is broken (duplicate keys, missing rows, stale source). Treating every problem the same way either stops the pipeline for one bad record, or lets broken data reach the dashboard.

## Decision

| Level | Used for | Behaviour | Implemented as |
|---|---|---|---|
| **Quarantine** | Invalid *values* in individual records | Run continues. Record listed in `quarantine_records` with rule, values and severity; excluded from the Gold tables it would distort. Silver keeps the original value | `quarantine_records` model; filters in Gold |
| **Stop** | Broken *structure* or *freshness*: duplicate keys, orphan rows, empty tables, sudden row-count drop > 10 %, source older than 7 days | Affected downstream models are not built; Gold keeps its last good version; run is marked failed | dbt tests (severity error), `dbt source freshness` before `dbt build` |
| **Warn** | Signals that may be legitimate: row-count growth > 10 %, > 100 quarantined records per rule, source older than 3 days | Run continues; warning in logs | dbt tests and freshness with severity warn |

Thresholds are dbt variables (`row_count_max_drop_pct`, `row_count_max_growth_pct`) or in `sources.yml`, so they can be changed per run.

## Alternatives considered

| Option | Why not |
|---|---|
| Fail on every bad record | A handful of sponsor typos would block the daily update for everyone |
| Drop bad records silently | Nobody can investigate; counts in Gold change without explanation |
| Fix values automatically (e.g. swap min/max age) | Guessing; the registry is the source of truth |

## Consequences

- Shown in drills D2-D4: stale data stops before Silver/Gold; invalid values are isolated and visible; a duplicate key stops only the affected Gold table.
- **Limitation:** dbt tests a model after building it, so a Silver model that fails its own test already contains the bad rows until the next good run (D4). Gold is protected. A write-audit-publish step would close this gap.
- Thresholds are first guesses from profiling and need tuning with more run history.
