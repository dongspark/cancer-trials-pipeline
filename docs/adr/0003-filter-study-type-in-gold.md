# ADR-0003: Keep all study types in Bronze and Silver; filter only in Gold

- **Status:** Accepted (2026-11, week 1)
- **中文:** [0003-filter-study-type-in-gold_zh.md](0003-filter-study-type-in-gold_zh.md)

## Context

AACT contains interventional trials, observational studies, expanded access programmes and more. The three MVP questions need different subsets: the burden-gap and zombie analyses are about interventional (drug development) trials, while a patient looking for a trial can also take part in an observational study.

## Decision

- Bronze and Silver keep **all study types**.
- Each Gold model filters for its own question:
  - `gold_zombie_trials`, `gold_burden_gap`: `study_type = 'INTERVENTIONAL'`
  - `gold_recruiting_sites`: all study types, the type is a column the dashboard can filter on

## Alternatives considered

| Option | Why not |
|---|---|
| Extract only interventional trials | Smaller and faster, but every new question about other study types needs a full re-extract and a changed Silver layer |
| Filter in Silver | Silver would encode one use case; the recruiting map needs other types |

## Consequences

- More data to extract and store than the MVP strictly needs.
- New questions (e.g. observational studies, the CAR-T deep dive) need only a new Gold model.
- Every Gold model must state its filter explicitly; it is documented in the model header.
