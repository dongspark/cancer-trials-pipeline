-- Volume check 1 (severity error): a tracked table lost more than
-- var('row_count_max_drop_pct') % of its rows since the previous dbt run.
-- A sudden drop usually means an incomplete extract or a broken filter,
-- so the run fails and someone has to look before trusting the dashboard.
-- First run (no previous run yet) = nothing to compare = pass.
-- quarantine_records is excluded: fewer quarantined records is good news, not a failure
-- (found in drill D5: one fixed record = -50 % on a table with 2 rows).

with ranked as (
    select
        table_name,
        row_count,
        measured_at,
        row_number() over (partition by table_name order by measured_at desc) as run_rank
    from {{ ref('pipeline_row_counts') }}
)

select
    cur.table_name,
    prev.row_count as previous_rows,
    cur.row_count  as current_rows,
    round(100.0 * (cur.row_count - prev.row_count) / prev.row_count, 1) as change_pct
from ranked as cur
join ranked as prev
  on prev.table_name = cur.table_name
 and cur.run_rank  = 1
 and prev.run_rank = 2
where cur.table_name <> 'quarantine_records'
  and prev.row_count > 0
  and cur.row_count < prev.row_count * (1 - {{ var('row_count_max_drop_pct') }} / 100.0)
