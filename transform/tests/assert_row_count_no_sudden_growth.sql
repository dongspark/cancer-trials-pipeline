-- Volume check 2 (severity warn): a tracked table grew by more than
-- var('row_count_max_growth_pct') % since the previous dbt run.
-- Growth can be legitimate (a backfill, a big AACT update), so we only warn:
-- the run continues, the warning shows up in the dbt / Airflow log.
{{ config(severity = 'warn') }}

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
where prev.row_count > 0
  and cur.row_count > prev.row_count * (1 + {{ var('row_count_max_growth_pct') }} / 100.0)
