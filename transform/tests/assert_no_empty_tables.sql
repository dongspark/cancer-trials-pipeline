-- Volume check 3 (severity error): no tracked Silver/Gold table may be empty
-- after a run. quarantine_records is allowed to be empty (no bad records = good).

select table_name, row_count
from {{ ref('pipeline_row_counts') }}
where dbt_invocation_id = '{{ invocation_id }}'
  and table_name <> 'quarantine_records'
  and row_count = 0
