-- Row counts of the key Silver and Gold tables: one row per table per dbt run.
-- Append-only history, so we can compare this run with the previous one
-- (tests/assert_row_count_*.sql) and see how the tables grow over time.
--
-- full_refresh = false: "dbt build --full-refresh" must never wipe this history.
{{ config(materialized = 'incremental', full_refresh = false) }}

{% set tracked_tables = [
    'silver_studies',
    'silver_study_oncology',
    'silver_facilities',
    'silver_conditions',
    'silver_interventions',
    'quarantine_records',
    'gold_trials_by_status',
    'gold_recruiting_sites',
    'gold_zombie_trials',
    'gold_zombie_by_sponsor_class',
    'gold_burden_gap',
] %}

{% for table_name in tracked_tables %}
select
    '{{ invocation_id }}'                  as dbt_invocation_id,
    cast(current_timestamp as timestamp)   as measured_at,
    '{{ table_name }}'                     as table_name,
    count(*)                               as row_count
from {{ ref(table_name) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
