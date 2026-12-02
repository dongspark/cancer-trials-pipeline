-- One row per study x free-text condition
with latest as (
    {{ latest_rows_per_study(source('bronze', 'conditions')) }}
)
select
    id                               as condition_id,
    nct_id,
    name                             as condition_name,
    lower(trim(coalesce(downcase_name, name))) as condition_name_lower,
    _load_id
from latest
