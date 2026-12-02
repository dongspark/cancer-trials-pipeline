-- One row per study: primary purpose of the study design
with latest as (
    {{ latest_rows_per_study(source('bronze', 'designs')) }}
)
select
    nct_id,
    upper(trim(primary_purpose)) as primary_purpose,
    _load_id
from latest
