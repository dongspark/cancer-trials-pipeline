-- One row per study x intervention (drug, device, procedure ...)
with latest as (
    {{ latest_rows_per_study(source('bronze', 'interventions')) }}
)
select
    id                               as intervention_id,
    nct_id,
    upper(trim(intervention_type))   as intervention_type,
    name                             as intervention_name,
    description,
    _load_id
from latest
