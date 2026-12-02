-- One row per study: the lead sponsor (collaborators are dropped)
with latest as (
    {{ latest_rows_per_study(source('bronze', 'sponsors')) }}
)
select
    nct_id,
    name                       as sponsor_name,
    upper(trim(agency_class))  as agency_class,
    _load_id
from latest
where lower(trim(lead_or_collaborator)) = 'lead'
