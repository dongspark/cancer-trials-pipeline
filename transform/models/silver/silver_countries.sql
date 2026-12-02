-- One row per study x country. removed = the sponsor removed all sites in that country.
with latest as (
    {{ latest_rows_per_study(source('bronze', 'countries')) }}
)
select
    id                                       as country_row_id,
    nct_id,
    trim(name)                               as country,
    coalesce(try_cast(removed as boolean), false) as removed,
    _load_id
from latest
