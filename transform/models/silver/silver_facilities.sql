-- One row per study x site
with latest as (
    {{ latest_rows_per_study(source('bronze', 'facilities')) }}
)
select
    id                                 as facility_id,
    nct_id,
    name                               as facility_name,
    upper(trim(status))                as site_status,
    trim(city)                         as city,
    trim(state)                        as state,
    trim(zip)                          as zip,
    trim(country)                      as country,
    try_cast(latitude  as double)      as latitude,
    try_cast(longitude as double)      as longitude,
    _load_id
from latest
