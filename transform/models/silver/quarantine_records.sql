-- Invalid or suspicious records found in Silver, one row per record x rule.
-- severity:
--   quarantine  record is excluded from the Gold marts that it would distort
--   warn        record is kept, but listed here so it can be investigated
-- Rules come from week-1 profiling, section 10.

with as_of as (
    select max(last_update_posted_date) as as_of_date from {{ ref('silver_studies') }}
)

select
    'min_age_greater_than_max_age'  as rule_name,
    'quarantine'                    as severity,
    'eligibilities'                 as source_table,
    nct_id,
    cast(null as varchar)           as record_id,
    concat('min ', round(min_age_years, 2), ' y > max ', round(max_age_years, 2), ' y') as details
from {{ ref('silver_eligibilities') }}
where min_age_years > max_age_years

union all

select
    'facility_coordinates_out_of_range',
    'quarantine',
    'facilities',
    nct_id,
    cast(facility_id as varchar),
    concat('lat ', latitude, ', lon ', longitude)
from {{ ref('silver_facilities') }}
where latitude  not between -90  and 90
   or longitude not between -180 and 180

union all

select
    'primary_completion_before_start',
    'warn',
    'studies',
    nct_id,
    cast(null as varchar),
    concat('start ', start_date, ', primary completion ', primary_completion_date)
from {{ ref('silver_studies') }}
where primary_completion_date < start_date

union all

select
    'start_date_before_1950',
    'warn',
    'studies',
    nct_id,
    cast(null as varchar),
    concat('start ', start_date)
from {{ ref('silver_studies') }}
where start_date < date '1950-01-01'
