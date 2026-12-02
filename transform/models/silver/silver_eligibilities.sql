-- One row per study: eligibility criteria + age limits converted to years
with e as (
    {{ latest_rows_per_study(source('bronze', 'eligibilities')) }}
),
cv as (
    {{ latest_rows_per_study(source('bronze', 'calculated_values')) }}
)
select
    e.nct_id,
    upper(trim(e.gender))                                        as gender,
    e.minimum_age                                                as minimum_age_text,
    e.maximum_age                                                as maximum_age_text,
    {{ age_to_years('cv.minimum_age_num', 'cv.minimum_age_unit') }} as min_age_years,
    {{ age_to_years('cv.maximum_age_num', 'cv.maximum_age_unit') }} as max_age_years,
    try_cast(e.adult as boolean)                                 as adult,
    try_cast(e.child as boolean)                                 as child,
    try_cast(e.older_adult as boolean)                           as older_adult,
    e.healthy_volunteers,
    e.criteria,
    try_cast(cv.has_us_facility as boolean)                      as has_us_facility,
    e._load_id
from e
left join cv on cv.nct_id = e.nct_id
