-- MVP 1: recruiting map for patients.
-- Grain: one row per oncology trial x open site.
-- Site rules come from week-1 profiling (section 5):
--   * the STUDY must be RECRUITING or NOT_YET_RECRUITING
--     (19,452 sites still say RECRUITING inside UNKNOWN studies -> stale, excluded)
--   * the SITE must be RECRUITING / NOT_YET_RECRUITING,
--     or have no status while the study is NOT_YET_RECRUITING (sites of such studies carry no status)
-- Records in quarantine_records with severity 'quarantine' are excluded.

with quarantined_trials as (
    select distinct nct_id
    from {{ ref('quarantine_records') }}
    where severity = 'quarantine' and source_table = 'eligibilities'
),

quarantined_sites as (
    select distinct record_id as facility_id
    from {{ ref('quarantine_records') }}
    where severity = 'quarantine' and source_table = 'facilities'
),

open_studies as (
    select s.*
    from {{ ref('silver_studies') }} s
    join {{ ref('silver_study_oncology') }} o on o.nct_id = s.nct_id
    where o.is_oncology
      and not s.is_withheld
      and s.overall_status in ('RECRUITING', 'NOT_YET_RECRUITING')
      and s.nct_id not in (select nct_id from quarantined_trials)
),

open_sites as (
    select f.*
    from {{ ref('silver_facilities') }} f
    join open_studies s on s.nct_id = f.nct_id
    where (f.site_status in ('RECRUITING', 'NOT_YET_RECRUITING')
           or (f.site_status is null and s.overall_status = 'NOT_YET_RECRUITING'))
      and cast(f.facility_id as varchar) not in (select facility_id from quarantined_sites)
),

dedup_sites as (
    -- profiling P8.3: some trials list the same site twice -> keep one row per exact duplicate
    select *
    from open_sites
    qualify row_number() over (
        partition by nct_id, coalesce(facility_name, ''), coalesce(city, ''), coalesce(country, ''),
                     latitude, longitude
        order by facility_id
    ) = 1
),

trial_conditions as (
    -- free-text conditions, so patients can search by the words the sponsor used
    select nct_id, string_agg(distinct condition_name, '; ') as conditions
    from {{ ref('silver_conditions') }}
    group by nct_id
)

select
    -- trial
    s.nct_id,
    s.brief_title,
    s.study_type,
    s.overall_status          as study_status,
    s.phase,
    s.phase_group,
    c.conditions,
    sp.sponsor_name,
    sp.agency_class           as sponsor_class,

    -- who can join
    e.gender,
    e.min_age_years,
    e.max_age_years,
    e.healthy_volunteers,

    -- where
    f.facility_id,
    f.facility_name,
    f.site_status,
    f.city,
    f.state,
    f.country,
    f.latitude,
    f.longitude,
    f.latitude is not null and f.longitude is not null as has_coordinates,

    -- lineage
    s._load_id                as study_load_id
from dedup_sites f
join open_studies s                  on s.nct_id  = f.nct_id
left join {{ ref('silver_eligibilities') }}  e  on e.nct_id  = f.nct_id
left join {{ ref('silver_lead_sponsors') }}  sp on sp.nct_id = f.nct_id
left join trial_conditions                    c  on c.nct_id  = f.nct_id
