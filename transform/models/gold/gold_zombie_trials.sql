-- MVP 3: "zombie" trials in oncology drug R&D.
-- Grain: one row per interventional oncology trial (WITHHELD excluded).
-- Zombie definition from week-1 profiling (section 7), three tiers:
--   tier 1  official:  overall_status = UNKNOWN
--   tier 2  silent:    ongoing status, no update posted for more than 2 years
--   tier 3  overdue:   still recruiting, primary completion date passed more than 1 year ago
-- The reference date is the newest update in the data (not today's date),
-- so rerunning on the same snapshot always gives the same result.

with as_of as (
    select max(last_update_posted_date) as as_of_date
    from {{ ref('silver_studies') }}
),

trials as (
    select s.*
    from {{ ref('silver_studies') }} s
    join {{ ref('silver_study_oncology') }} o on o.nct_id = s.nct_id
    where o.is_oncology
      and not s.is_withheld
      and s.study_type = 'INTERVENTIONAL'
),

flags as (
    select
        t.*,
        a.as_of_date,
        t.overall_status = 'UNKNOWN' as is_tier1_unknown,
        t.overall_status in ('RECRUITING', 'NOT_YET_RECRUITING', 'ACTIVE_NOT_RECRUITING', 'ENROLLING_BY_INVITATION')
            and t.last_update_posted_date < a.as_of_date - interval 2 year  as is_tier2_silent,
        t.overall_status in ('RECRUITING', 'NOT_YET_RECRUITING')
            and t.primary_completion_date < a.as_of_date - interval 1 year  as is_tier3_overdue
    from trials t
    cross join as_of a
)

select
    f.nct_id,
    f.brief_title,
    f.overall_status,
    f.last_known_status,
    f.phase,
    f.phase_group,
    d.primary_purpose,
    sp.sponsor_name,
    sp.agency_class                                   as sponsor_class,
    e.has_us_facility,

    f.start_date,
    year(f.study_first_posted_date)                   as first_posted_year,
    f.primary_completion_date,
    f.verification_date,
    f.last_update_posted_date,
    date_diff('month', f.last_update_posted_date, f.as_of_date) as months_since_last_update,
    f.as_of_date,

    f.is_tier1_unknown,
    coalesce(f.is_tier2_silent, false)                as is_tier2_silent,
    coalesce(f.is_tier3_overdue, false)               as is_tier3_overdue,
    f.is_tier1_unknown
        or coalesce(f.is_tier2_silent, false)
        or coalesce(f.is_tier3_overdue, false)        as is_zombie,
    case
        when f.is_tier1_unknown                   then '1 - unknown status'
        when coalesce(f.is_tier2_silent, false)   then '2 - silent > 2 years'
        when coalesce(f.is_tier3_overdue, false)  then '3 - overdue > 1 year'
        else 'not a zombie'
    end                                               as zombie_tier,

    f._load_id                                        as study_load_id
from flags f
left join {{ ref('silver_designs') }}        d  on d.nct_id  = f.nct_id
left join {{ ref('silver_lead_sponsors') }}  sp on sp.nct_id = f.nct_id
left join {{ ref('silver_eligibilities') }}  e  on e.nct_id  = f.nct_id
