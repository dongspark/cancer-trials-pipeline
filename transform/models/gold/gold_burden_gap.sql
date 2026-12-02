-- MVP 2: disease burden vs research effort.
-- Grain: one row per GLOBOCAN cancer site (totals and catch-all rows excluded).
-- Trial scope: interventional oncology trials, WITHHELD excluded.
-- research_gap_index = share of trials / share of deaths
--   < 1  fewer trials than the death burden would suggest (under-researched)
--   > 1  more trials than the death burden would suggest

with as_of as (
    select max(last_update_posted_date) as as_of_date
    from {{ ref('silver_studies') }}
),

trials as (
    select s.nct_id, s.overall_status, s.study_first_posted_date
    from {{ ref('silver_studies') }} s
    join {{ ref('silver_study_oncology') }} o on o.nct_id = s.nct_id
    where o.is_oncology
      and not s.is_withheld
      and s.study_type = 'INTERVENTIONAL'
),

trial_counts as (
    select
        tc.globocan_code,
        count(distinct t.nct_id) as n_trials,
        count(distinct t.nct_id) filter (
            where t.study_first_posted_date >= a.as_of_date - interval 10 year
        ) as n_trials_last_10y,
        count(distinct t.nct_id) filter (
            where t.overall_status in ('RECRUITING', 'NOT_YET_RECRUITING')
        ) as n_trials_open
    from {{ ref('silver_trial_cancer_type') }} tc
    join trials t on t.nct_id = tc.nct_id
    cross join as_of a
    group by tc.globocan_code
),

sites as (
    select
        g.*,
        coalesce(c.n_trials, 0)          as n_trials,
        coalesce(c.n_trials_last_10y, 0) as n_trials_last_10y,
        coalesce(c.n_trials_open, 0)     as n_trials_open
    from {{ ref('silver_globocan') }} g
    left join trial_counts c on c.globocan_code = g.globocan_code
    where not g.is_aggregate_row
)

select
    globocan_code,
    globocan_label                                             as cancer_site,
    icd_code,
    new_cases,
    deaths,
    round(deaths / nullif(new_cases, 0), 2)                    as mortality_incidence_ratio,
    n_trials,
    n_trials_last_10y,
    n_trials_open,
    round(1000.0 * n_trials / nullif(deaths, 0), 1)            as trials_per_1000_deaths,
    -- shares are taken over the cancer sites in this table; a trial mapped to two
    -- sites counts in both, so the trial denominator is "trial-site assignments"
    round(100.0 * deaths   / sum(deaths)   over (), 2)         as pct_of_deaths,
    round(100.0 * n_trials / nullif(sum(n_trials) over (), 0), 2) as pct_of_trials,
    round(
        (n_trials * 1.0 / nullif(sum(n_trials) over (), 0))
        / nullif(deaths * 1.0 / sum(deaths) over (), 0)
    , 2)                                                       as research_gap_index,
    rank() over (order by deaths desc)                         as rank_by_deaths,
    data_year                                                  as globocan_year,
    (select as_of_date from as_of)                             as trials_as_of_date
from sites
order by deaths desc
