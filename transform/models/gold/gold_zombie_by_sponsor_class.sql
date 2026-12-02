-- MVP 3 summary: share of zombie trials by lead sponsor class (profiling P5.4)
select
    coalesce(sponsor_class, 'UNKNOWN')                         as sponsor_class,
    count(*)                                                   as n_trials,
    count(*) filter (where is_tier1_unknown)                   as n_tier1_unknown,
    count(*) filter (where is_tier2_silent)                    as n_tier2_silent,
    count(*) filter (where is_tier3_overdue)                   as n_tier3_overdue,
    count(*) filter (where is_zombie)                          as n_zombie,
    round(100.0 * count(*) filter (where is_tier1_unknown) / count(*), 1) as pct_unknown,
    round(100.0 * count(*) filter (where is_zombie) / count(*), 1)        as pct_zombie
from {{ ref('gold_zombie_trials') }}
group by 1
order by n_trials desc
