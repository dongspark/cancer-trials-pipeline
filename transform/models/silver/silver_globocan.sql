-- GLOBOCAN 2024, World, both sexes, all ages: one row per cancer site
-- with new cases (incidence) and deaths (mortality) side by side.
with inc as (
    select * from {{ source('external', 'globocan_2024_world_incidence') }}
),
mort as (
    select * from {{ source('external', 'globocan_2024_world_mortality') }}
)
select
    try_cast(inc."Cancer code" as integer)  as globocan_code,
    inc."ICD Code"                           as icd_code,
    inc."Label"                              as globocan_label,
    try_cast(inc."Number" as bigint)         as new_cases,
    try_cast(mort."Number" as bigint)        as deaths,
    try_cast(inc."ASR (World)" as double)    as incidence_asr_world,
    try_cast(mort."ASR (World)" as double)   as mortality_asr_world,
    -- rows that are totals or catch-alls, not a single cancer site
    try_cast(inc."Cancer code" as integer) in (40, 37, 38) as is_aggregate_row,
    2024                                     as data_year
from inc
join mort on mort."Cancer code" = inc."Cancer code"
