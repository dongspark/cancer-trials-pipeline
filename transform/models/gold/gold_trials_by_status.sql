-- Gold 层：按研究类型和状态统计试验数（排除 WITHHELD 隐藏记录）

select
    study_type,
    overall_status,
    count(*) as n_trials
from {{ ref('silver_studies') }}
where not is_withheld
group by study_type, overall_status
order by study_type, n_trials desc