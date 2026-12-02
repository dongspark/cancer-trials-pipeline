-- Silver 层：一个试验一行，只保留每个试验最新抽取的那一版，并加上派生字段

with latest as (
    -- Bronze 只追加不覆盖，同一个试验可能有多个版本。
    -- 按 nct_id 分组，按抽取时间倒序编号，只保留第 1 条（最新的）
    select *
    from {{ source('bronze', 'studies') }}
    qualify row_number() over (
        partition by nct_id
        order by _extracted_at desc
    ) = 1
)

select
    -- 主键
    nct_id,

    -- 分类字段：统一去掉空格、转大写
    upper(trim(study_type))        as study_type,
    upper(trim(overall_status))    as overall_status,
    upper(trim(last_known_status)) as last_known_status,
    upper(trim(phase))             as phase,

    -- 派生字段：阶段分组（看板上展示用）
    case upper(trim(phase))
        when 'EARLY_PHASE1'  then 'Phase 1'
        when 'PHASE1'        then 'Phase 1'
        when 'PHASE1/PHASE2' then 'Phase 1/2'
        when 'PHASE2'        then 'Phase 2'
        when 'PHASE2/PHASE3' then 'Phase 2/3'
        when 'PHASE3'        then 'Phase 3'
        when 'PHASE4'        then 'Phase 4'
        when 'NA'            then 'Not applicable'
        else 'Not specified'
    end as phase_group,

    -- 派生标记：未获批器械的隐藏记录（profiling 第 1 节结论 2）
    upper(trim(overall_status)) = 'WITHHELD' as is_withheld,

    -- 派生标记：扩展使用研究（它们用的是另一套状态值）
    upper(trim(study_type)) = 'EXPANDED_ACCESS' as is_expanded_access,

    -- 文本字段
    brief_title,
    official_title,
    why_stopped,

    -- 日期字段：统一转成 date 类型，转换失败的变成 NULL 而不是报错
    try_cast(study_first_posted_date as date)  as study_first_posted_date,
    try_cast(start_date as date)               as start_date,
    start_date_type,
    try_cast(primary_completion_date as date)  as primary_completion_date,
    primary_completion_date_type,
    try_cast(completion_date as date)          as completion_date,
    try_cast(verification_date as date)        as verification_date,
    try_cast(last_update_posted_date as date)  as last_update_posted_date,

    -- 数字字段
    try_cast(enrollment as integer) as enrollment,
    enrollment_type,

    delayed_posting,

    -- 血缘字段：保留下来，可以追溯这行数据来自哪次抽取
    updated_at as aact_updated_at,
    _load_id,
    _extracted_at,
    _source

from latest