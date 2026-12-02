-- One row per study: is it an oncology trial, and which rule found it?
-- Rule decided in week-1 profiling (section 4):
--   oncology = (a MeSH term with a tree number under C04, outside the excluded branches)
--              OR (a free-text condition matching the keyword pattern)
-- The rules themselves live in seeds/ (reviewable CSV files), not in this SQL.

with mesh_c04 as (
    -- every MeSH term that sits somewhere under Neoplasms (C04)
    select
        m.mesh_term_lower as term,
        m.tree_number,
        exists (
            select 1
            from {{ ref('ref_onc_mesh_branch_exclusions') }} x
            where starts_with(m.tree_number, x.tree_prefix)
        ) as in_excluded_branch
    from {{ ref('silver_mesh_terms') }} m
    where starts_with(m.tree_number, 'C04')
),

term_onc as (
    -- a term counts as oncology if at least one of its C04 positions is outside the exclusions
    -- (e.g. PCOS: its only C04 position is under Cysts C04.182 -> does not count)
    select term, bool_or(not in_excluded_branch) as counts_as_oncology
    from mesh_c04
    group by term
),

mesh_hits as (
    select
        b.nct_id,
        bool_or(t.counts_as_oncology)     as onc_by_mesh,
        bool_or(not t.counts_as_oncology) as has_excluded_neoplasm_term
    from {{ ref('silver_browse_conditions') }} b
    join term_onc t on t.term = b.mesh_term_lower
    where b.mesh_type = 'mesh-list'
    group by b.nct_id
),

keyword_hits as (
    -- regexp_matches = "pattern found anywhere in the text"
    select distinct c.nct_id
    from {{ ref('silver_conditions') }} c
    where exists (
            select 1 from {{ ref('ref_onc_keyword_patterns') }} p
            where p.rule_type = 'include' and regexp_matches(c.condition_name_lower, p.pattern)
          )
      and not exists (
            select 1 from {{ ref('ref_onc_keyword_patterns') }} p
            where p.rule_type = 'exclude' and regexp_matches(c.condition_name_lower, p.pattern)
          )
),

any_mesh as (
    select distinct nct_id from {{ ref('silver_browse_conditions') }}
),

flags as (
    select
        s.nct_id,
        coalesce(m.onc_by_mesh, false)                 as onc_by_mesh,
        k.nct_id is not null                           as onc_by_keyword,
        coalesce(m.has_excluded_neoplasm_term, false)  as has_excluded_neoplasm_term,
        a.nct_id is not null                           as has_any_mesh
    from {{ ref('silver_studies') }} s
    left join mesh_hits    m on m.nct_id = s.nct_id
    left join keyword_hits k on k.nct_id = s.nct_id
    left join any_mesh     a on a.nct_id = s.nct_id
)

select
    nct_id,
    onc_by_mesh,
    onc_by_keyword,
    onc_by_mesh or onc_by_keyword as is_oncology,
    case
        when onc_by_mesh and onc_by_keyword then 'both'
        when onc_by_mesh                    then 'mesh'
        when onc_by_keyword                 then 'keyword'
    end as onc_source,
    has_excluded_neoplasm_term,
    has_any_mesh
from flags
