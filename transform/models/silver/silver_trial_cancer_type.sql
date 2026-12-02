-- Bridge table: one row per oncology trial x GLOBOCAN cancer site.
-- A trial with terms for two cancers gets two rows (41% of oncology trials have 2+ MeSH terms),
-- so counts per cancer site must be COUNT(DISTINCT nct_id) and must not be summed across sites.
-- Trials found only by keyword (no MeSH) are not mapped here: known gap, see docs.
select distinct
    b.nct_id,
    mct.globocan_code
from {{ ref('silver_browse_conditions') }} b
join {{ ref('silver_mesh_cancer_type') }} mct on mct.mesh_term_lower = b.mesh_term_lower
join {{ ref('silver_study_oncology') }} o on o.nct_id = b.nct_id
where b.mesh_type = 'mesh-list'
  and o.is_oncology
