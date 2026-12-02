-- One row per MeSH term that belongs to a GLOBOCAN cancer site.
-- A term belongs to an anchor when one of its tree numbers sits under one of the
-- anchor's tree numbers. If several anchors match (nested branches), the deepest wins:
-- e.g. "salivary gland neoplasms" sits under "mouth neoplasms" -> Salivary glands, not Lip/oral.

with anchors as (
    select
        d.globocan_code,
        d.mesh_anchor_term_lower,
        m.tree_number as anchor_tree_number
    from {{ ref('dim_cancer_type_mesh') }} d
    join {{ ref('silver_mesh_terms') }} m on m.mesh_term_lower = d.mesh_anchor_term_lower
),

matches as (
    select
        t.mesh_term_lower,
        a.globocan_code,
        a.mesh_anchor_term_lower,
        length(a.anchor_tree_number) as anchor_depth
    from {{ ref('silver_mesh_terms') }} t
    join anchors a
      on t.tree_number = a.anchor_tree_number
      or starts_with(t.tree_number, a.anchor_tree_number || '.')   -- '.' avoids C04.588.1 matching C04.588.18
)

select mesh_term_lower, globocan_code, mesh_anchor_term_lower
from matches
qualify row_number() over (
    partition by mesh_term_lower
    order by anchor_depth desc, globocan_code
) = 1
