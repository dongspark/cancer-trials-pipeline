-- MeSH vocabulary: one row per term x tree number. Reference table without nct_id,
-- so we keep the whole latest load instead of "latest per study".
with src as (
    select * from {{ source('bronze', 'mesh_terms') }}
)
select
    mesh_term,
    lower(trim(coalesce(downcase_mesh_term, mesh_term))) as mesh_term_lower,
    trim(tree_number)                                    as tree_number,
    _load_id
from src
where _load_id = (select max(_load_id) from src)
