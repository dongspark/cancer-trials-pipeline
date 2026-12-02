-- One row per study x MeSH term (mesh-list = directly mapped, mesh-ancestor = parent terms)
with latest as (
    {{ latest_rows_per_study(source('bronze', 'browse_conditions')) }}
)
select
    id                                              as browse_condition_id,
    nct_id,
    mesh_term,
    lower(trim(coalesce(downcase_mesh_term, mesh_term))) as mesh_term_lower,
    lower(trim(mesh_type))                          as mesh_type,
    _load_id
from latest
