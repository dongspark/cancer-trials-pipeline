{#
  For each study (nct_id), keep only the rows from the most recent load that
  contains that study.

  Why: Bronze is append-only. Every extract run adds a new snapshot, so the same
  study appears once per run. Child tables (facilities, conditions ...) have
  MANY rows per study, so we cannot pick "the latest row"; we pick "all rows of
  the latest load for that study". This also works for incremental loads,
  where a changed study is re-extracted with all of its child rows.
#}
{% macro latest_rows_per_study(relation) %}
    select src.*
    from {{ relation }} as src
    join (
        select nct_id, max(_load_id) as _load_id
        from {{ relation }}
        group by nct_id
    ) as latest_load
      on src.nct_id = latest_load.nct_id
     and src._load_id = latest_load._load_id
{% endmacro %}
