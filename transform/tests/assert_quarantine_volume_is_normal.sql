-- Threshold check (profiling section 10): a handful of bad records is normal,
-- a sudden flood means something changed upstream.
-- Returns rows (= test fails) when one rule quarantines more than 100 records.
-- severity warn: the build continues, but the warning shows up in the run output.
{{ config(severity = 'warn') }}

select rule_name, count(*) as n_records
from {{ ref('quarantine_records') }}
where severity = 'quarantine'
group by rule_name
having count(*) > 100
