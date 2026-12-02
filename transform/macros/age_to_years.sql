{#
  Convert an age given as number + unit (AACT calculated_values) into years.
  Units seen in profiling: year, month, week, day, hour, minute.
  rtrim(..., 's') also accepts plural forms such as "years".
  NULL number = no limit -> stays NULL.
#}
{% macro age_to_years(num_col, unit_col) %}
    case rtrim(lower(trim({{ unit_col }})), 's')
        when 'year'   then try_cast({{ num_col }} as double)
        when 'month'  then try_cast({{ num_col }} as double) / 12
        when 'week'   then try_cast({{ num_col }} as double) / 52.1775
        when 'day'    then try_cast({{ num_col }} as double) / 365.25
        when 'hour'   then try_cast({{ num_col }} as double) / 8766
        when 'minute' then try_cast({{ num_col }} as double) / 525960
    end
{% endmacro %}
