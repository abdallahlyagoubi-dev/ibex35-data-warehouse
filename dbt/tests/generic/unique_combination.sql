{% test unique_combination(model, combination_of_columns) %}
-- One row per combination of the given columns (the table's grain).
select {{ combination_of_columns | join(', ') }}, count(*) as n_rows
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}
