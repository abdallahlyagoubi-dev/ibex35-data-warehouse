{% test non_negative(model, column_name) %}
-- Prices, volumes and rates can't be negative: any row returned is a failure.
select *
from {{ model }}
where {{ column_name }} < 0
{% endtest %}
