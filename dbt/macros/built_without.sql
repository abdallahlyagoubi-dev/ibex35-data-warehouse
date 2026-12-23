{#
  True when the incremental table already exists but was built by an older version of the model,
  before this column was added. The model then selects every row again, so the new column is
  filled for the whole history and nobody has to remember a --full-refresh after an update.
#}
{% macro built_without(column) %}
    {%- if not is_incremental() -%}{{ return(false) }}{%- endif -%}
    {%- set columns = adapter.get_columns_in_relation(this) | map(attribute='name') | list -%}
    {{ return(column not in columns) }}
{% endmacro %}
