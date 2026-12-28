{#
  An incremental model adds and replaces rows but never removes one. This does, after each build
  of the fact table: rows of a company that left the index (and so dbt/seeds/companies.csv), and
  days that Yahoo no longer has.
#}
{% macro delete_rows_gone_from_source() %}
delete from {{ this }} built
where not exists (
    select 1
    from {{ ref('stg_prices') }} p
    join {{ ref('dim_company') }} c on c.symbol = p.symbol
    where c.company_key = built.company_key and p.trade_date = built.trade_date
)
{% endmacro %}
