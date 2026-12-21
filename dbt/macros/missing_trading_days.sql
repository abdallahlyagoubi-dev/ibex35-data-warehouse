{#
  Company-days with no price on a trading day, between the company's first price and the
  latest date in the warehouse. Using the warehouse's latest date (not the company's own)
  also catches a symbol whose downloads stopped.
#}
{% macro missing_trading_days(recent_days=none) %}
with latest as (
    select max(trade_date) as last_day from {{ ref('fact_daily_prices') }}
),

span as (
    select company_key, min(trade_date) as first_day
    from {{ ref('fact_daily_prices') }}
    group by company_key
),

expected as (
    select s.company_key, d.date_day
    from span s
    cross join latest l
    join {{ ref('dim_date') }} d
      on d.date_day between s.first_day and l.last_day
     and d.is_trading_day
    {% if recent_days %}
    where d.date_day > l.last_day - interval '{{ recent_days }} days'
    {% endif %}
)

select c.symbol, e.date_day as missing_date
from expected e
join {{ ref('dim_company') }} c on c.company_key = e.company_key
left join {{ ref('fact_daily_prices') }} f
  on f.company_key = e.company_key and f.trade_date = e.date_day
where f.company_key is null
{% endmacro %}
