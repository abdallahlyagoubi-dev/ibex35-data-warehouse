{#
  Company-days with no price on a day the company's own market was open, between the company's
  first price and the latest date loaded for that market. Using the market's latest date (not the
  company's) also catches a symbol whose downloads stopped, and comparing each market with itself
  matters because the US is always a day behind Spain when the pipeline runs.
#}
{% macro missing_trading_days(recent_days=none) %}
with first_price as (
    select c.company_key, c.market_key, c.symbol, min(f.trade_date) as first_day
    from {{ ref('fact_daily_prices') }} f
    join {{ ref('dim_company') }} c on c.company_key = f.company_key
    group by c.company_key, c.market_key, c.symbol
),

latest as (
    select c.market_key, max(f.trade_date) as last_day
    from {{ ref('fact_daily_prices') }} f
    join {{ ref('dim_company') }} c on c.company_key = f.company_key
    group by c.market_key
),

expected as (
    select p.company_key, p.symbol, cal.date_day
    from first_price p
    join latest l on l.market_key = p.market_key
    join {{ ref('market_calendar') }} cal
      on cal.market_key = p.market_key
     and cal.date_day between p.first_day and l.last_day
     and cal.is_trading_day
    {% if recent_days %}
    where cal.date_day > l.last_day - interval '{{ recent_days }} days'
    {% endif %}
)

select e.symbol, e.date_day as missing_date
from expected e
left join {{ ref('fact_daily_prices') }} f
  on f.company_key = e.company_key and f.trade_date = e.date_day
where f.company_key is null
{% endmacro %}
