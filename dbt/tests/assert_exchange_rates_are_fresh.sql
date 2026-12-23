-- A price uses that day's ECB rate or the latest one before it, so if the rates stopped, the
-- converted prices would quietly keep using an old one. The ECB's longest break is Easter: five days.
with latest as (
    select
        (select max(trade_date) from {{ ref('fact_daily_prices') }}) as latest_price,
        (select max(rate_date) from {{ ref('stg_fx_rates') }}
         where currency_code = 'USD')                                as latest_rate
)

select latest_price, latest_rate, latest_price - latest_rate as days_behind
from latest
where latest_price - latest_rate > {{ var('max_rate_lag_days') }}
