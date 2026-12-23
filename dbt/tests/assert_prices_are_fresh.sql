-- The other tests compare the data with itself, so if Yahoo kept answering with old prices for
-- every company they would all still pass. This one compares each market's newest price with
-- today. The limit leaves room for the longest market closures (Easter, Christmas).
select
    m.market_name,
    max(f.trade_date)                as latest_price,
    current_date - max(f.trade_date) as days_old
from {{ ref('dim_market') }} m
left join {{ ref('dim_company') }} c on c.market_key = m.market_key
left join {{ ref('fact_daily_prices') }} f on f.company_key = c.company_key
group by m.market_name
having max(f.trade_date) is null
    or current_date - max(f.trade_date) > {{ var('max_price_age_days') }}
