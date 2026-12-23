-- The other tests compare the data with itself, so if Yahoo kept answering with old prices for
-- every company they would all still pass. This one compares the newest price with today. The
-- limit leaves room for the longest market closures (Easter, Christmas).
select max(trade_date) as latest_price, current_date - max(trade_date) as days_old
from {{ ref('fact_daily_prices') }}
having current_date - max(trade_date) > {{ var('max_price_age_days') }}
