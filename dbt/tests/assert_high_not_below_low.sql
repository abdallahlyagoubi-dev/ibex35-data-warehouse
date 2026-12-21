-- A day's high can't be below its low, and the close has to sit between them
-- (with a small tolerance for rounding in the source).
select symbol, trade_date, low_price, high_price, close_price
from {{ ref('stg_prices') }}
where high_price < low_price
   or close_price > high_price * 1.001
   or close_price < low_price * 0.999
