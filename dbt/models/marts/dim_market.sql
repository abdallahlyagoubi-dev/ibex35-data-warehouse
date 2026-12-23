-- One row per stock market, with the index its companies come from.
select
    md5(market_code) as market_key,
    market_code,
    market_name,
    index_name,
    currency_code,
    timezone
from {{ ref('markets') }}
