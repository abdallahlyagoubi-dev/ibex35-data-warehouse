-- One row per symbol and trading day, typed and renamed. Rows without a close are dropped:
-- they are not trades.
select
    symbol,
    trade_date,
    open::numeric(18, 6)      as open_price,
    high::numeric(18, 6)      as high_price,
    low::numeric(18, 6)       as low_price,
    close::numeric(18, 6)     as close_price,
    adj_close::numeric(18, 6) as adj_close_price,
    volume::bigint            as volume,
    upper(currency)::char(3)  as currency_code,
    loaded_at
from {{ source('raw', 'prices') }}
where close is not null
