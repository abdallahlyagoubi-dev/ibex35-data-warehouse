-- One row per market per calendar day. A trading day is a weekday on which at least half of the
-- market's companies already listed by then have a price: that keeps each market's own holidays
-- out without hard-coding two exchange calendars.
with prices as (
    select c.market_key, p.symbol, p.trade_date
    from {{ ref('stg_prices') }} p
    join {{ ref('dim_company') }} c on c.symbol = p.symbol
),

priced as (
    select market_key, trade_date, count(*) as companies_priced
    from prices
    group by market_key, trade_date
),

first_days as (
    select market_key, symbol, min(trade_date) as first_day
    from prices
    group by market_key, symbol
),

newly_listed as (
    select market_key, first_day, count(*) as companies
    from first_days
    group by market_key, first_day
),

days as (
    select
        m.market_key,
        d.date_key,
        d.date_day,
        d.is_weekend,
        coalesce(p.companies_priced, 0) as companies_priced,
        -- running total: every company whose first price is on or before this day
        coalesce(sum(n.companies) over (
            partition by m.market_key order by d.date_day), 0)::int as companies_listed
    from {{ ref('dim_market') }} m
    cross join {{ ref('dim_date') }} d
    left join priced p on p.market_key = m.market_key and p.trade_date = d.date_day
    left join newly_listed n on n.market_key = m.market_key and n.first_day = d.date_day
)

select
    market_key,
    date_key,
    date_day,
    companies_listed,
    companies_priced,
    not is_weekend
        and companies_priced > 0
        and companies_priced * 2 >= companies_listed as is_trading_day
from days
