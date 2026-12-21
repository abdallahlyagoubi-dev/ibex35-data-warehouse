-- Calendar from the first loaded trade date to today. A trading day is a weekday on which
-- at least half of the companies already listed by then have a price: that keeps market
-- holidays out without hard-coding the exchange calendar.
with bounds as (
    select min(trade_date) as first_day from {{ ref('stg_prices') }}
),

days as (
    select generate_series(first_day, current_date, interval '1 day')::date as date_day
    from bounds
),

listed as (
    select symbol, min(trade_date) as first_trade_date
    from {{ ref('stg_prices') }}
    group by symbol
),

priced as (
    select trade_date, count(distinct symbol) as n_priced
    from {{ ref('stg_prices') }}
    group by trade_date
)

select
    to_char(d.date_day, 'YYYYMMDD')::int        as date_key,
    d.date_day,
    extract(year from d.date_day)::int          as year,
    extract(quarter from d.date_day)::int       as quarter,
    extract(month from d.date_day)::int         as month,
    to_char(d.date_day, 'FMMonth')              as month_name,
    extract(isodow from d.date_day)::int        as day_of_week,
    to_char(d.date_day, 'FMDay')                as day_name,
    extract(isodow from d.date_day) >= 6        as is_weekend,
    coalesce(p.n_priced, 0)                     as companies_priced,
    (select count(*) from listed l where l.first_trade_date <= d.date_day) as companies_listed,
    extract(isodow from d.date_day) < 6
        and coalesce(p.n_priced, 0) * 2
            >= (select count(*) from listed l where l.first_trade_date <= d.date_day)
        and coalesce(p.n_priced, 0) > 0         as is_trading_day
from days d
left join priced p on p.trade_date = d.date_day
