-- Calendar from the first loaded trade date to today. Whether a market was open on a day is in
-- market_calendar, because Spain and the US close on different holidays.
with bounds as (
    select min(trade_date) as first_day from {{ ref('stg_prices') }}
),

days as (
    select generate_series(first_day, current_date, interval '1 day')::date as date_day
    from bounds
)

select
    to_char(date_day, 'YYYYMMDD')::int  as date_key,
    date_day,
    extract(year from date_day)::int    as year,
    extract(quarter from date_day)::int as quarter,
    extract(month from date_day)::int   as month,
    to_char(date_day, 'FMMonth')        as month_name,
    extract(isodow from date_day)::int  as day_of_week,
    to_char(date_day, 'FMDay')          as day_name,
    extract(isodow from date_day) >= 6  as is_weekend
from days
