{{ config(indexes=[{'columns': ['currency_code', 'date_day'], 'unique': True}]) }}

-- The exchange rate to use on every calendar day: that day's ECB rate or, when the ECB didn't
-- publish (weekends and its own holidays), the latest one before it. The euro is always 1, so
-- prices in any currency convert with the same join.
with rates as (
    select
        currency_code,
        rate_date,
        units_per_eur,
        lead(rate_date) over (partition by currency_code order by rate_date) as next_rate_date
    from {{ ref('stg_fx_rates') }}
),

filled as (
    select
        r.currency_code,
        d.day::date as date_day,
        r.units_per_eur,
        r.rate_date
    from rates r
    cross join lateral generate_series(
        r.rate_date,
        coalesce(r.next_rate_date - 1, greatest({{ today() }}, r.rate_date)),
        interval '1 day'
    ) as d (day)
)

select currency_code, date_day, units_per_eur, rate_date
from filled

union all

select distinct 'EUR'::char(3), date_day, 1::numeric(18, 6), date_day
from filled
