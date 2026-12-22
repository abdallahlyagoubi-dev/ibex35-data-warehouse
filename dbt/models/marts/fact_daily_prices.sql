{{
    config(
        materialized='incremental',
        unique_key=['company_key', 'date_key'],
        incremental_strategy='delete+insert',
        on_schema_change='fail',
        indexes=[
            {'columns': ['company_key', 'date_key'], 'unique': True},
            {'columns': ['trade_date']},
        ]
    )
}}

-- Grain: one row per company per trading day. Prices are in EUR (the listing currency);
-- close_price_usd uses the ECB reference rate of that day, or the latest one before it
-- when the ECB didn't publish (its calendar differs slightly from the exchange's).

with prices as (
    select *
    from {{ ref('stg_prices') }}
    {% if is_incremental() %}
    -- Each run rebuilds the last few days, plus any row the loader has rewritten since the
    -- last run (after a dividend or split it reloads that company's whole history).
    where trade_date >= (
        select coalesce(max(trade_date), '1900-01-01'::date) from {{ this }}
    ) - interval '{{ var("lookback_days") }} days'
       or loaded_at > (select coalesce(max(loaded_at), '-infinity'::timestamptz) from {{ this }})
    {% endif %}
),

usd as (
    select rate_date, units_per_eur
    from {{ ref('stg_fx_rates') }}
    where currency_code = 'USD'
)

select
    c.company_key,
    d.date_key,
    cur.currency_key,
    p.trade_date,
    p.open_price,
    p.high_price,
    p.low_price,
    p.close_price,
    p.adj_close_price,
    p.volume,
    fx.units_per_eur                          as usd_per_eur,
    round(p.close_price * fx.units_per_eur, 4) as close_price_usd,
    p.loaded_at
from prices p
join {{ ref('dim_company') }} c on c.symbol = p.symbol
join {{ ref('dim_date') }} d on d.date_day = p.trade_date
join {{ ref('dim_currency') }} cur on cur.currency_code = p.currency_code
left join lateral (
    select u.units_per_eur
    from usd u
    where u.rate_date <= p.trade_date
    order by u.rate_date desc
    limit 1
) fx on true
