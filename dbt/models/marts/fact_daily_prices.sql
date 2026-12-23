{{
    config(
        materialized='incremental',
        unique_key=['company_key', 'date_key'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[
            {'columns': ['company_key', 'date_key'], 'unique': True},
            {'columns': ['trade_date']},
        ]
    )
}}

-- Grain: one row per company per trading day. Prices are in the currency the company is listed
-- in (currency_key); the close is also given in EUR and USD, at the ECB rate of that day or the
-- latest one before it.

with prices as (
    select *
    from {{ ref('stg_prices') }}
    {% if is_incremental() and not built_without('close_price_eur') %}
    -- Each run rebuilds the last few days, plus any row the loader has rewritten since the
    -- last run (after a dividend or split it reloads that company's whole history).
    where trade_date >= (
        select coalesce(max(trade_date), '1900-01-01'::date) from {{ this }}
    ) - interval '{{ var("lookback_days") }} days'
       or loaded_at > (select coalesce(max(loaded_at), '-infinity'::timestamptz) from {{ this }})
    {% endif %}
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
    usd.units_per_eur                                                 as usd_per_eur,
    case when p.currency_code = 'USD' then p.close_price
         else round(p.close_price / own.units_per_eur * usd.units_per_eur, 4) end as close_price_usd,
    p.loaded_at,
    own.units_per_eur                                                 as local_per_eur,
    round(p.close_price / own.units_per_eur, 4)                       as close_price_eur
from prices p
join {{ ref('dim_company') }} c on c.symbol = p.symbol
join {{ ref('dim_date') }} d on d.date_day = p.trade_date
join {{ ref('dim_currency') }} cur on cur.currency_code = p.currency_code
left join {{ ref('int_fx_daily') }} own
    on own.currency_code = p.currency_code and own.date_day = p.trade_date
left join {{ ref('int_fx_daily') }} usd
    on usd.currency_code = 'USD' and usd.date_day = p.trade_date
