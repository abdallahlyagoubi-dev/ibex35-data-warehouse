{{
    config(
        materialized='incremental',
        unique_key=['company_key', 'date_key'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        post_hook="{{ delete_rows_gone_from_source() }}",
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
    from {{ ref('stg_prices') }} p
    join {{ ref('dim_company') }} c on c.symbol = p.symbol
    join {{ ref('dim_date') }} d on d.date_day = p.trade_date
    join {{ ref('dim_currency') }} cur on cur.currency_code = p.currency_code
    left join {{ ref('int_fx_daily') }} own
        on own.currency_code = p.currency_code and own.date_day = p.trade_date
    left join {{ ref('int_fx_daily') }} usd
        on usd.currency_code = 'USD' and usd.date_day = p.trade_date
)

select p.*
from prices p
{% if is_incremental() and not built_without('close_price_eur') %}
-- Only what isn't in the table yet, or was built from a price or an exchange rate that has been
-- replaced since. That covers new days, late corrections, dividends (the loader rewrites the
-- company's whole history), and rates that arrive after an ECB outage, however old the row is.
left join {{ this }} built
    on built.company_key = p.company_key and built.date_key = p.date_key
where built.company_key is null
   or built.loaded_at <> p.loaded_at
   or built.usd_per_eur is distinct from p.usd_per_eur
   or built.local_per_eur is distinct from p.local_per_eur
{% endif %}
