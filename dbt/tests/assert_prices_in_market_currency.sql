-- A price in the wrong currency would be converted with the wrong rate and still look plausible.
select f.company_key, f.trade_date
from {{ ref('fact_daily_prices') }} f
join {{ ref('dim_company') }} c on c.company_key = f.company_key
join {{ ref('dim_currency') }} cur on cur.currency_key = f.currency_key
where cur.currency_code <> c.currency_code
