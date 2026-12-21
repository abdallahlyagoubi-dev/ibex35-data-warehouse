-- One row per IBEX 35 constituent (current composition, from the seed).
select
    md5(symbol)    as company_key,
    symbol,
    ticker,
    company_name,
    sector,
    currency_code
from {{ ref('ibex35_constituents') }}
