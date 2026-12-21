select
    upper(currency)::char(3) as currency_code,
    rate_date,
    rate::numeric(18, 6)     as units_per_eur,
    loaded_at
from {{ source('raw', 'fx_rates') }}
