-- The missing-days tests start at a company's first price, so they can't see a company that never
-- loaded at all. This one can. Same limits: up to three companies warn, more fails the run.
{{ config(severity='error', warn_if='>0', error_if='>3') }}
select c.symbol, c.company_name
from {{ ref('dim_company') }} c
left join {{ ref('fact_daily_prices') }} f on f.company_key = c.company_key
where f.company_key is null
