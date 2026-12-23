-- One row per listed company (current index members, from the seed). The two indices name their
-- sectors differently, so sector_group maps both to one common list.
select
    md5(c.symbol)       as company_key,
    md5(c.market_code)  as market_key,
    c.symbol,
    c.ticker,
    c.company_name,
    c.market_code,
    c.sector,
    g.sector_group,
    m.currency_code
from {{ ref('companies') }} c
left join {{ ref('markets') }} m on m.market_code = c.market_code
left join {{ ref('sector_groups') }} g on g.sector = c.sector
