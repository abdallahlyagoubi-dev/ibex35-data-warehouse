select
    md5(currency_code) as currency_key,
    currency_code,
    currency_name
from {{ ref('currencies') }}
