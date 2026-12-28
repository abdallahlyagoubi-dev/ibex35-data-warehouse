-- What's in the warehouse: printed at the end of `make up` and `make run`.
\pset footer off
\echo
\echo Warehouse
select m.market_name                  as market,
       m.index_name                   as index,
       count(distinct f.company_key)  as companies,
       count(*)                       as daily_prices,
       min(f.trade_date)              as first_day,
       max(f.trade_date)              as last_day
from marts.fact_daily_prices f
join marts.dim_company c using (company_key)
join marts.dim_market m using (market_key)
group by m.market_name, m.index_name
order by m.market_name;

\echo Most volatile companies in each market (annualised, last 20 trading days)
with ranked as (
    select c.market_code, c.company_name, r.*,
           row_number() over (partition by c.market_code
                              order by r.trade_date desc, r.volatility_20d desc nulls last) as place
    from analytics.daily_returns r
    join marts.dim_company c using (symbol)
)
select market_code                              as market,
       company_name,
       trade_date,
       round(adj_close_price::numeric, 2)       as adj_close,
       round(100 * daily_return::numeric, 2)    as return_pct,
       round(100 * daily_return_eur::numeric, 2) as return_eur_pct,
       round(100 * volatility_20d::numeric, 1)  as volatility_20d_pct
from ranked
where place <= 3
order by market_code, place;

\echo Latest load (a full history is read on the first run, and after a dividend or split)
select case l.source when 'yahoo' then 'prices' else 'exchange rates' end as loaded,
       to_char(max(l.logged_at) at time zone 'Europe/Madrid', 'YYYY-MM-DD HH24:MI') as madrid_time,
       count(*) filter (where l.status = 'ok')     as downloads,
       count(*) filter (where l.status = 'ok' and l.window_start = f.first_day) as full_histories,
       count(*) filter (where l.status = 'failed') as failed,
       sum(l.rows_loaded)                          as rows
from (select distinct on (source, item) * from raw.load_log order by source, item, id desc) l
join (select source, item, min(window_start) as first_day from raw.load_log group by source, item) f
  using (source, item)
group by l.source
order by l.source desc;

\echo Companies whose latest download failed (none is good)
select item, error
from (select distinct on (source, item) * from raw.load_log
      order by source, item, id desc) as latest
where status = 'failed'
order by item;
