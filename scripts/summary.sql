-- What's in the warehouse: printed at the end of `make up` and `make run`.
\pset footer off
\echo
\echo Warehouse
select count(distinct company_key) as companies,
       count(*)                    as daily_prices,
       min(trade_date)             as first_day,
       max(trade_date)             as last_day
from marts.fact_daily_prices;

\echo Most volatile companies (annualised, last 20 trading days)
select c.company_name,
       r.trade_date,
       round(r.adj_close_price::numeric, 2)       as adj_close_eur,
       round(100 * r.daily_return::numeric, 2)    as return_pct,
       round(100 * r.volatility_20d::numeric, 1)  as volatility_20d_pct
from analytics.daily_returns r
join marts.dim_company c using (symbol)
where r.trade_date = (select max(trade_date) from analytics.daily_returns)
order by r.volatility_20d desc nulls last
limit 5;

\echo Downloads that failed in the latest load (none is good)
select item, error
from raw.load_log
where status = 'failed'
  and run_id = (select run_id from raw.load_log where source = 'yahoo' order by id desc limit 1);
