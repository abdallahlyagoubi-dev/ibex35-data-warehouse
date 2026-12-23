# IBEX 35 Market Data Warehouse

[![CI](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/ci.yml)
[![Full stack on real data](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/full-stack.yml/badge.svg)](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/full-stack.yml)

A daily ELT pipeline for the Spanish stock market. It loads prices for the 35 companies in the
IBEX 35 and the European Central Bank's exchange rates into Postgres, models them as a star
schema with dbt, tests the result, and computes returns and volatility with PySpark. Airflow
runs it every weekday evening, and the whole thing starts with one command.

```mermaid
flowchart LR
    yahoo["Yahoo Finance<br/>daily prices"] --> load
    ecb["ECB<br/>exchange rates"] --> load

    subgraph airflow["Airflow, every weekday at 19:00 Madrid time"]
        direction LR
        load["Python<br/>incremental load"] --> raw[("raw<br/>as received")]
        raw --> dbt["dbt<br/>build and test"]
        dbt --> marts[("marts<br/>star schema")]
        marts --> spark["PySpark<br/>returns, volatility"]
        spark --> analytics[("analytics")]
    end
```

The cylinders are schemas in one Postgres database.

This is what a run printed on 22 December 2026, on real data:

```
 companies | daily_prices | first_day  |  last_day
-----------+--------------+------------+------------
        35 |       104099 | 2015-01-02 | 2026-12-22

Most volatile companies (annualised, last 20 trading days)
           company_name           | trade_date | adj_close_eur | return_pct | volatility_20d_pct
----------------------------------+------------+---------------+------------+--------------------
 Logista                          | 2026-12-22 |         37.06 |       2.66 |               43.9
 Solaria Energía y Medio Ambiente | 2026-12-22 |         14.15 |      -0.25 |               43.5
 Grifols                          | 2026-12-22 |          9.69 |      -0.08 |               41.3
 ArcelorMittal                    | 2026-12-22 |         56.26 |       0.32 |               33.6
 Técnicas Reunidas                | 2026-12-22 |         34.80 |      -0.29 |               33.3
```

Logista leads because it fell 9.2% the day before, on news that there would be no takeover bid
for it.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Mac or Windows) or
Docker with Compose (Linux), with at least 4 GB of memory for Docker.

```bash
git clone https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse.git
cd ibex35-data-warehouse
make up
```

`make up` builds the image, starts Postgres and Airflow, waits for the first pipeline run, and
prints what was loaded. The first time takes several minutes: it downloads Airflow, Spark and
Java, then every company's prices since 2015.

| | |
|---|---|
| Airflow | http://localhost:8080 (no login, it's only for your machine) |
| Warehouse | `localhost:5433`, database, user and password `ibex` |
| `make run` | run the pipeline now; only new days are loaded |
| `make status` | what's in the warehouse, and the latest data checks |
| `make psql` | a SQL prompt |
| `make test` | the test suite, against a separate database |
| `make down` / `make reset` | stop / stop and delete the data |

No `make`? `docker compose up -d --build` does the same without the summary. To change a port,
the password or the first date, copy `.env.example` to `.env`.

## The warehouse

```mermaid
erDiagram
    dim_company ||--o{ fact_daily_prices : company_key
    dim_date ||--o{ fact_daily_prices : date_key
    dim_currency ||--o{ fact_daily_prices : currency_key

    fact_daily_prices {
        text company_key FK
        int date_key FK
        text currency_key FK
        numeric open_price
        numeric high_price
        numeric low_price
        numeric close_price
        numeric adj_close_price
        bigint volume
        numeric usd_per_eur
        numeric close_price_usd
    }
    dim_company {
        text company_key PK
        text symbol
        text company_name
        text sector
    }
    dim_date {
        int date_key PK
        date date_day
        boolean is_trading_day
    }
    dim_currency {
        text currency_key PK
        text currency_code
    }
```

One row in `fact_daily_prices` is one company on one trading day. Spark adds
`analytics.daily_returns`: daily and log returns, plus 20- and 60-day volatility, annualised.

```sql
-- Average volatility by sector over the last 90 days
select c.sector,
       round(100 * avg(r.volatility_20d)::numeric, 1) as avg_volatility_pct
from analytics.daily_returns r
join marts.dim_company c using (symbol)
where r.trade_date > current_date - 90
group by c.sector
order by avg_volatility_pct desc;
```

## How it handles the awkward parts

**Incremental loads.** Each run starts five days before the last loaded date and upserts, so
late corrections replace old values and a missed day fills itself in. The dbt fact table only
rebuilds its last week, plus any row the loader has rewritten.

**Dividends and splits.** After one, Yahoo rewrites the stock's entire adjusted price history.
Loading only new days would leave two price bases side by side, and the gap would look like a
one-day return. The loader compares the days it re-reads with what is stored, and reloads that
company's full history when they differ.

**Failed downloads.** Each company is downloaded on its own and retried with a growing pause.
If it still fails, it's logged in `raw.load_log` and skipped, so one bad symbol doesn't block
the other 34. If more than three fail, the run fails.

**Slow ECB service.** The exchange rates come from the ECB's data API, which sometimes takes too
long to answer. If it keeps failing, the loader uses the history file on the ECB's main website
and keeps only the days it needs.

**Data that stops updating.** If Yahoo keeps answering with old prices, nothing looks broken:
the rows are complete and valid, just old. So the newest price is compared with today's date, and
the newest exchange rate with the newest price, and the run fails when either falls behind.

**Half-finished days.** Before the market closes, today's "closing price" is just the latest
trade, so today is only loaded from 18:00 Madrid time.

**Holidays.** `dim_date.is_trading_day` is worked out from the data: a weekday on which at
least half of the listed companies have a price.

## Tests

dbt runs 44 checks on every load, and Spark only starts if they pass:

- keys are unique and never null, and every fact row points to a real company, date and currency
- no negative prices or volumes, and exchange rates above zero
- one row per company per day
- every company has prices, with no missing trading days in the last two weeks: up to three
  companies with a problem warn, more than three fail the run; older gaps only warn
- prices and exchange rates are up to date

Every result is kept in `quality.test_results`, and each run ends by printing the checks that
warned or failed, so a warning doesn't stay buried in the Airflow logs.

The Python tests cover the loaders, the retry logic, dividends, and the return and volatility
maths. CI runs all of it on synthetic data on every push. A second workflow, *Full stack*,
builds the Docker image and runs the DAG twice on real data.

## Good to know

- The companies are today's IBEX 35 (since the change of 21 December 2026) with their past
  prices, not the index as it was on each past date. Companies that left are missing, so a
  backtest on this data would look better than reality.
- Yahoo Finance has no official API. This uses [yfinance](https://github.com/ranaroussi/yfinance),
  which is meant for research and personal use, and it can break when Yahoo changes something.
- The Airflow setup is for a laptop: one container and no login. Don't put it on a public server.

## Project layout

```
src/ibex_pipeline/   loaders (prices.py, fx.py), Spark job (spark/returns.py), command line
dbt/                 staging views, star schema, tests, and the list of companies (seeds/)
airflow/dags/        the DAG
docker/              the Airflow image and the warehouse's init script
tests/               Python tests and the synthetic data generator
```

## Next

The top 100 S&P 500 stocks next to the IBEX 35 (two currencies, two trading calendars), company
fundamentals from SEC EDGAR, and a dedicated data quality layer.

## Licence

MIT for the code. Prices belong to their providers; exchange rates come from the
[ECB](https://data.ecb.europa.eu/).
