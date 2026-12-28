# IBEX 35 Market Data Warehouse

[![CI](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/ci.yml)
[![Full stack on real data](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/full-stack.yml/badge.svg)](https://github.com/abdallahlyagoubi-dev/ibex35-data-warehouse/actions/workflows/full-stack.yml)

A daily ELT pipeline for the Spanish stock market, with the US next to it for comparison. It
loads prices for the 35 companies in the IBEX 35 and the 101 shares in the S&P 100, plus the
European Central Bank's exchange rates, into Postgres. dbt models them as a star schema and tests
the result, and PySpark computes returns and volatility, in local currency and in euros. Airflow
runs it every weekday evening, and the whole thing starts with one command.

```mermaid
flowchart LR
    yahoo["Yahoo Finance<br/>Spanish and US prices"] --> load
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

This is from a run on real data on 28 December 2026, with the full history since 2015:

```
    market     |  index  | companies | daily_prices | first_day  |  last_day
---------------+---------+-----------+--------------+------------+------------
 Spain         | IBEX 35 |        35 |       104169 | 2015-01-02 | 2026-12-24
 United States | S&P 100 |       101 |       296496 | 2015-01-02 | 2026-12-24

Most volatile companies in each market (annualised, last 20 trading days)
 market |      company_name      | trade_date | adj_close | return_pct | return_eur_pct | volatility_20d_pct
--------+------------------------+------------+-----------+------------+----------------+--------------------
 ES     | Logista                | 2026-12-24 |     37.00 |      -1.44 |          -1.44 |               42.4
 ES     | Grifols                | 2026-12-24 |      9.98 |       1.24 |           1.24 |               40.5
 ES     | ArcelorMittal          | 2026-12-24 |     57.24 |       0.32 |           0.32 |               32.6
 US     | Sandisk                | 2026-12-24 |     87.46 |       0.17 |           0.01 |              107.9
 US     | Advanced Micro Devices | 2026-12-24 |    481.10 |      -1.34 |          -1.49 |               86.2
 US     | Micron Technology      | 2026-12-24 |    760.19 |      -1.41 |          -1.56 |               85.0
```

The dollar fell about 0.2% against the euro that day, which is why the US returns are slightly lower
in euros.

The first run read 400,665 prices. The next one read 544, the last few days of each company.

These charts are drawn from the warehouse with `make report`:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/charts/volatility-dark.png">
  <img alt="Median 20-day volatility in Spain and the United States since 2015" src="docs/charts/volatility-light.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/charts/dollar-dark.png">
  <img alt="Percentage points the dollar added to or took from US returns in euros, by year" src="docs/charts/dollar-light.png">
</picture>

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
Java, then 12 years of prices for 136 shares.

| | |
|---|---|
| Airflow | http://localhost:8080 (no login; only your own machine can open it) |
| Warehouse | `localhost:5433`, database, user and password `ibex` |
| `make run` | run the pipeline now; only the last few days are loaded |
| `make status` | what's in the warehouse, what the latest load read, and the data checks |
| `make report` | draw the charts above from your own data |
| `make psql` | a SQL prompt |
| `make test` | the Python tests and the dbt unit tests; your data isn't touched |
| `make down` / `make reset` | stop / stop and delete the data |

No `make`? `docker compose up -d --build` does the same without the summary. To change a port,
the password or the first date, copy `.env.example` to `.env`.

## The warehouse

```mermaid
erDiagram
    dim_market ||--o{ dim_company : market_key
    dim_company ||--o{ fact_daily_prices : company_key
    dim_date ||--o{ fact_daily_prices : date_key
    dim_currency ||--o{ fact_daily_prices : currency_key
    dim_market ||--o{ market_calendar : market_key
    dim_date ||--o{ market_calendar : date_key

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
        numeric close_price_eur
        numeric close_price_usd
    }
    dim_company {
        text company_key PK
        text market_key FK
        text symbol
        text company_name
        text sector_group
    }
    dim_market {
        text market_key PK
        text market_name
        text index_name
        text timezone
    }
    market_calendar {
        text market_key FK
        int date_key FK
        boolean is_trading_day
    }
    dim_date {
        int date_key PK
        date date_day
    }
    dim_currency {
        text currency_key PK
        text currency_code
    }
```

One row in `fact_daily_prices` is one company on one trading day, in the currency it's listed in,
with the close converted to euros and dollars. Spark adds `analytics.daily_returns`: daily
returns in local currency and in euros, plus 20- and 60-day volatility, annualised.

```sql
-- US shares by year: the average return in dollars, and what a euro investor got
with yearly as (
    select r.symbol,
           extract(year from r.trade_date)::int     as year,
           exp(sum(ln(1 + r.daily_return))) - 1     as return_usd,
           exp(sum(ln(1 + r.daily_return_eur))) - 1 as return_eur
    from analytics.daily_returns r
    join marts.dim_company c using (symbol)
    where c.market_code = 'US' and r.daily_return is not null
    group by r.symbol, year
)
select year,
       round(100 * avg(return_usd)::numeric, 1) as avg_return_usd_pct,
       round(100 * avg(return_eur)::numeric, 1) as avg_return_eur_pct
from yearly
group by year
order by year desc;
```

## How it handles the awkward parts

[Design decisions](docs/design.md) has the reasons behind these, and the alternatives.

**Two markets, two clocks.** At 19:00 in Madrid the Spanish market has closed, but New York is
still trading. Each market decides on its own clock which day is finished, so US prices always
stop one day earlier, and the tests compare each market with its own latest day.

**Two calendars.** Madrid closes on Easter Monday and 1 May, New York on Thanksgiving.
`market_calendar` says which days each market was open, worked out from the data: a weekday on
which at least half of that market's listed companies have a price.

**Two currencies.** Every price converts through one table that holds an exchange rate for every
calendar day, carrying the last ECB rate over weekends and holidays. Returns in euros are computed
from prices already in euros, so they include what the dollar did that day.

**Incremental loads.** Each run starts five days before the last loaded date and upserts, so
late corrections replace old values and a missed day fills itself in. The dbt fact table then
rebuilds only the rows whose price or exchange rate is new or has changed.

**Index changes.** Both indices swap companies a few times a year. After editing
`dbt/seeds/companies.csv`, the next run loads the newcomer's full history and removes the company
that left from the fact table.

**Dividends and splits.** After one, Yahoo rewrites the stock's entire adjusted price history.
Loading only new days would leave two price bases side by side, and the gap would look like a
one-day return. The loader compares the days it re-reads with what is stored, and reloads that
company's full history when they differ. If the reload comes back cut off, the stored history
stays as it was.

**Failed downloads.** Each company is downloaded on its own and retried with a growing pause.
If it still fails, it's logged in `raw.load_log` and skipped, so one bad symbol doesn't block
the others. If more than three fail in one market, the run fails.

**Slow ECB service.** The exchange rates come from the ECB's data API, which sometimes takes too
long to answer. If it keeps failing, the loader uses the history file on the ECB's main website
and keeps only the days it needs.

**Data that stops updating.** If Yahoo keeps answering with old prices, nothing looks broken:
the rows are complete and valid, just old. So each market's newest price is compared with
today's date, and the newest exchange rate with the newest price, and the run fails when either
falls behind.

**Half-finished days.** Before the market closes, today's "closing price" is just the latest
trade, so Spanish prices are only loaded for today from 18:00 in Madrid, and US prices from 17:00
in New York.

## Tests

dbt runs 58 checks on every load, and Spark only starts if they pass:

- keys are unique and never null, and every fact row points to a real company, date and currency
- no negative prices or volumes, and exchange rates above zero
- one row per company per day, in the currency of the company's own market
- every company has prices, with no missing trading days in the last two weeks: up to three
  companies with a problem warn, more than three fail the run; older gaps only warn
- prices and exchange rates are up to date

Every result is kept in `quality.test_results`, and each run ends by printing the checks that
warned or failed, so a warning doesn't stay buried in the Airflow logs.

Those checks say whether the data is sound. Four dbt unit tests say whether the SQL is right, on
small inputs with the expected output written by hand: exchange rates over a weekend, trading
days, currency conversion, and which rows an incremental run rebuilds.

The Python tests cover the loaders, the retry logic, dividends, and the return and volatility
maths. CI runs all of it on synthetic data on every push. A second workflow, *Full stack*,
builds the Docker image and runs the DAG twice on real data.

## Good to know

- The companies are today's members of each index with their past prices, not the index as it was
  on each past date (IBEX 35 since 21 December 2026, S&P 100 since 21 September 2026). Companies
  that left are missing, so a backtest on this data would look better than reality.
- The two indices name their sectors differently. `sector_group` maps both to one list. It's this
  project's own mapping, in `dbt/seeds/sector_groups.csv`, not an official classification.
- Yahoo Finance has no official API. This uses [yfinance](https://github.com/ranaroussi/yfinance),
  which is meant for research and personal use, and it can break when Yahoo changes something.
- The Airflow setup is for a laptop: one container and no login, on ports that only your own
  machine can reach. Don't put it on a public server.

## Project layout

```
src/ibex_pipeline/   loaders (prices.py, fx.py), Spark job (spark/returns.py), command line
dbt/                 staging views, star schema, tests, and the lists of companies and markets (seeds/)
airflow/dags/        the DAG
docker/              the Airflow image and the warehouse's init script
requirements/        exact Python package versions (make lock updates them)
docs/                design decisions and charts
tests/               Python tests and the synthetic data generator
```

## Next

Company fundamentals from SEC EDGAR, and a dedicated data quality layer.

## Licence

MIT for the code. Prices belong to their providers; exchange rates come from the
[ECB](https://data.ecb.europa.eu/).
