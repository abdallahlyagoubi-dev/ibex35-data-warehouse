# Design decisions

Why the pipeline is built the way it is, what else was possible, and where each choice stops
working.

## ELT, not ETL

The loaders store what Yahoo and the ECB sent, unchanged, in `raw`. All cleaning and modelling
happens afterwards, in SQL, in dbt. When a model turns out to be wrong it can be fixed and rebuilt
in seconds, without downloading 12 years of prices again.

*The cost:* every price is stored twice, raw and modelled. At about 400,000 rows that doesn't matter.

## Postgres

One database holds everything, it runs anywhere Docker does, and a few hundred thousand rows are
easy work for it. A column store such as BigQuery, Snowflake or DuckDB starts to pay off at
hundreds of millions of rows, or when many people query at once. The models are plain SQL, so
moving them would mostly mean changing a few Postgres functions.

## A star schema with one fact table

`fact_daily_prices` has one row per company per trading day. That sentence is the *grain*, and a
test enforces it. Everything that describes a company, a market, a date or a currency lives in a
dimension, so a question like "volatility by sector" is one join.

`market_calendar` is separate from `dim_date` because "was the market open?" has a different answer
in Madrid and New York on the same day.

## Loading only what changed, twice

- **The loader** starts five days before the last date it has and *upserts*: it inserts new rows and
  overwrites existing ones. Running it twice gives the same result as running it once, so a retry
  is always safe.
- **The fact table** compares every row with the price and exchange rate it was built from, and
  rebuilds only those that are new or have changed. Rows whose company or day no longer exists in
  the source are deleted.

*Why not just append new days?* Late corrections would never arrive, and a day missed because the
laptop was off would stay missing.

*Why not rebuild the last seven days?* That was the first version, and it's the usual pattern. It
goes wrong when something older changes: after an ECB outage of ten days, the first rows kept the
wrong exchange rate for good, and a company that left the index kept its rows and failed the tests.

*Where it stops working:* comparing 400,000 rows takes about two seconds. At hundreds of millions
the comparison itself would need a limit, by date partition for example.

## Reloading a company after a dividend or a split

Yahoo's adjusted prices are rewritten all the way back whenever a company pays a dividend. Load
only the new days and the table holds two different price bases, with a fake jump where they meet.
Each run therefore compares the days it re-reads with what is stored. If they differ, that company's
full history is loaded again.

The reload replaces the stored history in one transaction, and only if it's about as long. A
source that answers with half the days would otherwise cost years of prices without any error.

## When a download fails

Each company is downloaded on its own, tried three times with a growing pause, and then skipped and
logged. Up to three missing companies in a market is a warning; more than three fails the run,
because then the problem is probably the source and not the company.

*The other option,* failing on the first error, would let one bad symbol stop the other 135.

## Tests that stop the pipeline, and tests that only warn

A check fails the run when the numbers downstream would be wrong: duplicate rows, negative prices,
a missing exchange rate, stale data. It only warns when the source is odd but the result is still
usable, such as a gap in 2016. Spark doesn't start unless every blocking check has passed.

These are *data tests*: they run every day, on real data. The *unit tests* are different. They run
in CI, on a few rows made up for the purpose, and check that the SQL does what it should in cases
that real data may not contain today.

Results of the daily checks are kept in `quality.test_results`, so it's possible to see when a problem began.

## Finding trading days from the data

A day counts as a trading day when at least half of a market's listed companies have a price. No
holiday calendar has to be maintained for two countries.

*Where it stops working:* if a download fails for most companies on a day, that day looks like a
holiday. The loader catches that case first, because it fails when more than three are missing.

## Airflow for six tasks

Cron could run this. Airflow adds retries per task, a clear order, a history of every run, and a
place to see what failed. The prices of the two markets and the exchange rates load in parallel,
and each can be retried without the others.

Here it runs as one container without a login, on ports only the local machine can reach. A shared
installation would need separate services, real accounts and a secrets store.

## PySpark, honestly

Spark isn't needed for this amount of data: a SQL window function gives the same returns and
volatility. It's here to show the same calculation in the tool used when the data no longer fits
one machine. The calculation is split by company, so it would spread over a cluster. Reading from
Postgres wouldn't: that goes through one connection, and would be the first thing to change.

## Exact versions

Every Python package is pinned in `requirements/`, along with the Airflow image and the Postgres
driver, so an image built next year contains what was tested. The exception that matters is Yahoo:
if it changes, an old yfinance may stop working. A test on real data runs every Saturday to notice,
and `make lock` updates the versions.
