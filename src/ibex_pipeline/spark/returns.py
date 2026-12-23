"""PySpark job: daily returns and rolling volatility for every company.

Reads the tested fact table from the warehouse over JDBC, computes per company
  - daily_return   = adj_close / previous adj_close - 1, in the listing currency
  - daily_return_eur = the same for an investor who counts in euros: for a US share it also
    contains the dollar's move against the euro that day
  - log_return     = ln(adj_close / previous adj_close)
  - volatility_20d / volatility_60d = sample standard deviation of the last 20 / 60 log
    returns, annualised with sqrt(252); null until the window is full
and writes analytics.daily_returns back to Postgres. Adjusted closes are used so that
dividends and splits don't show up as price drops.

    python -m ibex_pipeline returns
"""

from __future__ import annotations

import logging
import math
import os
import sys
from pathlib import Path

import psycopg

from ..config import Settings

log = logging.getLogger(__name__)

SOURCE_QUERY = """
select c.symbol, f.trade_date, f.adj_close_price, f.local_per_eur
from marts.fact_daily_prices f
join marts.dim_company c on c.company_key = f.company_key
where f.adj_close_price > 0
"""
TARGET_SCHEMA, TARGET_TABLE = "analytics", "daily_returns"
WINDOWS = (20, 60)
PERIODS_PER_YEAR = 252
JDBC_PACKAGE = "org.postgresql:postgresql:42.7.5"


def compute_returns(prices, windows=WINDOWS, periods_per_year: int = PERIODS_PER_YEAR):
    """prices: DataFrame(symbol, trade_date, adj_close_price, local_per_eur) -> returns."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    by_day = Window.partitionBy("symbol").orderBy("trade_date")
    price = F.col("adj_close_price").cast("double")
    prev = F.lag(price).over(by_day)
    price_eur = price / F.col("local_per_eur").cast("double")
    prev_eur = F.lag(price_eur).over(by_day)

    df = prices.select(
        "symbol", "trade_date", price.alias("adj_close_price"),
        (price / prev - 1).alias("daily_return"),
        F.log(price / prev).alias("log_return"),
        (price_eur / prev_eur - 1).alias("daily_return_eur"))
    for n in windows:
        last_n = by_day.rowsBetween(-(n - 1), 0)
        full = F.count("log_return").over(last_n) == n
        df = df.withColumn(
            f"volatility_{n}d",
            F.when(full, F.stddev_samp("log_return").over(last_n) * math.sqrt(periods_per_year)))
    return df.withColumn("computed_at", F.current_timestamp())


def _spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (SparkSession.builder.appName("ibex35-returns").master(
        os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # ~400k rows: 200 partitions is overkill
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false"))
    jar = os.environ.get("SPARK_JDBC_JAR", "")
    if jar and Path(jar).exists():
        builder = builder.config("spark.jars", jar)  # baked into the Docker image
    else:
        builder = builder.config("spark.jars.packages", JDBC_PACKAGE)  # fetched from Maven
    return builder.getOrCreate()


def drop_if_columns_changed(settings: Settings, columns: list[str]) -> None:
    with psycopg.connect(settings.conninfo, autocommit=True) as conn:
        found = {name for (name,) in conn.execute(
            "select column_name from information_schema.columns "
            "where table_schema = %s and table_name = %s", (TARGET_SCHEMA, TARGET_TABLE))}
        if found and found != set(columns):
            log.info("returns: the columns changed, rebuilding %s.%s", TARGET_SCHEMA, TARGET_TABLE)
            conn.execute(f"drop table {TARGET_SCHEMA}.{TARGET_TABLE}")


def run(settings: Settings) -> int:
    with psycopg.connect(settings.conninfo, autocommit=True) as conn:
        conn.execute(f"create schema if not exists {TARGET_SCHEMA}")

    spark = _spark()
    spark.sparkContext.setLogLevel("WARN")
    props = {"user": settings.user, "password": settings.password,
             "driver": "org.postgresql.Driver"}
    try:
        prices = (spark.read.format("jdbc").option("url", settings.jdbc_url)
                  .option("query", SOURCE_QUERY).options(**props).load())
        out = compute_returns(prices).cache()

        n_in, n_out = prices.count(), out.count()
        dupes = out.groupBy("symbol", "trade_date").count().where("count > 1").count()
        if n_out != n_in or dupes:
            raise RuntimeError(f"returns: {n_in} prices in, {n_out} rows out, {dupes} duplicates")

        # Overwrite with truncate keeps the table, its index and its grants between runs. Spark
        # can't truncate into different columns, so a table from an older version goes first.
        drop_if_columns_changed(settings, out.columns)
        (out.write.format("jdbc").option("url", settings.jdbc_url)
         .option("dbtable", f"{TARGET_SCHEMA}.{TARGET_TABLE}").option("truncate", "true")
         .options(**props).mode("overwrite").save())
        log.info("returns: %d rows for %d symbols written to %s.%s", n_out,
                 out.select("symbol").distinct().count(), TARGET_SCHEMA, TARGET_TABLE)
    finally:
        spark.stop()

    with psycopg.connect(settings.conninfo, autocommit=True) as conn:
        conn.execute(f"create unique index if not exists {TARGET_TABLE}_symbol_date "
                     f"on {TARGET_SCHEMA}.{TARGET_TABLE} (symbol, trade_date)")
    return n_out
