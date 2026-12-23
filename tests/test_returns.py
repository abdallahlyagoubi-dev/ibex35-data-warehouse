from __future__ import annotations

import math
import os
import statistics
import sys
from datetime import date, timedelta

import pytest

pyspark = pytest.importorskip("pyspark")

from ibex_pipeline.spark.returns import compute_returns  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable  # workers use this test's interpreter
    session = (SparkSession.builder.master("local[1]").appName("tests")
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def _prices(spark, closes, symbol="SAN.MC", per_eur=None):
    start = date(2026, 1, 5)
    per_eur = per_eur or [1.0] * len(closes)
    rows = [(symbol, start + timedelta(days=i), float(c), float(r))
            for i, (c, r) in enumerate(zip(closes, per_eur, strict=True))]
    return spark.createDataFrame(
        rows, "symbol string, trade_date date, adj_close_price double, local_per_eur double")


def test_daily_and_log_returns(spark):
    out = compute_returns(_prices(spark, [100, 110, 99]), windows=(2,)).orderBy("trade_date")
    rows = out.collect()
    assert rows[0].daily_return is None  # nothing to compare the first day with
    assert rows[1].daily_return == pytest.approx(0.10)
    assert rows[2].daily_return == pytest.approx(-0.10)
    assert rows[1].log_return == pytest.approx(math.log(1.1))


def test_return_in_euros_includes_the_currency_move(spark):
    # The share gains 10% in dollars while the dollar loses value (1.00 to 1.10 USD per EUR), so
    # a euro investor ends up where they started.
    us = _prices(spark, [100, 110], symbol="AAPL", per_eur=[1.00, 1.10])
    last = compute_returns(us, windows=(2,)).orderBy("trade_date").collect()[-1]
    assert last.daily_return == pytest.approx(0.10)
    assert last.daily_return_eur == pytest.approx(0.0, abs=1e-12)

    spain = compute_returns(_prices(spark, [100, 110]), windows=(2,)).orderBy("trade_date")
    last = spain.collect()[-1]
    assert last.daily_return_eur == last.daily_return  # already in euros


def test_volatility_is_null_until_the_window_is_full_then_annualised(spark):
    closes = [100, 101, 99, 102, 104, 103]
    rows = compute_returns(_prices(spark, closes), windows=(3,)).orderBy("trade_date").collect()
    assert [r.volatility_3d is None for r in rows] == [True, True, True, False, False, False]
    logs = [math.log(b / a) for a, b in zip(closes, closes[1:], strict=False)]
    expected = statistics.stdev(logs[0:3]) * math.sqrt(252)
    assert rows[3].volatility_3d == pytest.approx(expected)


def test_companies_are_computed_separately(spark):
    both = _prices(spark, [10, 20]).unionByName(_prices(spark, [50, 25], symbol="ITX.MC"))
    got = {r.symbol: r.daily_return
           for r in compute_returns(both, windows=(2,)).where("daily_return is not null").collect()}
    assert got == {"SAN.MC": pytest.approx(1.0), "ITX.MC": pytest.approx(-0.5)}
