from __future__ import annotations

from dataclasses import replace
from datetime import date

import numpy as np
import pandas as pd
import pytest

from ibex_pipeline import prices
from tests.synthetic import business_days, yahoo_frame

DAYS = business_days(date(2026, 1, 5), 20)


def test_normalize_renames_and_drops_empty_rows():
    frame = yahoo_frame(DAYS[:5])
    frame.iloc[2] = np.nan  # Yahoo sends all-NaN rows on some holidays
    out = prices.normalize(frame)
    assert list(out.columns) == ["open", "high", "low", "close", "adj_close", "volume"]
    assert len(out) == 4
    assert out.index.name == "trade_date"


def test_normalize_handles_multiindex_columns():
    frame = yahoo_frame(DAYS[:3])
    frame.columns = pd.MultiIndex.from_product([frame.columns, ["SAN.MC"]])
    assert len(prices.normalize(frame)) == 3


def test_normalize_rejects_unexpected_shape():
    with pytest.raises(prices.DownloadError):
        prices.normalize(pd.DataFrame({"Close": [1.0]}, index=pd.DatetimeIndex([DAYS[0]])))


def test_fetch_retries_then_succeeds_with_backoff():
    calls, waits = [], []

    def flaky(symbol, start, end):
        calls.append(symbol)
        if len(calls) < 3:
            raise ConnectionError("reset by peer")
        return yahoo_frame(DAYS)

    out = prices.fetch_history("SAN.MC", DAYS[0], DAYS[-1], retries=3, backoff=2,
                               downloader=flaky, sleep=waits.append)
    assert len(out) == len(DAYS) and len(calls) == 3
    assert waits == [2, 4]  # exponential backoff


def test_fetch_treats_empty_response_as_failure():
    with pytest.raises(prices.DownloadError, match="empty response"):
        prices.fetch_history("XXX.MC", DAYS[0], DAYS[-1], retries=2, backoff=0,
                             downloader=lambda *a: pd.DataFrame(), sleep=lambda s: None)


def test_window_start(settings):
    assert prices.window_start(None, settings) == settings.history_start
    assert prices.window_start(date(2026, 3, 10), settings) == date(2026, 3, 5)


@pytest.mark.db
def test_load_is_incremental_and_skips_failed_symbols(conn, settings):
    requested = []

    def fake(symbol, start, end):
        requested.append((symbol, start))
        if symbol == "BAD.MC":
            raise TimeoutError("timed out")
        days = [d for d in DAYS if start <= d <= end]
        return yahoo_frame(days, seed=len(symbol))

    first = prices.load_prices(conn, settings, today=DAYS[9], symbols=["SAN.MC", "BAD.MC"],
                               downloader=fake, sleep=lambda s: None)
    assert first.loaded == ["SAN.MC"] and list(first.failed) == ["BAD.MC"]
    assert first.rows == 10

    with conn.cursor() as cur:
        cur.execute("select status, count(*) from raw.load_log group by status order by status")
        assert cur.fetchall() == [("failed", 1), ("ok", 1)]

    requested.clear()
    second = prices.load_prices(conn, settings, today=DAYS[-1], symbols=["SAN.MC"],
                                downloader=fake, sleep=lambda s: None)
    # Second run starts 5 days before the last loaded date, not at the beginning of history.
    assert requested == [("SAN.MC", date(2026, 1, 11))]
    with conn.cursor() as cur:
        cur.execute("select count(*), min(trade_date), max(trade_date) from raw.prices")
        assert cur.fetchone() == (20, DAYS[0], DAYS[-1])
    assert second.rows == 15  # 5 overlapping days rewritten + 10 new ones


@pytest.mark.db
def test_revised_values_overwrite_earlier_ones(conn, settings):
    frame = yahoo_frame(DAYS[:3])
    prices.load_prices(conn, settings, today=DAYS[2], symbols=["SAN.MC"],
                       downloader=lambda *a: frame, sleep=lambda s: None)
    revised = frame.copy()
    revised.loc[revised.index[-1], "Close"] = 99.0
    prices.load_prices(conn, settings, today=DAYS[2], symbols=["SAN.MC"],
                       downloader=lambda *a: revised, sleep=lambda s: None)
    with conn.cursor() as cur:
        cur.execute("select count(*), max(close) from raw.prices")
        assert cur.fetchone() == (3, 99)


@pytest.mark.db
def test_too_many_failures_fails_the_run(conn, settings):
    strict = replace(settings, max_failed_tickers=1)

    def down(*a):
        raise ConnectionError("down")

    with pytest.raises(prices.TooManyFailures):
        prices.load_prices(conn, strict, today=DAYS[-1], symbols=["A.MC", "B.MC"],
                           downloader=down, sleep=lambda s: None)
