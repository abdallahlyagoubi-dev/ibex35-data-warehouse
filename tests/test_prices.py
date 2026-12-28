from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from ibex_pipeline import prices
from ibex_pipeline.config import Settings, load_markets, load_symbols
from tests.synthetic import business_days, yahoo_frame

DAYS = business_days(date(2026, 1, 5), 20)
FULL = yahoo_frame(DAYS, seed=6)
MARKETS = load_markets(Settings().markets_csv)
SPAIN, US = MARKETS["ES"], MARKETS["US"]


def adj_closes(conn) -> list[float]:
    with conn.cursor() as cur:
        cur.execute("select adj_close::float8 from raw.prices order by trade_date")
        return [r[0] for r in cur.fetchall()]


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


@pytest.mark.parametrize("now, spain, us", [
    # 10:00 in Madrid: neither market has a closing price for today
    ("2026-12-22T10:00+01:00", date(2026, 12, 21), date(2026, 12, 21)),
    # 19:00, when the DAG runs: Spain has closed, New York is at 13:00
    ("2026-12-22T19:00+01:00", date(2026, 12, 22), date(2026, 12, 21)),
    # 00:30 the next day in Madrid is 18:30 in New York: both have closed on the 22nd
    ("2026-12-23T00:30+01:00", date(2026, 12, 22), date(2026, 12, 22)),
    # mid-March: the US changes its clocks two weeks before Europe, so 21:00 UTC is 17:00 there
    ("2026-03-16T21:00+00:00", date(2026, 3, 16), date(2026, 3, 16)),
])
def test_an_open_session_is_not_loaded(now, spain, us):
    now = datetime.fromisoformat(now)
    assert prices.last_complete_session(now, SPAIN) == spain
    assert prices.last_complete_session(now, US) == us


def test_company_list():
    path = Settings().companies_csv
    spain, us = load_symbols(path, "ES"), load_symbols(path, "US")
    assert len(spain) == 35 and all(s.endswith(".MC") for s in spain)
    assert len(us) == len(set(us)) == 101  # 100 companies, one of them with two share classes
    assert not any("." in s for s in us)  # Yahoo writes BRK-B, not BRK.B


@pytest.mark.db
def test_prices_are_stored_in_the_market_currency(conn, settings):
    for market, symbol in ((SPAIN, "SAN.MC"), (US, "AAPL")):
        prices.load_prices(conn, settings, market, today=DAYS[2], symbols=[symbol],
                           downloader=lambda *a: yahoo_frame(DAYS[:3]), sleep=lambda s: None)
    with conn.cursor() as cur:
        cur.execute("select distinct symbol, currency from raw.prices order by symbol")
        assert cur.fetchall() == [("AAPL", "USD"), ("SAN.MC", "EUR")]


@pytest.mark.db
def test_dividend_reloads_the_full_history(conn, settings):
    requested = []
    source = {"frame": FULL.loc[:str(DAYS[9])]}

    def fake(symbol, start, end):
        requested.append(start)
        return source["frame"].loc[str(start):str(end)]

    def load(day):
        prices.load_prices(conn, settings, SPAIN, today=day, symbols=["SAN.MC"], downloader=fake,
                           sleep=lambda s: None)

    load(DAYS[9])
    # A 2% dividend goes ex on day 11: Yahoo lowers every earlier adjusted close by 2%.
    after = FULL.copy()
    after.loc[:str(DAYS[9]), "Adj Close"] *= 0.98
    source["frame"] = after
    requested.clear()
    load(DAYS[10])

    assert requested == [date(2026, 1, 11), settings.history_start]
    assert adj_closes(conn) == pytest.approx(after["Adj Close"].iloc[:11].tolist(), rel=1e-6)


@pytest.mark.db
def test_a_cut_off_reload_keeps_the_stored_history(conn, settings):
    def load(frame, reload_days=None):
        def fake(symbol, start, end):
            answer = frame.loc[str(start):str(end)]
            is_reload = reload_days and start == settings.history_start
            return answer.tail(reload_days) if is_reload else answer

        return prices.load_prices(conn, settings, SPAIN, today=DAYS[-1], symbols=["SAN.MC"],
                                  downloader=fake, sleep=lambda s: None)

    load(FULL)
    after = FULL.copy()
    after["Adj Close"] *= 0.98
    # Yahoo answers the reload with the last 8 days only. Storing those next to the old 12 would
    # leave two price bases, so nothing changes until a complete answer comes.
    assert "came back with 8 days, but 20 are stored" in load(after, 8).failed["SAN.MC"]
    assert adj_closes(conn) == pytest.approx(FULL["Adj Close"].tolist(), rel=1e-6)
    assert load(after).loaded == ["SAN.MC"]
    assert adj_closes(conn) == pytest.approx(after["Adj Close"].tolist(), rel=1e-6)


def test_a_one_cent_dividend_is_noticed_and_float_noise_is_not():
    frame = prices.normalize(FULL)
    stored = {ts.date(): (r.close, r.adj_close) for ts, r in frame.iterrows()}
    assert not prices.is_rebased(frame * (1 + 1e-7), stored)
    frame["adj_close"] *= 1 - 0.01 / 180
    assert prices.is_rebased(frame, stored)


@pytest.mark.db
def test_an_earlier_history_start_loads_the_missing_years(conn, settings):
    requested = []

    def load(first_day):
        def fake(symbol, start, end):
            requested.append(start)
            return FULL.loc[str(start):str(end)]

        prices.load_prices(conn, replace(settings, history_start=first_day), SPAIN,
                           today=DAYS[-1], symbols=["SAN.MC"], downloader=fake,
                           sleep=lambda s: None)

    load(DAYS[10])
    assert len(adj_closes(conn)) == 10
    load(date(2025, 6, 1))
    assert len(adj_closes(conn)) == 20
    # The first price is still later than HISTORY_START, as for a company listed after it. The
    # days before were asked for already, so the next run is an ordinary one.
    load(date(2025, 6, 1))
    assert requested == [DAYS[10], date(2025, 6, 1), DAYS[-1] - timedelta(days=5)]


@pytest.mark.db
def test_load_is_incremental_and_skips_failed_symbols(conn, settings):
    requested = []

    def fake(symbol, start, end):
        requested.append((symbol, start))
        if symbol == "BAD.MC":
            raise TimeoutError("timed out")
        return FULL.loc[str(start):str(end)]

    first = prices.load_prices(conn, settings, SPAIN, today=DAYS[9], symbols=["SAN.MC", "BAD.MC"],
                               downloader=fake, sleep=lambda s: None)
    assert first.loaded == ["SAN.MC"] and list(first.failed) == ["BAD.MC"]
    assert first.rows == 10

    with conn.cursor() as cur:
        cur.execute("select status, count(*) from raw.load_log group by status order by status")
        assert cur.fetchall() == [("failed", 1), ("ok", 1)]

    requested.clear()
    second = prices.load_prices(conn, settings, SPAIN, today=DAYS[-1], symbols=["SAN.MC"],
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
    prices.load_prices(conn, settings, SPAIN, today=DAYS[2], symbols=["SAN.MC"],
                       downloader=lambda *a: frame, sleep=lambda s: None)
    revised = frame.copy()
    revised.loc[revised.index[-1], "Close"] = 99.0
    prices.load_prices(conn, settings, SPAIN, today=DAYS[2], symbols=["SAN.MC"],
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
        prices.load_prices(conn, strict, SPAIN, today=DAYS[-1], symbols=["A.MC", "B.MC"],
                           downloader=down, sleep=lambda s: None)
