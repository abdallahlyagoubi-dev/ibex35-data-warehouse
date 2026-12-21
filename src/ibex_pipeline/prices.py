"""Daily IBEX 35 prices from Yahoo Finance (yfinance), loaded incrementally into raw.prices.

Each symbol is downloaded on its own, so one failure can't spoil the others:
- a failed or empty download is retried with exponential backoff;
- after the last retry the symbol is logged as failed in raw.load_log and skipped;
- the run fails only if more than `max_failed_tickers` symbols are missing.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta

import pandas as pd

from . import db
from .config import Settings, load_symbols

log = logging.getLogger(__name__)

COLUMNS = {"Open": "open", "High": "high", "Low": "low", "Close": "close",
           "Adj Close": "adj_close", "Volume": "volume"}


class DownloadError(RuntimeError):
    pass


class TooManyFailures(RuntimeError):
    pass


@dataclass
class LoadSummary:
    rows: int = 0
    loaded: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)


def _yf_download(symbol: str, start: date, end: date) -> pd.DataFrame:
    import yfinance as yf  # imported here so tests and dbt-only runs don't need it

    # yfinance's end date is exclusive, so ask for the day after `end`.
    return yf.download(
        symbol, start=start.isoformat(), end=(end + timedelta(days=1)).isoformat(),
        interval="1d", auto_adjust=False, actions=False, progress=False, threads=False,
        multi_level_index=False, timeout=20)


def normalize(raw: pd.DataFrame) -> pd.DataFrame:
    """yfinance frame -> one row per trade date with snake_case columns."""
    df = raw.copy()
    if isinstance(df.columns, pd.MultiIndex):  # older/other yfinance shapes: (field, symbol)
        df.columns = df.columns.get_level_values(0)
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise DownloadError(f"unexpected columns, missing {missing}")
    df = df[list(COLUMNS)].rename(columns=COLUMNS)
    df.index = pd.to_datetime(df.index).tz_localize(None).normalize()
    df.index.name = "trade_date"
    # Yahoo returns empty rows (all NaN) for some holidays; they are not trading days.
    df = df.dropna(subset=["close"])
    return df[~df.index.duplicated(keep="last")].sort_index()


def fetch_history(symbol: str, start: date, end: date, *, retries: int = 3,
                  backoff: float = 5.0,
                  downloader: Callable[[str, date, date], pd.DataFrame] = _yf_download,
                  sleep: Callable[[float], None] = time.sleep) -> pd.DataFrame:
    last_error = "no attempt made"
    for attempt in range(1, retries + 1):
        try:
            frame = downloader(symbol, start, end)
            if frame is not None and not frame.empty:
                frame = normalize(frame)
                if not frame.empty:
                    return frame
            last_error = "empty response"
        except Exception as exc:  # network errors, rate limits, malformed responses
            last_error = f"{type(exc).__name__}: {exc}"
        log.warning("%s: attempt %d/%d failed (%s)", symbol, attempt, retries, last_error)
        if attempt < retries:
            sleep(backoff * 2 ** (attempt - 1))
    raise DownloadError(f"{symbol}: {last_error}")


def _clean(value: float) -> float | None:
    return None if value is None or (isinstance(value, float) and math.isnan(value)) else value


def to_rows(symbol: str, frame: pd.DataFrame, currency: str = "EUR") -> list[tuple]:
    return [
        (symbol, ts.date(), _clean(r.open), _clean(r.high), _clean(r.low), _clean(r.close),
         _clean(r.adj_close), None if _clean(r.volume) is None else int(r.volume), currency)
        for ts, r in frame.iterrows()
    ]


def window_start(last_loaded: date | None, settings: Settings) -> date:
    """Re-read the last few days on every run so revised values replace earlier ones."""
    if last_loaded is None:
        return settings.history_start
    return max(settings.history_start, last_loaded - timedelta(days=settings.overlap_days))


def load_prices(conn, settings: Settings, *, today: date | None = None,
                symbols: list[str] | None = None, downloader=_yf_download,
                sleep: Callable[[float], None] = time.sleep) -> LoadSummary:
    today = today or date.today()
    symbols = symbols or load_symbols(settings.constituents_csv)
    db.ensure_raw_schema(conn)
    last = db.last_price_dates(conn, symbols)
    run_id = db.new_run_id("prices")
    summary = LoadSummary()

    for i, symbol in enumerate(symbols):
        start = window_start(last.get(symbol), settings)
        try:
            frame = fetch_history(symbol, start, today, retries=settings.download_retries,
                                  backoff=settings.retry_backoff_seconds,
                                  downloader=downloader, sleep=sleep)
        except DownloadError as exc:
            summary.failed[symbol] = str(exc)
            db.log_load(conn, run_id=run_id, source="yahoo", item=symbol, status="failed",
                        window_start=start, window_end=today, error=str(exc))
            log.error("%s: skipped after %d attempts", symbol, settings.download_retries)
        else:
            n = db.upsert_prices(conn, to_rows(symbol, frame))
            summary.rows += n
            summary.loaded.append(symbol)
            db.log_load(conn, run_id=run_id, source="yahoo", item=symbol, status="ok",
                        rows_loaded=n, window_start=start, window_end=today)
            log.info("%s: %d rows (%s to %s)", symbol, n, frame.index.min().date(),
                     frame.index.max().date())
        if settings.pause_between_tickers and i < len(symbols) - 1:
            sleep(settings.pause_between_tickers)  # stay polite with Yahoo's rate limits

    log.info("prices: %d rows for %d symbols, %d failed %s", summary.rows, len(summary.loaded),
             len(summary.failed), sorted(summary.failed))
    if len(summary.failed) > settings.max_failed_tickers:
        raise TooManyFailures(
            f"{len(summary.failed)} symbols failed (limit {settings.max_failed_tickers}): "
            f"{sorted(summary.failed)}")
    return summary
