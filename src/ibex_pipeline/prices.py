"""Daily prices from Yahoo Finance (yfinance), loaded incrementally into raw.prices, one market
at a time.

Each symbol is downloaded on its own, so one failure can't spoil the others:
- a failed or empty download is retried with exponential backoff;
- after the last retry the symbol is logged as failed in raw.load_log and skipped;
- the run fails only if more than `max_failed_tickers` of the market's symbols are missing.

Each run re-reads the last few days. After a dividend or a split Yahoo rewrites the whole
adjusted history of that stock, so if the re-read days no longer match what is stored, the
symbol's full history is reloaded. Otherwise old and new price bases would sit side by side
and the join between them would look like a one-day return.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import partial

import pandas as pd

from . import db
from .config import Market, Settings, load_symbols

log = logging.getLogger(__name__)

COLUMNS = {"Open": "open", "High": "high", "Low": "low", "Close": "close",
           "Adj Close": "adj_close", "Volume": "volume"}


REBASE_TOLERANCE = 1e-4  # relative; well above float noise, below any real dividend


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


def to_rows(symbol: str, frame: pd.DataFrame, currency: str) -> list[tuple]:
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


def last_complete_session(now: datetime, market: Market) -> date:
    """Today once the market has closed, else yesterday: an open session has no closing price.

    Decided on the market's own clock. At 19:00 in Madrid the Spanish session is over, but New
    York is in the middle of its day.
    """
    local = now.astimezone(market.timezone)
    finished = local.hour >= market.close_final_hour
    return local.date() if finished else local.date() - timedelta(days=1)


def is_rebased(frame: pd.DataFrame, stored: dict[date, tuple[float, float]]) -> bool:
    """True if already-loaded days came back with a different close or adjusted close."""
    for ts, close, adj in zip(frame.index, frame["close"], frame["adj_close"], strict=True):
        old = stored.get(ts.date())
        if old and any(not math.isclose(new, was, rel_tol=REBASE_TOLERANCE)
                       for new, was in zip((close, adj), old, strict=True)):
            return True
    return False


def load_prices(conn, settings: Settings, market: Market, *, today: date | None = None,
                symbols: list[str] | None = None, downloader=_yf_download,
                sleep: Callable[[float], None] = time.sleep) -> LoadSummary:
    today = today or last_complete_session(datetime.now(market.timezone), market)
    symbols = symbols or load_symbols(settings.companies_csv, market.code)
    db.ensure_raw_schema(conn)
    last = db.last_price_dates(conn, symbols)
    run_id = db.new_run_id(f"prices-{market.code}")
    summary = LoadSummary()

    for i, symbol in enumerate(symbols):
        start = window_start(last.get(symbol), settings)
        fetch = partial(fetch_history, symbol, end=today, retries=settings.download_retries,
                        backoff=settings.retry_backoff_seconds, downloader=downloader, sleep=sleep)
        try:
            frame = fetch(start)
            if start > settings.history_start and is_rebased(
                    frame, db.stored_closes(conn, symbol, start)):
                log.info("%s: past prices changed at the source (dividend or split), "
                         "reloading its full history", symbol)
                start = settings.history_start
                frame = fetch(start)
        except DownloadError as exc:
            summary.failed[symbol] = str(exc)
            db.log_load(conn, run_id=run_id, source="yahoo", item=symbol, status="failed",
                        window_start=start, window_end=today, error=str(exc))
            log.error("%s: skipped after %d attempts", symbol, settings.download_retries)
        else:
            n = db.upsert_prices(conn, to_rows(symbol, frame, market.currency))
            summary.rows += n
            summary.loaded.append(symbol)
            db.log_load(conn, run_id=run_id, source="yahoo", item=symbol, status="ok",
                        rows_loaded=n, window_start=start, window_end=today)
            log.info("%s: %d rows (%s to %s)", symbol, n, frame.index.min().date(),
                     frame.index.max().date())
        if settings.pause_between_tickers and i < len(symbols) - 1:
            sleep(settings.pause_between_tickers)  # stay polite with Yahoo's rate limits

    log.info("%s prices up to %s: %d rows for %d symbols, %d failed %s", market.code, today,
             summary.rows, len(summary.loaded), len(summary.failed), sorted(summary.failed))
    if len(summary.failed) > settings.max_failed_tickers:
        raise TooManyFailures(
            f"{market.code}: {len(summary.failed)} symbols failed "
            f"(limit {settings.max_failed_tickers}): {sorted(summary.failed)}")
    return summary
