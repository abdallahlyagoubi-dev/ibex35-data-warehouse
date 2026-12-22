"""ECB euro reference exchange rates (free, no API key), loaded incrementally into raw.fx_rates.

The ECB publishes one rate per currency per TARGET business day, around 16:00 CET, as
units of the currency per 1 euro (e.g. USD 1.0835 means 1 EUR = 1.0835 USD).
"""

from __future__ import annotations

import csv
import io
import logging
import time
from collections.abc import Callable
from datetime import date, timedelta
from decimal import Decimal

import requests

from . import db
from .config import Settings

log = logging.getLogger(__name__)

ECB_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.{currencies}.EUR.SP00.A"


# The first load starts this many days before the first price. The ECB doesn't publish on
# holidays and weekends, so a price on one of the first days (1 January, say) needs a rate
# from before the price history begins.
LEAD_DAYS = 10


class FxDownloadError(RuntimeError):
    pass


def parse_csv(text: str) -> list[tuple[str, date, Decimal]]:
    rows = []
    for rec in csv.DictReader(io.StringIO(text)):
        value = (rec.get("OBS_VALUE") or "").strip()
        if not value:  # a published period with no observation
            continue
        rows.append((rec["CURRENCY"].strip(), date.fromisoformat(rec["TIME_PERIOD"].strip()),
                     Decimal(value)))
    return rows


def fetch_rates(currencies: tuple[str, ...], start: date, end: date, *, retries: int = 3,
                backoff: float = 5.0, get: Callable = requests.get,
                sleep: Callable[[float], None] = time.sleep) -> list[tuple[str, date, Decimal]]:
    url = ECB_URL.format(currencies="+".join(currencies))
    params = {"format": "csvdata", "startPeriod": start.isoformat(), "endPeriod": end.isoformat()}
    last_error = "no attempt made"
    for attempt in range(1, retries + 1):
        try:
            resp = get(url, params=params, timeout=30)
            if resp.status_code == 404:  # the ECB answers 404 when the window has no data
                return []
            resp.raise_for_status()
            return parse_csv(resp.text)
        except (requests.RequestException, KeyError, ValueError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        log.warning("ECB: attempt %d/%d failed (%s)", attempt, retries, last_error)
        if attempt < retries:
            sleep(backoff * 2 ** (attempt - 1))
    raise FxDownloadError(last_error)


def load_fx(conn, settings: Settings, *, today: date | None = None, get: Callable = requests.get,
            sleep: Callable[[float], None] = time.sleep) -> int:
    today = today or date.today()
    db.ensure_raw_schema(conn)
    last = db.last_fx_date(conn, settings.fx_currencies)
    start = (settings.history_start - timedelta(days=LEAD_DAYS) if last is None
             else max(settings.history_start, last - timedelta(days=settings.overlap_days)))
    run_id = db.new_run_id("fx")
    item = "+".join(settings.fx_currencies)
    try:
        rows = fetch_rates(settings.fx_currencies, start, today, retries=settings.download_retries,
                           backoff=settings.retry_backoff_seconds, get=get, sleep=sleep)
    except FxDownloadError as exc:
        db.log_load(conn, run_id=run_id, source="ecb", item=item, status="failed",
                    window_start=start, window_end=today, error=str(exc))
        raise
    n = db.upsert_fx(conn, rows)
    db.log_load(conn, run_id=run_id, source="ecb", item=item, status="ok", rows_loaded=n,
                window_start=start, window_end=today)
    log.info("fx: %d rates for %s from %s to %s", n, item, start, today)
    return n
