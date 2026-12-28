"""ECB euro reference exchange rates (free, no API key), loaded incrementally into raw.fx_rates.

The ECB publishes one rate per currency per TARGET business day, around 16:00 CET, as
units of the currency per 1 euro (e.g. USD 1.0835 means 1 EUR = 1.0835 USD).

Rates come from the ECB's data API, which can return just the days we need. The API is
sometimes too slow to answer, so if it keeps failing we use the full-history file on the ECB's
main website instead and keep only the same days.
"""

from __future__ import annotations

import csv
import io
import logging
import time
import zipfile
from collections.abc import Callable
from datetime import date, timedelta
from decimal import Decimal

import requests

from . import db
from .config import Settings

log = logging.getLogger(__name__)

ECB_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.{currencies}.EUR.SP00.A"
ECB_FILE_URL = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip"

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


def parse_history_zip(content: bytes, currencies: tuple[str, ...], start: date,
                      end: date) -> list[tuple[str, date, Decimal]]:
    """The file has one row per day and one column per currency, with N/A where there's no rate."""
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        text = archive.read(archive.namelist()[0]).decode("utf-8-sig")
    rows = []
    for rec in csv.DictReader(io.StringIO(text), skipinitialspace=True):
        day = date.fromisoformat(rec["Date"].strip())
        if not start <= day <= end:
            continue
        for currency in currencies:
            value = rec[currency].strip()
            if value and value != "N/A":
                rows.append((currency, day, Decimal(value)))
    return rows


def _with_retries(name: str, download: Callable[[], list], retries: int, backoff: float,
                  sleep: Callable[[float], None]) -> list[tuple[str, date, Decimal]]:
    last_error = "no attempt made"
    for attempt in range(1, retries + 1):
        try:
            return download()
        except (requests.RequestException, zipfile.BadZipFile, KeyError, ValueError,
                ArithmeticError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        log.warning("%s: attempt %d/%d failed (%s)", name, attempt, retries, last_error)
        if attempt < retries:
            sleep(backoff * 2 ** (attempt - 1))
    raise FxDownloadError(f"{name}: {last_error}")


def fetch_rates(currencies: tuple[str, ...], start: date, end: date, *, retries: int = 3,
                backoff: float = 5.0, get: Callable = requests.get,
                sleep: Callable[[float], None] = time.sleep) -> list[tuple[str, date, Decimal]]:
    url = ECB_URL.format(currencies="+".join(currencies))
    params = {"format": "csvdata", "startPeriod": start.isoformat(), "endPeriod": end.isoformat()}

    def download():
        resp = get(url, params=params, timeout=30)
        if resp.status_code == 404:  # the ECB answers 404 when the window has no data
            return []
        resp.raise_for_status()
        return parse_csv(resp.text)

    return _with_retries("ECB API", download, retries, backoff, sleep)


def fetch_rates_from_file(currencies: tuple[str, ...], start: date, end: date, *,
                          retries: int = 3, backoff: float = 5.0, get: Callable = requests.get,
                          sleep: Callable[[float], None] = time.sleep,
                          ) -> list[tuple[str, date, Decimal]]:
    def download():
        resp = get(ECB_FILE_URL, timeout=30)
        resp.raise_for_status()
        return parse_history_zip(resp.content, currencies, start, end)

    return _with_retries("ECB file", download, retries, backoff, sleep)


def load_fx(conn, settings: Settings, *, today: date | None = None, get: Callable = requests.get,
            sleep: Callable[[float], None] = time.sleep) -> int:
    today = today or date.today()
    db.ensure_raw_schema(conn)
    item = "+".join(settings.fx_currencies)
    last = db.last_fx_date(conn, settings.fx_currencies)
    history = settings.history_start - timedelta(days=LEAD_DAYS)
    if last is None or history < db.loaded_since(conn, "ecb", [item]).get(item, history):
        start = history  # nothing loaded yet, or HISTORY_START is earlier than before
    else:
        start = max(settings.history_start, last - timedelta(days=settings.overlap_days))
    run_id = db.new_run_id("fx")
    options = {"retries": settings.download_retries, "backoff": settings.retry_backoff_seconds,
               "get": get, "sleep": sleep}
    try:
        try:
            rows = fetch_rates(settings.fx_currencies, start, today, **options)
        except FxDownloadError as api_error:
            log.warning("%s; using the ECB's history file instead", api_error)
            rows = fetch_rates_from_file(settings.fx_currencies, start, today, **options)
    except FxDownloadError as exc:
        db.log_load(conn, run_id=run_id, source="ecb", item=item, status="failed",
                    window_start=start, window_end=today, error=str(exc))
        raise
    n = db.upsert_fx(conn, rows)
    db.log_load(conn, run_id=run_id, source="ecb", item=item, status="ok", rows_loaded=n,
                window_start=start, window_end=today)
    log.info("fx: %d rates for %s from %s to %s", n, item, start, today)
    return n
