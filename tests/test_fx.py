from __future__ import annotations

import io
import zipfile
from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest
import requests

from ibex_pipeline import fx
from tests.synthetic import business_days, ecb_csv

DAYS = business_days(date(2026, 1, 5), 10)


class Response:
    def __init__(self, status: int, text: str = "", content: bytes = b""):
        self.status_code, self.text, self.content = status, text, content

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")


def history_zip() -> bytes:
    """Same layout as the ECB's file: newest day first, N/A for missing, a trailing comma."""
    lines = ["Date,USD,JPY,GBP,CHF,RUB,",
             "2026-01-07,1.0820,170.10,0.8410,0.9310,N/A,",
             "2026-01-06,1.0810,170.00,N/A,0.9300,N/A,",
             "2026-01-05,1.0800,169.90,0.8400,0.9290,N/A,",
             "2026-01-02,1.0790,169.80,0.8390,0.9280,N/A,"]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("eurofxref-hist.csv", "\n".join(lines))
    return buffer.getvalue()


def test_parse_ecb_csv():
    rows = fx.parse_csv(ecb_csv(DAYS[:2], currencies=("USD",)))
    assert rows[0] == ("USD", DAYS[0], Decimal("1.0800"))
    assert len(rows) == 2


def test_no_data_in_window_is_not_an_error():
    assert fx.fetch_rates(("USD",), DAYS[0], DAYS[0], get=lambda *a, **k: Response(404)) == []


def test_server_errors_are_retried():
    answers = iter([Response(503), Response(200, ecb_csv(DAYS[:3], currencies=("USD",)))])
    rows = fx.fetch_rates(("USD",), DAYS[0], DAYS[2], backoff=0, get=lambda *a, **k: next(answers),
                          sleep=lambda s: None)
    assert len(rows) == 3


def test_request_asks_for_all_currencies_at_once():
    seen = {}

    def get(url, params, timeout):
        seen.update(url=url, params=params)
        return Response(404)

    fx.fetch_rates(("USD", "GBP"), DAYS[0], DAYS[3], get=get)
    assert seen["url"].endswith("/EXR/D.USD+GBP.EUR.SP00.A")
    assert seen["params"] == {"format": "csvdata", "startPeriod": "2026-01-05",
                              "endPeriod": "2026-01-08"}


def test_history_file_keeps_only_the_days_and_currencies_asked_for():
    rows = fx.parse_history_zip(history_zip(), ("USD", "GBP"), date(2026, 1, 5), date(2026, 1, 6))
    assert rows == [("USD", date(2026, 1, 6), Decimal("1.0810")),  # GBP is N/A that day
                    ("USD", date(2026, 1, 5), Decimal("1.0800")),
                    ("GBP", date(2026, 1, 5), Decimal("0.8400"))]


@pytest.mark.db
def test_slow_api_falls_back_to_the_history_file(conn, settings):
    calls = []

    def get(url, params=None, timeout=None):
        calls.append(url)
        if url == fx.ECB_FILE_URL:
            return Response(200, content=history_zip())
        raise requests.ReadTimeout("Read timed out.")

    n = fx.load_fx(conn, settings, today=date(2026, 1, 7), get=get, sleep=lambda s: None)
    assert n == 15  # 4 days x 4 currencies, minus the one N/A
    assert len(calls) == settings.download_retries + 1


@pytest.mark.db
def test_load_fails_and_is_logged_when_both_sources_are_down(conn, settings):
    def get(url, params=None, timeout=None):
        raise requests.ReadTimeout("Read timed out.")

    with pytest.raises(fx.FxDownloadError):
        fx.load_fx(conn, settings, today=date(2026, 1, 7), get=get, sleep=lambda s: None)
    with conn.cursor() as cur:
        cur.execute("select status, error from raw.load_log")
        assert cur.fetchall() == [("failed", "ECB file: ReadTimeout: Read timed out.")]


@pytest.mark.db
def test_load_fx_is_incremental(conn, settings):
    windows = []

    def get(url, params, timeout):
        windows.append(params["startPeriod"])
        start, end = date.fromisoformat(params["startPeriod"]), date.fromisoformat(
            params["endPeriod"])
        return Response(200, ecb_csv([d for d in DAYS if start <= d <= end]))

    assert fx.load_fx(conn, settings, today=DAYS[4], get=get) == 4 * 5
    fx.load_fx(conn, settings, today=DAYS[-1], get=get)
    # First load: 10 days before the price history, so its first days always have a rate.
    # Second: last date 9 Jan minus 5 days, floored to the start of the history.
    assert windows == ["2025-12-26", "2026-01-05"]
    with conn.cursor() as cur:
        cur.execute("select count(*) from raw.fx_rates")
        assert cur.fetchone()[0] == 4 * 10

    # An earlier HISTORY_START: the rates start earlier too, once.
    earlier = replace(settings, history_start=date(2025, 6, 11))
    fx.load_fx(conn, earlier, today=DAYS[-1], get=get)
    fx.load_fx(conn, earlier, today=DAYS[-1], get=get)
    assert windows[2:] == ["2025-06-01", "2026-01-11"]
