from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
import requests

from ibex_pipeline import fx
from tests.synthetic import business_days, ecb_csv

DAYS = business_days(date(2026, 1, 5), 10)


class Response:
    def __init__(self, status: int, text: str = ""):
        self.status_code, self.text = status, text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")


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
