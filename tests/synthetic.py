"""Synthetic test data in the same shape as the real sources.

Used by the tests and by CI to build the dbt models without calling Yahoo or the ECB.
None of these numbers are real market data.

    python -m tests.synthetic --start 2026-01-05     # from that day to today, into raw.*
"""

from __future__ import annotations

import argparse
import math
import random
from datetime import date, timedelta

import pandas as pd


def business_days(start: date, n: int) -> list[date]:
    days, d = [], start
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    return days


# A few made-up closures (month, day), different per market like the real calendars.
HOLIDAYS = {"ES": {(4, 6), (5, 1), (8, 17)}, "US": {(7, 3), (9, 7), (11, 26)}}


def business_days_between(start: date, end: date, market: str = "") -> list[date]:
    days = (start + timedelta(days=i) for i in range((end - start).days + 1))
    closed = HOLIDAYS.get(market, set())
    return [d for d in days if d.weekday() < 5 and (d.month, d.day) not in closed]


def yahoo_frame(days: list[date], seed: int = 0, start_price: float = 20.0) -> pd.DataFrame:
    """What yfinance.download(..., auto_adjust=False, multi_level_index=False) returns."""
    rng = random.Random(seed)
    price, rows = start_price, []
    for _ in days:
        price *= math.exp(rng.gauss(0.0003, 0.015))
        o = price * (1 + rng.uniform(-0.005, 0.005))
        h, low = max(o, price) * 1.004, min(o, price) * 0.996
        rows.append({"Adj Close": round(price * 0.97, 4), "Close": round(price, 4),
                     "High": round(h, 4), "Low": round(low, 4), "Open": round(o, 4),
                     "Volume": rng.randint(100_000, 5_000_000)})
    frame = pd.DataFrame(rows, index=pd.DatetimeIndex(days, name="Date"))
    frame.columns.name = "Price"
    return frame


def ecb_csv(days: list[date], currencies=("USD", "GBP", "CHF", "JPY")) -> str:
    """Same columns as the ECB data API's format=csvdata."""
    base = {"USD": 1.08, "GBP": 0.85, "CHF": 0.95, "JPY": 160.0}
    lines = ["KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,"
             "OBS_STATUS,OBS_CONF,OBS_PRE_BREAK,OBS_COM,TIME_FORMAT,BREAKS,COMMENT_OBS,"
             "COMPILING_ORG,DISS_ORG,TIME_PERIOD_UNIT"]
    for ccy in currencies:
        for i, d in enumerate(days):
            rate = base[ccy] * (1 + 0.001 * math.sin(i / 5))
            lines.append(f"EXR.D.{ccy}.EUR.SP00.A,D,{ccy},EUR,SP00,A,{d.isoformat()},"
                         f"{rate:.4f},A,F,,,P1D,,,,,")
    return "\n".join(lines) + "\n"


def main() -> None:
    from ibex_pipeline import db
    from ibex_pipeline.config import Settings, load_markets, load_symbols
    from ibex_pipeline.fx import parse_csv
    from ibex_pipeline.prices import normalize, to_rows

    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    settings = Settings()
    ecb_days = business_days_between(args.start, args.end)
    with db.connect(settings.conninfo) as conn:
        db.ensure_raw_schema(conn)
        n = 0
        for market in load_markets(settings.markets_csv).values():
            days = business_days_between(args.start, args.end, market.code)
            if market.code == "US":
                days = [d for d in days if d < args.end]  # a day behind Spain, like the real run
            for i, symbol in enumerate(load_symbols(settings.companies_csv, market.code)):
                frame = normalize(yahoo_frame(days, seed=i, start_price=5 + 3 * i))
                n += db.upsert_prices(conn, to_rows(symbol, frame, market.currency))
        m = db.upsert_fx(conn, parse_csv(ecb_csv(ecb_days)))
    print(f"synthetic data loaded: {n} prices, {m} fx rates, {args.start} to {args.end}")


if __name__ == "__main__":
    main()
