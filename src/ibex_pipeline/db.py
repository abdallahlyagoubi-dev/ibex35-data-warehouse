"""The raw layer: tables the loaders write to, upserts, and the per-run load log.

Raw tables keep the source's values as delivered. Cleaning and modelling happen in dbt.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime

import psycopg

RAW_DDL = """
create schema if not exists raw;

create table if not exists raw.prices (
    symbol      text        not null,
    trade_date  date        not null,
    open        numeric(18, 6),
    high        numeric(18, 6),
    low         numeric(18, 6),
    close       numeric(18, 6),
    adj_close   numeric(18, 6),
    volume      bigint,
    currency    text        not null default 'EUR',
    loaded_at   timestamptz not null default now(),
    primary key (symbol, trade_date)
);

create table if not exists raw.fx_rates (
    currency    text           not null,   -- units of this currency per 1 EUR (ECB reference rate)
    rate_date   date           not null,
    rate        numeric(18, 6) not null,
    loaded_at   timestamptz    not null default now(),
    primary key (currency, rate_date)
);

create table if not exists raw.load_log (
    id           bigserial   primary key,
    run_id       text        not null,
    source       text        not null,   -- 'yahoo' or 'ecb'
    item         text        not null,   -- symbol or currency list
    status       text        not null,   -- 'ok' or 'failed'
    rows_loaded  integer     not null default 0,
    window_start date,
    window_end   date,
    error        text,
    logged_at    timestamptz not null default now()
);
"""

PRICE_UPSERT = """
insert into raw.prices (symbol, trade_date, open, high, low, close, adj_close, volume, currency)
values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
on conflict (symbol, trade_date) do update set
    open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close,
    adj_close = excluded.adj_close, volume = excluded.volume, currency = excluded.currency,
    loaded_at = now()
"""

FX_UPSERT = """
insert into raw.fx_rates (currency, rate_date, rate) values (%s, %s, %s)
on conflict (currency, rate_date) do update set rate = excluded.rate, loaded_at = now()
"""


def connect(conninfo: str) -> psycopg.Connection:
    return psycopg.connect(conninfo, autocommit=False)


def ensure_raw_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        # The price and FX loaders start in parallel. On an empty database they would race to
        # create the schema, which "if not exists" doesn't protect against, so take a lock.
        cur.execute("select pg_advisory_xact_lock(hashtext('ibex_pipeline.raw_ddl'))")
        cur.execute(RAW_DDL)
    conn.commit()


def upsert_prices(conn: psycopg.Connection, rows: Sequence[tuple]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(PRICE_UPSERT, rows)
    conn.commit()
    return len(rows)


def replace_prices(conn: psycopg.Connection, symbol: str, rows: Sequence[tuple]) -> int:
    """Swap a symbol's whole history in one transaction: readers see the old one or the new one."""
    with conn.cursor() as cur:
        cur.execute("delete from raw.prices where symbol = %s", (symbol,))
        cur.executemany(PRICE_UPSERT, rows)
    conn.commit()
    return len(rows)


def upsert_fx(conn: psycopg.Connection, rows: Sequence[tuple]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(FX_UPSERT, rows)
    conn.commit()
    return len(rows)


def last_price_dates(conn: psycopg.Connection, symbols: Iterable[str]) -> dict[str, date]:
    """Latest loaded trade date per symbol; symbols never loaded are absent."""
    with conn.cursor() as cur:
        cur.execute(
            "select symbol, max(trade_date) from raw.prices where symbol = any(%s) group by symbol",
            (list(symbols),))
        return dict(cur.fetchall())


def stored_closes(conn: psycopg.Connection, symbol: str,
                  since: date) -> dict[date, tuple[float, float]]:
    """(close, adj_close) already loaded for a symbol, by trade date."""
    with conn.cursor() as cur:
        cur.execute(
            "select trade_date, close::float8, adj_close::float8 from raw.prices "
            "where symbol = %s and trade_date >= %s and close is not null "
            "and adj_close is not null", (symbol, since))
        return {d: (c, a) for d, c, a in cur.fetchall()}


def stored_days(conn: psycopg.Connection, symbol: str) -> int:
    with conn.cursor() as cur:
        cur.execute("select count(*) from raw.prices where symbol = %s", (symbol,))
        return cur.fetchone()[0]


def loaded_since(conn: psycopg.Connection, source: str, items: Iterable[str]) -> dict[str, date]:
    """First day ever asked for, per item. A company can be listed later than that, so its first
    price doesn't say whether the days before it were tried."""
    with conn.cursor() as cur:
        cur.execute(
            "select item, min(window_start) from raw.load_log "
            "where source = %s and item = any(%s) and status = 'ok' group by item",
            (source, list(items)))
        return dict(cur.fetchall())


def last_fx_date(conn: psycopg.Connection, currencies: Iterable[str]) -> date | None:
    """Oldest of the latest dates across currencies, so no currency is left behind."""
    currencies = list(currencies)
    with conn.cursor() as cur:
        cur.execute(
            "select currency, max(rate_date) from raw.fx_rates where currency = any(%s) "
            "group by currency", (currencies,))
        latest = dict(cur.fetchall())
    if set(latest) != set(currencies):
        return None
    return min(latest.values())


def log_load(conn: psycopg.Connection, *, run_id: str, source: str, item: str, status: str,
             rows_loaded: int = 0, window_start: date | None = None,
             window_end: date | None = None, error: str | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "insert into raw.load_log (run_id, source, item, status, rows_loaded, window_start, "
            "window_end, error) values (%s, %s, %s, %s, %s, %s, %s, %s)",
            (run_id, source, item, status, rows_loaded, window_start, window_end,
             (error or "")[:2000] or None))
    conn.commit()


def new_run_id(prefix: str) -> str:
    return f"{prefix}-{datetime.now().strftime('%Y%m%dT%H%M%S')}"
