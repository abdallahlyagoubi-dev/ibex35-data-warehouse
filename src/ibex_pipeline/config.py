"""Settings, read from environment variables so the same code runs in Docker, CI and locally."""

from __future__ import annotations

import csv
import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[2]
SEEDS = REPO_ROOT / "dbt" / "seeds"  # dbt loads the same files, so the two can't disagree


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


@dataclass(frozen=True)
class Settings:
    host: str = field(default_factory=lambda: _env("WAREHOUSE_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(_env("WAREHOUSE_PORT", "5433")))
    dbname: str = field(default_factory=lambda: _env("WAREHOUSE_DB", "ibex"))
    user: str = field(default_factory=lambda: _env("WAREHOUSE_USER", "ibex"))
    password: str = field(default_factory=lambda: _env("WAREHOUSE_PASSWORD", "ibex"))

    # First day loaded when a table is empty, and how far back each incremental run
    # re-reads, so late corrections from the source overwrite what was loaded before.
    history_start: date = field(
        default_factory=lambda: date.fromisoformat(_env("HISTORY_START", "2015-01-01")))
    overlap_days: int = field(default_factory=lambda: int(_env("OVERLAP_DAYS", "5")))

    companies_csv: Path = SEEDS / "companies.csv"
    markets_csv: Path = SEEDS / "markets.csv"
    fx_currencies: tuple[str, ...] = field(default_factory=lambda: tuple(
        c.strip().upper() for c in _env("FX_CURRENCIES", "USD,GBP,CHF,JPY").split(",")
        if c.strip()))

    # Failed downloads: retried with exponential backoff, then logged and skipped. The run
    # only fails when more of a market's tickers than this are missing, so one bad symbol
    # can't block the others.
    download_retries: int = field(default_factory=lambda: int(_env("DOWNLOAD_RETRIES", "3")))
    retry_backoff_seconds: float = field(
        default_factory=lambda: float(_env("RETRY_BACKOFF_SECONDS", "5")))
    pause_between_tickers: float = field(
        default_factory=lambda: float(_env("PAUSE_BETWEEN_TICKERS", "1")))
    max_failed_tickers: int = field(default_factory=lambda: int(_env("MAX_FAILED_TICKERS", "3")))

    @property
    def conninfo(self) -> str:
        return (f"host={self.host} port={self.port} dbname={self.dbname} "
                f"user={self.user} password={self.password}")

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.dbname}"


@dataclass(frozen=True)
class Market:
    code: str
    currency: str
    timezone: ZoneInfo
    close_final_hour: int  # local hour from which today's closing price is final


def _read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def load_markets(path: Path) -> dict[str, Market]:
    return {row["market_code"]: Market(row["market_code"], row["currency_code"],
                                       ZoneInfo(row["timezone"]), int(row["close_final_hour"]))
            for row in _read_csv(path)}


def load_symbols(path: Path, market_code: str) -> list[str]:
    """Yahoo Finance symbols (e.g. SAN.MC, BRK-B) of one market's companies."""
    symbols = [row["symbol"] for row in _read_csv(path) if row["market_code"] == market_code]
    if not symbols:
        raise ValueError(f"no companies for market {market_code} in {path}")
    return symbols
