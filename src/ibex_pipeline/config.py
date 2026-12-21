"""Settings, read from environment variables so the same code runs in Docker, CI and locally."""

from __future__ import annotations

import csv
import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONSTITUENTS = REPO_ROOT / "dbt" / "seeds" / "ibex35_constituents.csv"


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

    constituents_csv: Path = field(
        default_factory=lambda: Path(_env("CONSTITUENTS_CSV", str(DEFAULT_CONSTITUENTS))))
    fx_currencies: tuple[str, ...] = field(default_factory=lambda: tuple(
        c.strip().upper() for c in _env("FX_CURRENCIES", "USD,GBP,CHF,JPY").split(",")
        if c.strip()))

    # Failed downloads: retried with exponential backoff, then logged and skipped. The run
    # only fails when more tickers than this are missing, so one bad symbol can't block 34.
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


def load_symbols(path: Path) -> list[str]:
    """Yahoo Finance symbols (e.g. SAN.MC) from the constituents seed, which dbt also loads."""
    with open(path, newline="", encoding="utf-8") as f:
        symbols = [row["symbol"].strip() for row in csv.DictReader(f) if row["symbol"].strip()]
    if not symbols:
        raise ValueError(f"no symbols in {path}")
    return symbols
