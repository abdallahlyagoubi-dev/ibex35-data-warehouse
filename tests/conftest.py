from __future__ import annotations

import os

import psycopg
import pytest

from ibex_pipeline.config import Settings

# Tests that touch Postgres use their own database (default ibex_test), never the warehouse.
TEST_DB = os.environ.get("TEST_WAREHOUSE_DB", "ibex_test")


@pytest.fixture
def settings(monkeypatch, tmp_path) -> Settings:
    monkeypatch.setenv("WAREHOUSE_DB", TEST_DB)
    monkeypatch.setenv("HISTORY_START", "2026-01-05")
    monkeypatch.setenv("PAUSE_BETWEEN_TICKERS", "0")
    monkeypatch.setenv("RETRY_BACKOFF_SECONDS", "0")
    return Settings()


@pytest.fixture
def conn(settings):
    try:
        connection = psycopg.connect(settings.conninfo, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"no test Postgres at {settings.host}:{settings.port}/{TEST_DB}: {exc}")
    with connection.cursor() as cur:
        cur.execute("drop schema if exists raw cascade")
    connection.commit()
    yield connection
    connection.close()
