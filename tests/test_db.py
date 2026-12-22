from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from ibex_pipeline import db


@pytest.mark.db
def test_loaders_can_create_the_schema_at_the_same_time(conn, settings):
    # Airflow starts both loaders in parallel, and on the first run neither finds a schema.
    def create(_):
        with db.connect(settings.conninfo) as c:
            db.ensure_raw_schema(c)

    for _ in range(5):
        with conn.cursor() as cur:
            cur.execute("drop schema if exists raw cascade")
        conn.commit()
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(create, range(8)))
