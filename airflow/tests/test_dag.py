"""The DAG file parses in Airflow and wires the tasks in the right order.

Runs where Airflow is installed; in CI that's its own job.
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    return bag.dags["ibex35_daily"]


def test_task_order(dag):
    def downstream(task_id):
        return {t.task_id for t in dag.get_task(task_id).downstream_list}

    assert downstream("load_prices_spain") == {"dbt_run"}
    assert downstream("load_prices_us") == {"dbt_run"}
    assert downstream("load_fx_rates") == {"dbt_run"}
    assert downstream("dbt_run") == {"dbt_test"}
    assert downstream("dbt_test") == {"spark_returns_volatility"}
    assert downstream("spark_returns_volatility") == set()


def test_schedule_is_weekday_evenings_in_madrid(dag):
    assert dag.timetable.summary == "0 19 * * 1-5"
    assert str(dag.timetable._timezone) == "Europe/Madrid"
    assert dag.catchup is False
