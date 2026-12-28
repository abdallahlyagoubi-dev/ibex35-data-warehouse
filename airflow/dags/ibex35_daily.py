"""Daily pipeline: load prices and FX rates, build and test the warehouse, then compute returns
and volatility.

    load_prices_spain ─┐
    load_prices_us ────┼─> dbt_run ─> dbt_test ─> spark_returns_volatility
    load_fx_rates ─────┘

Runs at 19:00 Madrid time on weekdays, after the Spanish market closes (17:35) and the ECB
publishes its reference rates (around 16:00). New York is still open then, so US prices go up to
the day before. The loaders are incremental: each run picks up
from the last date in the warehouse, so a missed day is filled in by the next run and no
backfill is needed. If the machine was off at 19:00, Airflow starts the missed run
once it is back up. The Spark step only runs on data that passed the dbt tests.
"""

from __future__ import annotations

import os
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import CronTriggerTimetable

# Where things live in the container (see docker/airflow.Dockerfile). The pipeline and dbt
# each have their own virtualenv so their dependencies never clash with Airflow's.
IBEX_HOME = os.environ.get("IBEX_HOME", "/opt/ibex")
PYTHON = os.environ.get("PIPELINE_PYTHON", "/opt/pipeline-venv/bin/python")
DBT = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_DIR = f"{IBEX_HOME}/dbt"
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

with DAG(
    dag_id="ibex35_daily",
    description="IBEX 35 and S&P 100 prices and ECB rates into the warehouse, dbt, then PySpark",
    # run_immediately: the first run starts as soon as the stack is up, so a fresh
    # `docker compose up` loads the full history without waiting for 19:00.
    schedule=CronTriggerTimetable("0 19 * * 1-5", timezone="Europe/Madrid",
                                  run_immediately=True),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ibex35", "warehouse"],
) as dag:
    # One task per market, so a problem in one is visible and retried without the other.
    load_prices = [
        BashOperator(
            task_id=f"load_prices_{name}",
            bash_command=f"{PYTHON} -m ibex_pipeline load-prices --market {code}",
            execution_timeout=timedelta(minutes=45),
        )
        for name, code in (("spain", "ES"), ("us", "US"))
    ]
    load_fx_rates = BashOperator(
        task_id="load_fx_rates",
        bash_command=f"{PYTHON} -m ibex_pipeline load-fx",
        execution_timeout=timedelta(minutes=10),
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{DBT} seed {DBT_ARGS} && {DBT} run {DBT_ARGS}",
        execution_timeout=timedelta(minutes=20),
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{DBT} test --exclude-resource-type unit_test {DBT_ARGS}",
        retries=0,  # a failed data test won't pass on a retry; it needs a look
        execution_timeout=timedelta(minutes=20),
    )
    spark_returns_volatility = BashOperator(
        task_id="spark_returns_volatility",
        bash_command=f"{PYTHON} -m ibex_pipeline returns",
        execution_timeout=timedelta(minutes=30),
    )

    [*load_prices, load_fx_rates] >> dbt_run >> dbt_test >> spark_returns_volatility
