# syntax=docker/dockerfile:1
# Airflow 3 with everything the DAG's tasks need: Java and the Postgres JDBC driver for Spark,
# and two separate virtualenvs (pipeline + PySpark, and dbt) so their dependencies never
# clash with Airflow's own. Works on Apple Silicon and Intel (the base image is multi-arch).
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/spark-jars /opt/ibex /opt/pipeline-venv /opt/dbt-venv \
 && chown -R airflow:0 /opt/ibex /opt/pipeline-venv /opt/dbt-venv
ENV JAVA_HOME=/usr/lib/jvm/default-java

ADD --chmod=644 \
    --checksum=sha256:69020b3bd20984543e817393f2e6c01a890ef2e37a77dd11d6d8508181d079ab \
    https://github.com/pgjdbc/pgjdbc/releases/download/REL42.7.5/postgresql-42.7.5.jar \
    /opt/spark-jars/postgresql.jar

USER airflow
# Both virtualenvs install exact versions from requirements/ (make lock updates them), so an
# image built next year is the one that was tested.
COPY --chown=airflow:0 requirements /opt/ibex/requirements
RUN uv venv --allow-existing --python 3.12 /opt/dbt-venv \
 && uv pip install --no-cache --python /opt/dbt-venv/bin/python \
      -r /opt/ibex/requirements/dbt.txt

# Install the pipeline's dependencies against an empty package first, so editing the code
# doesn't reinstall Spark. The install is editable: docker-compose mounts ./src over
# /opt/ibex/src, and code changes show up without rebuilding the image.
COPY --chown=airflow:0 pyproject.toml /opt/ibex/
RUN mkdir -p /opt/ibex/src/ibex_pipeline && touch /opt/ibex/src/ibex_pipeline/__init__.py \
 && uv venv --allow-existing --python 3.12 /opt/pipeline-venv \
 && uv pip install --no-cache --python /opt/pipeline-venv/bin/python \
      -r /opt/ibex/requirements/pipeline.txt \
 && uv pip install --no-cache --python /opt/pipeline-venv/bin/python --no-deps -e /opt/ibex

COPY --chown=airflow:0 src /opt/ibex/src
COPY --chown=airflow:0 dbt /opt/ibex/dbt
COPY --chown=airflow:0 tests /opt/ibex/tests
COPY --chown=airflow:0 airflow/dags /opt/airflow/dags

ENV IBEX_HOME=/opt/ibex \
    PIPELINE_PYTHON=/opt/pipeline-venv/bin/python \
    DBT_BIN=/opt/dbt-venv/bin/dbt \
    SPARK_JDBC_JAR=/opt/spark-jars/postgresql.jar \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs
