FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
    && rm -rf /var/lib/apt/lists/*
USER airflow

COPY pyproject.toml /opt/airflow/pyproject.toml

RUN pip install --no-cache-dir \
    snowflake-connector-python \
    dbt-core \
    dbt-snowflake \
    requests \
    fastapi \
    uvicorn[standard]

COPY --chown=airflow:0 extract/ /opt/airflow/extract/
COPY --chown=airflow:0 load/    /opt/airflow/load/
COPY --chown=airflow:0 dags/    /opt/airflow/dags/
COPY --chown=airflow:0 dbt_project/ /opt/airflow/dbt_project/
COPY --chown=airflow:0 api/     /opt/airflow/api/

RUN cd /opt/airflow/dbt_project && dbt deps --profiles-dir .

ENV PYTHONPATH="/opt/airflow:${PYTHONPATH}"
