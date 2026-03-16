"""
Bank of Canada ELT Pipeline DAG

Extracts FX rates and bond yields from the Valet API in parallel,
loads them into Snowflake, then runs dbt transformations and tests.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _on_failure(context):
    task = context.get("task_instance")
    logger.error(
        "Task %s in DAG %s failed", task.task_id, task.dag_id
    )


def extract_fx_rates(**kwargs):
    from extract.fx_rates import FXRatesExtractor

    ds = kwargs["ds"]
    extractor = FXRatesExtractor(start_date=ds, end_date=ds)
    result = extractor.run()
    return result.records


def extract_bond_yields(**kwargs):
    from extract.bond_yields import BondYieldsExtractor

    ds = kwargs["ds"]
    extractor = BondYieldsExtractor(start_date=ds, end_date=ds)
    result = extractor.run()
    return result.records


def load_fx_rates(**kwargs):
    from load.snowflake_loader import SnowflakeLoader

    ti = kwargs["ti"]
    records = ti.xcom_pull(task_ids="extract_fx_rates")
    loader = SnowflakeLoader()
    rows = loader.load_fx_rates(records)
    logger.info("Loaded %d FX rate rows", rows)


def load_bond_yields(**kwargs):
    from load.snowflake_loader import SnowflakeLoader

    ti = kwargs["ti"]
    records = ti.xcom_pull(task_ids="extract_bond_yields")
    loader = SnowflakeLoader()
    rows = loader.load_bond_yields(records)
    logger.info("Loaded %d bond yield rows", rows)


with DAG(
    dag_id="boc_elt_pipeline",
    default_args=default_args,
    description="ELT pipeline: Bank of Canada Valet API -> Snowflake -> dbt",
    schedule="0 17 * * 1-5",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["elt", "bank-of-canada"],
    on_failure_callback=_on_failure,
) as dag:

    t_extract_fx = PythonOperator(
        task_id="extract_fx_rates",
        python_callable=extract_fx_rates,
    )

    t_extract_bonds = PythonOperator(
        task_id="extract_bond_yields",
        python_callable=extract_bond_yields,
    )

    t_load_fx = PythonOperator(
        task_id="load_fx_rates",
        python_callable=load_fx_rates,
    )

    t_load_bonds = PythonOperator(
        task_id="load_bond_yields",
        python_callable=load_bond_yields,
    )

    t_dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir .",
    )

    t_dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt seed --profiles-dir .",
    )

    t_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir .",
    )

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir .",
    )

    t_extract_fx >> t_load_fx
    t_extract_bonds >> t_load_bonds
    [t_load_fx, t_load_bonds] >> t_dbt_deps >> t_dbt_seed >> t_dbt_run >> t_dbt_test
