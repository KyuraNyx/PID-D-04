"""Run warehouse ETL for each completed UTC hour."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_warehouse_hour(data_interval_start, data_interval_end):
    from etl.pipeline import run_hour

    # Airflow intervals are half-open: the end belongs to the next run.
    start = data_interval_start.astimezone(timezone.utc)
    end = data_interval_end.astimezone(timezone.utc)
    run_hour(start, end)


with DAG(
    dag_id="warehouse_etl",
    schedule="@hourly",
    start_date=datetime(2026, 11, 18, tzinfo=timezone.utc),
    catchup=False,
) as dag:
    PythonOperator(
        task_id="run_hour",
        python_callable=run_warehouse_hour,
    )
