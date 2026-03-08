"""
DAG: yhz_geomet_hourly
======================
Extracts the latest full day of hourly climate observations for station 8202251, performs transformation and appends it to the
hiaa_geomet_hourly table in the yhz_db SQLite database.

Schedule
--------
Runs daily at 04:00 UTC (runs at midnight Halifax time). The previous calendar day's data is typically fully
published by early morning, so this schedule provides a safe buffer.

Tasks
-----
check     → Validates DB state; skips downstream tasks if data is already complete.
extract   → Calls the Geomet API and returns raw JSON feature properties.
transform → Renames fields, coerces numeric nulls to 0, attaches insert_time.
load      → Inserts transformed rows into the SQLite table.
check_load → Verifies exactly 24 records were inserted; fails the task otherwise.

Configuration
-------------
YHZ_DB_PATH environment variable controls the database file path, defaulting
to /opt/airflow/data/yhz_db.sqlite when running inside Docker.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from etl.validation import validate_db_state, validate_load
from etl.extract import extract
from etl.transform import transform
from etl.load import load

DB_PATH = os.environ.get("YHZ_DB_PATH", "/opt/airflow/data/yhz_db.sqlite")

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=60),
    "email_on_failure": False,
}

with DAG(
    dag_id="yhz_geomet_hourly",
    description="Daily ETL: Geomet climate-hourly API → yhz_db.hiaa_geomet_hourly",
    schedule_interval="00 4 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["etl", "climate", "yhz"],
) as dag:

    check_task = ShortCircuitOperator(
        task_id="check",
        python_callable=validate_db_state,
        op_kwargs={"db_path": DB_PATH},
    )

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
        op_kwargs={"db_path": DB_PATH},
    )

    # If check_load fails (inserted record count != 24), Airflow will mark the task as failed.
    # To receive an email alert on failure, set "email_on_failure": True in default_args above
    # and add an "email" key with the recipient address(es), e.g. "email": ["alerts@example.com"].
    check_load_task = PythonOperator(
        task_id="check_load",
        python_callable=validate_load,
    )

    check_task >> extract_task >> transform_task >> load_task >> check_load_task
