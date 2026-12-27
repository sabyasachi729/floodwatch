"""FloodWatch Airflow DAG — production orchestration.

Runs the same CLI the built-in scheduler uses: one run-all task
(ingest -> lake -> transform -> quality -> alerts) then status.
A separate fetch task would download everything twice.
Point FLOODWATCH_HOME at the project folder (default /opt/floodwatch).
See README for Docker/WSL steps to run actual Airflow on localhost.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

HOME = os.environ.get("FLOODWATCH_HOME", "/opt/floodwatch")
PY = os.environ.get("FLOODWATCH_PYTHON", "python")

default_args = {
    "owner": "floodwatch",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="floodwatch_pipeline",
    description="Worldwide river gauge + rainfall ingestion (55 countries), lake zones, transform, quality, alerts",
    schedule="*/3 * * * *",
    max_active_runs=1,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["floodwatch", "data-engineering"],
) as dag:
    transform = BashOperator(
        task_id="ingest_transform_quality_alerts",
        bash_command=f"cd {HOME} && {PY} -m pipeline.cli run-all",
    )
    status = BashOperator(
        task_id="pipeline_status",
        bash_command=f"cd {HOME} && {PY} -m pipeline.cli status",
    )
    transform >> status
