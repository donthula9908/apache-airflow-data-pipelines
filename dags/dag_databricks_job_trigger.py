"""
Databricks job orchestration DAG.
Triggers Databricks Jobs via REST API, polls for completion, and handles
multi-cluster job chains (Bronze → Silver → Gold) with dependency enforcement.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Any

import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
import logging

logger = logging.getLogger(__name__)

DATABRICKS_HOST  = Variable.get("databricks_workspace_url")
DATABRICKS_TOKEN = Variable.get("databricks_token")
HEADERS = {"Authorization": f"Bearer {DATABRICKS_TOKEN}", "Content-Type": "application/json"}

JOB_IDS = {
    "bronze_ingestion":      Variable.get("db_job_id_bronze",  default_var="101"),
    "silver_transformation": Variable.get("db_job_id_silver",  default_var="102"),
    "gold_aggregation":      Variable.get("db_job_id_gold",    default_var="103"),
}

default_args = {
    "owner": "naveen.donthula",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def trigger_databricks_job(job_name: str, execution_date: str, **ctx) -> str:
    job_id = JOB_IDS[job_name]
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/run-now"
    payload = {
        "job_id": int(job_id),
        "notebook_params": {
            "execution_date": execution_date,
            "env": Variable.get("environment", default_var="prod"),
        },
    }
    response = requests.post(url, headers=HEADERS, json=payload, timeout=30)
    response.raise_for_status()
    run_id = str(response.json()["run_id"])
    logger.info("Triggered Databricks job '%s' → run_id=%s", job_name, run_id)
    ctx["ti"].xcom_push(key=f"run_id_{job_name}", value=run_id)
    return run_id


def wait_for_databricks_job(job_name: str, poll_interval: int = 30, timeout: int = 3600, **ctx) -> None:
    run_id = ctx["ti"].xcom_pull(key=f"run_id_{job_name}")
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get?run_id={run_id}"
    elapsed = 0

    while elapsed < timeout:
        resp = requests.get(url, headers=HEADERS, timeout=30)
        resp.raise_for_status()
        state = resp.json()["state"]
        life_cycle = state["life_cycle_state"]
        result_state = state.get("result_state", "")

        logger.info("[%s] run_id=%s  life_cycle=%s  result=%s", job_name, run_id, life_cycle, result_state)

        if life_cycle == "TERMINATED":
            if result_state == "SUCCESS":
                logger.info("Databricks job '%s' completed successfully", job_name)
                return
            raise AirflowException(
                f"Databricks job '{job_name}' failed with result_state={result_state}. "
                f"run_id={run_id}. Check Databricks UI for details."
            )

        if life_cycle in ("INTERNAL_ERROR", "SKIPPED"):
            raise AirflowException(f"Databricks job '{job_name}' ended with life_cycle={life_cycle}")

        time.sleep(poll_interval)
        elapsed += poll_interval

    raise AirflowException(f"Databricks job '{job_name}' timed out after {timeout}s")


def make_trigger_task(job_name: str) -> PythonOperator:
    return PythonOperator(
        task_id=f"trigger_{job_name}",
        python_callable=trigger_databricks_job,
        op_kwargs={"job_name": job_name, "execution_date": "{{ ds }}"},
    )


def make_wait_task(job_name: str) -> PythonOperator:
    return PythonOperator(
        task_id=f"wait_{job_name}",
        python_callable=wait_for_databricks_job,
        op_kwargs={"job_name": job_name},
        execution_timeout=timedelta(hours=2),
    )


with DAG(
    dag_id="dag_databricks_job_trigger",
    description="Orchestrate Bronze → Silver → Gold Databricks jobs via REST API",
    default_args=default_args,
    schedule="0 4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["databricks", "orchestration", "medallion"],
) as dag:

    with TaskGroup("bronze") as bronze_group:
        t1 = make_trigger_task("bronze_ingestion")
        w1 = make_wait_task("bronze_ingestion")
        t1 >> w1

    with TaskGroup("silver") as silver_group:
        t2 = make_trigger_task("silver_transformation")
        w2 = make_wait_task("silver_transformation")
        t2 >> w2

    with TaskGroup("gold") as gold_group:
        t3 = make_trigger_task("gold_aggregation")
        w3 = make_wait_task("gold_aggregation")
        t3 >> w3

    bronze_group >> silver_group >> gold_group
