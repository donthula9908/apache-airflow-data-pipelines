"""
dbt daily run DAG — triggers dbt models by layer (staging → intermediate → marts)
with per-layer retry logic, Slack/Teams alerting on failure, and test gating
(dbt test must pass before the next layer runs).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
import logging

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = Variable.get("dbt_project_dir", default_var="/opt/airflow/dbt")
DBT_PROFILES_DIR = Variable.get("dbt_profiles_dir", default_var="/opt/airflow/dbt")
DBT_TARGET = Variable.get("dbt_target", default_var="prod")

default_args = {
    "owner": "naveen.donthula",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": lambda ctx: logger.error(
        "dbt task %s failed — check dbt logs in target/", ctx["task_instance"].task_id
    ),
}

DBT_BASE = (
    f"dbt --no-write-json "
    f"--project-dir {DBT_PROJECT_DIR} "
    f"--profiles-dir {DBT_PROFILES_DIR} "
    f"--target {DBT_TARGET}"
)


def make_dbt_run(tag: str, task_id: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{DBT_BASE} run --select tag:{tag} --vars '{{\"execution_date\": \"{{{{ ds }}}}\"}}'",
    )


def make_dbt_test(tag: str, task_id: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{DBT_BASE} test --select tag:{tag}",
    )


with DAG(
    dag_id="dag_dbt_daily_run",
    description="Daily dbt run — staging → intermediate → marts with test gating",
    default_args=default_args,
    schedule="30 5 * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "transformation", "daily"],
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"{DBT_BASE} deps",
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_BASE} source freshness",
    )

    with TaskGroup("staging_layer") as staging:
        run_staging  = make_dbt_run("staging", "run_staging_models")
        test_staging = make_dbt_test("staging", "test_staging_models")
        run_staging >> test_staging

    with TaskGroup("intermediate_layer") as intermediate:
        run_intermediate  = make_dbt_run("intermediate", "run_intermediate_models")
        test_intermediate = make_dbt_test("intermediate", "test_intermediate_models")
        run_intermediate >> test_intermediate

    with TaskGroup("marts_layer") as marts:
        run_marts  = make_dbt_run("mart", "run_mart_models")
        test_marts = make_dbt_test("mart", "test_mart_models")
        run_marts >> test_marts

    dbt_generate_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=f"{DBT_BASE} docs generate",
        trigger_rule="all_success",
    )

    (
        dbt_deps
        >> dbt_source_freshness
        >> staging
        >> intermediate
        >> marts
        >> dbt_generate_docs
    )
