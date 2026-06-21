"""
Incremental ingestion DAG for HL7/FHIR healthcare data.
Reads new records from source SQL Server using watermark stored in Airflow Variables,
copies to ADLS Gen2 Bronze zone, and updates the watermark on success.

Schedule: Every hour during business hours (6am–10pm UTC)
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.utils.task_group import TaskGroup
import pandas as pd
import logging

logger = logging.getLogger(__name__)

WATERMARK_VAR   = "hl7_ingestion_last_watermark"
CONN_SQL        = "sqlserver_ehr"
CONN_ADLS       = "azure_data_lake"
ADLS_CONTAINER  = "bronze"
TABLES = [
    {"name": "dbo.PatientAdmissions",  "watermark_col": "ModifiedDate", "pk": "AdmissionID"},
    {"name": "dbo.LabResults",         "watermark_col": "ResultDate",   "pk": "LabResultID"},
    {"name": "dbo.Diagnoses",          "watermark_col": "ModifiedDate", "pk": "DiagnosisID"},
]

default_args = {
    "owner": "naveen.donthula",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": lambda ctx: logger.error(
        "Task %s failed in DAG %s", ctx["task_instance"].task_id, ctx["dag"].dag_id
    ),
}


def get_watermark(**ctx) -> str:
    watermark = Variable.get(WATERMARK_VAR, default_var="1900-01-01T00:00:00")
    logger.info("Current watermark: %s", watermark)
    ctx["ti"].xcom_push(key="watermark", value=watermark)
    return watermark


def check_new_records(**ctx) -> str:
    watermark = ctx["ti"].xcom_pull(task_ids="get_watermark", key="watermark")
    hook = MsSqlHook(mssql_conn_id=CONN_SQL)
    total = 0
    for table in TABLES:
        count = hook.get_first(
            f"SELECT COUNT(*) FROM {table['name']} WHERE {table['watermark_col']} > '{watermark}'"
        )[0]
        total += count
    logger.info("Total new records across all tables: %d", total)
    ctx["ti"].xcom_push(key="total_new_records", value=total)
    return "ingest_tables" if total > 0 else "skip_no_new_data"


def ingest_table(table: dict, **ctx) -> None:
    watermark = ctx["ti"].xcom_pull(task_ids="get_watermark", key="watermark")
    execution_date = ctx["ds"]

    sql_hook  = MsSqlHook(mssql_conn_id=CONN_SQL)
    adls_hook = WasbHook(wasb_conn_id=CONN_ADLS)

    query = f"""
        SELECT *, GETDATE() AS _extracted_at
        FROM {table['name']}
        WHERE {table['watermark_col']} > '{watermark}'
        ORDER BY {table['watermark_col']}
    """
    df = sql_hook.get_pandas_df(query)

    if df.empty:
        logger.info("No new records in %s", table["name"])
        return

    table_short = table["name"].split(".")[1].lower()
    blob_path   = f"healthcare/{table_short}/ingestion_date={execution_date}/{table_short}_{execution_date}.parquet"

    import io
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    adls_hook.load_bytes(buffer.read(), ADLS_CONTAINER, blob_path, overwrite=True)
    logger.info("Uploaded %d rows → %s/%s", len(df), ADLS_CONTAINER, blob_path)

    ctx["ti"].xcom_push(key=f"row_count_{table_short}", value=len(df))


def update_watermark(**ctx) -> None:
    new_watermark = ctx["data_interval_end"].isoformat()
    Variable.set(WATERMARK_VAR, new_watermark)
    logger.info("Watermark updated to %s", new_watermark)


with DAG(
    dag_id="dag_incremental_hl7_ingestion",
    description="Incremental HL7/FHIR healthcare data ingestion to ADLS Gen2 Bronze",
    default_args=default_args,
    schedule="0 6-22 * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "ingestion", "bronze", "incremental"],
) as dag:

    start = EmptyOperator(task_id="start")

    task_get_watermark = PythonOperator(
        task_id="get_watermark",
        python_callable=get_watermark,
    )

    task_check_records = BranchPythonOperator(
        task_id="check_new_records",
        python_callable=check_new_records,
    )

    skip = EmptyOperator(task_id="skip_no_new_data")

    with TaskGroup("ingest_tables") as ingest_group:
        ingest_tasks = [
            PythonOperator(
                task_id=f"ingest_{t['name'].split('.')[1].lower()}",
                python_callable=ingest_table,
                op_kwargs={"table": t},
            )
            for t in TABLES
        ]

    task_update_watermark = PythonOperator(
        task_id="update_watermark",
        python_callable=update_watermark,
        trigger_rule="all_success",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> task_get_watermark >> task_check_records >> [ingest_group, skip]
    ingest_group >> task_update_watermark >> end
    skip >> end
