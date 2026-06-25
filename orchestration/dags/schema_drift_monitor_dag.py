"""
Schema Drift Monitor DAG — runs every 30 minutes.
Compares current Delta table schema fingerprint against last known good.
Triggers DQ re-profiling if drift is detected.
"""
import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.models import Variable

log = logging.getLogger(__name__)

TABLES_TO_MONITOR = {
    "cms_claims": "s3a://bronze/cms_claims",
    "financial_txn": "s3a://bronze/financial_txn",
    "supply_telemetry": "s3a://bronze/supply_telemetry",
}

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_schema_drift(table_name: str, table_path: str, **context):
    """Compare current schema fingerprint to stored baseline."""
    import sys
    import hashlib
    sys.path.insert(0, "/opt/airflow/quality")

    try:
        from deltalake import DeltaTable
        import os
        storage_options = {
            "endpoint_url": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            "aws_access_key_id": os.getenv("MINIO_ACCESS_KEY", "lakehouse_admin"),
            "aws_secret_access_key": os.getenv("MINIO_SECRET_KEY", "LakehouseSecret123!"),
            "allow_http": "true",
        }
        dt = DeltaTable(table_path, storage_options=storage_options)
        schema_str = str(dt.schema().to_arrow())
        current_fingerprint = hashlib.md5(schema_str.encode()).hexdigest()[:12]
    except Exception as e:
        log.warning(f"Could not read {table_name}: {e}")
        return {"drift": False, "table": table_name}

    var_key = f"schema_fingerprint_{table_name}"
    stored = Variable.get(var_key, default_var=None)

    if stored is None:
        Variable.set(var_key, current_fingerprint)
        log.info(f"{table_name}: baseline fingerprint set to {current_fingerprint}")
        return {"drift": False, "table": table_name, "fingerprint": current_fingerprint}

    if stored != current_fingerprint:
        log.warning(f"SCHEMA DRIFT detected: {table_name} | {stored} → {current_fingerprint}")
        Variable.set(var_key, current_fingerprint)
        context["ti"].xcom_push(key=f"drift_{table_name}", value=True)
        return {"drift": True, "table": table_name, "old": stored, "new": current_fingerprint}

    return {"drift": False, "table": table_name}


def evaluate_drift(**context):
    ti = context["ti"]
    drifted = []
    for table in TABLES_TO_MONITOR:
        result = ti.xcom_pull(task_ids=f"check_{table}")
        if result and result.get("drift"):
            drifted.append(table)

    context["ti"].xcom_push(key="drifted_tables", value=drifted)
    if drifted:
        log.warning(f"Schema drift detected in: {drifted}")
        return "trigger_dq_rerun"
    return "no_drift"


with DAG(
    dag_id="schema_drift_monitor",
    description="Every 30min: compare Delta schema fingerprints, trigger DQ re-run on drift",
    schedule_interval="*/30 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["monitoring", "schema", "drift"],
    max_active_runs=1,
) as dag:

    drift_checks = []
    for table_name, table_path in TABLES_TO_MONITOR.items():
        t = PythonOperator(
            task_id=f"check_{table_name}",
            python_callable=check_schema_drift,
            op_kwargs={"table_name": table_name, "table_path": table_path},
        )
        drift_checks.append(t)

    evaluate = BranchPythonOperator(
        task_id="evaluate_drift",
        python_callable=evaluate_drift,
    )

    trigger_dq = TriggerDagRunOperator(
        task_id="trigger_dq_rerun",
        trigger_dag_id="dq_orchestrator",
        wait_for_completion=False,
    )

    no_drift = EmptyOperator(task_id="no_drift")

    drift_checks >> evaluate >> [trigger_dq, no_drift]
