"""
Lineage Publish DAG — publishes Bronze→Silver→Gold column-level lineage to OpenMetadata.
Runs daily at 8 AM after Gold mart is built.
"""
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

log = logging.getLogger(__name__)

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


def publish_lineage(**context):
    import sys
    sys.path.insert(0, "/opt/airflow/catalog")
    from publish_lineage import publish_all_lineage
    result = publish_all_lineage()
    log.info(f"Lineage published: {result}")


def register_datasets(**context):
    import sys
    sys.path.insert(0, "/opt/airflow/catalog")
    from register_datasets import register_all
    result = register_all()
    log.info(f"Datasets registered: {result}")


def update_dq_scores(**context):
    """Post latest DQ scores from Great Expectations to OpenMetadata."""
    import sys
    sys.path.insert(0, "/opt/airflow/catalog")
    from register_datasets import update_quality_scores
    result = update_quality_scores()
    log.info(f"DQ scores updated: {result}")


with DAG(
    dag_id="lineage_publish",
    description="Publish column-level lineage + DQ scores to OpenMetadata catalog",
    schedule_interval="0 8 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["catalog", "lineage", "openmetadata"],
    max_active_runs=1,
) as dag:

    wait_gold = ExternalTaskSensor(
        task_id="wait_gold_mart",
        external_dag_id="gold_mart",
        external_task_id="generate_dbt_docs",
        timeout=3600,
        poke_interval=120,
        mode="reschedule",
    )

    register = PythonOperator(
        task_id="register_datasets",
        python_callable=register_datasets,
    )

    publish = PythonOperator(
        task_id="publish_lineage",
        python_callable=publish_lineage,
    )

    update_scores = PythonOperator(
        task_id="update_dq_scores",
        python_callable=update_dq_scores,
    )

    wait_gold >> register >> publish >> update_scores
