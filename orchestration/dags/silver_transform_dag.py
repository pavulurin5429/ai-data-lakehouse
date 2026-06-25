"""
Silver Transform DAG — runs dbt Core models for all 3 domains hourly.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

DBT_DIR = "/opt/airflow/lakehouse"
DBT_PROFILES_DIR = "/opt/airflow/lakehouse"

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

with DAG(
    dag_id="silver_transform",
    description="dbt Core: Bronze → Silver for all domains (hourly)",
    schedule_interval="0 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["silver", "dbt", "transform"],
    max_active_runs=1,
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && dbt deps --profiles-dir {DBT_PROFILES_DIR}",
    )

    with TaskGroup("silver_models") as silver_group:
        claims_silver = BashOperator(
            task_id="claims_cleaned",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select silver.claims_cleaned --target spark"
            ),
        )
        txn_silver = BashOperator(
            task_id="transactions_normalized",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select silver.transactions_normalized --target spark"
            ),
        )
        supply_silver = BashOperator(
            task_id="supply_chain_cleaned",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select silver.supply_chain_cleaned --target spark"
            ),
        )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:silver --target spark"
        ),
    )

    dbt_deps >> silver_group >> dbt_test_silver
