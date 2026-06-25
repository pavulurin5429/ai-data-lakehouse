"""
Gold Mart DAG — builds SCD2 + aggregated marts from Silver (daily at 2 AM).
Uses cross-domain sensors to wait for all Silver tables to be fresh.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from airflow.sensors.external_task import ExternalTaskSensor

DBT_DIR = "/opt/airflow/lakehouse"
DBT_PROFILES_DIR = "/opt/airflow/lakehouse"

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="gold_mart",
    description="dbt Core: Silver → Gold (SCD2 + aggregated marts) — daily",
    schedule_interval="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["gold", "dbt", "scd2", "mart"],
    max_active_runs=1,
) as dag:

    # Wait for Silver transforms from the same logical date
    with TaskGroup("wait_for_silver") as wait_silver:
        wait_claims = ExternalTaskSensor(
            task_id="wait_claims_silver",
            external_dag_id="silver_transform",
            external_task_id="dbt_test_silver",
            timeout=3600,
            poke_interval=60,
            mode="reschedule",
        )
        wait_txn = ExternalTaskSensor(
            task_id="wait_txn_silver",
            external_dag_id="silver_transform",
            external_task_id="dbt_test_silver",
            timeout=3600,
            poke_interval=60,
            mode="reschedule",
        )
        wait_supply = ExternalTaskSensor(
            task_id="wait_supply_silver",
            external_dag_id="silver_transform",
            external_task_id="dbt_test_silver",
            timeout=3600,
            poke_interval=60,
            mode="reschedule",
        )

    with TaskGroup("gold_models") as gold_group:
        claims_scd2 = BashOperator(
            task_id="claims_scd2",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select gold.claims_scd2 --target spark"
            ),
        )
        financial_mart = BashOperator(
            task_id="financial_mart",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select gold.financial_mart --target spark"
            ),
        )
        supply_kpis = BashOperator(
            task_id="supply_chain_kpis",
            bash_command=(
                f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} "
                "--select gold.supply_chain_kpis --target spark"
            ),
        )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:gold --target spark"
        ),
    )

    generate_docs = BashOperator(
        task_id="generate_dbt_docs",
        bash_command=f"cd {DBT_DIR} && dbt docs generate --profiles-dir {DBT_PROFILES_DIR} --target spark",
    )

    wait_silver >> gold_group >> dbt_test_gold >> generate_docs
