"""
DQ Orchestrator DAG — runs the LLM-powered DQ pipeline for all tables daily at 6 AM.
Waits for Gold mart completion, then auto-profiles + GE checks + root cause + GitHub Issues.
"""
from datetime import datetime, timedelta
import json
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

log = logging.getLogger(__name__)

TABLES = ["cms_claims", "financial_txn", "supply_telemetry", "claims_scd2", "financial_mart"]

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_dq_for_table(table_name: str, **context):
    """Run full DQ pipeline for a single table."""
    import sys
    sys.path.insert(0, "/opt/airflow/quality")
    from orchestrator import run_full_dq_pipeline

    result = run_full_dq_pipeline(table_name)
    log.info(f"DQ result for {table_name}: {result}")

    # Push result to XCom for downstream tasks
    context["ti"].xcom_push(key=f"dq_{table_name}", value=result)
    return result


def check_overall_health(**context):
    """Aggregate all DQ results and decide if a summary report should be sent."""
    ti = context["ti"]
    results = {}
    for table in TABLES:
        r = ti.xcom_pull(key=f"dq_{table}")
        if r:
            results[table] = r

    failed = [t for t, r in results.items() if r.get("status") in ("FAIL", "ERROR")]
    warned = [t for t, r in results.items() if r.get("status") == "WARN"]

    summary = {
        "run_date": context["ds"],
        "total_tables": len(results),
        "passed": len([r for r in results.values() if r.get("status") == "PASS"]),
        "warned": len(warned),
        "failed": len(failed),
        "details": results,
    }
    log.info(f"DQ Summary: {json.dumps(summary, indent=2)}")
    context["ti"].xcom_push(key="dq_summary", value=summary)

    if failed:
        return "send_failure_alert"
    return "send_success_report"


def send_failure_alert(**context):
    ti = context["ti"]
    summary = ti.xcom_pull(key="dq_summary")
    failed_tables = [t for t, r in summary["details"].items() if r.get("status") in ("FAIL", "ERROR")]

    import urllib.request
    webhook = Variable.get("slack_webhook_url", default_var="")
    if not webhook:
        log.info("No Slack webhook — skipping alert")
        return

    text = (
        f":x: *DQ Alert — {summary['run_date']}*\n"
        f"Failed: {', '.join(failed_tables)}\n"
        f"Warned: {summary['warned']} tables\n"
        f"Passed: {summary['passed']}/{summary['total_tables']}\n"
        "Issues auto-filed on GitHub."
    )
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(webhook, data=payload, headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=5)


def send_success_report(**context):
    ti = context["ti"]
    summary = ti.xcom_pull(key="dq_summary")
    log.info(f"All tables passed DQ: {summary['passed']}/{summary['total_tables']}")


with DAG(
    dag_id="dq_orchestrator",
    description="LLM-powered DQ: auto-profile → GE suite → checks → root cause → GitHub Issues",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["dq", "llm", "quality", "autonomous"],
    max_active_runs=1,
) as dag:

    wait_gold = ExternalTaskSensor(
        task_id="wait_gold_mart",
        external_dag_id="gold_mart",
        external_task_id="dbt_test_gold",
        timeout=7200,
        poke_interval=120,
        mode="reschedule",
    )

    with TaskGroup("run_dq_checks") as dq_group:
        dq_tasks = []
        for table in TABLES:
            t = PythonOperator(
                task_id=f"dq_{table}",
                python_callable=run_dq_for_table,
                op_kwargs={"table_name": table},
            )
            dq_tasks.append(t)

    aggregate = PythonOperator(
        task_id="aggregate_results",
        python_callable=check_overall_health,
    )

    branch = BranchPythonOperator(
        task_id="branch_alert",
        python_callable=check_overall_health,
        provide_context=True,
    )

    failure_alert = PythonOperator(
        task_id="send_failure_alert",
        python_callable=send_failure_alert,
    )

    success_report = PythonOperator(
        task_id="send_success_report",
        python_callable=send_success_report,
    )

    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")

    wait_gold >> dq_group >> branch >> [failure_alert, success_report] >> done
