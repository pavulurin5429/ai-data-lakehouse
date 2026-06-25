"""
Bronze Ingestion DAG — submits the PySpark Structured Streaming job.
Runs continuously; Airflow manages restart/retry on failure.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable

SPARK_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "{{ var.value.minio_access_key }}",
    "spark.hadoop.fs.s3a.secret.key": "{{ var.value.minio_secret_key }}",
    "spark.hadoop.fs.s3a.path.style.access": "true",
}

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

with DAG(
    dag_id="bronze_ingestion",
    description="Submit PySpark Structured Streaming: Kafka → Bronze Delta tables",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["bronze", "ingestion", "streaming"],
    max_active_runs=1,
) as dag:

    submit_bronze_streams = SparkSubmitOperator(
        task_id="submit_bronze_streams",
        application="/opt/bitnami/spark/jobs/consumers/bronze_writer.py",
        conn_id="spark_default",
        conf=SPARK_CONF,
        packages="io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        application_args=["--streams", "cms_claims", "financial_txn", "supply_telemetry"],
        verbose=True,
        name="bronze_delta_writer",
        executor_memory="2g",
        driver_memory="1g",
        num_executors=2,
    )

    submit_bronze_streams
