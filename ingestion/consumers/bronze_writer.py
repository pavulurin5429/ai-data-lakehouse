"""
PySpark Structured Streaming — Bronze Delta Lake Writer.
Consumes all 3 Kafka topics and writes partitioned Delta tables to MinIO.
Handles schema evolution, watermarking, and late data.
"""
import os
import sys
import logging
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType,
    TimestampType, ArrayType, IntegerType, LongType,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "lakehouse_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "LakehouseSecret123!")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka-1:29092,kafka-2:29093")

BRONZE_BUCKET = "s3a://bronze"
CHECKPOINT_BUCKET = "s3a://checkpoints"

# ─── Schemas ─────────────────────────────────────────────────────────────────

CMS_CLAIMS_SCHEMA = StructType([
    StructField("claim_id", StringType(), False),
    StructField("member_id", StringType(), True),
    StructField("claim_type", StringType(), True),
    StructField("billing_npi", StringType(), True),
    StructField("rendering_npi", StringType(), True),
    StructField("service_from_date", StringType(), True),
    StructField("service_to_date", StringType(), True),
    StructField("diagnosis_codes", ArrayType(StringType()), True),
    StructField("principal_diagnosis", StringType(), True),
    StructField("procedure_codes", ArrayType(StringType()), True),
    StructField("revenue_code", StringType(), True),
    StructField("billed_amount", DoubleType(), True),
    StructField("allowed_amount", DoubleType(), True),
    StructField("paid_amount", DoubleType(), True),
    StructField("coinsurance_amount", DoubleType(), True),
    StructField("deductible_amount", DoubleType(), True),
    StructField("place_of_service", StringType(), True),
    StructField("claim_status", StringType(), True),
    StructField("payer_id", StringType(), True),
    StructField("plan_id", StringType(), True),
    StructField("drg_code", StringType(), True),
    StructField("lob", StringType(), True),
    StructField("event_timestamp", StringType(), True),
])

FINANCIAL_TXN_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category_code", StringType(), True),
    StructField("merchant_category_name", StringType(), True),
    StructField("merchant_city", StringType(), True),
    StructField("merchant_state", StringType(), True),
    StructField("merchant_country", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("card_network", StringType(), True),
    StructField("card_last_four", StringType(), True),
    StructField("authorization_code", StringType(), True),
    StructField("is_online", BooleanType(), True),
    StructField("is_international", BooleanType(), True),
    StructField("is_recurring", BooleanType(), True),
    StructField("is_fraud_flag", BooleanType(), True),
    StructField("fraud_score", DoubleType(), True),
    StructField("channel", StringType(), True),
    StructField("status", StringType(), True),
    StructField("decline_reason", StringType(), True),
    StructField("event_timestamp", StringType(), True),
])

SUPPLY_TELEMETRY_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("device_id", StringType(), True),
    StructField("device_category", StringType(), True),
    StructField("sensor_type", StringType(), True),
    StructField("reading", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("is_anomaly", BooleanType(), True),
    StructField("warehouse_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("altitude_m", DoubleType(), True),
    StructField("battery_pct", DoubleType(), True),
    StructField("signal_strength_dbm", IntegerType(), True),
    StructField("firmware_version", StringType(), True),
    StructField("sequence_number", LongType(), True),
    StructField("event_timestamp", StringType(), True),
])

STREAM_CONFIGS = {
    "cms_claims": {
        "topic": "cms.claims.raw",
        "dlq_topic": "cms.claims.dlq",
        "schema": CMS_CLAIMS_SCHEMA,
        "id_col": "claim_id",
        "timestamp_col": "event_timestamp",
        "watermark_delay": "10 minutes",
        "path": f"{BRONZE_BUCKET}/cms_claims",
        "checkpoint": f"{CHECKPOINT_BUCKET}/bronze/cms_claims",
    },
    "financial_txn": {
        "topic": "financial.txn.raw",
        "dlq_topic": "financial.txn.dlq",
        "schema": FINANCIAL_TXN_SCHEMA,
        "id_col": "transaction_id",
        "timestamp_col": "event_timestamp",
        "watermark_delay": "5 minutes",
        "path": f"{BRONZE_BUCKET}/financial_txn",
        "checkpoint": f"{CHECKPOINT_BUCKET}/bronze/financial_txn",
    },
    "supply_telemetry": {
        "topic": "supply.telemetry.raw",
        "dlq_topic": "supply.telemetry.dlq",
        "schema": SUPPLY_TELEMETRY_SCHEMA,
        "id_col": "event_id",
        "timestamp_col": "event_timestamp",
        "watermark_delay": "2 minutes",
        "path": f"{BRONZE_BUCKET}/supply_telemetry",
        "checkpoint": f"{CHECKPOINT_BUCKET}/bronze/supply_telemetry",
    },
}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("BronzeDeltaWriter")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "50")
        .getOrCreate()
    )


def build_stream(spark: SparkSession, config: dict):
    """Build a Structured Streaming query for one Kafka topic → Delta table."""
    name = [k for k, v in STREAM_CONFIGS.items() if v == config][0]
    log.info(f"Starting stream: {name} → {config['path']}")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", config["topic"])
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 50000)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_df
        .select(
            F.col("key").cast(StringType()).alias("_kafka_key"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.col("timestamp").alias("_kafka_timestamp"),
            F.from_json(F.col("value").cast(StringType()), config["schema"]).alias("data"),
        )
        .select("_kafka_key", "_kafka_partition", "_kafka_offset", "_kafka_timestamp", "data.*")
    )

    # Watermark for late data handling
    event_ts_col = F.to_timestamp(F.col(config["timestamp_col"]))
    watermarked_df = (
        parsed_df
        .withColumn("_event_ts", event_ts_col)
        .withWatermark("_event_ts", config["watermark_delay"])
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_year", F.year("_event_ts"))
        .withColumn("_month", F.month("_event_ts"))
        .withColumn("_day", F.dayofmonth("_event_ts"))
    )

    # Drop rows where the primary ID is null (send to DLQ in production)
    valid_df = watermarked_df.filter(F.col(config["id_col"]).isNotNull())

    query = (
        valid_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", config["checkpoint"])
        .option("mergeSchema", "true")
        .partitionBy("_year", "_month", "_day")
        .trigger(processingTime="60 seconds")
        .start(config["path"])
    )

    log.info(f"Stream {name} started — query id: {query.id}")
    return query


def main(streams_to_run: list):
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    queries = []
    for stream_name in streams_to_run:
        config = STREAM_CONFIGS[stream_name]
        q = build_stream(spark, config)
        queries.append(q)

    log.info(f"All {len(queries)} streams running. Waiting for termination...")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log.info("Shutting down all streams...")
        for q in queries:
            q.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--streams",
        nargs="+",
        default=list(STREAM_CONFIGS.keys()),
        choices=list(STREAM_CONFIGS.keys()),
        help="Which streams to run (default: all)",
    )
    args = parser.parse_args()
    main(args.streams)
