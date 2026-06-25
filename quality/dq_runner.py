"""
Great Expectations DQ Runner.
Loads a suite from disk, runs it against a Delta table, returns structured results.
"""
import os
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional
import pandas as pd

log = logging.getLogger(__name__)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "lakehouse_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "LakehouseSecret123!")
GE_ROOT = os.getenv("GE_ROOT", "/opt/airflow/quality/great_expectations")

STORAGE_OPTIONS = {
    "endpoint_url": MINIO_ENDPOINT,
    "aws_access_key_id": MINIO_ACCESS_KEY,
    "aws_secret_access_key": MINIO_SECRET_KEY,
    "region_name": "us-east-1",
    "allow_http": "true",
}


@dataclass
class DQResult:
    table_name: str
    suite_name: str
    run_id: str
    run_timestamp: str
    total_expectations: int
    passed: int
    failed: int
    pass_pct: float
    status: str                       # "PASS" | "WARN" | "FAIL"
    failed_expectations: list = field(default_factory=list)
    statistics: dict = field(default_factory=dict)


def load_table_as_df(table_path: str, partition_filter: Optional[str] = None) -> pd.DataFrame:
    """Load a Delta table (latest partition if filter provided)."""
    from deltalake import DeltaTable
    try:
        dt = DeltaTable(table_path, storage_options=STORAGE_OPTIONS)
        if partition_filter:
            df = dt.to_pandas(partitions=partition_filter)
        else:
            df = dt.to_pandas()
        log.info(f"Loaded {len(df)} rows from {table_path}")
        return df
    except Exception as e:
        log.error(f"Failed to load {table_path}: {e}")
        raise


def run_suite(
    table_path: str,
    table_name: str,
    suite_path: str,
    pass_threshold_pct: float = 90.0,
) -> DQResult:
    """Run a GE suite against a table and return structured results."""
    import uuid
    import great_expectations as gx

    run_id = str(uuid.uuid4())[:8]
    run_timestamp = datetime.utcnow().isoformat()

    with open(suite_path) as f:
        suite_doc = json.load(f)

    df = load_table_as_df(table_path)

    context = gx.get_context(context_root_dir=GE_ROOT)
    datasource = context.sources.add_or_update_pandas(name="runtime_source")
    asset = datasource.add_dataframe_asset(name=f"{table_name}_asset")
    batch_request = asset.build_batch_request(dataframe=df)

    suite_name = suite_doc["expectation_suite_name"]
    try:
        context.suites.delete(suite_name)
    except Exception:
        pass

    suite = context.add_expectation_suite(expectation_suite_name=suite_name)
    for exp in suite_doc["expectations"]:
        suite.add_expectation(
            gx.core.ExpectationConfiguration(
                expectation_type=exp["expectation_type"],
                kwargs=exp.get("kwargs", {}),
                meta=exp.get("meta", {}),
            )
        )
    context.save_expectation_suite(suite)

    checkpoint = context.add_or_update_checkpoint(
        name=f"{table_name}_checkpoint",
        validations=[{"batch_request": batch_request, "expectation_suite_name": suite_name}],
    )
    result = checkpoint.run(run_name=run_id)

    # Parse results
    vr = list(result.run_results.values())[0]["validation_result"]
    total = len(vr.results)
    passed = sum(1 for r in vr.results if r.success)
    failed = total - passed
    pass_pct = round(passed / max(total, 1) * 100, 2)

    failed_details = []
    for r in vr.results:
        if not r.success:
            failed_details.append({
                "expectation_type": r.expectation_config.expectation_type,
                "kwargs": r.expectation_config.kwargs,
                "result": r.result,
                "exception_info": r.exception_info,
            })

    if pass_pct >= pass_threshold_pct:
        status = "PASS"
    elif pass_pct >= 70.0:
        status = "WARN"
    else:
        status = "FAIL"

    return DQResult(
        table_name=table_name,
        suite_name=suite_name,
        run_id=run_id,
        run_timestamp=run_timestamp,
        total_expectations=total,
        passed=passed,
        failed=failed,
        pass_pct=pass_pct,
        status=status,
        failed_expectations=failed_details,
        statistics=dict(vr.statistics),
    )
