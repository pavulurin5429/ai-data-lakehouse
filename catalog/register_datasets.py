"""
Register all Delta Lake tables into OpenMetadata catalog.
Publishes schema, ownership, tags, and DQ scores.
"""
import os
import json
import logging
import requests
from datetime import datetime

log = logging.getLogger(__name__)

OM_URL = os.getenv("OPENMETADATA_URL", "http://openmetadata-server:8585/api/v1")
OM_TOKEN = os.getenv("OPENMETADATA_TOKEN", "")  # JWT from OM admin

HEADERS = {
    "Content-Type": "application/json",
    "Authorization": f"Bearer {OM_TOKEN}" if OM_TOKEN else "",
}

DATASETS = [
    {
        "name": "cms_claims", "displayName": "CMS Claims (Bronze)",
        "description": "Raw CMS CCLF healthcare claims — append-only",
        "service": "lakehouse_minio", "database": "bronze", "schema": "public",
        "owner": "data-eng", "domain": "Healthcare",
        "tags": ["PII", "HIPAA", "Bronze"],
        "layer": "bronze",
    },
    {
        "name": "claims_cleaned", "displayName": "Claims Cleaned (Silver)",
        "description": "Deduplicated, typed CMS claims",
        "service": "lakehouse_minio", "database": "silver", "schema": "public",
        "owner": "data-eng", "domain": "Healthcare",
        "tags": ["healthcare", "Silver"],
        "layer": "silver",
    },
    {
        "name": "claims_scd2", "displayName": "Claims SCD2 (Gold)",
        "description": "Full claim history with SCD Type 2",
        "service": "lakehouse_minio", "database": "gold", "schema": "public",
        "owner": "analytics", "domain": "Healthcare",
        "tags": ["healthcare", "SCD2", "Gold"],
        "layer": "gold",
    },
    {
        "name": "financial_txn", "displayName": "Financial Transactions (Bronze)",
        "description": "Raw financial transaction events",
        "service": "lakehouse_minio", "database": "bronze", "schema": "public",
        "owner": "fintech-team", "domain": "Finance",
        "tags": ["PCI-DSS", "Bronze"],
        "layer": "bronze",
    },
    {
        "name": "financial_mart", "displayName": "Financial Mart (Gold)",
        "description": "Daily spending aggregates by account and merchant category",
        "service": "lakehouse_minio", "database": "gold", "schema": "public",
        "owner": "analytics", "domain": "Finance",
        "tags": ["financial", "Gold"],
        "layer": "gold",
    },
    {
        "name": "supply_telemetry", "displayName": "Supply Telemetry (Bronze)",
        "description": "IoT sensor readings from warehouses and fleet",
        "service": "lakehouse_minio", "database": "bronze", "schema": "public",
        "owner": "iot-team", "domain": "SupplyChain",
        "tags": ["IoT", "Bronze"],
        "layer": "bronze",
    },
    {
        "name": "supply_chain_kpis", "displayName": "Supply Chain KPIs (Gold)",
        "description": "Hourly device health metrics with anomaly rates",
        "service": "lakehouse_minio", "database": "gold", "schema": "public",
        "owner": "analytics", "domain": "SupplyChain",
        "tags": ["supply-chain", "Gold"],
        "layer": "gold",
    },
]


def register_table(dataset: dict) -> bool:
    payload = {
        "name": dataset["name"],
        "displayName": dataset["displayName"],
        "description": dataset["description"],
        "tableType": "Regular",
        "database": {
            "type": "database",
            "fullyQualifiedName": f"{dataset['service']}.{dataset['database']}",
        },
        "tags": [{"tagFQN": f"Lakehouse.{t}"} for t in dataset["tags"]],
    }
    try:
        resp = requests.put(f"{OM_URL}/tables", json=payload, headers=HEADERS, timeout=10)
        if resp.status_code in (200, 201):
            log.info(f"Registered: {dataset['name']}")
            return True
        log.warning(f"Failed to register {dataset['name']}: {resp.status_code} {resp.text[:200]}")
        return False
    except Exception as e:
        log.error(f"Error registering {dataset['name']}: {e}")
        return False


def update_quality_scores() -> dict:
    """Read DQ results from disk and post scores to OpenMetadata."""
    results_dir = os.getenv("DQ_RESULTS_DIR", "/opt/airflow/quality/results")
    updated = 0

    for ds in DATASETS:
        result_file = os.path.join(results_dir, f"{ds['name']}_latest.json")
        if not os.path.exists(result_file):
            continue
        with open(result_file) as f:
            dq = json.load(f)

        payload = {
            "timestamp": int(datetime.utcnow().timestamp() * 1000),
            "testResultSummary": [
                {
                    "testCaseName": "overall_pass_rate",
                    "status": "Success" if dq.get("status") == "PASS" else "Failed",
                    "testResultValue": [{"value": str(dq.get("pass_pct", 0)), "name": "pass_pct"}],
                }
            ],
        }
        try:
            fqn = f"{ds['service']}.{ds['database']}.{ds['schema']}.{ds['name']}"
            resp = requests.put(
                f"{OM_URL}/tables/{fqn}/tableProfile",
                json=payload, headers=HEADERS, timeout=10,
            )
            if resp.status_code in (200, 201):
                updated += 1
        except Exception as e:
            log.warning(f"Could not update DQ score for {ds['name']}: {e}")

    return {"updated": updated, "total": len(DATASETS)}


def register_all() -> dict:
    results = {"registered": 0, "failed": 0}
    for ds in DATASETS:
        if register_table(ds):
            results["registered"] += 1
        else:
            results["failed"] += 1
    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(register_all(), indent=2))
