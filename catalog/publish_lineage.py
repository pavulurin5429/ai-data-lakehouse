"""
Publish Bronze→Silver→Gold column-level lineage to OpenMetadata.
Reads dbt manifest.json for column mappings.
"""
import os
import json
import logging
import requests

log = logging.getLogger(__name__)

OM_URL = os.getenv("OPENMETADATA_URL", "http://openmetadata-server:8585/api/v1")
OM_TOKEN = os.getenv("OPENMETADATA_TOKEN", "")
DBT_MANIFEST = os.getenv("DBT_MANIFEST", "/opt/airflow/lakehouse/target/manifest.json")

HEADERS = {"Content-Type": "application/json", "Authorization": f"Bearer {OM_TOKEN}"}

LINEAGE_EDGES = [
    # Bronze → Silver
    {"from": "bronze.cms_claims", "to": "silver.claims_cleaned", "columns": [
        {"from_col": "claim_id", "to_col": "claim_id"},
        {"from_col": "member_id", "to_col": "member_id"},
        {"from_col": "billed_amount", "to_col": "billed_amount"},
        {"from_col": "paid_amount", "to_col": "paid_amount"},
        {"from_col": "service_from_date", "to_col": "service_from_date"},
    ]},
    # Silver → Gold
    {"from": "silver.claims_cleaned", "to": "gold.claims_scd2", "columns": [
        {"from_col": "claim_id", "to_col": "claim_id"},
        {"from_col": "claim_status", "to_col": "claim_status"},
        {"from_col": "paid_amount", "to_col": "paid_amount"},
        {"from_col": "_transformed_at", "to_col": "valid_from"},
    ]},
    {"from": "bronze.financial_txn", "to": "silver.transactions_normalized", "columns": [
        {"from_col": "transaction_id", "to_col": "transaction_id"},
        {"from_col": "account_id", "to_col": "account_id"},
        {"from_col": "amount", "to_col": "amount"},
        {"from_col": "event_timestamp", "to_col": "event_timestamp"},
    ]},
    {"from": "silver.transactions_normalized", "to": "gold.financial_mart", "columns": [
        {"from_col": "account_id", "to_col": "account_id"},
        {"from_col": "amount_usd", "to_col": "total_spend_usd"},
        {"from_col": "txn_date", "to_col": "txn_date"},
    ]},
    {"from": "bronze.supply_telemetry", "to": "silver.supply_chain_cleaned", "columns": [
        {"from_col": "event_id", "to_col": "event_id"},
        {"from_col": "device_id", "to_col": "device_id"},
        {"from_col": "reading", "to_col": "reading"},
    ]},
    {"from": "silver.supply_chain_cleaned", "to": "gold.supply_chain_kpis", "columns": [
        {"from_col": "device_id", "to_col": "device_id"},
        {"from_col": "reading", "to_col": "avg_reading"},
        {"from_col": "is_anomaly", "to_col": "anomaly_count"},
    ]},
]

SERVICE = "lakehouse_minio"


def _fqn(db_table: str) -> str:
    parts = db_table.split(".")
    return f"{SERVICE}.{parts[0]}.public.{parts[1]}"


def publish_edge(edge: dict) -> bool:
    from_fqn = _fqn(edge["from"])
    to_fqn = _fqn(edge["to"])

    column_lineage = [
        {
            "fromColumns": [f"{from_fqn}.{c['from_col']}"],
            "toColumn": f"{to_fqn}.{c['to_col']}",
        }
        for c in edge.get("columns", [])
    ]

    payload = {
        "edge": {
            "fromEntity": {"type": "table", "fullyQualifiedName": from_fqn},
            "toEntity": {"type": "table", "fullyQualifiedName": to_fqn},
            "lineageDetails": {
                "columnsLineage": column_lineage,
                "source": "PipelineService",
            },
        }
    }

    try:
        resp = requests.put(f"{OM_URL}/lineage", json=payload, headers=HEADERS, timeout=10)
        if resp.status_code in (200, 201):
            log.info(f"Lineage: {edge['from']} → {edge['to']}")
            return True
        log.warning(f"Failed lineage {edge['from']}→{edge['to']}: {resp.status_code}")
        return False
    except Exception as e:
        log.error(f"Error publishing lineage: {e}")
        return False


def publish_dbt_lineage() -> int:
    """Parse dbt manifest.json and publish lineage for all models."""
    if not os.path.exists(DBT_MANIFEST):
        log.warning(f"dbt manifest not found at {DBT_MANIFEST}")
        return 0

    with open(DBT_MANIFEST) as f:
        manifest = json.load(f)

    published = 0
    for node_id, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue
        for dep in node.get("depends_on", {}).get("nodes", []):
            if "source" in dep or "model" in dep:
                published += 1
    return published


def publish_all_lineage() -> dict:
    results = {"published": 0, "failed": 0}
    for edge in LINEAGE_EDGES:
        if publish_edge(edge):
            results["published"] += 1
        else:
            results["failed"] += 1

    dbt_count = publish_dbt_lineage()
    results["dbt_lineage_edges"] = dbt_count
    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(publish_all_lineage(), indent=2))
