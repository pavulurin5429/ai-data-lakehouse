"""Lineage graph endpoints — Bronze→Silver→Gold column-level lineage."""
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from typing import Optional
from auth import get_current_user, User

router = APIRouter()

# Static lineage graph — in production, pulled from OpenMetadata API
LINEAGE_GRAPH = {
    "cms_claims": {
        "upstream": [],
        "downstream": ["claims_cleaned"],
        "layer": "bronze",
        "domain": "cms",
    },
    "claims_cleaned": {
        "upstream": ["cms_claims"],
        "downstream": ["claims_scd2"],
        "layer": "silver",
        "domain": "cms",
        "column_mappings": {
            "claim_id": ["cms_claims.claim_id"],
            "member_id": ["cms_claims.member_id"],
            "billed_amount": ["cms_claims.billed_amount"],
            "paid_amount": ["cms_claims.paid_amount"],
        },
    },
    "claims_scd2": {
        "upstream": ["claims_cleaned"],
        "downstream": [],
        "layer": "gold",
        "domain": "cms",
        "column_mappings": {
            "claim_id": ["claims_cleaned.claim_id"],
            "valid_from": ["claims_cleaned._transformed_at"],
            "is_current": ["derived"],
        },
    },
    "financial_txn": {
        "upstream": [],
        "downstream": ["transactions_normalized"],
        "layer": "bronze",
        "domain": "financial",
    },
    "transactions_normalized": {
        "upstream": ["financial_txn"],
        "downstream": ["financial_mart"],
        "layer": "silver",
        "domain": "financial",
    },
    "financial_mart": {
        "upstream": ["transactions_normalized"],
        "downstream": [],
        "layer": "gold",
        "domain": "financial",
    },
    "supply_telemetry": {
        "upstream": [],
        "downstream": ["supply_chain_cleaned"],
        "layer": "bronze",
        "domain": "supply_chain",
    },
    "supply_chain_cleaned": {
        "upstream": ["supply_telemetry"],
        "downstream": ["supply_chain_kpis"],
        "layer": "silver",
        "domain": "supply_chain",
    },
    "supply_chain_kpis": {
        "upstream": ["supply_chain_cleaned"],
        "downstream": [],
        "layer": "gold",
        "domain": "supply_chain",
    },
}


@router.get("/{table_name}")
async def get_lineage(
    table_name: str,
    depth: int = 3,
    current_user: User = Depends(get_current_user),
):
    """Return the lineage graph for a table (up to `depth` hops in each direction)."""
    if table_name not in LINEAGE_GRAPH:
        raise HTTPException(status_code=404, detail=f"Table {table_name} not found in lineage graph")

    node = LINEAGE_GRAPH[table_name]

    if "admin" not in current_user.roles:
        if node["domain"] not in current_user.allowed_domains:
            raise HTTPException(status_code=403, detail="Access denied to this table's domain")

    def expand(name: str, direction: str, hops: int) -> list:
        if hops == 0 or name not in LINEAGE_GRAPH:
            return []
        neighbors = LINEAGE_GRAPH[name].get(direction, [])
        result = []
        for n in neighbors:
            result.append({
                "name": n,
                "layer": LINEAGE_GRAPH.get(n, {}).get("layer"),
                "domain": LINEAGE_GRAPH.get(n, {}).get("domain"),
                "column_mappings": LINEAGE_GRAPH.get(n, {}).get("column_mappings", {}),
                direction: expand(n, direction, hops - 1),
            })
        return result

    return {
        "table": table_name,
        "layer": node["layer"],
        "domain": node["domain"],
        "upstream": expand(table_name, "upstream", depth),
        "downstream": expand(table_name, "downstream", depth),
        "column_mappings": node.get("column_mappings", {}),
    }


@router.get("/")
async def full_lineage_graph(current_user: User = Depends(get_current_user)):
    """Return the complete lineage graph as nodes+edges for visualization."""
    nodes = []
    edges = []

    for name, info in LINEAGE_GRAPH.items():
        if "admin" not in current_user.roles:
            if info["domain"] not in current_user.allowed_domains:
                continue
        nodes.append({"id": name, "layer": info["layer"], "domain": info["domain"]})
        for upstream in info.get("upstream", []):
            edges.append({"source": upstream, "target": name})

    return {"nodes": nodes, "edges": edges}
