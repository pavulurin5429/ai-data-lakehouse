"""Dataset discovery and profile endpoints."""
import os
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from typing import Optional
from auth import get_current_user, User

router = APIRouter()

OPENMETADATA_URL = os.getenv("OPENMETADATA_URL", "http://openmetadata-server:8585/api/v1")


class DatasetSummary(BaseModel):
    name: str
    domain: str
    layer: str
    row_count: Optional[int]
    last_updated: Optional[str]
    dq_pass_pct: Optional[float]
    dq_status: Optional[str]
    schema_fingerprint: Optional[str]


@router.get("/", response_model=list[DatasetSummary])
async def list_datasets(current_user: User = Depends(get_current_user)):
    """List all datasets visible to the current user (filtered by allowed_domains)."""
    import httpx

    all_datasets = [
        {"name": "cms_claims", "domain": "cms", "layer": "bronze"},
        {"name": "claims_cleaned", "domain": "cms", "layer": "silver"},
        {"name": "claims_scd2", "domain": "cms", "layer": "gold"},
        {"name": "financial_txn", "domain": "financial", "layer": "bronze"},
        {"name": "transactions_normalized", "domain": "financial", "layer": "silver"},
        {"name": "financial_mart", "domain": "financial", "layer": "gold"},
        {"name": "supply_telemetry", "domain": "supply_chain", "layer": "bronze"},
        {"name": "supply_chain_cleaned", "domain": "supply_chain", "layer": "silver"},
        {"name": "supply_chain_kpis", "domain": "supply_chain", "layer": "gold"},
    ]

    # Row-level security: filter to allowed domains
    if "admin" not in current_user.roles:
        all_datasets = [d for d in all_datasets if d["domain"] in current_user.allowed_domains]

    results = []
    for ds in all_datasets:
        results.append(DatasetSummary(
            name=ds["name"],
            domain=ds["domain"],
            layer=ds["layer"],
            row_count=None,
            last_updated=None,
            dq_pass_pct=None,
            dq_status="UNKNOWN",
            schema_fingerprint=None,
        ))
    return results


@router.get("/{name}/profile")
async def get_profile(name: str, current_user: User = Depends(get_current_user)):
    """Return the latest statistical profile for a dataset."""
    profile_path = f"/opt/airflow/quality/profiles/{name}_profile.json"
    import json, os
    if not os.path.exists(profile_path):
        raise HTTPException(status_code=404, detail=f"Profile not found for {name}. Run DQ pipeline first.")
    with open(profile_path) as f:
        return json.load(f)


@router.get("/{name}/sample")
async def get_sample(name: str, rows: int = 10, current_user: User = Depends(get_current_user)):
    """Return a sample of rows from a dataset."""
    import os, sys
    sys.path.insert(0, "/opt/airflow/quality")

    table_paths = {
        "cms_claims": "s3a://bronze/cms_claims",
        "claims_cleaned": "s3a://silver/cms_claims",
        "financial_txn": "s3a://bronze/financial_txn",
        "supply_telemetry": "s3a://bronze/supply_telemetry",
    }
    path = table_paths.get(name)
    if not path:
        raise HTTPException(status_code=404, detail=f"Dataset {name} not found")

    from profiler import load_table_as_df
    try:
        df = load_table_as_df(path)
        return df.head(min(rows, 100)).fillna("").to_dict(orient="records")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
