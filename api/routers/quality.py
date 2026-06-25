"""Data Quality endpoints — results, trends, on-demand runs."""
import os
import json
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from pydantic import BaseModel
from typing import Optional
from auth import get_current_user, User

router = APIRouter()

RESULTS_DIR = os.getenv("DQ_RESULTS_DIR", "/opt/airflow/quality/results")


class DQRunSummary(BaseModel):
    table_name: str
    run_id: str
    run_timestamp: str
    pass_pct: float
    passed: int
    failed: int
    status: str
    severity: Optional[str] = None
    issue_url: Optional[str] = None


class OnDemandRunRequest(BaseModel):
    table_name: str
    refresh_suite: bool = False


@router.get("/", response_model=list[DQRunSummary])
async def list_recent_results(limit: int = 20, current_user: User = Depends(get_current_user)):
    """List the most recent DQ run results across all accessible tables."""
    results = []
    if not os.path.exists(RESULTS_DIR):
        return results

    for fname in sorted(os.listdir(RESULTS_DIR), reverse=True)[:limit]:
        if not fname.endswith(".json"):
            continue
        with open(os.path.join(RESULTS_DIR, fname)) as f:
            data = json.load(f)
            # Row-level security check
            if "admin" not in current_user.roles:
                domain = data.get("domain", "")
                if domain not in current_user.allowed_domains:
                    continue
            results.append(DQRunSummary(**data))

    return results


@router.get("/{table_name}/latest")
async def get_latest_result(table_name: str, current_user: User = Depends(get_current_user)):
    """Get the most recent DQ result for a specific table."""
    result_file = os.path.join(RESULTS_DIR, f"{table_name}_latest.json")
    if not os.path.exists(result_file):
        raise HTTPException(status_code=404, detail=f"No DQ results found for {table_name}")
    with open(result_file) as f:
        return json.load(f)


@router.get("/{table_name}/trend")
async def get_trend(table_name: str, days: int = 7, current_user: User = Depends(get_current_user)):
    """Return DQ pass% trend over the last N days."""
    trend_file = os.path.join(RESULTS_DIR, f"{table_name}_trend.json")
    if not os.path.exists(trend_file):
        return []
    with open(trend_file) as f:
        data = json.load(f)
    return data[-days:]


@router.post("/run", status_code=202)
async def trigger_dq_run(
    request: OnDemandRunRequest,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user),
):
    """Trigger an on-demand DQ run for a table (runs in background)."""
    if "admin" not in current_user.roles:
        raise HTTPException(status_code=403, detail="Only admins can trigger manual DQ runs")

    def _run():
        import sys
        sys.path.insert(0, "/opt/airflow/quality")
        from orchestrator import run_full_dq_pipeline
        result = run_full_dq_pipeline(request.table_name)
        # Save result
        os.makedirs(RESULTS_DIR, exist_ok=True)
        with open(os.path.join(RESULTS_DIR, f"{request.table_name}_latest.json"), "w") as f:
            json.dump(result, f, indent=2)

    background_tasks.add_task(_run)
    return {"message": f"DQ run triggered for {request.table_name}", "status": "accepted"}


@router.get("/anomalies/recent")
async def get_recent_anomalies(limit: int = 50, current_user: User = Depends(get_current_user)):
    """Return the most recent DQ anomalies with LLM root cause summaries."""
    anomaly_file = os.path.join(RESULTS_DIR, "anomaly_log.json")
    if not os.path.exists(anomaly_file):
        return []
    with open(anomaly_file) as f:
        anomalies = json.load(f)

    if "admin" not in current_user.roles:
        anomalies = [a for a in anomalies if a.get("domain") in current_user.allowed_domains]

    return anomalies[-limit:]
