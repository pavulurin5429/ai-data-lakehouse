"""
LLM-Powered Data Quality Orchestrator — the brain of the system.
LangChain ReAct agent with tools for profiling, GE generation, DQ running,
anomaly detection, and GitHub Issue filing. Runs autonomously without human intervention.
"""
import os
import json
import logging
from dataclasses import asdict
from typing import Optional
from langchain_community.llms import Ollama
from langchain.agents import AgentExecutor, create_react_agent
from langchain.tools import tool
from langchain import hub

from profiler import profile_table, profile_to_llm_context
from expectation_generator import generate_suite, save_suite
from dq_runner import run_suite, DQResult
from anomaly_detector import analyze
from ticket_filer import file_issue, send_slack_alert

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger(__name__)

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.1:8b")
GE_SUITES_DIR = os.getenv("GE_SUITES_DIR", "/opt/airflow/quality/great_expectations/expectations")

TABLES = {
    "cms_claims": {
        "path": "s3a://silver/cms_claims",
        "domain": "cms",
        "pass_threshold": 90.0,
    },
    "financial_txn": {
        "path": "s3a://silver/financial_txn",
        "domain": "financial",
        "pass_threshold": 92.0,
    },
    "supply_telemetry": {
        "path": "s3a://silver/supply_telemetry",
        "domain": "supply_chain",
        "pass_threshold": 85.0,
    },
    "claims_scd2": {
        "path": "s3a://gold/claims_scd2",
        "domain": "cms",
        "pass_threshold": 95.0,
    },
    "financial_mart": {
        "path": "s3a://gold/financial_mart",
        "domain": "financial",
        "pass_threshold": 95.0,
    },
}

# ─── LangChain Tools ──────────────────────────────────────────────────────────

@tool
def profile_dataset(table_name: str) -> str:
    """Profile a dataset by name. Returns statistical summary for DQ planning.
    Input: table name string (e.g. 'cms_claims', 'financial_txn', 'supply_telemetry')"""
    config = TABLES.get(table_name)
    if not config:
        return f"Unknown table: {table_name}. Available: {list(TABLES.keys())}"
    profile = profile_table(config["path"])
    return profile_to_llm_context(profile)


@tool
def generate_expectations_suite(table_name: str) -> str:
    """Generate a Great Expectations suite for a table using LLM analysis.
    Input: table name string"""
    config = TABLES.get(table_name)
    if not config:
        return f"Unknown table: {table_name}"

    profile = profile_table(config["path"])
    suite = generate_suite(profile, config["domain"])
    suite_path = save_suite(suite, table_name, GE_SUITES_DIR)
    return f"Generated {len(suite)} expectations. Suite saved to: {suite_path}"


@tool
def run_quality_checks(table_name: str) -> str:
    """Run Great Expectations DQ checks against a table. Returns pass/fail summary.
    Input: table name string"""
    config = TABLES.get(table_name)
    if not config:
        return f"Unknown table: {table_name}"

    suite_path = os.path.join(GE_SUITES_DIR, f"{table_name}_suite.json")
    if not os.path.exists(suite_path):
        return f"No suite found for {table_name}. Run generate_expectations_suite first."

    result = run_suite(
        table_path=config["path"],
        table_name=table_name,
        suite_path=suite_path,
        pass_threshold_pct=config["pass_threshold"],
    )
    return json.dumps(asdict(result), indent=2)


@tool
def analyze_anomaly(dq_result_json: str) -> str:
    """Perform LLM root cause analysis on DQ failures.
    Input: JSON string of DQResult (from run_quality_checks output)"""
    try:
        data = json.loads(dq_result_json)
        from dq_runner import DQResult
        result = DQResult(**data)
        config = TABLES.get(result.table_name, {})
        report = analyze(result, config.get("domain", "unknown"))
        return json.dumps(asdict(report), indent=2)
    except Exception as e:
        return f"Analysis failed: {e}"


@tool
def file_dq_issue(analysis_and_result_json: str) -> str:
    """File a GitHub Issue for a DQ failure with LLM root cause.
    Input: JSON string with keys 'dq_result' and 'anomaly_report'"""
    try:
        data = json.loads(analysis_and_result_json)
        from dq_runner import DQResult
        from anomaly_detector import AnomalyReport
        dq = DQResult(**data["dq_result"])
        report = AnomalyReport(**data["anomaly_report"])
        config = TABLES.get(dq.table_name, {})
        url = file_issue(dq, report, config.get("domain", "unknown"))
        send_slack_alert(report, url)
        return f"Issue filed: {url}" if url else "Issue filing skipped (no GITHUB_TOKEN)."
    except Exception as e:
        return f"Failed to file issue: {e}"


# ─── Simple orchestration (no ReAct agent needed for scheduled runs) ──────────

def run_full_dq_pipeline(table_name: str) -> dict:
    """
    End-to-end DQ pipeline for a single table:
    1. Profile → 2. Generate/refresh suite → 3. Run checks → 4. Analyze → 5. File issue
    """
    config = TABLES.get(table_name)
    if not config:
        raise ValueError(f"Unknown table: {table_name}")

    log.info(f"=== DQ Pipeline START: {table_name} ===")

    # 1. Profile
    profile = profile_table(config["path"])
    log.info(f"Profiled: {profile.row_count:,} rows, {profile.column_count} columns")

    # 2. Generate suite (always refresh — auto-adapts to schema drift)
    suite = generate_suite(profile, config["domain"])
    suite_path = save_suite(suite, table_name, GE_SUITES_DIR)
    log.info(f"Suite: {len(suite)} expectations")

    # 3. Run DQ checks
    dq_result = run_suite(
        table_path=config["path"],
        table_name=table_name,
        suite_path=suite_path,
        pass_threshold_pct=config["pass_threshold"],
    )
    log.info(f"DQ Result: {dq_result.status} ({dq_result.pass_pct}%)")

    # 4+5. Analyze and file if failed
    report = None
    issue_url = None
    if dq_result.status in ("FAIL", "WARN"):
        report = analyze(dq_result, config["domain"])
        issue_url = file_issue(dq_result, report, config["domain"])
        send_slack_alert(report, issue_url)

    log.info(f"=== DQ Pipeline END: {table_name} — {dq_result.status} ===")

    return {
        "table": table_name,
        "status": dq_result.status,
        "pass_pct": dq_result.pass_pct,
        "passed": dq_result.passed,
        "failed": dq_result.failed,
        "severity": report.severity if report else None,
        "root_cause": report.root_cause if report else None,
        "issue_url": issue_url,
    }


def run_all_tables():
    """Run DQ pipeline across all registered tables."""
    results = {}
    for table_name in TABLES:
        try:
            results[table_name] = run_full_dq_pipeline(table_name)
        except Exception as e:
            log.error(f"DQ pipeline failed for {table_name}: {e}")
            results[table_name] = {"status": "ERROR", "error": str(e)}
    return results


if __name__ == "__main__":
    import sys
    table = sys.argv[1] if len(sys.argv) > 1 else None
    if table:
        result = run_full_dq_pipeline(table)
    else:
        result = run_all_tables()
    print(json.dumps(result, indent=2))
