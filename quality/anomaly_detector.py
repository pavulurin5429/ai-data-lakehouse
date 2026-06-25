"""
LLM-powered Anomaly Root Cause Analyzer.
Given DQ failures + pipeline context, produces a human-readable root cause and severity.
"""
import os
import json
import logging
from dataclasses import dataclass
from langchain.prompts import PromptTemplate

from dq_runner import DQResult

log = logging.getLogger(__name__)

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.1:8b")


@dataclass
class AnomalyReport:
    table_name: str
    run_id: str
    severity: str          # P1 | P2 | P3
    root_cause: str
    recommended_fix: str
    affected_columns: list
    estimated_impact: str
    auto_resolvable: bool


ROOT_CAUSE_PROMPT = PromptTemplate(
    input_variables=["table_name", "failed_expectations", "domain", "recent_context"],
    template="""You are a senior data engineer doing root cause analysis on a data quality failure.

TABLE: {table_name}
DOMAIN: {domain}

FAILED GREAT EXPECTATIONS CHECKS:
{failed_expectations}

RECENT PIPELINE CONTEXT:
{recent_context}

Analyze the failures and respond in this EXACT JSON format (no markdown, no extra text):
{{
  "severity": "P1",
  "root_cause": "One to two sentence description of the most likely root cause",
  "recommended_fix": "Specific actionable fix the on-call engineer should take",
  "affected_columns": ["col1", "col2"],
  "estimated_impact": "e.g. 12% of daily claims affected, downstream Gold mart will show stale data",
  "auto_resolvable": false
}}

Severity guide:
- P1: data loss, PII exposure, >10% rows affected, financial reporting broken
- P2: degraded quality >5% rows, business metrics skewed, SLA at risk
- P3: minor quality issue, <5% rows, cosmetic / low-impact

Respond with ONLY the JSON object."""
)


def get_llm():
    from langchain_community.llms import Ollama
    return Ollama(
        base_url=OLLAMA_BASE_URL,
        model=OLLAMA_MODEL,
        temperature=0.0,
        num_predict=1024,
    )


def build_recent_context(table_name: str) -> str:
    """Pull recent pipeline run context from Airflow/Prometheus (stub — replace with real API calls)."""
    return (
        f"Last 3 runs of {table_name}: all succeeded.\n"
        "No schema migrations deployed in last 24h.\n"
        "Kafka consumer lag: normal.\n"
        "No upstream source system alerts."
    )


def analyze(dq_result: DQResult, domain: str) -> AnomalyReport:
    """Use LLM to analyze DQ failures and generate an anomaly report."""
    if dq_result.status == "PASS":
        return AnomalyReport(
            table_name=dq_result.table_name,
            run_id=dq_result.run_id,
            severity="P3",
            root_cause="No DQ failures detected.",
            recommended_fix="No action needed.",
            affected_columns=[],
            estimated_impact="None.",
            auto_resolvable=True,
        )

    failed_str = json.dumps(dq_result.failed_expectations, indent=2)
    context_str = build_recent_context(dq_result.table_name)

    llm = get_llm()
    prompt = ROOT_CAUSE_PROMPT.format(
        table_name=dq_result.table_name,
        failed_expectations=failed_str,
        domain=domain,
        recent_context=context_str,
    )

    log.info(f"Running root cause analysis for {dq_result.table_name}")
    raw = llm.invoke(prompt)

    try:
        import re
        match = re.search(r'\{.*\}', raw, re.DOTALL)
        data = json.loads(match.group() if match else raw)
    except Exception as e:
        log.warning(f"LLM RCA parse failed: {e}. Using fallback.")
        data = {
            "severity": "P2",
            "root_cause": f"{dq_result.failed} of {dq_result.total_expectations} DQ checks failed ({dq_result.pass_pct}% pass rate). Manual investigation required.",
            "recommended_fix": "Review failed expectations and check upstream Kafka topic for schema changes.",
            "affected_columns": [e["kwargs"].get("column", "unknown") for e in dq_result.failed_expectations[:5]],
            "estimated_impact": f"{dq_result.failed} checks failed affecting data quality.",
            "auto_resolvable": False,
        }

    return AnomalyReport(
        table_name=dq_result.table_name,
        run_id=dq_result.run_id,
        severity=data.get("severity", "P2"),
        root_cause=data.get("root_cause", "Unknown"),
        recommended_fix=data.get("recommended_fix", "Investigate manually"),
        affected_columns=data.get("affected_columns", []),
        estimated_impact=data.get("estimated_impact", "Unknown"),
        auto_resolvable=data.get("auto_resolvable", False),
    )
