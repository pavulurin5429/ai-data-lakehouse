"""Anomaly Log — auto-detected DQ issues with LLM root cause summaries."""
import streamlit as st
import pandas as pd
import httpx
import os

st.set_page_config(page_title="Anomaly Log", layout="wide")
st.title("🚨 Anomaly Log")
st.caption("Auto-detected DQ failures with LLM root cause analysis and GitHub Issues")

FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi:8000")

MOCK_ANOMALIES = [
    {
        "table_name": "financial_txn",
        "run_id": "a1b2c3d4",
        "run_timestamp": "2024-01-15T06:05:22",
        "severity": "P2",
        "pass_pct": 72.3,
        "failed": 5,
        "root_cause": "USD-to-foreign-currency conversion factor for MXN changed from 17.5 to 0.057, causing amount_usd to drop below historical range for 28% of international transactions.",
        "recommended_fix": "Check the currency conversion table in silver.currency_rates. The MXN rate was likely inverted during the daily FX feed update. Revert to previous rate and re-run silver_transform DAG.",
        "affected_columns": ["amount_usd", "amount"],
        "estimated_impact": "28% of international transactions show incorrect USD amounts. Financial mart aggregates will be skewed for MXN transactions.",
        "issue_url": "https://github.com/your-org/ai-data-lakehouse/issues/42",
        "domain": "financial",
    },
    {
        "table_name": "cms_claims",
        "run_id": "e5f6g7h8",
        "run_timestamp": "2024-01-14T06:04:11",
        "severity": "P3",
        "pass_pct": 91.3,
        "failed": 2,
        "root_cause": "2.1% of claims have NULL rendering_npi values, slightly above the 1% threshold. Likely caused by a new claim type 'telehealth' being added upstream without a rendering provider.",
        "recommended_fix": "Add telehealth claim type handling to the CMS CCLF parser. NULL rendering_npi is valid for telehealth — update the expectation threshold to 5%.",
        "affected_columns": ["rendering_npi"],
        "estimated_impact": "Minor: 2.1% null rate for rendering_npi. No financial impact. Downstream provider analytics will show slight completeness drop.",
        "issue_url": "https://github.com/your-org/ai-data-lakehouse/issues/41",
        "domain": "cms",
    },
    {
        "table_name": "supply_telemetry",
        "run_id": "i9j0k1l2",
        "run_timestamp": "2024-01-13T06:07:55",
        "severity": "P1",
        "pass_pct": 58.0,
        "failed": 9,
        "root_cause": "Warehouse WH012 firmware update v2.3.0 changed temperature unit from Celsius to Fahrenheit without schema update. All WH012 temperature readings in range [32, 212] instead of [-5, 30].",
        "recommended_fix": "IMMEDIATE: Add unit conversion filter in supply_chain_cleaned.sql for WH012 readings where firmware_version = 'v2.3.0'. Convert F→C: (val - 32) * 5/9. Also update firmware documentation.",
        "affected_columns": ["reading", "unit"],
        "estimated_impact": "100% of WH012 temperature readings are incorrect (1,200 readings/hour). Cold chain alerts may fire incorrectly. Downstream supply_chain_kpis will show phantom anomalies.",
        "issue_url": "https://github.com/your-org/ai-data-lakehouse/issues/40",
        "domain": "supply_chain",
    },
]


@st.cache_data(ttl=120)
def fetch_anomalies():
    try:
        r = httpx.get(f"{FASTAPI_URL}/quality/anomalies/recent", timeout=5, headers={"Authorization": "Bearer demo"})
        return r.json()
    except Exception:
        return MOCK_ANOMALIES


anomalies = fetch_anomalies()

if not anomalies:
    st.success("✅ No recent anomalies detected. All tables passing DQ checks.")
    st.stop()

# Filters
col_f1, col_f2 = st.columns([1, 3])
severity_filter = col_f1.multiselect("Filter Severity", ["P1", "P2", "P3"], default=["P1", "P2", "P3"])
filtered = [a for a in anomalies if a.get("severity") in severity_filter]

st.markdown(f"**{len(filtered)} anomalies** in the last 7 days")
st.divider()

SEV_COLORS = {"P1": "🔴", "P2": "🟡", "P3": "🔵"}

for a in filtered:
    sev = a.get("severity", "P3")
    with st.expander(f"{SEV_COLORS.get(sev, '⚪')} [{sev}] `{a['table_name']}` — {a['run_timestamp'][:10]}  |  Pass: {a['pass_pct']:.1f}% ({a['failed']} failures)", expanded=(sev == "P1")):
        col1, col2 = st.columns([2, 1])

        with col1:
            st.markdown("**Root Cause (LLM Analysis)**")
            st.info(a.get("root_cause", "N/A"))

            st.markdown("**Recommended Fix**")
            st.warning(a.get("recommended_fix", "N/A"))

            st.markdown("**Estimated Impact**")
            st.write(a.get("estimated_impact", "N/A"))

        with col2:
            st.markdown("**Details**")
            st.write(f"**Table:** `{a['table_name']}`")
            st.write(f"**Severity:** {sev}")
            st.write(f"**Detected:** {a['run_timestamp']}")
            st.write(f"**Run ID:** `{a.get('run_id', 'N/A')}`")
            affected = a.get("affected_columns", [])
            if affected:
                st.write(f"**Columns:** {', '.join(f'`{c}`' for c in affected)}")
            if a.get("issue_url"):
                st.markdown(f"[📎 GitHub Issue]({a['issue_url']})")

    st.divider()
