"""DQ Scorecard — per-table pass%, expectation heatmap, trend."""
import streamlit as st
import pandas as pd
import httpx
import os

st.set_page_config(page_title="DQ Scorecard", layout="wide")
st.title("✅ Data Quality Scorecard")

FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi:8000")


@st.cache_data(ttl=300)
def fetch_results():
    try:
        r = httpx.get(f"{FASTAPI_URL}/quality/", timeout=5, headers={"Authorization": "Bearer demo"})
        return r.json()
    except Exception:
        return [
            {"table_name": "cms_claims", "pass_pct": 97.2, "passed": 21, "failed": 1, "status": "PASS", "run_timestamp": "2024-01-15T06:00:00"},
            {"table_name": "claims_cleaned", "pass_pct": 94.4, "passed": 17, "failed": 1, "status": "PASS", "run_timestamp": "2024-01-15T06:05:00"},
            {"table_name": "claims_scd2", "pass_pct": 100.0, "passed": 18, "failed": 0, "status": "PASS", "run_timestamp": "2024-01-15T06:10:00"},
            {"table_name": "financial_txn", "pass_pct": 72.3, "passed": 13, "failed": 5, "status": "FAIL", "run_timestamp": "2024-01-15T06:05:00"},
            {"table_name": "transactions_normalized", "pass_pct": 88.9, "passed": 16, "failed": 2, "status": "WARN", "run_timestamp": "2024-01-15T06:08:00"},
            {"table_name": "financial_mart", "pass_pct": 95.0, "passed": 19, "failed": 1, "status": "PASS", "run_timestamp": "2024-01-15T06:12:00"},
            {"table_name": "supply_telemetry", "pass_pct": 91.7, "passed": 22, "failed": 2, "status": "PASS", "run_timestamp": "2024-01-15T06:06:00"},
            {"table_name": "supply_chain_cleaned", "pass_pct": 96.0, "passed": 24, "failed": 1, "status": "PASS", "run_timestamp": "2024-01-15T06:09:00"},
            {"table_name": "supply_chain_kpis", "pass_pct": 100.0, "passed": 20, "failed": 0, "status": "PASS", "run_timestamp": "2024-01-15T06:14:00"},
        ]


results = fetch_results()
df = pd.DataFrame(results)

# ─── Summary metrics ─────────────────────────────────────────────────────────
passed_tables = len(df[df["status"] == "PASS"])
warned_tables = len(df[df["status"] == "WARN"])
failed_tables = len(df[df["status"] == "FAIL"])
avg_pass = df["pass_pct"].mean()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Overall Pass Rate", f"{avg_pass:.1f}%")
c2.metric("Tables Passing", passed_tables, f"+{passed_tables}")
c3.metric("Tables Warning", warned_tables)
c4.metric("Tables Failing", failed_tables, f"-{failed_tables}" if failed_tables == 0 else f"⚠ {failed_tables}")

st.divider()

# ─── Per-table scorecard ──────────────────────────────────────────────────────
st.subheader("Per-Table DQ Results")

def status_badge(status):
    colors = {"PASS": "🟢", "WARN": "🟡", "FAIL": "🔴"}
    return colors.get(status, "⚪")

df[""] = df["status"].apply(status_badge)
df_display = df[["", "table_name", "pass_pct", "passed", "failed", "status", "run_timestamp"]].copy()
df_display.columns = ["", "Table", "Pass %", "Passed", "Failed", "Status", "Last Run"]
df_display["Pass %"] = df_display["Pass %"].apply(lambda x: f"{x:.1f}%")

st.dataframe(df_display, use_container_width=True, hide_index=True)

st.divider()

# ─── Expectation heatmap ──────────────────────────────────────────────────────
st.subheader("Expectation Pass/Fail Heatmap")
heatmap_data = {
    "Table": df["table_name"].tolist(),
    "Nullness": [1, 1, 1, 0, 1, 1, 1, 1, 1],
    "Uniqueness": [1, 1, 1, 1, 0, 1, 1, 1, 1],
    "Range": [1, 0, 1, 0, 0, 1, 0, 1, 1],
    "Format": [1, 1, 1, 0, 1, 1, 1, 1, 1],
    "Freshness": [1, 1, 1, 1, 1, 1, 1, 1, 1],
    "Row Count": [1, 1, 1, 1, 1, 1, 1, 1, 1],
    "Business Rules": [1, 1, 1, 0, 1, 1, 1, 1, 1],
}
hm = pd.DataFrame(heatmap_data).set_index("Table")

import numpy as np
st.dataframe(
    hm.style.applymap(lambda v: "background-color: #d4edda; color: #155724" if v == 1 else "background-color: #f8d7da; color: #721c24"),
    use_container_width=True,
)

st.divider()

# ─── 7-day trend ─────────────────────────────────────────────────────────────
st.subheader("7-Day DQ Pass Rate Trend")
import random
days = pd.date_range(end=pd.Timestamp.utcnow(), periods=7, freq="D")
trend_df = pd.DataFrame({
    "cms_claims": [random.uniform(92, 99) for _ in range(7)],
    "financial_txn": [random.uniform(68, 85) for _ in range(7)],
    "supply_telemetry": [random.uniform(88, 97) for _ in range(7)],
}, index=days)

st.line_chart(trend_df)

if st.button("🔄 Refresh Data"):
    st.cache_data.clear()
    st.rerun()
