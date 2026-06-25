"""Data Catalog — browse datasets, schemas, owners, DQ scores."""
import streamlit as st
import httpx
import os
import pandas as pd

st.set_page_config(page_title="Data Catalog", layout="wide")
st.title("📚 Data Catalog")
st.caption("Powered by OpenMetadata — Bronze → Silver → Gold datasets across all domains")

FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi:8000")

CATALOG = [
    {
        "name": "cms_claims", "layer": "Bronze", "domain": "Healthcare (CMS)", "owner": "data-eng",
        "row_count": "500M+/day", "dq_score": 97.2, "tags": ["PII", "HIPAA", "healthcare"],
        "description": "Raw CMS CCLF healthcare claims. Append-only, partitioned by year/month/day.",
        "schema": {"claim_id": "STRING", "member_id": "STRING", "billed_amount": "DOUBLE", "paid_amount": "DOUBLE", "service_from_date": "STRING", "diagnosis_codes": "ARRAY<STRING>"},
    },
    {
        "name": "claims_cleaned", "layer": "Silver", "domain": "Healthcare (CMS)", "owner": "data-eng",
        "row_count": "~490M/day", "dq_score": 94.4, "tags": ["healthcare", "cleaned"],
        "description": "Deduplicated, type-cast CMS claims. Source-of-truth for downstream analytics.",
        "schema": {"claim_id": "STRING", "member_id": "STRING", "billed_amount": "DOUBLE", "paid_amount": "DOUBLE", "service_from_date": "DATE", "claim_status": "STRING"},
    },
    {
        "name": "claims_scd2", "layer": "Gold", "domain": "Healthcare (CMS)", "owner": "analytics",
        "row_count": "~1.2B rows", "dq_score": 100.0, "tags": ["healthcare", "scd2", "gold"],
        "description": "Full claim history with SCD Type 2. Each row is one version of a claim.",
        "schema": {"claim_id": "STRING", "claim_status": "STRING", "paid_amount": "DOUBLE", "valid_from": "TIMESTAMP", "valid_to": "TIMESTAMP", "is_current": "BOOLEAN"},
    },
    {
        "name": "financial_txn", "layer": "Bronze", "domain": "Financial", "owner": "fintech-team",
        "row_count": "200K+ events/sec", "dq_score": 72.3, "tags": ["PCI-DSS", "financial", "transactions"],
        "description": "Raw financial transactions from card networks and wire transfers.",
        "schema": {"transaction_id": "STRING", "account_id": "STRING", "amount": "DOUBLE", "currency": "STRING", "is_fraud_flag": "BOOLEAN"},
    },
    {
        "name": "financial_mart", "layer": "Gold", "domain": "Financial", "owner": "analytics",
        "row_count": "~50M rows", "dq_score": 95.0, "tags": ["financial", "aggregated", "gold"],
        "description": "Daily account × MCC spending aggregates for analytics and fraud detection.",
        "schema": {"account_id": "STRING", "txn_date": "DATE", "merchant_category_code": "STRING", "total_spend_usd": "DOUBLE", "fraud_count": "INTEGER"},
    },
    {
        "name": "supply_telemetry", "layer": "Bronze", "domain": "Supply Chain / IoT", "owner": "iot-team",
        "row_count": "500K+ events/sec", "dq_score": 91.7, "tags": ["IoT", "supply-chain", "telemetry"],
        "description": "Raw IoT sensor readings from warehouses, fleet vehicles, and manufacturing.",
        "schema": {"event_id": "STRING", "device_id": "STRING", "sensor_type": "STRING", "reading": "DOUBLE", "is_anomaly": "BOOLEAN"},
    },
    {
        "name": "supply_chain_kpis", "layer": "Gold", "domain": "Supply Chain / IoT", "owner": "analytics",
        "row_count": "~10M rows", "dq_score": 100.0, "tags": ["supply-chain", "kpis", "gold"],
        "description": "Hourly device KPIs with anomaly rates, data completeness, and battery health.",
        "schema": {"device_id": "STRING", "sensor_type": "STRING", "event_date": "DATE", "avg_reading": "DOUBLE", "anomaly_rate_pct": "DOUBLE", "data_completeness_pct": "DOUBLE"},
    },
]

# ─── Filters ──────────────────────────────────────────────────────────────────
col_f1, col_f2, col_f3 = st.columns(3)
layer_filter = col_f1.multiselect("Layer", ["Bronze", "Silver", "Gold"], default=["Bronze", "Silver", "Gold"])
domain_filter = col_f2.multiselect("Domain", ["Healthcare (CMS)", "Financial", "Supply Chain / IoT"], default=["Healthcare (CMS)", "Financial", "Supply Chain / IoT"])
search_term = col_f3.text_input("Search", placeholder="Search datasets...")

filtered = [
    d for d in CATALOG
    if d["layer"] in layer_filter
    and d["domain"] in domain_filter
    and (not search_term or search_term.lower() in d["name"].lower() or search_term.lower() in d["description"].lower())
]

st.markdown(f"**{len(filtered)} datasets** matching filters")
st.divider()

# ─── Dataset cards ────────────────────────────────────────────────────────────
LAYER_BADGE = {"Bronze": "🟫", "Silver": "⬜", "Gold": "🟡"}

for ds in filtered:
    score = ds["dq_score"]
    score_color = "🟢" if score >= 90 else ("🟡" if score >= 70 else "🔴")

    with st.expander(
        f"{LAYER_BADGE.get(ds['layer'], '⚪')} **{ds['name']}** — {ds['domain']} | DQ: {score_color} {score:.1f}% | {ds['row_count']}"
    ):
        col1, col2 = st.columns([3, 2])

        with col1:
            st.markdown(f"**Description:** {ds['description']}")
            st.markdown(f"**Owner:** `{ds['owner']}`")
            tags_str = " ".join([f"`{t}`" for t in ds["tags"]])
            st.markdown(f"**Tags:** {tags_str}")

            st.markdown("**Schema**")
            schema_df = pd.DataFrame(
                [{"Column": k, "Type": v} for k, v in ds["schema"].items()]
            )
            st.dataframe(schema_df, hide_index=True, use_container_width=True)

        with col2:
            st.metric("DQ Score", f"{score:.1f}%")
            st.metric("Layer", ds["layer"])
            st.metric("Daily Volume", ds["row_count"])

            st.markdown("**Quick Actions**")
            if st.button(f"View Lineage", key=f"lineage_{ds['name']}"):
                st.switch_page("pages/4_Lineage_Explorer.py")
            if st.button(f"View DQ Details", key=f"dq_{ds['name']}"):
                st.switch_page("pages/2_DQ_Scorecard.py")

    st.divider()
