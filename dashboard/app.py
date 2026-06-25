"""
AI Data Lakehouse Dashboard — main entry point.
5 pages: Pipeline Health, DQ Scorecard, Anomaly Log, Lineage Explorer, Data Catalog.
"""
import streamlit as st

st.set_page_config(
    page_title="AI Data Lakehouse",
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("🏛️ AI Data Lakehouse")
st.markdown("**Autonomous Quality Governance | Real-time | Bronze → Silver → Gold**")

st.markdown("""
### Navigate using the sidebar:

| Page | What you'll see |
|------|----------------|
| 📊 Pipeline Health | Kafka throughput, Spark jobs, ingestion rates, uptime |
| ✅ DQ Scorecard | Per-table pass%, expectation heatmap, trend over time |
| 🚨 Anomaly Log | Auto-detected issues with LLM root cause + GitHub links |
| 🔗 Lineage Explorer | Interactive Bronze→Silver→Gold column-level lineage graph |
| 📚 Data Catalog | Dataset browser, schema, owners, tags |

---
""")

col1, col2, col3, col4 = st.columns(4)
col1.metric("Pipeline Uptime", "99.98%", "+0.01%")
col2.metric("Events/Day", "500M", "+12M")
col3.metric("DQ Pass Rate", "94.2%", "+2.1%")
col4.metric("Open Issues", "3", "-5")

st.info("Select a page from the left sidebar to begin.")
