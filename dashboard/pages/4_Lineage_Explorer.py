"""Lineage Explorer — interactive Bronze→Silver→Gold DAG visualization."""
import streamlit as st
import httpx
import os
from pyvis.network import Network
import streamlit.components.v1 as components

st.set_page_config(page_title="Lineage Explorer", layout="wide")
st.title("🔗 Lineage Explorer")
st.caption("Column-level lineage: Bronze → Silver → Gold")

FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi:8000")

LAYER_COLORS = {
    "bronze": "#cd7f32",
    "silver": "#c0c0c0",
    "gold": "#ffd700",
}

DOMAIN_SHAPES = {
    "cms": "box",
    "financial": "ellipse",
    "supply_chain": "diamond",
}

FULL_GRAPH = {
    "nodes": [
        {"id": "cms_claims", "layer": "bronze", "domain": "cms"},
        {"id": "claims_cleaned", "layer": "silver", "domain": "cms"},
        {"id": "claims_scd2", "layer": "gold", "domain": "cms"},
        {"id": "financial_txn", "layer": "bronze", "domain": "financial"},
        {"id": "transactions_normalized", "layer": "silver", "domain": "financial"},
        {"id": "financial_mart", "layer": "gold", "domain": "financial"},
        {"id": "supply_telemetry", "layer": "bronze", "domain": "supply_chain"},
        {"id": "supply_chain_cleaned", "layer": "silver", "domain": "supply_chain"},
        {"id": "supply_chain_kpis", "layer": "gold", "domain": "supply_chain"},
    ],
    "edges": [
        {"source": "cms_claims", "target": "claims_cleaned"},
        {"source": "claims_cleaned", "target": "claims_scd2"},
        {"source": "financial_txn", "target": "transactions_normalized"},
        {"source": "transactions_normalized", "target": "financial_mart"},
        {"source": "supply_telemetry", "target": "supply_chain_cleaned"},
        {"source": "supply_chain_cleaned", "target": "supply_chain_kpis"},
    ],
}


@st.cache_data(ttl=300)
def fetch_graph():
    try:
        r = httpx.get(f"{FASTAPI_URL}/lineage/", timeout=5, headers={"Authorization": "Bearer demo"})
        return r.json()
    except Exception:
        return FULL_GRAPH


def build_network(graph_data: dict) -> str:
    net = Network(height="500px", width="100%", directed=True, bgcolor="#0e1117", font_color="white")
    net.set_options("""
    {
      "physics": {"enabled": true, "stabilization": {"iterations": 100}},
      "edges": {"arrows": {"to": {"enabled": true}}, "color": {"color": "#888888"}, "smooth": {"type": "cubicBezier"}},
      "interaction": {"hover": true, "tooltipDelay": 100}
    }
    """)

    for node in graph_data.get("nodes", []):
        layer = node.get("layer", "bronze")
        domain = node.get("domain", "cms")
        net.add_node(
            node["id"],
            label=node["id"],
            color=LAYER_COLORS.get(layer, "#888"),
            shape=DOMAIN_SHAPES.get(domain, "box"),
            title=f"Layer: {layer}\nDomain: {domain}",
            size=25,
        )

    for edge in graph_data.get("edges", []):
        net.add_edge(edge["source"], edge["target"])

    path = "/tmp/lineage_graph.html"
    net.save_graph(path)
    with open(path) as f:
        return f.read()


col1, col2 = st.columns([3, 1])

with col2:
    st.markdown("**Legend**")
    st.markdown("🟫 Bronze — Raw")
    st.markdown("⬜ Silver — Cleaned")
    st.markdown("🟡 Gold — Mart")
    st.markdown("")
    st.markdown("**Shapes by Domain**")
    st.markdown("▭ CMS / Healthcare")
    st.markdown("⬭ Financial")
    st.markdown("◆ Supply Chain")
    st.markdown("")
    selected_table = st.selectbox("Inspect table", [""] + [n["id"] for n in FULL_GRAPH["nodes"]])

with col1:
    graph_data = fetch_graph()
    html = build_network(graph_data)
    components.html(html, height=520)

if selected_table:
    st.divider()
    st.subheader(f"Column Lineage: `{selected_table}`")
    try:
        r = httpx.get(f"{FASTAPI_URL}/lineage/{selected_table}", timeout=5, headers={"Authorization": "Bearer demo"})
        detail = r.json()
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("**Upstream**")
            for u in detail.get("upstream", []):
                st.write(f"← `{u['name']}` ({u['layer']})")
        with col_b:
            st.markdown("**Downstream**")
            for d in detail.get("downstream", []):
                st.write(f"→ `{d['name']}` ({d['layer']})")

        mappings = detail.get("column_mappings", {})
        if mappings:
            st.markdown("**Column Mappings**")
            for col, sources in mappings.items():
                st.write(f"`{col}` ← {', '.join(f'`{s}`' for s in sources)}")
    except Exception as e:
        st.error(f"Could not fetch lineage: {e}")
