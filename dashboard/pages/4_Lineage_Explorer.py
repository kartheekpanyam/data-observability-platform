"""
Lineage Explorer — interactive dbt lineage graph with real Plotly visualization,
root-cause tracing, blast-radius analysis, and column-level impact detection.
"""
from __future__ import annotations

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import networkx as nx
import plotly.graph_objects as go
import streamlit as st

from config.settings import settings

st.set_page_config(page_title="Lineage Explorer", layout="wide")
st.header("🔗 Lineage Explorer")


# ── Load manifest + build graph ──────────────────────────────────────────────
@st.cache_data(ttl=300, show_spinner="Loading dbt manifest…")
def load_graph():
    from collectors.dbt_collector import DbtCollector
    from lineage.graph_builder import LineageGraphBuilder
    c = DbtCollector(settings.dbt_manifest_path, settings.dbt_run_results_path)
    manifest = c.parse_manifest()
    G = LineageGraphBuilder().build(manifest)
    return G, manifest


try:
    G, manifest = load_graph()
except FileNotFoundError as exc:
    st.warning(
        f"dbt manifest not found at `{settings.dbt_manifest_path}`. "
        "Run `dbt run` first, or point `DBT_MANIFEST_PATH` at the fixture:\n\n"
        "```\nDBT_MANIFEST_PATH=tests/fixtures/manifest_sample.json\n"
        "DBT_RUN_RESULTS_PATH=tests/fixtures/run_results_sample.json\n```"
    )
    st.stop()

from lineage.traversal import LineageTraverser
from lineage.impact_analyzer import ImpactAnalyzer
from lineage.column_lineage import ColumnLineageAnalyzer

traverser = LineageTraverser(G)
analyzer  = ImpactAnalyzer(traverser)
col_analyzer = ColumnLineageAnalyzer(manifest, G)

all_models = sorted(
    [n for n in G.nodes if G.nodes[n].get("resource_type") == "model"],
    key=lambda x: x.split(".")[-1],
)
if not all_models:
    st.warning("No dbt models found in the manifest.")
    st.stop()


# ── Graph visualisation helper ───────────────────────────────────────────────
def build_plotly_graph(
    G: nx.DiGraph,
    selected: str,
    failed_set: set[str],
    root_cause: str,
    highlight_chain: list[str],
) -> go.Figure:
    """Render the lineage graph as a Plotly scatter+line figure."""
    # Limit to neighbourhood (3 hops each direction) for large graphs
    neighborhood: set[str] = {selected}
    for _ in range(3):
        for n in list(neighborhood):
            neighborhood |= set(G.predecessors(n)) | set(G.successors(n))
    subG = G.subgraph(neighborhood)

    pos = nx.spring_layout(subG, seed=42, k=2.5)

    # Edges
    edge_x, edge_y = [], []
    chain_set = set(highlight_chain)
    chain_edge_x, chain_edge_y = [], []

    for u, v in subG.edges():
        x0, y0 = pos[u]; x1, y1 = pos[v]
        if u in chain_set and v in chain_set:
            chain_edge_x += [x0, x1, None]
            chain_edge_y += [y0, y1, None]
        else:
            edge_x += [x0, x1, None]
            edge_y += [y0, y1, None]

    traces = []

    # Normal edges (grey)
    traces.append(go.Scatter(
        x=edge_x, y=edge_y, mode="lines",
        line={"color": "#dee2e6", "width": 1.5},
        hoverinfo="none", showlegend=False,
    ))
    # Root-cause chain edges (red)
    if chain_edge_x:
        traces.append(go.Scatter(
            x=chain_edge_x, y=chain_edge_y, mode="lines",
            line={"color": "#dc3545", "width": 3, "dash": "solid"},
            hoverinfo="none", name="Root-cause path",
        ))

    # Nodes
    node_x, node_y, node_text, node_color, node_size, node_hover = [], [], [], [], [], []
    for n in subG.nodes():
        x, y = pos[n]
        name  = G.nodes[n].get("name", n.split(".")[-1])
        rtype = G.nodes[n].get("resource_type", "model")
        node_x.append(x); node_y.append(y)
        node_text.append(name)
        node_hover.append(f"<b>{name}</b><br>Type: {rtype}<br>ID: {n}")

        if n == selected:
            node_color.append("#0d6efd"); node_size.append(22)
        elif n == root_cause:
            node_color.append("#dc3545"); node_size.append(22)
        elif n in failed_set:
            node_color.append("#fd7e14"); node_size.append(18)
        elif rtype == "source":
            node_color.append("#6f42c1"); node_size.append(14)
        else:
            node_color.append("#adb5bd"); node_size.append(14)

    traces.append(go.Scatter(
        x=node_x, y=node_y, mode="markers+text",
        marker={"color": node_color, "size": node_size,
                "line": {"color": "white", "width": 2}},
        text=node_text, textposition="top center",
        hovertext=node_hover, hoverinfo="text",
        name="Models",
    ))

    fig = go.Figure(traces)
    fig.update_layout(
        height=520, showlegend=True,
        xaxis={"showgrid": False, "zeroline": False, "showticklabels": False},
        yaxis={"showgrid": False, "zeroline": False, "showticklabels": False},
        margin=dict(t=10, b=10, l=10, r=10),
        plot_bgcolor="#fafafa",
        legend={"orientation": "h", "y": -0.05},
        annotations=[dict(
            text="🔵 Selected  🔴 Root cause  🟠 Failed  🟣 Source  ⚪ Model",
            showarrow=False, xref="paper", yref="paper",
            x=0.5, y=-0.12, xanchor="center", font={"size": 11, "color": "#6c757d"},
        )],
    )
    return fig


# ── Sidebar controls ─────────────────────────────────────────────────────────
with st.sidebar:
    st.subheader("Controls")
    selected = st.selectbox(
        "Select model",
        all_models,
        format_func=lambda x: x.split(".")[-1],
    )
    st.markdown("**Simulate failures for root-cause tracing:**")
    sim_depth = st.slider("Upstream nodes to mark as failed", 0, 5, 2)
    st.divider()
    st.subheader("Column Impact")
    drift_col = st.text_input("Column name (e.g. AMOUNT)", "")
    drift_type = st.selectbox("Drift type", ["removed", "type_changed", "added"])


# ── Main panel ───────────────────────────────────────────────────────────────
ancestors  = list(nx.ancestors(G, selected))
descendants = list(nx.descendants(G, selected))
failed_set = set(ancestors[:sim_depth]) | {selected} if sim_depth > 0 else set()
chain      = traverser.find_root_cause(selected, failed_set)
impact     = analyzer.analyze(selected)

# KPIs
c1, c2, c3, c4 = st.columns(4)
c1.metric("Upstream nodes",    len(ancestors))
c2.metric("Downstream nodes",  len(descendants))
c3.metric("Root cause depth",  f"{chain.depth} hops")
c4.metric("Blast radius",      impact.downstream_count)

# Graph
st.plotly_chart(
    build_plotly_graph(G, selected, failed_set, chain.root_cause_node, chain.chain),
    use_container_width=True,
)

# Root cause + impact
rc_col, imp_col = st.columns(2)
with rc_col:
    st.subheader("Root Cause Chain")
    if chain.chain:
        chain_names = [n.split(".")[-1] for n in chain.chain]
        st.code(" → ".join(chain_names))
        st.caption(f"Root: **{chain.root_cause_node.split('.')[-1]}** · "
                   f"{chain.depth} hop(s) · "
                   f"{len(chain.all_upstream_failures)} upstream failure(s) involved")
    else:
        st.info("No failures simulated. Increase the slider above.")

with imp_col:
    st.subheader("Downstream Blast Radius")
    if impact.downstream_count > 0:
        st.metric("Models that would fail", impact.downstream_count)
        st.markdown("**Critical path:**")
        st.code(" → ".join(n.split(".")[-1] for n in impact.critical_path))
    else:
        st.success("This is a leaf node — no downstream models affected.")

# Column-level impact
if drift_col.strip():
    st.divider()
    st.subheader(f"Column Impact: `{drift_col.upper()}` ({drift_type})")
    tbl_name = G.nodes.get(selected, {}).get("name", selected.split(".")[-1])
    report = col_analyzer.analyze(tbl_name, drift_col.strip(), drift_type)
    st.info(report.summary)
    if report.affected_models:
        rows = [{"Model": m.model_name, "Schema": m.schema_name, "Confidence": m.confidence}
                for m in report.affected_models]
        import pandas as pd
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    if report.critical_path:
        st.markdown("**Longest downstream chain:**")
        st.code(" → ".join(report.critical_path))

# Graph statistics
st.divider()
g1, g2, g3, g4 = st.columns(4)
g1.metric("Total graph nodes", G.number_of_nodes())
g2.metric("Total edges",       G.number_of_edges())
g3.metric("Source nodes",      sum(1 for n in G.nodes if G.nodes[n].get("resource_type") == "source"))
g4.metric("Model nodes",       len(all_models))
