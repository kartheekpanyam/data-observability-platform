"""Lineage Explorer — interactive dbt lineage graph and root-cause tracer."""
from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import streamlit as st

from config.settings import settings

st.set_page_config(page_title="Lineage Explorer", layout="wide")
st.header("🔗 Lineage Explorer")


@st.cache_data(ttl=300, show_spinner="Loading dbt manifest…")
def load_graph():
    import networkx as nx
    from collectors.dbt_collector import DbtCollector
    from lineage.graph_builder import LineageGraphBuilder

    collector = DbtCollector(settings.dbt_manifest_path, settings.dbt_run_results_path)
    manifest = collector.parse_manifest()
    G = LineageGraphBuilder().build(manifest)
    return G, manifest


try:
    G, manifest = load_graph()
except FileNotFoundError as exc:
    st.warning(
        f"dbt manifest not found at `{settings.dbt_manifest_path}`. "
        "Run `dbt run` or `dbt build` first to generate artifacts.\n\n"
        f"Error: {exc}"
    )
    st.stop()

import networkx as nx
from lineage.traversal import LineageTraverser
from lineage.impact_analyzer import ImpactAnalyzer

traverser = LineageTraverser(G)
analyzer = ImpactAnalyzer(traverser)

# Node selection
all_models = sorted(
    [n for n in G.nodes if G.nodes[n].get("resource_type") == "model"]
)

if not all_models:
    st.warning("No dbt models found in the manifest.")
    st.stop()

col_left, col_right = st.columns([1, 2])

with col_left:
    selected = st.selectbox("Select a model", all_models, format_func=lambda x: x.split(".")[-1])

    ancestors = list(nx.ancestors(G, selected))
    descendants = list(nx.descendants(G, selected))

    st.metric("Upstream nodes", len(ancestors))
    st.metric("Downstream nodes", len(descendants))

    st.markdown("**Direct Parents**")
    parents = traverser.get_direct_parents(selected)
    st.code("\n".join(p.split(".")[-1] for p in parents) or "(none)")

    st.markdown("**Direct Children**")
    children = traverser.get_direct_children(selected)
    st.code("\n".join(c.split(".")[-1] for c in children) or "(none)")

with col_right:
    st.subheader("Root-Cause Simulation")
    st.markdown(
        "Simulate a scenario where this model **and its first three ancestors** have failed. "
        "The platform will trace the root cause."
    )

    failed_set = set(ancestors[:3]) | {selected}
    chain = traverser.find_root_cause(selected, failed_set)

    st.markdown(f"**Root cause node:** `{chain.root_cause_node.split('.')[-1]}`")
    st.markdown(f"**Chain depth:** {chain.depth} hops")
    st.code(" → ".join(n.split(".")[-1] for n in chain.chain))

    # Downstream blast radius
    st.subheader("Blast Radius (if this node fails)")
    impact = analyzer.analyze(selected)
    st.metric("Downstream models affected", impact.downstream_count)
    if impact.downstream_count > 0:
        st.markdown("**Critical path (longest downstream chain):**")
        st.code(" → ".join(n.split(".")[-1] for n in impact.critical_path))

    # Graph stats
    st.subheader("Graph Statistics")
    c1, c2, c3 = st.columns(3)
    c1.metric("Total nodes", G.number_of_nodes())
    c2.metric("Total edges", G.number_of_edges())
    source_count = sum(
        1 for n in G.nodes if G.nodes[n].get("resource_type") == "source"
    )
    c3.metric("Source nodes", source_count)
