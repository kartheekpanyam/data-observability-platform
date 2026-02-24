"""
Impact Analyzer
===============
Assesses the downstream blast radius of a failing node.
"""
from __future__ import annotations

from dataclasses import dataclass

import networkx as nx

from lineage.traversal import LineageTraverser


@dataclass
class ImpactReport:
    source_node: str
    downstream_count: int
    downstream_nodes: list[str]
    critical_path: list[str]    # longest downstream path


class ImpactAnalyzer:
    """Computes downstream impact given a root failure node."""

    def __init__(self, traverser: LineageTraverser) -> None:
        self.traverser = traverser
        self.G = traverser.G

    def analyze(self, source_node_id: str) -> ImpactReport:
        downstream = self.traverser.get_downstream_impact(source_node_id)

        # Longest downstream path within the affected subgraph
        subgraph = self.G.subgraph([source_node_id] + downstream)
        try:
            critical_path = nx.dag_longest_path(subgraph)
        except Exception:
            critical_path = [source_node_id]

        return ImpactReport(
            source_node=source_node_id,
            downstream_count=len(downstream),
            downstream_nodes=downstream,
            critical_path=critical_path,
        )
