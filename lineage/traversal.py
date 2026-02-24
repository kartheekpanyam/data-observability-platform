"""
Lineage Traversal
=================
Root-cause analysis via upstream BFS on a dbt lineage graph.

Algorithm:
  1. Collect all ancestors of the failing node (nx.ancestors).
  2. Filter to those that are also in the failed_nodes set.
  3. Identify the "root" as the upstream failure with no failed ancestors.
  4. Return the shortest path from root → failing node.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import networkx as nx

logger = logging.getLogger(__name__)


@dataclass
class RootCauseChain:
    failed_node: str
    root_cause_node: str         # farthest upstream failed node
    chain: list[str]             # ordered: root_cause_node → ... → failed_node
    depth: int                   # hops from root to failed_node
    all_upstream_failures: list[str]


class LineageTraverser:
    """Traverses the lineage graph to diagnose root causes."""

    def __init__(self, G: nx.DiGraph) -> None:
        self.G = G

    def find_root_cause(
        self,
        failed_node_id: str,
        failed_nodes: set[str],
    ) -> RootCauseChain:
        """
        Walk upstream from *failed_node_id*, identify the root-cause failure.

        Args:
            failed_node_id: unique_id of the node that triggered the alert.
            failed_nodes:   Set of all unique_ids with status == "error".

        Returns:
            RootCauseChain with ordered chain from root → failed_node.
        """
        if failed_node_id not in self.G:
            logger.warning("Node %s not in lineage graph.", failed_node_id)
            return RootCauseChain(
                failed_node=failed_node_id,
                root_cause_node=failed_node_id,
                chain=[failed_node_id],
                depth=0,
                all_upstream_failures=[],
            )

        all_ancestors: set[str] = nx.ancestors(self.G, failed_node_id)
        upstream_failures: list[str] = [a for a in all_ancestors if a in failed_nodes]

        if not upstream_failures:
            # No upstream failures — this node IS the root cause
            return RootCauseChain(
                failed_node=failed_node_id,
                root_cause_node=failed_node_id,
                chain=[failed_node_id],
                depth=0,
                all_upstream_failures=[],
            )

        # Find the root: upstream failure node with no failed ancestors of its own
        root = failed_node_id
        failed_set = set(upstream_failures)
        for candidate in upstream_failures:
            candidate_failed_ancestors = nx.ancestors(self.G, candidate) & failed_set
            if not candidate_failed_ancestors:
                root = candidate
                break

        # Build ordered chain: root → ... → failed_node
        try:
            chain = nx.shortest_path(self.G, source=root, target=failed_node_id)
        except (nx.NetworkXNoPath, nx.NodeNotFound):
            chain = [root, failed_node_id]

        return RootCauseChain(
            failed_node=failed_node_id,
            root_cause_node=root,
            chain=chain,
            depth=len(chain) - 1,
            all_upstream_failures=upstream_failures,
        )

    def get_downstream_impact(self, node_id: str) -> list[str]:
        """All nodes that depend (directly or transitively) on *node_id*."""
        return list(nx.descendants(self.G, node_id))

    def get_direct_parents(self, node_id: str) -> list[str]:
        return list(self.G.predecessors(node_id))

    def get_direct_children(self, node_id: str) -> list[str]:
        return list(self.G.successors(node_id))
