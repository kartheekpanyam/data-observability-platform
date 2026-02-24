"""
Lineage Graph Builder
=====================
Builds a NetworkX DiGraph from a parsed dbt manifest.
Edge direction: parent → child (upstream to downstream).
"""
from __future__ import annotations

import logging

import networkx as nx

from collectors.dbt_collector import DbtManifest, DbtNode

logger = logging.getLogger(__name__)


class LineageGraphBuilder:
    """
    Builds a ``nx.DiGraph`` from a :class:`DbtManifest`.

    Node attributes stored in the graph:
        name, resource_type, database, schema_name, fqn, tags
    """

    def build(self, manifest: DbtManifest) -> nx.DiGraph:
        G: nx.DiGraph = nx.DiGraph()

        all_nodes: dict[str, DbtNode] = {**manifest.nodes, **manifest.sources}

        # Add every node with its metadata
        for uid, node in all_nodes.items():
            G.add_node(
                uid,
                name=node.name,
                resource_type=node.resource_type,
                database=node.database,
                schema_name=node.schema_name,
                fqn=node.fqn,
                tags=node.tags,
            )

        # Add edges from manifest's pre-computed parent_map
        # parent_map: child_id → [parent_id, ...]
        for child_uid, parents in manifest.parent_map.items():
            if child_uid not in G:
                G.add_node(child_uid, name=child_uid)
            for parent_uid in parents:
                if parent_uid not in G:
                    G.add_node(parent_uid, name=parent_uid)
                G.add_edge(parent_uid, child_uid)   # parent → child

        logger.info(
            "Lineage graph built: %d nodes, %d edges",
            G.number_of_nodes(),
            G.number_of_edges(),
        )
        return G

    @staticmethod
    def get_node_display_name(G: nx.DiGraph, unique_id: str) -> str:
        """Return a human-readable label for a node."""
        attrs = G.nodes.get(unique_id, {})
        return attrs.get("name") or unique_id.split(".")[-1]
