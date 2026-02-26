"""
Column Lineage Analyzer
=======================
When a schema drift event is detected on a column, this module identifies
every downstream dbt model that references that column — revealing the full
blast radius of the schema change before any models actually fail.

Approach:
    1. Collect all descendants of the affected source model from the lineage graph.
    2. For each descendant model, scan its raw SQL for both the column name AND
       the source table name (reduces false positives from common column names
       like "id", "created_at").
    3. Return a ColumnImpactReport listing affected models with context.

This works reliably even without explicit column-level metadata in the manifest,
because dbt's raw_code always contains the SQL that references upstream columns.

Usage:
    analyzer = ColumnLineageAnalyzer(manifest, G)
    report = analyzer.analyze("FCT_REVENUE", "AMOUNT")
    print(report.affected_models)      # ["fct_revenue", "rpt_daily_sales", ...]
    print(report.critical_path)        # longest downstream chain
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import networkx as nx

from collectors.dbt_collector import DbtManifest

logger = logging.getLogger(__name__)


@dataclass
class AffectedModel:
    unique_id: str
    model_name: str
    schema_name: str
    confidence: str   # high = both column + table found; medium = column only


@dataclass
class ColumnImpactReport:
    source_table: str
    column_name: str
    drift_type: str                           # added | removed | type_changed
    affected_models: list[AffectedModel] = field(default_factory=list)
    total_affected: int = 0
    critical_path: list[str] = field(default_factory=list)   # longest downstream chain
    summary: str = ""


class ColumnLineageAnalyzer:
    """
    Identifies downstream dbt models impacted by a column-level schema change.
    """

    def __init__(self, manifest: DbtManifest, G: nx.DiGraph) -> None:
        self.manifest = manifest
        self.G = G

    def analyze(
        self,
        table_name: str,
        column_name: str,
        drift_type: str = "unknown",
    ) -> ColumnImpactReport:
        """
        Find all downstream models that reference *column_name* on *table_name*.

        Args:
            table_name:   The Snowflake table where drift was detected.
            column_name:  The column that was added, removed, or type-changed.
            drift_type:   "added" | "removed" | "type_changed".

        Returns:
            ColumnImpactReport with affected model list and critical path.
        """
        # Find the dbt node(s) corresponding to this physical table
        source_node_ids = self._find_source_nodes(table_name)

        # Collect all downstream model descendants
        downstream_ids: set[str] = set()
        for src_id in source_node_ids:
            if src_id in self.G:
                downstream_ids |= nx.descendants(self.G, src_id)

        downstream_models = {
            uid: node
            for uid, node in self.manifest.nodes.items()
            if uid in downstream_ids and node.resource_type == "model"
        }

        # Scan SQL for column references
        affected: list[AffectedModel] = []
        col_lower = column_name.lower()
        tbl_lower = table_name.lower()

        for uid, node in downstream_models.items():
            sql = (node.raw_sql or "").lower()
            if not sql:
                continue

            col_found = col_lower in sql
            tbl_found = tbl_lower in sql or any(
                dep.lower().endswith(tbl_lower)
                for dep in node.depends_on
            )

            if col_found:
                confidence = "high" if tbl_found else "medium"
                affected.append(AffectedModel(
                    unique_id=uid,
                    model_name=node.name,
                    schema_name=node.schema_name,
                    confidence=confidence,
                ))

        # Critical path: longest downstream chain from any source node
        critical_path: list[str] = []
        for src_id in source_node_ids:
            if src_id in self.G:
                subgraph = self.G.subgraph([src_id] + list(nx.descendants(self.G, src_id)))
                try:
                    path = nx.dag_longest_path(subgraph)
                    if len(path) > len(critical_path):
                        critical_path = path
                except Exception:
                    pass

        critical_names = [p.split(".")[-1] for p in critical_path]

        # Build human-readable summary
        n = len(affected)
        action_word = {"removed": "broken by", "type_changed": "affected by", "added": "extended by"}.get(
            drift_type, "impacted by"
        )
        summary = (
            f"{n} downstream model{'s' if n != 1 else ''} may be {action_word} "
            f"the {drift_type} of column `{column_name}` on `{table_name}`."
            if n > 0
            else f"No downstream models reference column `{column_name}` on `{table_name}`."
        )

        logger.info(
            "Column impact analysis: %s.%s (%s) → %d affected models",
            table_name, column_name, drift_type, n,
        )

        return ColumnImpactReport(
            source_table=table_name,
            column_name=column_name,
            drift_type=drift_type,
            affected_models=affected,
            total_affected=n,
            critical_path=critical_names,
            summary=summary,
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _find_source_nodes(self, table_name: str) -> list[str]:
        """Return unique_ids of dbt nodes/sources matching this physical table name."""
        tbl_lower = table_name.lower()
        matches: list[str] = []

        for uid, node in {**self.manifest.nodes, **self.manifest.sources}.items():
            if node.name.lower() == tbl_lower or uid.lower().endswith(f".{tbl_lower}"):
                matches.append(uid)

        if not matches:
            logger.debug("No dbt node found for table '%s'; searching by SQL pattern.", table_name)
            # Fallback: find models whose SQL explicitly references this table
            for uid, node in self.manifest.nodes.items():
                if node.raw_sql and tbl_lower in node.raw_sql.lower():
                    matches.append(uid)

        return matches
