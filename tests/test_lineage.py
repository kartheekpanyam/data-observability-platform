"""Tests for the lineage graph builder and root-cause traverser."""
from __future__ import annotations

from pathlib import Path

import networkx as nx
import pytest

from collectors.dbt_collector import DbtCollector
from lineage.graph_builder import LineageGraphBuilder
from lineage.traversal import LineageTraverser, RootCauseChain
from lineage.impact_analyzer import ImpactAnalyzer

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="module")
def graph():
    collector = DbtCollector(
        manifest_path=str(FIXTURES / "manifest_sample.json"),
        run_results_path=str(FIXTURES / "run_results_sample.json"),
    )
    manifest = collector.parse_manifest()
    return LineageGraphBuilder().build(manifest)


@pytest.fixture(scope="module")
def traverser(graph):
    return LineageTraverser(graph)


@pytest.fixture(scope="module")
def analyzer(traverser):
    return ImpactAnalyzer(traverser)


class TestGraphBuilder:
    def test_node_count(self, graph):
        # 5 models + 2 sources = 7
        assert graph.number_of_nodes() == 7

    def test_edges_exist(self, graph):
        # source → stg_orders
        assert graph.has_edge(
            "source.my_project.raw.raw_orders",
            "model.my_project.stg_orders",
        )

    def test_fct_orders_has_parent(self, graph):
        parents = list(graph.predecessors("model.my_project.fct_orders"))
        assert "model.my_project.int_orders_enriched" in parents

    def test_rpt_daily_sales_is_leaf(self, graph):
        children = list(graph.successors("model.my_project.rpt_daily_sales"))
        assert children == []

    def test_sources_have_no_parents(self, graph):
        for src_id in [
            "source.my_project.raw.raw_orders",
            "source.my_project.raw.raw_customers",
        ]:
            assert list(graph.predecessors(src_id)) == []


class TestLineageTraverser:
    def test_root_cause_is_stg_orders(self, traverser):
        """
        stg_orders and int_orders_enriched both failed.
        stg_orders has no failed ancestors → it IS the root cause.
        """
        failed_set = {
            "model.my_project.stg_orders",
            "model.my_project.int_orders_enriched",
        }
        chain = traverser.find_root_cause(
            "model.my_project.int_orders_enriched", failed_set
        )
        assert chain.root_cause_node == "model.my_project.stg_orders"
        assert chain.depth > 0
        assert "model.my_project.stg_orders" in chain.chain
        assert "model.my_project.int_orders_enriched" in chain.chain

    def test_no_upstream_failures_returns_self(self, traverser):
        """If no upstream nodes failed, the node itself is the root cause."""
        chain = traverser.find_root_cause(
            "model.my_project.stg_orders",
            {"model.my_project.stg_orders"},
        )
        assert chain.root_cause_node == "model.my_project.stg_orders"
        assert chain.depth == 0
        assert chain.all_upstream_failures == []

    def test_unknown_node_returns_self(self, traverser):
        chain = traverser.find_root_cause(
            "model.my_project.nonexistent",
            {"model.my_project.nonexistent"},
        )
        assert chain.root_cause_node == "model.my_project.nonexistent"
        assert chain.chain == ["model.my_project.nonexistent"]

    def test_direct_parents(self, traverser):
        parents = traverser.get_direct_parents("model.my_project.int_orders_enriched")
        assert "model.my_project.stg_orders" in parents
        assert "model.my_project.stg_customers" in parents

    def test_direct_children(self, traverser):
        children = traverser.get_direct_children("model.my_project.fct_orders")
        assert "model.my_project.rpt_daily_sales" in children

    def test_downstream_impact_of_stg_orders(self, traverser):
        downstream = traverser.get_downstream_impact("model.my_project.stg_orders")
        # stg_orders → int_orders_enriched → fct_orders → rpt_daily_sales
        assert "model.my_project.int_orders_enriched" in downstream
        assert "model.my_project.fct_orders" in downstream
        assert "model.my_project.rpt_daily_sales" in downstream


class TestImpactAnalyzer:
    def test_stg_orders_impacts_three_downstream(self, analyzer):
        report = analyzer.analyze("model.my_project.stg_orders")
        assert report.downstream_count == 3  # int, fct, rpt

    def test_rpt_has_no_downstream(self, analyzer):
        report = analyzer.analyze("model.my_project.rpt_daily_sales")
        assert report.downstream_count == 0

    def test_critical_path_starts_at_source(self, analyzer):
        report = analyzer.analyze("model.my_project.stg_orders")
        assert report.critical_path[0] == "model.my_project.stg_orders"
