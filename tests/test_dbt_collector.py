"""Tests for the dbt manifest + run_results parser."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from collectors.dbt_collector import DbtCollector

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def collector():
    return DbtCollector(
        manifest_path=str(FIXTURES / "manifest_sample.json"),
        run_results_path=str(FIXTURES / "run_results_sample.json"),
    )


class TestParseManifest:
    def test_node_count(self, collector):
        manifest = collector.parse_manifest()
        assert len(manifest.nodes) == 5

    def test_source_count(self, collector):
        manifest = collector.parse_manifest()
        assert len(manifest.sources) == 2

    def test_parent_map_populated(self, collector):
        manifest = collector.parse_manifest()
        assert "model.my_project.fct_orders" in manifest.parent_map
        parents = manifest.parent_map["model.my_project.fct_orders"]
        assert "model.my_project.int_orders_enriched" in parents

    def test_invocation_id(self, collector):
        manifest = collector.parse_manifest()
        assert manifest.invocation_id == "test-invocation-001"

    def test_generated_at_parsed(self, collector):
        manifest = collector.parse_manifest()
        assert manifest.generated_at.year == 2025

    def test_node_attributes(self, collector):
        manifest = collector.parse_manifest()
        node = manifest.nodes["model.my_project.stg_orders"]
        assert node.name == "stg_orders"
        assert node.resource_type == "model"
        assert node.schema_name == "STAGING"


class TestParseRunResults:
    def test_result_count(self, collector):
        results = collector.parse_run_results()
        assert len(results.results) == 5

    def test_failed_models(self, collector):
        results = collector.parse_run_results()
        errors = [r for r in results.results if r.status == "error"]
        assert len(errors) == 2
        error_ids = {r.unique_id for r in errors}
        assert "model.my_project.stg_orders" in error_ids
        assert "model.my_project.int_orders_enriched" in error_ids

    def test_model_name_extracted(self, collector):
        results = collector.parse_run_results()
        names = {r.model_name for r in results.results}
        assert "stg_orders" in names

    def test_elapsed_time(self, collector):
        results = collector.parse_run_results()
        assert results.elapsed_time == pytest.approx(42.3)

    def test_timing_parsed(self, collector):
        results = collector.parse_run_results()
        stg_orders = next(r for r in results.results if r.model_name == "stg_orders")
        assert stg_orders.compile_started_at is not None
        assert stg_orders.execute_started_at is not None
