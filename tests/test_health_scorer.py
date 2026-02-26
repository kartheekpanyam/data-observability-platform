"""
Tests for monitors: HealthScorer, SLAPredictor, AutoResolver, SmartAlertRouter,
and ColumnLineageAnalyzer.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from tests.conftest import make_incident, make_table_metric, make_health_score


# ---------------------------------------------------------------------------
# HealthScorer._compute_volume_score
# ---------------------------------------------------------------------------

class TestHealthScorerVolumeScore:
    from monitors.health_scorer import HealthScorer
    _scorer = HealthScorer()

    def test_perfect_score_on_normal_volume(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        # Current close to mean → z ≈ 0 → score ≈ 100 (may be ~93-100 depending on stdev)
        history = [1000, 1002, 998, 1001, 999, 1003, 1000]
        score = scorer._compute_volume_score([1001] + history)
        assert score >= 90.0

    def test_spike_degrades_score(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        history = [980, 1010, 990, 1005, 995, 1001, 1003]
        score = scorer._compute_volume_score([50000] + history)
        assert score < 10.0   # huge z → near 0

    def test_drop_degrades_score(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        history = [980, 1010, 990, 1005, 995, 1001, 1003]
        score = scorer._compute_volume_score([1] + history)
        assert score < 10.0

    def test_short_history_returns_100(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        assert scorer._compute_volume_score([500, 500, 400]) == 100.0

    def test_zero_stdev_returns_100(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        # All same values → stdev=0 → healthy
        assert scorer._compute_volume_score([100, 100, 100, 100, 100]) == 100.0

    def test_score_never_below_zero(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        history = [100, 101, 99, 100, 100, 101, 100]
        score = scorer._compute_volume_score([1_000_000] + history)
        assert score >= 0.0

    def test_score_never_above_100(self):
        from monitors.health_scorer import HealthScorer
        scorer = HealthScorer()
        history = [100, 101, 99, 100, 100, 101, 100]
        score = scorer._compute_volume_score([100] + history)
        assert score <= 100.0


# ---------------------------------------------------------------------------
# HealthScorer._compute_trend
# ---------------------------------------------------------------------------

class TestHealthScorerTrend:
    def _make_mock_db_with_scores(self, scores: list[float]) -> MagicMock:
        db = MagicMock()
        db.query.return_value.filter.return_value.all.return_value = [
            (s,) for s in scores
        ]
        return db

    def test_improving_trend(self):
        from monitors.health_scorer import HealthScorer
        db = self._make_mock_db_with_scores([70.0, 72.0, 74.0, 75.0])
        trend = HealthScorer._compute_trend(db, "FCT_ORDERS", "ANALYTICS", 90.0, datetime.utcnow())
        assert trend == "improving"

    def test_degrading_trend(self):
        from monitors.health_scorer import HealthScorer
        db = self._make_mock_db_with_scores([90.0, 88.0, 85.0, 84.0])
        trend = HealthScorer._compute_trend(db, "FCT_ORDERS", "ANALYTICS", 70.0, datetime.utcnow())
        assert trend == "degrading"

    def test_stable_trend(self):
        from monitors.health_scorer import HealthScorer
        db = self._make_mock_db_with_scores([80.0, 81.0, 79.0, 80.5])
        trend = HealthScorer._compute_trend(db, "FCT_ORDERS", "ANALYTICS", 80.0, datetime.utcnow())
        assert trend == "stable"

    def test_no_history_returns_stable(self):
        from monitors.health_scorer import HealthScorer
        db = MagicMock()
        db.query.return_value.filter.return_value.all.return_value = []
        trend = HealthScorer._compute_trend(db, "FCT_ORDERS", "ANALYTICS", 80.0, datetime.utcnow())
        assert trend == "stable"


# ---------------------------------------------------------------------------
# SLAPredictor
# ---------------------------------------------------------------------------

class TestSLAPredictor:
    def _rows(self, freshness_values: list[float]):
        """Return (freshness_hours, collected_at) tuples in oldest-first order.

        SLAPredictor fetches rows ordered by collected_at.asc(), so index 0 = oldest,
        index n-1 = most recent.  The mock returns whatever we set, so we pre-sort here.
        """
        n = len(freshness_values)
        now = datetime.utcnow()
        # Oldest first: index 0 is (n-1) hours ago, index n-1 is "now"
        return [(v, now - timedelta(hours=(n - 1 - i))) for i, v in enumerate(freshness_values)]

    def test_not_enough_data_returns_safe(self):
        from monitors.sla_predictor import SLAPredictor
        predictor = SLAPredictor()
        db = MagicMock()
        db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = (
            self._rows([10.0, 12.0])   # only 2 rows → < 4
        )
        result = predictor._predict_table(db, "FCT_ORDERS", "ANALYTICS")
        assert result.is_at_risk is False
        assert result.hours_until_breach is None

    def test_improving_trend_returns_safe(self):
        from monitors.sla_predictor import SLAPredictor
        predictor = SLAPredictor()
        db = MagicMock()
        # Freshness hours DECREASING over time = table getting fresher = slope < 0
        # Oldest observation has high freshness, most recent has low freshness
        db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = (
            self._rows([40.0, 35.0, 30.0, 25.0, 20.0, 15.0])
        )
        result = predictor._predict_table(db, "FCT_ORDERS", "ANALYTICS")
        assert result.is_at_risk is False
        assert result.trend_slope <= 0

    def test_worsening_trend_detects_breach(self):
        from monitors.sla_predictor import SLAPredictor
        predictor = SLAPredictor()
        db = MagicMock()
        # Freshness hours INCREASING over time = table getting staler = slope > 0
        # Oldest has low freshness, most recent has high freshness approaching critical
        db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = (
            self._rows([10.0, 15.0, 20.0, 25.0, 30.0, 35.0, 40.0, 45.0])
        )
        result = predictor._predict_table(db, "FCT_ORDERS", "ANALYTICS")
        assert result.trend_slope > 0

    def test_already_breached_table(self):
        from monitors.sla_predictor import SLAPredictor
        predictor = SLAPredictor()
        db = MagicMock()
        # All values above critical threshold (49h) with increasing trend
        db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = (
            self._rows([50.0, 55.0, 60.0, 62.0, 65.0, 67.0])
        )
        result = predictor._predict_table(db, "RPT_CHURN", "REPORTING")
        assert result.is_at_risk is True
        assert result.current_freshness_hours == 67.0


# ---------------------------------------------------------------------------
# AutoResolver
# ---------------------------------------------------------------------------

class TestAutoResolver:
    def test_freshness_resolved_when_ok(self):
        from monitors.auto_resolver import AutoResolver
        resolver = AutoResolver()
        inc = make_incident(source="freshness", affected_table="FCT_ORDERS")
        result = resolver._check_resolution(
            inc, MagicMock(),
            freshness_map={"FCT_ORDERS": "ok"},
            volume_history={},
            latest_dbt_statuses={},
        )
        assert result is not None
        assert "FCT_ORDERS" in result

    def test_freshness_not_resolved_when_still_stale(self):
        from monitors.auto_resolver import AutoResolver
        resolver = AutoResolver()
        inc = make_incident(source="freshness", affected_table="RPT_CHURN")
        result = resolver._check_resolution(
            inc, MagicMock(),
            freshness_map={"RPT_CHURN": "critical"},
            volume_history={},
            latest_dbt_statuses={},
        )
        assert result is None

    def test_volume_resolved_when_normalized(self):
        from monitors.auto_resolver import AutoResolver
        resolver = AutoResolver()
        inc = make_incident(source="volume", affected_table="FCT_ORDERS")
        # Current = 1001, history within normal range → |z| < 2
        result = resolver._check_resolution(
            inc, MagicMock(),
            freshness_map={},
            volume_history={"FCT_ORDERS": [1001, 998, 1002, 999, 1003]},
            latest_dbt_statuses={},
        )
        assert result is not None

    def test_dbt_resolved_when_success(self):
        from monitors.auto_resolver import AutoResolver
        resolver = AutoResolver()
        inc = make_incident(source="dbt", affected_table="stg_orders")
        result = resolver._check_resolution(
            inc, MagicMock(),
            freshness_map={},
            volume_history={},
            latest_dbt_statuses={"model.my_project.stg_orders": "success"},
        )
        assert result is not None
        assert "success" in result

    def test_volume_normalized_helper(self):
        from monitors.auto_resolver import AutoResolver
        assert AutoResolver._volume_normalized(1000, [995, 1005, 998, 1002, 1001])
        assert not AutoResolver._volume_normalized(50000, [995, 1005, 998, 1002, 1001])

    def test_mark_resolved_sets_fields(self):
        from monitors.auto_resolver import AutoResolver
        inc = make_incident()
        inc.description = "Original description."
        AutoResolver._mark_resolved(inc, "Table freshness restored.")
        assert inc.status == "resolved"
        assert inc.resolved_at is not None
        assert "AUTO-RESOLVED" in inc.description


# ---------------------------------------------------------------------------
# SmartAlertRouter
# ---------------------------------------------------------------------------

class TestSmartAlertRouter:
    def test_no_suppression_for_standalone_incident(self):
        from alerting.smart_router import SmartAlertRouter
        router = SmartAlertRouter(G=None)
        inc = make_incident()
        db = MagicMock()
        db.query.return_value.filter.return_value.count.return_value = 0
        suppressed, reason = router.should_suppress(inc, db)
        assert suppressed is False
        assert reason == ""

    def test_storm_detection_suppresses(self):
        from alerting.smart_router import SmartAlertRouter
        from config.settings import settings
        router = SmartAlertRouter(G=None)
        inc = make_incident()
        db = MagicMock()
        # Simulate more incidents than the threshold
        db.query.return_value.filter.return_value.count.return_value = settings.alert_storm_threshold + 2
        suppressed, reason = router.should_suppress(inc, db)
        assert suppressed is True
        assert "storm" in reason.lower()

    def test_root_cause_suppression_single_node_chain(self):
        """A chain with only one node (root itself) should NOT suppress."""
        from alerting.smart_router import SmartAlertRouter
        import networkx as nx
        G = nx.DiGraph()
        G.add_node("model.my_project.stg_orders")
        router = SmartAlertRouter(G=G)
        # chain with only 1 element → rule 1 skips (len(chain) < 2)
        inc = make_incident(
            root_cause_chain=["model.my_project.stg_orders"]
        )
        db = MagicMock()
        db.query.return_value.filter.return_value.count.return_value = 0
        suppressed, _ = router.should_suppress(inc, db)
        assert suppressed is False

    def test_root_cause_suppression_fires_with_upstream_alert(self):
        """If upstream root already has an alerted open incident, suppress."""
        from alerting.smart_router import SmartAlertRouter
        import networkx as nx
        G = nx.DiGraph()
        G.add_edge("model.my_project.stg_orders", "model.my_project.fct_orders")
        router = SmartAlertRouter(G=G)
        inc = make_incident(
            root_cause_chain=[
                "model.my_project.stg_orders",
                "model.my_project.fct_orders",
            ]
        )
        # Simulate upstream incident already open + alerted
        upstream_inc = make_incident(affected_table="stg_orders", alert_sent=True)
        db = MagicMock()
        # first() → returns the upstream incident (root cause rule)
        db.query.return_value.filter.return_value.first.return_value = upstream_inc
        # count() → 0 (storm rule doesn't fire)
        db.query.return_value.filter.return_value.count.return_value = 0
        suppressed, reason = router.should_suppress(inc, db)
        assert suppressed is True
        assert "suppression" in reason.lower()


# ---------------------------------------------------------------------------
# ColumnLineageAnalyzer
# ---------------------------------------------------------------------------

class TestColumnLineageAnalyzer:
    def _make_manifest(self, raw_sql_snippets: dict[str, str]):
        """Build a minimal DbtManifest for ColumnLineageAnalyzer."""
        from collectors.dbt_collector import DbtManifest, DbtNode
        from datetime import datetime as dt

        nodes = {}
        for uid, sql in raw_sql_snippets.items():
            model_name = uid.split(".")[-1]
            nodes[uid] = DbtNode(
                unique_id=uid,
                name=model_name,
                resource_type="model",
                database="PROD_DB",
                schema_name="ANALYTICS",
                depends_on=[],
                fqn=[],
                tags=[],
                raw_sql=sql,
            )
        return DbtManifest(
            invocation_id="test-inv",
            generated_at=dt.utcnow(),
            dbt_version="1.7.0",
            nodes=nodes,
            sources={},
            parent_map={},
            child_map={},
        )

    def test_affected_model_found_by_column(self):
        from lineage.column_lineage import ColumnLineageAnalyzer
        import networkx as nx

        manifest = self._make_manifest({
            "model.my_project.stg_orders": "SELECT order_id, amount FROM raw_orders",
            "model.my_project.fct_orders": "SELECT order_id, amount FROM stg_orders",
        })
        G = nx.DiGraph()
        G.add_node("model.my_project.stg_orders", name="stg_orders", resource_type="model")
        G.add_node("model.my_project.fct_orders", name="fct_orders", resource_type="model")
        G.add_edge("model.my_project.stg_orders", "model.my_project.fct_orders")

        analyzer = ColumnLineageAnalyzer(manifest, G)
        report = analyzer.analyze("stg_orders", "amount", "type_changed")
        assert report is not None
        assert "amount" in report.summary.lower() or "type_changed" in report.summary.lower()

    def test_no_impact_when_column_not_referenced(self):
        from lineage.column_lineage import ColumnLineageAnalyzer
        import networkx as nx

        manifest = self._make_manifest({
            "model.my_project.stg_orders": "SELECT order_id, amount FROM raw_orders",
            "model.my_project.fct_orders": "SELECT order_id, status FROM stg_orders",
        })
        G = nx.DiGraph()
        G.add_node("model.my_project.stg_orders", name="stg_orders", resource_type="model")
        G.add_node("model.my_project.fct_orders", name="fct_orders", resource_type="model")
        G.add_edge("model.my_project.stg_orders", "model.my_project.fct_orders")

        analyzer = ColumnLineageAnalyzer(manifest, G)
        report = analyzer.analyze("stg_orders", "totally_nonexistent_col_xyz", "removed")
        # No downstream model references this column
        assert len(report.affected_models) == 0

    def test_analyze_returns_report_object(self):
        from lineage.column_lineage import ColumnLineageAnalyzer, ColumnImpactReport
        import networkx as nx
        from collectors.dbt_collector import DbtManifest
        from datetime import datetime as dt

        G = nx.DiGraph()
        manifest = DbtManifest(
            invocation_id="x",
            generated_at=dt.utcnow(),
            dbt_version="1.7.0",
            nodes={},
            sources={},
            parent_map={},
            child_map={},
        )
        analyzer = ColumnLineageAnalyzer(manifest, G)
        report = analyzer.analyze("some_table", "some_col", "added")
        assert isinstance(report, ColumnImpactReport)
        assert isinstance(report.summary, str)
