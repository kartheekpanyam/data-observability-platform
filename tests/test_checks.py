"""Tests for freshness, volume, and schema drift checks."""
from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from collectors.snowflake_collector import ColumnInfo, TableFreshness
from checks.freshness_check import run_freshness_checks, freshness_violation_to_incident
from checks.volume_check import run_volume_check, compute_z_score
from checks.schema_check import detect_schema_drift, drift_event_to_incident


# ---------------------------------------------------------------------------
# Freshness
# ---------------------------------------------------------------------------

class TestFreshnessCheck:
    def _make_freshness(self, hours: float, status: str) -> TableFreshness:
        return TableFreshness(
            database="PROD_DB",
            schema_name="ANALYTICS",
            table_name="FCT_ORDERS",
            max_updated_at=datetime.utcnow() - timedelta(hours=hours),
            freshness_hours=hours,
            freshness_status=status,
        )

    def test_no_violations_for_ok(self):
        records = [self._make_freshness(5.0, "ok")]
        assert run_freshness_checks(records) == []

    def test_warning_produces_violation(self):
        records = [self._make_freshness(30.0, "warning")]
        violations = run_freshness_checks(records)
        assert len(violations) == 1
        assert violations[0].status == "warning"

    def test_critical_produces_violation(self):
        records = [self._make_freshness(60.0, "critical")]
        violations = run_freshness_checks(records)
        assert len(violations) == 1
        assert violations[0].status == "critical"

    def test_unknown_produces_violation(self):
        rec = TableFreshness("DB", "SCH", "TBL", None, None, "unknown")
        violations = run_freshness_checks([rec])
        assert len(violations) == 1

    def test_violation_to_incident_severity(self):
        records = [self._make_freshness(60.0, "critical")]
        v = run_freshness_checks(records)[0]
        inc = freshness_violation_to_incident(v)
        assert inc["severity"] == "critical"
        assert "FCT_ORDERS" in inc["title"]


# ---------------------------------------------------------------------------
# Volume
# ---------------------------------------------------------------------------

class TestVolumeCheck:
    def test_normal_count_returns_none(self):
        history = [1000, 1010, 990, 1005, 995, 1001, 1003]
        result = run_volume_check("orders", 1002, history)
        assert result is None

    def test_spike_detected(self):
        # Varied history so stdev > 0; current value is a massive spike
        history = [980, 1010, 990, 1005, 995, 1001, 1003]
        result = run_volume_check("orders", 50000, history)
        assert result is not None
        assert result.direction == "spike"
        assert result.z_score > 3

    def test_drop_detected(self):
        history = [980, 1010, 990, 1005, 995, 1001, 1003]
        result = run_volume_check("orders", 1, history)
        assert result is not None
        assert result.direction == "drop"
        assert result.z_score < -3

    def test_insufficient_history_returns_none(self):
        result = run_volume_check("orders", 500, [400, 450])
        assert result is None

    def test_zero_stdev_returns_none(self):
        history = [500, 500, 500, 500]
        # All same values → stdev == 0
        result = run_volume_check("orders", 500, history)
        assert result is None

    def test_z_score_formula(self):
        history = [100, 100, 100, 100]  # stdev=0 → None
        assert compute_z_score(100, history) is None

        history2 = [10, 20, 30, 40, 50]
        z = compute_z_score(200, history2)
        assert z is not None
        assert z > 0


# ---------------------------------------------------------------------------
# Schema drift
# ---------------------------------------------------------------------------

def _col(name: str, dtype: str, pos: int = 1) -> ColumnInfo:
    return ColumnInfo(
        database="PROD_DB",
        schema_name="ANALYTICS",
        table_name="FCT_ORDERS",
        column_name=name,
        data_type=dtype,
        is_nullable=True,
        ordinal_position=pos,
    )


class TestSchemaDriftCheck:
    def test_no_drift_returns_empty(self):
        cols = [_col("id", "NUMBER", 1), _col("name", "VARCHAR", 2)]
        assert detect_schema_drift(cols, cols) == []

    def test_added_column_detected(self):
        baseline = [_col("id", "NUMBER", 1)]
        current  = [_col("id", "NUMBER", 1), _col("email", "VARCHAR", 2)]
        drifts = detect_schema_drift(baseline, current)
        assert len(drifts) == 1
        assert drifts[0].drift_type == "added"
        assert drifts[0].column_name.upper() == "EMAIL"

    def test_removed_column_detected(self):
        baseline = [_col("id", "NUMBER", 1), _col("email", "VARCHAR", 2)]
        current  = [_col("id", "NUMBER", 1)]
        drifts = detect_schema_drift(baseline, current)
        assert len(drifts) == 1
        assert drifts[0].drift_type == "removed"

    def test_type_change_detected(self):
        baseline = [_col("amount", "NUMBER", 1)]
        current  = [_col("amount", "FLOAT", 1)]
        drifts = detect_schema_drift(baseline, current)
        assert len(drifts) == 1
        assert drifts[0].drift_type == "type_changed"
        assert drifts[0].old_type == "NUMBER"
        assert drifts[0].new_type == "FLOAT"

    def test_multiple_drifts_detected(self):
        baseline = [_col("id", "NUMBER", 1), _col("old_col", "VARCHAR", 2)]
        current  = [_col("id", "BIGINT", 1), _col("new_col", "DATE", 2)]
        drifts = detect_schema_drift(baseline, current)
        drift_types = {d.drift_type for d in drifts}
        assert "added" in drift_types
        assert "removed" in drift_types
        assert "type_changed" in drift_types

    def test_empty_current_returns_empty(self):
        baseline = [_col("id", "NUMBER", 1)]
        assert detect_schema_drift(baseline, []) == []

    def test_drift_to_incident_structure(self):
        baseline = [_col("amount", "NUMBER", 1)]
        current  = [_col("amount", "FLOAT", 1)]
        d = detect_schema_drift(baseline, current)[0]
        inc = drift_event_to_incident(d)
        assert inc["source"] == "schema"
        assert inc["severity"] == "warning"
        assert "amount" in inc["title"].lower()
