"""
Shared pytest fixtures for the data observability platform test suite.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from unittest.mock import MagicMock

import pytest

from db.models import Incident, TableHealthScore, TableMetric, SchemaSnapshot


# ---------------------------------------------------------------------------
# Factories
# ---------------------------------------------------------------------------

def make_incident(
    *,
    source: str = "freshness",
    severity: str = "warning",
    title: str = "Test incident",
    affected_table: str = "FCT_ORDERS",
    status: str = "open",
    root_cause_chain: list | None = None,
    alert_sent: bool = False,
    ai_summary: dict | None = None,
    opened_at: datetime | None = None,
) -> Incident:
    inc = Incident(
        source=source,
        severity=severity,
        title=title,
        description="Test incident description.",
        affected_table=affected_table,
        status=status,
        root_cause_chain=root_cause_chain or [],
        alert_sent=alert_sent,
        ai_summary=ai_summary,
        opened_at=opened_at or datetime.utcnow(),
    )
    inc.id = 1
    return inc


def make_table_metric(
    table_name: str = "FCT_ORDERS",
    schema_name: str = "ANALYTICS",
    freshness_status: str = "ok",
    freshness_hours: float = 2.0,
    row_count: int = 1_000_000,
    collected_at: datetime | None = None,
) -> TableMetric:
    return TableMetric(
        collected_at=collected_at or datetime.utcnow(),
        database="PROD_DB",
        schema_name=schema_name,
        table_name=table_name,
        max_updated_at=datetime.utcnow() - timedelta(hours=freshness_hours),
        freshness_hours=freshness_hours,
        freshness_status=freshness_status,
        row_count=row_count,
        size_bytes=row_count * 300,
    )


def make_health_score(
    table_name: str = "FCT_ORDERS",
    health_score: float = 85.0,
    trend: str = "stable",
    scored_at: datetime | None = None,
) -> TableHealthScore:
    return TableHealthScore(
        scored_at=scored_at or datetime.utcnow(),
        database="PROD_DB",
        schema_name="ANALYTICS",
        table_name=table_name,
        health_score=health_score,
        freshness_score=100.0,
        volume_score=80.0,
        schema_score=100.0,
        trend=trend,
    )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def sample_incident():
    return make_incident()


@pytest.fixture
def sample_incident_with_ai():
    return make_incident(
        ai_summary={
            "root_cause_summary": "Upstream table failed due to ETL error.",
            "business_impact": "Daily sales report unavailable.",
            "remediation_steps": ["Check ETL logs", "Re-run pipeline", "Validate output"],
            "estimated_ttr_hours": 2.0,
            "confidence": "high",
        }
    )


@pytest.fixture
def sample_table_metric():
    return make_table_metric()


@pytest.fixture
def sample_health_score():
    return make_health_score()


@pytest.fixture
def mock_db():
    """Returns a MagicMock that mimics a SQLAlchemy Session."""
    db = MagicMock()
    db.query.return_value = db
    db.filter.return_value = db
    db.filter_by.return_value = db
    db.order_by.return_value = db
    db.limit.return_value = db
    db.first.return_value = None
    db.all.return_value = []
    db.count.return_value = 0
    return db
