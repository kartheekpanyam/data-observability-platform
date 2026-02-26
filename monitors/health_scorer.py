"""
Health Scorer
=============
Computes a 0-100 composite health score per table on every collection cycle.

Score components (weights configurable via settings):
    Freshness  40%  →  ok=100  warning=60  critical=20  unknown=0
    Volume     35%  →  100 − min(100, |z_score| × 20), floored at 0
    Schema     25%  →  100 − (drift_events_last_7_days × 20), floored at 0

Trend detection compares the current score to the 7-day rolling average:
    improving   Δ > +5 points
    degrading   Δ < −5 points
    stable      otherwise

Persists one TableHealthScore row per table per cycle.
"""
from __future__ import annotations

import logging
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from config.settings import settings
from db.models import SchemaDrift, TableHealthScore, TableMetric
from db.session import SessionLocal

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Result dataclass (returned by scorer, separate from ORM model)
# ---------------------------------------------------------------------------

@dataclass
class HealthScoreResult:
    table_name: str
    schema_name: str
    database: str
    health_score: float
    freshness_score: float
    volume_score: float
    schema_score: float
    trend: str                           # improving | degrading | stable
    sla_hours_remaining: Optional[float]
    sla_breach_predicted_at: Optional[datetime]


# ---------------------------------------------------------------------------
# Scorer
# ---------------------------------------------------------------------------

class HealthScorer:
    """Computes and persists health scores for a list of monitored tables."""

    # Component-to-score mapping for freshness status
    FRESHNESS_MAP = {"ok": 100.0, "warning": 60.0, "critical": 20.0, "unknown": 0.0}

    def score_all(
        self,
        tables: list[dict],
        sla_predictions: Optional[dict[str, tuple[float, datetime]]] = None,
    ) -> list[HealthScoreResult]:
        """
        Score every table and persist results to SQLite.

        Args:
            tables:           MONITORED_TABLES list from DAG config.
            sla_predictions:  Optional dict table_name → (hours_remaining, breach_at)
                              injected from SLAPredictor to avoid double-querying.
        Returns:
            List of HealthScoreResult (one per table).
        """
        sla_predictions = sla_predictions or {}
        results: list[HealthScoreResult] = []
        scored_at = datetime.utcnow()

        db = SessionLocal()
        try:
            for t in tables:
                db_name, sch, tbl = t["database"], t["schema"], t["table"]
                try:
                    result = self._score_table(db, db_name, sch, tbl, scored_at, sla_predictions)
                    results.append(result)

                    db.add(TableHealthScore(
                        scored_at=scored_at,
                        database=db_name,
                        schema_name=sch,
                        table_name=tbl,
                        health_score=result.health_score,
                        freshness_score=result.freshness_score,
                        volume_score=result.volume_score,
                        schema_score=result.schema_score,
                        trend=result.trend,
                        sla_hours_remaining=result.sla_hours_remaining,
                        sla_breach_predicted_at=result.sla_breach_predicted_at,
                    ))
                except Exception as exc:
                    logger.warning("Health scoring failed for %s.%s.%s: %s", db_name, sch, tbl, exc)

            db.commit()
            logger.info("Health scores persisted for %d tables.", len(results))
        finally:
            db.close()

        return results

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _score_table(
        self,
        db,
        database: str,
        schema_name: str,
        table_name: str,
        scored_at: datetime,
        sla_predictions: dict,
    ) -> HealthScoreResult:

        # ── Freshness score ──────────────────────────────────────────
        latest_metric = (
            db.query(TableMetric)
            .filter_by(table_name=table_name, schema_name=schema_name)
            .order_by(TableMetric.collected_at.desc())
            .first()
        )
        freshness_status = (latest_metric.freshness_status or "unknown") if latest_metric else "unknown"
        freshness_score = self.FRESHNESS_MAP.get(freshness_status, 0.0)

        # ── Volume score (z-score over 8-obs window) ─────────────────
        history_rows = (
            db.query(TableMetric.row_count)
            .filter(
                TableMetric.table_name == table_name,
                TableMetric.schema_name == schema_name,
                TableMetric.row_count.isnot(None),
            )
            .order_by(TableMetric.collected_at.desc())
            .limit(8)
            .all()
        )
        history = [r[0] for r in history_rows]
        volume_score = self._compute_volume_score(history)

        # ── Schema score (drift events last 7 days) ──────────────────
        cutoff = scored_at - timedelta(days=7)
        drift_count = (
            db.query(SchemaDrift)
            .filter(
                SchemaDrift.table_name == table_name,
                SchemaDrift.schema_name == schema_name,
                SchemaDrift.detected_at >= cutoff,
            )
            .count()
        )
        schema_score = max(0.0, 100.0 - drift_count * 20.0)

        # ── Composite weighted score ─────────────────────────────────
        health_score = round(
            settings.health_freshness_weight * freshness_score
            + settings.health_volume_weight * volume_score
            + settings.health_schema_weight * schema_score,
            1,
        )

        # ── Trend (vs 7-day rolling average) ────────────────────────
        trend = self._compute_trend(db, table_name, schema_name, health_score, scored_at)

        # ── SLA prediction (injected) ────────────────────────────────
        sla_key = table_name
        sla_remaining, sla_breach_at = sla_predictions.get(sla_key, (None, None))

        return HealthScoreResult(
            table_name=table_name,
            schema_name=schema_name,
            database=database,
            health_score=health_score,
            freshness_score=freshness_score,
            volume_score=volume_score,
            schema_score=schema_score,
            trend=trend,
            sla_hours_remaining=sla_remaining,
            sla_breach_predicted_at=sla_breach_at,
        )

    @staticmethod
    def _compute_volume_score(history: list[int]) -> float:
        """Convert recent z-score into a 0-100 volume health score."""
        if len(history) < 4:
            return 100.0          # insufficient history → assume healthy
        current = history[0]
        past = history[1:]
        try:
            mean = statistics.mean(past)
            stdev = statistics.stdev(past)
            if stdev == 0:
                return 100.0
            z = abs((current - mean) / stdev)
            return max(0.0, round(100.0 - z * 20.0, 1))
        except Exception:
            return 100.0

    @staticmethod
    def _compute_trend(db, table_name: str, schema_name: str, current_score: float, now: datetime) -> str:
        """Compare current score to 7-day rolling average from stored scores."""
        cutoff = now - timedelta(days=7)
        past_scores = (
            db.query(TableHealthScore.health_score)
            .filter(
                TableHealthScore.table_name == table_name,
                TableHealthScore.schema_name == schema_name,
                TableHealthScore.scored_at >= cutoff,
                TableHealthScore.scored_at < now,
            )
            .all()
        )
        if not past_scores:
            return "stable"
        avg_past = statistics.mean(s[0] for s in past_scores)
        delta = current_score - avg_past
        if delta > 5:
            return "improving"
        if delta < -5:
            return "degrading"
        return "stable"
