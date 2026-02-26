"""
SLA Breach Predictor
====================
Fits a linear trend to the last N freshness_hours readings for each table
and projects forward to predict when the current trajectory will cross the
critical_hours SLA threshold.

Algorithm:
    1. Fetch the last `sla_history_window` TableMetric rows (freshness_hours).
    2. Fit y = a·x + b via numpy least-squares (x = collection index 0…N-1).
    3. Solve for x_breach where a·x_breach + b = critical_hours.
    4. Convert x_breach (future collection cycles) to a wall-clock datetime.
    5. Return hours_until_breach and breach timestamp.

Interpretation:
    hours_until_breach < 0            → SLA already breached
    0 ≤ hours_until_breach < warning  → at risk (alert)
    hours_until_breach ≥ warning      → safe for now
    slope ≤ 0                         → freshness improving, no breach predicted

confidence (R²):
    > 0.8   high
    > 0.5   medium
    ≤ 0.5   low
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

import numpy as np

from config.settings import settings
from db.models import TableMetric
from db.session import SessionLocal

logger = logging.getLogger(__name__)

COLLECTION_INTERVAL_HOURS = 1.0   # matches DAG @hourly schedule


@dataclass
class SLAPrediction:
    table_name: str
    current_freshness_hours: Optional[float]
    hours_until_breach: Optional[float]     # None = safe (slope ≤ 0 or not enough data)
    predicted_breach_at: Optional[datetime]
    trend_slope: float                       # hours of staleness gained per collection cycle
    confidence: str                          # high | medium | low
    is_at_risk: bool                         # breach predicted within warning window


class SLAPredictor:
    """Predicts SLA breaches for all monitored tables."""

    def predict_all(self, tables: list[dict]) -> dict[str, SLAPrediction]:
        """
        Returns a dict: table_name → SLAPrediction.
        Tables with insufficient history or improving trends have
        hours_until_breach=None and is_at_risk=False.
        """
        predictions: dict[str, SLAPrediction] = {}
        db = SessionLocal()
        try:
            for t in tables:
                tbl = t["table"]
                sch = t["schema"]
                try:
                    pred = self._predict_table(db, tbl, sch)
                    predictions[tbl] = pred
                    if pred.is_at_risk:
                        logger.warning(
                            "SLA at risk: %s.%s — breach in %.1fh (confidence=%s)",
                            sch, tbl, pred.hours_until_breach, pred.confidence,
                        )
                except Exception as exc:
                    logger.warning("SLA prediction failed for %s: %s", tbl, exc)
        finally:
            db.close()
        return predictions

    # ------------------------------------------------------------------
    # Per-table prediction
    # ------------------------------------------------------------------

    def _predict_table(self, db, table_name: str, schema_name: str) -> SLAPrediction:
        n = settings.sla_history_window
        rows = (
            db.query(TableMetric.freshness_hours, TableMetric.collected_at)
            .filter(
                TableMetric.table_name == table_name,
                TableMetric.schema_name == schema_name,
                TableMetric.freshness_hours.isnot(None),
            )
            .order_by(TableMetric.collected_at.asc())
            .limit(n)
            .all()
        )

        current_freshness = rows[-1][0] if rows else None

        _safe = SLAPrediction(
            table_name=table_name,
            current_freshness_hours=current_freshness,
            hours_until_breach=None,
            predicted_breach_at=None,
            trend_slope=0.0,
            confidence="low",
            is_at_risk=False,
        )

        if len(rows) < 4:
            return _safe

        y = np.array([r[0] for r in rows], dtype=float)
        x = np.arange(len(y), dtype=float)

        # Linear regression via numpy polyfit (degree 1)
        coeffs, residuals, *_ = np.polyfit(x, y, 1, full=True)
        slope, intercept = float(coeffs[0]), float(coeffs[1])

        # R² confidence
        ss_res = float(residuals[0]) if len(residuals) else float(np.sum((y - np.polyval(coeffs, x)) ** 2))
        ss_tot = float(np.sum((y - np.mean(y)) ** 2))
        r_squared = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
        confidence = "high" if r_squared > 0.8 else "medium" if r_squared > 0.5 else "low"

        if slope <= 0:
            # Freshness improving — no breach on this trajectory
            return SLAPrediction(
                table_name=table_name,
                current_freshness_hours=current_freshness,
                hours_until_breach=None,
                predicted_breach_at=None,
                trend_slope=slope,
                confidence=confidence,
                is_at_risk=False,
            )

        # Solve: slope * x_breach + intercept = critical_hours
        critical = float(settings.freshness_critical_hours)
        x_breach = (critical - intercept) / slope     # in collection-cycle units
        current_x = float(len(y) - 1)
        cycles_until_breach = x_breach - current_x
        hours_until_breach = cycles_until_breach * COLLECTION_INTERVAL_HOURS

        predicted_breach_at = None
        if hours_until_breach > 0:
            predicted_breach_at = datetime.utcnow() + timedelta(hours=hours_until_breach)

        warning_h = settings.sla_warning_hours_before_breach
        is_at_risk = 0 < hours_until_breach < warning_h or hours_until_breach <= 0

        return SLAPrediction(
            table_name=table_name,
            current_freshness_hours=current_freshness,
            hours_until_breach=round(hours_until_breach, 1),
            predicted_breach_at=predicted_breach_at,
            trend_slope=round(slope, 3),
            confidence=confidence,
            is_at_risk=is_at_risk,
        )
