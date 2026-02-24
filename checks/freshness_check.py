"""
Freshness Check
===============
Compares per-table freshness_hours against configured warning/critical thresholds
and returns FreshnessViolation objects ready to be promoted to Incidents.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from collectors.snowflake_collector import TableFreshness
from config.settings import settings


@dataclass
class FreshnessViolation:
    table_name: str
    freshness_hours: Optional[float]
    status: str         # warning | critical | unknown
    threshold_hours: int


def run_freshness_checks(
    freshness_records: list[TableFreshness],
) -> list[FreshnessViolation]:
    """Return violations from a list of freshness measurements."""
    violations: list[FreshnessViolation] = []
    for rec in freshness_records:
        if rec.freshness_status in ("warning", "critical", "unknown"):
            violations.append(
                FreshnessViolation(
                    table_name=f"{rec.schema_name}.{rec.table_name}",
                    freshness_hours=rec.freshness_hours,
                    status=rec.freshness_status,
                    threshold_hours=(
                        settings.freshness_warning_hours
                        if rec.freshness_status == "warning"
                        else settings.freshness_critical_hours
                    ),
                )
            )
    return violations


def freshness_violation_to_incident(v: FreshnessViolation) -> dict:
    """Convert a FreshnessViolation to a dict suitable for creating an Incident."""
    hours_str = f"{v.freshness_hours:.1f}h" if v.freshness_hours is not None else "unknown"
    return {
        "source": "freshness",
        "severity": "critical" if v.status == "critical" else "warning",
        "title": f"Freshness {v.status}: {v.table_name}",
        "description": (
            f"Table {v.table_name} last updated {hours_str} ago "
            f"(threshold: {v.threshold_hours}h)."
        ),
        "affected_table": v.table_name,
        "root_cause_chain": [],
    }
