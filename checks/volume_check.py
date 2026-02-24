"""
Volume Check
============
Detects anomalous row-count changes using a rolling z-score.
Flags tables where the current count deviates > N standard deviations
from the recent historical mean (default window: 7 observations).
"""
from __future__ import annotations

import statistics
from dataclasses import dataclass
from typing import Optional

from config.settings import settings


@dataclass
class VolumeAnomaly:
    table_name: str
    current_count: int
    historical_mean: float
    historical_std: float
    z_score: float
    direction: str   # spike | drop


def compute_z_score(current: int, history: list[int]) -> Optional[float]:
    """Return z-score of *current* relative to *history*, or None if insufficient data."""
    if len(history) < 3:
        return None
    mean = statistics.mean(history)
    stdev = statistics.stdev(history)
    if stdev == 0:
        return None
    return (current - mean) / stdev


def run_volume_check(
    table_name: str,
    current_count: int,
    history: list[int],
) -> Optional[VolumeAnomaly]:
    """
    Returns a VolumeAnomaly if *current_count* is anomalous, else None.

    Args:
        table_name:    Fully qualified table name for labelling.
        current_count: Today's row count.
        history:       Previous N row counts (oldest first, excludes today).
    """
    z = compute_z_score(current_count, history)
    if z is None:
        return None
    threshold = settings.volume_anomaly_z_score
    if abs(z) >= threshold:
        return VolumeAnomaly(
            table_name=table_name,
            current_count=current_count,
            historical_mean=statistics.mean(history),
            historical_std=statistics.stdev(history),
            z_score=z,
            direction="spike" if z > 0 else "drop",
        )
    return None


def volume_anomaly_to_incident(a: VolumeAnomaly) -> dict:
    return {
        "source": "volume",
        "severity": "warning",
        "title": f"Volume {a.direction}: {a.table_name}",
        "description": (
            f"Row count {a.current_count:,} "
            f"(z={a.z_score:.2f}, historical mean={a.historical_mean:,.0f}, "
            f"std={a.historical_std:,.0f})."
        ),
        "affected_table": a.table_name,
        "root_cause_chain": [],
    }
