"""
Schema Drift Check
==================
Compares two column-level snapshots of the same table and returns
DriftEvent objects describing any structural changes.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from collectors.snowflake_collector import ColumnInfo


@dataclass
class DriftEvent:
    table_name: str
    drift_type: str         # added | removed | type_changed
    column_name: str
    old_type: Optional[str] = None
    new_type: Optional[str] = None


def detect_schema_drift(
    baseline: list[ColumnInfo],
    current: list[ColumnInfo],
) -> list[DriftEvent]:
    """
    Compare two column snapshots for the same table.

    Args:
        baseline: Previous snapshot (older).
        current:  Latest snapshot (newer).

    Returns:
        List of DriftEvent describing added, removed, or type-changed columns.
    """
    if not current:
        return []

    table_name = f"{current[0].schema_name}.{current[0].table_name}"
    baseline_map = {c.column_name.upper(): c for c in baseline}
    current_map = {c.column_name.upper(): c for c in current}
    drifts: list[DriftEvent] = []

    # Added columns
    for col in set(current_map) - set(baseline_map):
        drifts.append(
            DriftEvent(
                table_name=table_name,
                drift_type="added",
                column_name=col,
                new_type=current_map[col].data_type,
            )
        )

    # Removed columns
    for col in set(baseline_map) - set(current_map):
        drifts.append(
            DriftEvent(
                table_name=table_name,
                drift_type="removed",
                column_name=col,
                old_type=baseline_map[col].data_type,
            )
        )

    # Type changes
    for col in set(baseline_map) & set(current_map):
        if baseline_map[col].data_type != current_map[col].data_type:
            drifts.append(
                DriftEvent(
                    table_name=table_name,
                    drift_type="type_changed",
                    column_name=col,
                    old_type=baseline_map[col].data_type,
                    new_type=current_map[col].data_type,
                )
            )

    return drifts


def drift_event_to_incident(d: DriftEvent) -> dict:
    description = {
        "added": f"Column `{d.column_name}` ({d.new_type}) was added.",
        "removed": f"Column `{d.column_name}` ({d.old_type}) was removed.",
        "type_changed": (
            f"Column `{d.column_name}` type changed: "
            f"{d.old_type} → {d.new_type}."
        ),
    }.get(d.drift_type, f"Schema drift detected on `{d.column_name}`.")

    return {
        "source": "schema",
        "severity": "warning",
        "title": f"Schema drift ({d.drift_type}): {d.table_name}.{d.column_name}",
        "description": description,
        "affected_table": d.table_name,
        "root_cause_chain": [],
    }
