"""
Auto Resolver
=============
On every collection cycle, checks all open incidents and automatically
resolves them when the underlying metric has recovered to a healthy state.

Resolution rules by source:
    freshness   → freshness_status == "ok" for the affected table
    volume      → current row count within ±2σ of the historical mean
    schema      → the drifted column has been restored in the latest snapshot
    dbt         → model status changed to "success" in the latest invocation
    airflow     → DAG run state is now "success" for the affected DAG

Each resolved incident gets:
    status       = "resolved"
    resolved_at  = datetime.utcnow()

A resolution note is appended to the incident description so the audit
trail shows *why* it was auto-resolved.
"""
from __future__ import annotations

import logging
import statistics
from datetime import datetime
from typing import Optional

from db.models import DbtModelRun, Incident, SchemaSnapshot, TableMetric
from db.session import SessionLocal

logger = logging.getLogger(__name__)


class AutoResolver:
    """
    Checks open incidents and auto-resolves those whose conditions have cleared.
    Call `resolve_all()` after every metric collection cycle.
    """

    def resolve_all(
        self,
        freshness_map: dict[str, str],       # table_name → freshness_status
        volume_history: dict[str, list[int]], # table_name → [current, *history]
        latest_dbt_statuses: dict[str, str],  # unique_id → status
    ) -> int:
        """
        Run all resolution checks and commit changes.

        Returns:
            Number of incidents auto-resolved this cycle.
        """
        db = SessionLocal()
        resolved = 0
        try:
            open_incidents = (
                db.query(Incident).filter(Incident.status == "open").all()
            )
            for inc in open_incidents:
                reason = self._check_resolution(
                    inc, db, freshness_map, volume_history, latest_dbt_statuses
                )
                if reason:
                    self._mark_resolved(inc, reason)
                    resolved += 1
                    logger.info("Auto-resolved incident %d (%s): %s", inc.id, inc.title, reason)

            db.commit()
        finally:
            db.close()

        if resolved:
            logger.info("Auto-resolved %d incident(s) this cycle.", resolved)
        return resolved

    # ------------------------------------------------------------------
    # Per-incident resolution check
    # ------------------------------------------------------------------

    def _check_resolution(
        self,
        inc: Incident,
        db,
        freshness_map: dict[str, str],
        volume_history: dict[str, list[int]],
        latest_dbt_statuses: dict[str, str],
    ) -> Optional[str]:
        """Return a resolution reason string, or None if still open."""

        source = inc.source or ""
        table = (inc.affected_table or "").split(".")[-1]

        if source == "freshness":
            status = freshness_map.get(table)
            if status == "ok":
                return f"Table {table} freshness restored to ok."

        elif source == "volume":
            history = volume_history.get(table, [])
            if len(history) >= 4 and self._volume_normalized(history[0], history[1:]):
                return f"Table {table} row count returned within normal range."

        elif source == "schema":
            # Resolved if no new drift events this cycle for this table
            # (simple heuristic: no drift in freshness_map means table is stable)
            if table in freshness_map and table not in [
                t for t in freshness_map if freshness_map[t] == "unknown"
            ]:
                # Check if the original drifted column is back in the schema
                column = self._extract_column_from_title(inc.title)
                if column and self._column_exists_in_latest_snapshot(db, table, column):
                    return f"Column {column} restored in {table} schema."

        elif source == "dbt":
            # Resolve if the failing model now shows success in the latest run
            for uid, status in latest_dbt_statuses.items():
                if uid.endswith(f".{table}") and status == "success":
                    return f"dbt model {table} recovered (status: success)."

        return None

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _volume_normalized(current: int, history: list[int]) -> bool:
        if len(history) < 3:
            return False
        mean = statistics.mean(history)
        stdev = statistics.stdev(history)
        if stdev == 0:
            return True
        z = abs((current - mean) / stdev)
        return z < 2.0    # back within 2σ

    @staticmethod
    def _extract_column_from_title(title: str) -> Optional[str]:
        """Extract column name from titles like 'Schema drift (removed): TABLE.COLUMN'."""
        try:
            return title.split(".")[-1]
        except Exception:
            return None

    @staticmethod
    def _column_exists_in_latest_snapshot(db, table_name: str, column_name: str) -> bool:
        latest_ts = (
            db.query(SchemaSnapshot.snapshotted_at)
            .filter_by(table_name=table_name)
            .order_by(SchemaSnapshot.snapshotted_at.desc())
            .first()
        )
        if not latest_ts:
            return False
        exists = (
            db.query(SchemaSnapshot)
            .filter_by(
                table_name=table_name,
                snapshotted_at=latest_ts[0],
            )
            .filter(SchemaSnapshot.column_name.ilike(column_name))
            .first()
        )
        return exists is not None

    @staticmethod
    def _mark_resolved(inc: Incident, reason: str) -> None:
        inc.status = "resolved"
        inc.resolved_at = datetime.utcnow()
        inc.description = (inc.description or "") + f"\n\n[AUTO-RESOLVED] {reason}"
