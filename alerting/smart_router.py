"""
Smart Alert Router
==================
Prevents alert storms by applying two suppression rules before any alert
is dispatched to Slack or email.

Rule 1 — Root-cause suppression
    If the direct root-cause ancestor of this incident's failing node already
    has an open, alerted incident, suppress this alert.
    Rationale: the upstream alert already covers the cascade; sending N alerts
    for one root failure is pure noise.

Rule 2 — Storm detection
    If ≥ ALERT_STORM_THRESHOLD incidents opened within the same 5-minute
    window, suppress all individual alerts and instead dispatch a single
    "alert storm" summary batch alert.
    Rationale: a mass failure (e.g. Snowflake outage) would otherwise
    flood the channel with hundreds of identical messages.

Usage:
    router = SmartAlertRouter(lineage_graph)
    should_send, reason = router.should_suppress(incident, db)
    if not should_send:
        logger.info("Suppressed: %s", reason)
        return

The existing AlertManager 4-hour deduplication window remains as a third
layer, active regardless of this router.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Optional

import networkx as nx

from config.settings import settings
from db.models import Incident

logger = logging.getLogger(__name__)

STORM_WINDOW_MINUTES = 5


class SmartAlertRouter:
    """
    Decides whether an alert should be sent or suppressed.

    Args:
        G: The dbt lineage DiGraph (parent → child direction).
           Pass None to skip root-cause suppression (e.g. non-dbt incidents).
    """

    def __init__(self, G: Optional[nx.DiGraph] = None) -> None:
        self.G = G

    def should_suppress(self, incident: Incident, db) -> tuple[bool, str]:
        """
        Evaluate both suppression rules.

        Returns:
            (True, reason)  → suppress this alert
            (False, "")     → allow dispatch
        """
        # Rule 1: Root-cause suppression
        if self.G is not None and incident.root_cause_chain:
            suppressed, reason = self._check_root_cause_suppression(incident, db)
            if suppressed:
                incident.suppressed = True
                return True, reason

        # Rule 2: Alert storm detection
        suppressed, reason = self._check_storm(incident, db)
        if suppressed:
            incident.suppressed = True
            return True, reason

        return False, ""

    # ------------------------------------------------------------------
    # Rule 1: Root-cause suppression
    # ------------------------------------------------------------------

    def _check_root_cause_suppression(
        self, incident: Incident, db
    ) -> tuple[bool, str]:
        chain = incident.root_cause_chain or []
        if len(chain) < 2:
            return False, ""

        root_node_id = chain[0]     # first element = root cause
        root_name = root_node_id.split(".")[-1]

        cutoff = datetime.utcnow() - timedelta(hours=settings.alert_suppression_window_hours)
        root_incident = (
            db.query(Incident)
            .filter(
                Incident.affected_table == root_name,
                Incident.status == "open",
                Incident.alert_sent == True,
                Incident.opened_at >= cutoff,
            )
            .first()
        )

        if root_incident:
            reason = (
                f"Root-cause suppression: upstream incident #{root_incident.id} "
                f"('{root_incident.title}') already alerted."
            )
            logger.info("Suppressing %s — %s", incident.title, reason)
            return True, reason

        return False, ""

    # ------------------------------------------------------------------
    # Rule 2: Alert storm detection
    # ------------------------------------------------------------------

    def _check_storm(self, incident: Incident, db) -> tuple[bool, str]:
        storm_start = datetime.utcnow() - timedelta(minutes=STORM_WINDOW_MINUTES)
        recent_count = (
            db.query(Incident)
            .filter(
                Incident.opened_at >= storm_start,
                Incident.id != incident.id,
            )
            .count()
        )

        if recent_count >= settings.alert_storm_threshold:
            reason = (
                f"Alert storm detected: {recent_count + 1} incidents opened "
                f"in the last {STORM_WINDOW_MINUTES} minutes. "
                f"Suppressing individual alert to prevent channel flood."
            )
            logger.warning(reason)
            return True, reason

        return False, ""
