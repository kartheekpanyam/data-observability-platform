"""
Alert Manager
=============
Central dispatcher that:
  1. Deduplicates alerts within a 4-hour window.
  2. Routes to Slack webhook and SMTP email.
  3. Writes an AlertLog row for every dispatch attempt.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from db.models import AlertLog, Incident
from db.session import SessionLocal
from alerting.slack_alerter import SlackAlerter
from alerting.email_alerter import EmailAlerter
from config.settings import settings

logger = logging.getLogger(__name__)

DEDUP_WINDOW_HOURS = 4


class AlertManager:
    def __init__(self) -> None:
        self.slack = SlackAlerter()
        self.email = EmailAlerter()

    def dispatch(self, incident: Incident) -> None:
        """Check deduplication, then send Slack + email. Updates AlertLog."""
        db = SessionLocal()
        try:
            # Deduplication: skip if the same title was successfully alerted recently
            cutoff = datetime.utcnow() - timedelta(hours=DEDUP_WINDOW_HOURS)
            existing = (
                db.query(AlertLog)
                .join(Incident, AlertLog.incident_id == Incident.id)
                .filter(
                    Incident.title == incident.title,
                    AlertLog.sent_at >= cutoff,
                    AlertLog.status == "sent",
                )
                .first()
            )
            if existing:
                logger.info("Suppressed duplicate alert: %s", incident.title)
                return

            self._send_slack(db, incident)
            self._send_email(db, incident)

            incident.alert_sent = True
            db.commit()
        finally:
            db.close()

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _send_slack(self, db, incident: Incident) -> None:
        log = AlertLog(
            incident_id=incident.id,
            channel="slack",
            recipient=settings.slack_channel,
        )
        try:
            self.slack.send(incident)
            log.status = "sent"
            log.response_code = 200
        except Exception as exc:
            log.status = "failed"
            log.error_message = str(exc)
            logger.error("Slack alert failed for '%s': %s", incident.title, exc)
        finally:
            db.add(log)

    def _send_email(self, db, incident: Incident) -> None:
        for recipient in settings.alert_recipients:
            log = AlertLog(
                incident_id=incident.id,
                channel="email",
                recipient=recipient,
            )
            try:
                self.email.send(incident, recipient)
                log.status = "sent"
            except Exception as exc:
                log.status = "failed"
                log.error_message = str(exc)
                logger.error("Email alert failed for %s: %s", recipient, exc)
            finally:
                db.add(log)
