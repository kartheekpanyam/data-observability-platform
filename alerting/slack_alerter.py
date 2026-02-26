"""Slack alerter — builds Block Kit payloads from Jinja2 template and POSTs to webhook."""
from __future__ import annotations

import json
import logging
from pathlib import Path

import requests
from jinja2 import Environment, FileSystemLoader

from config.settings import settings
from db.models import Incident

logger = logging.getLogger(__name__)

TEMPLATE_DIR = Path(__file__).parent / "templates"


class SlackAlerter:
    def __init__(self) -> None:
        env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)))
        self._template = env.get_template("slack_alert.json.j2")

    def build_payload(self, incident: Incident) -> dict:
        root_chain = incident.root_cause_chain or []
        chain_text = " → ".join(root_chain) if root_chain else "N/A"
        rendered = self._template.render(
            title=incident.title,
            severity=incident.severity or "warning",
            source=incident.source or "unknown",
            description=incident.description or "",
            affected_table=incident.affected_table or "N/A",
            root_cause_chain=chain_text,
            opened_at=incident.opened_at.strftime("%Y-%m-%d %H:%M UTC"),
            dashboard_url=f"http://localhost:{settings.dashboard_port}",
            ai_summary=incident.ai_summary,
        )
        return json.loads(rendered)

    def send(self, incident: Incident) -> None:
        payload = self.build_payload(incident)
        resp = requests.post(
            settings.slack_webhook_url,
            json=payload,
            timeout=10,
        )
        resp.raise_for_status()
        logger.info("Slack alert sent: %s", incident.title)
