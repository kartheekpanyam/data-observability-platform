"""Email alerter — sends HTML email via SMTP using Jinja2 template."""
from __future__ import annotations

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from jinja2 import Environment, FileSystemLoader

from config.settings import settings
from db.models import Incident

logger = logging.getLogger(__name__)

TEMPLATE_DIR = Path(__file__).parent / "templates"


class EmailAlerter:
    def __init__(self) -> None:
        env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)))
        self._template = env.get_template("email_alert.html.j2")

    def build_html(self, incident: Incident) -> str:
        root_chain = incident.root_cause_chain or []
        return self._template.render(
            title=incident.title,
            severity=incident.severity or "warning",
            source=incident.source or "unknown",
            description=incident.description or "",
            affected_table=incident.affected_table or "N/A",
            root_cause_chain=root_chain,
            opened_at=incident.opened_at.strftime("%Y-%m-%d %H:%M UTC"),
            dashboard_url=f"http://localhost:{settings.dashboard_port}",
            ai_summary=incident.ai_summary,
        )

    def send(self, incident: Incident, recipient: str) -> None:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"[{(incident.severity or 'warning').upper()}] {incident.title}"
        msg["From"] = settings.smtp_user
        msg["To"] = recipient
        msg.attach(MIMEText(self.build_html(incident), "html"))

        with smtplib.SMTP(settings.smtp_host, settings.smtp_port) as server:
            server.ehlo()
            server.starttls()
            server.login(settings.smtp_user, settings.smtp_password)
            server.sendmail(settings.smtp_user, recipient, msg.as_string())

        logger.info("Email sent to %s: %s", recipient, incident.title)
