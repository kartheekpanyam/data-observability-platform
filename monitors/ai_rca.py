"""
AI Root Cause Analyst
=====================
Uses the Anthropic Claude API to generate a structured, natural-language
incident intelligence report whenever a new incident is opened.

The report contains five fields (returned as a dict / stored as JSON):
    root_cause_summary    Plain-English explanation of what failed and why.
    business_impact       Which reports, dashboards, or processes are affected.
    remediation_steps     Ordered checklist to resolve the incident.
    estimated_ttr_hours   Best-effort time-to-resolution estimate (float).
    confidence            "high" | "medium" | "low" — based on context richness.

Graceful degradation:
    Returns None (silently) when ANTHROPIC_API_KEY is unset, AI_RCA_ENABLED
    is False, or the API call fails for any reason. The rest of the pipeline
    continues without interruption.

Usage:
    from monitors.ai_rca import AIRootCauseAnalyst

    analyst = AIRootCauseAnalyst()
    summary = analyst.analyze(incident, context)
    if summary:
        incident.ai_summary = summary
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Optional

from config.settings import settings
from db.models import Incident

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Context dataclass — collects surrounding metrics for richer prompting
# ---------------------------------------------------------------------------

@dataclass
class IncidentContext:
    freshness_hours: Optional[float] = None
    freshness_status: Optional[str] = None
    row_count: Optional[int] = None
    row_count_7d_avg: Optional[float] = None
    schema_drifts_last_7d: int = 0
    upstream_failure_count: int = 0
    downstream_impact_count: int = 0
    table_health_score: Optional[float] = None
    sla_hours_remaining: Optional[float] = None


# ---------------------------------------------------------------------------
# Analyst
# ---------------------------------------------------------------------------

class AIRootCauseAnalyst:
    """
    Wraps the Anthropic Messages API to generate structured RCA reports.
    Instantiate once; call `analyze()` per incident.
    """

    _SYSTEM_PROMPT = (
        "You are an expert data engineering observability analyst. "
        "You receive structured information about a data pipeline incident and produce "
        "a concise, actionable JSON report. Be specific, avoid filler phrases, "
        "and prioritise actionable remediation over explanation."
    )

    def __init__(self) -> None:
        self._client = None

    def _get_client(self):
        if self._client is None:
            import anthropic
            self._client = anthropic.Anthropic(api_key=settings.anthropic_api_key)
        return self._client

    def analyze(
        self,
        incident: Incident,
        context: Optional[IncidentContext] = None,
    ) -> Optional[dict[str, Any]]:
        """
        Generate an AI RCA report for *incident*.

        Returns a dict with keys:
            root_cause_summary, business_impact, remediation_steps,
            estimated_ttr_hours, confidence

        Returns None if AI is disabled or the API call fails.
        """
        if not settings.ai_rca_enabled or not settings.anthropic_api_key:
            logger.debug("AI RCA skipped (disabled or no API key).")
            return None

        try:
            prompt = self._build_prompt(incident, context or IncidentContext())
            client = self._get_client()
            response = client.messages.create(
                model=settings.ai_rca_model,
                max_tokens=1024,
                system=self._SYSTEM_PROMPT,
                messages=[{"role": "user", "content": prompt}],
            )
            raw = response.content[0].text.strip()
            # Strip markdown code fences if model wraps in ```json
            if raw.startswith("```"):
                raw = raw.split("```")[1]
                if raw.startswith("json"):
                    raw = raw[4:]
            report = json.loads(raw)
            self._validate_report(report)
            logger.info("AI RCA generated for incident %s (confidence=%s).", incident.id, report.get("confidence"))
            return report
        except Exception as exc:
            logger.warning("AI RCA failed for incident %s: %s", incident.id, exc)
            return None

    # ------------------------------------------------------------------
    # Prompt construction
    # ------------------------------------------------------------------

    def _build_prompt(self, incident: Incident, ctx: IncidentContext) -> str:
        chain = incident.root_cause_chain or []
        chain_str = " → ".join(n.split(".")[-1] for n in chain) if chain else "N/A"

        context_lines: list[str] = []
        if ctx.freshness_hours is not None:
            context_lines.append(f"- Table freshness: {ctx.freshness_hours:.1f}h ago (status: {ctx.freshness_status})")
        if ctx.row_count is not None:
            avg_str = f", 7-day avg {ctx.row_count_7d_avg:,.0f}" if ctx.row_count_7d_avg else ""
            context_lines.append(f"- Row count: {ctx.row_count:,}{avg_str}")
        if ctx.schema_drifts_last_7d:
            context_lines.append(f"- Schema drift events (last 7 days): {ctx.schema_drifts_last_7d}")
        if ctx.upstream_failure_count:
            context_lines.append(f"- Upstream failures in lineage graph: {ctx.upstream_failure_count}")
        if ctx.downstream_impact_count:
            context_lines.append(f"- Downstream models affected: {ctx.downstream_impact_count}")
        if ctx.table_health_score is not None:
            context_lines.append(f"- Table health score: {ctx.table_health_score:.1f}/100")
        if ctx.sla_hours_remaining is not None:
            context_lines.append(
                f"- SLA: {'BREACHED' if ctx.sla_hours_remaining < 0 else f'{ctx.sla_hours_remaining:.1f}h remaining'}"
            )

        context_block = "\n".join(context_lines) if context_lines else "No additional context available."

        return f"""A data pipeline incident has been detected. Analyze it and respond with ONLY a JSON object.

INCIDENT:
  Source:         {incident.source}
  Severity:       {incident.severity}
  Title:          {incident.title}
  Description:    {incident.description}
  Affected Table: {incident.affected_table or "N/A"}
  Opened At:      {incident.opened_at.strftime("%Y-%m-%d %H:%M UTC")}

ROOT CAUSE CHAIN (upstream → failing node):
  {chain_str}

METRICS CONTEXT:
{context_block}

Respond with ONLY this JSON structure (no markdown, no explanation):
{{
  "root_cause_summary": "<1-2 sentences: what broke and the most likely underlying cause>",
  "business_impact": "<which downstream reports, dashboards, or SLAs are at risk>",
  "remediation_steps": [
    "<step 1>",
    "<step 2>",
    "<step 3>"
  ],
  "estimated_ttr_hours": <float: realistic time-to-resolution>,
  "confidence": "<high|medium|low>"
}}"""

    @staticmethod
    def _validate_report(report: dict) -> None:
        required = {"root_cause_summary", "business_impact", "remediation_steps", "estimated_ttr_hours", "confidence"}
        missing = required - set(report.keys())
        if missing:
            raise ValueError(f"AI report missing keys: {missing}")
        if not isinstance(report["remediation_steps"], list):
            raise ValueError("remediation_steps must be a list")
        if report["confidence"] not in ("high", "medium", "low"):
            raise ValueError(f"Invalid confidence: {report['confidence']}")
