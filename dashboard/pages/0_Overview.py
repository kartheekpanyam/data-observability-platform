"""
Executive Overview — the landing dashboard page.
Shows overall pipeline health score, SLA breach predictions,
critical incidents, and an AI-generated pipeline intelligence summary.
"""
from __future__ import annotations

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from datetime import datetime, timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from config.settings import settings
from db.session import SessionLocal
from db.models import Incident, TableHealthScore, AlertLog

st.set_page_config(page_title="Overview", layout="wide")
st.title("📡 Pipeline Health Overview")
st.caption(f"Last refreshed: {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}")

# ── Auto-refresh every 60 s ─────────────────────────────────────────────────
if st.sidebar.button("🔄 Refresh now"):
    st.cache_data.clear()
    st.rerun()

# ── Load data ────────────────────────────────────────────────────────────────
db = SessionLocal()
now = datetime.utcnow()

latest_scores_raw = (
    db.query(TableHealthScore)
    .filter(TableHealthScore.scored_at >= now - timedelta(hours=2))
    .order_by(TableHealthScore.scored_at.desc())
    .all()
)
open_incidents = db.query(Incident).filter(Incident.status == "open").all()
critical_incidents = (
    db.query(Incident)
    .filter(Incident.status == "open", Incident.severity == "critical")
    .order_by(Incident.opened_at.desc())
    .limit(5)
    .all()
)
alerts_today = (
    db.query(AlertLog)
    .filter(AlertLog.sent_at >= now - timedelta(hours=24))
    .count()
)
score_history = (
    db.query(TableHealthScore)
    .filter(TableHealthScore.scored_at >= now - timedelta(days=7))
    .order_by(TableHealthScore.scored_at.asc())
    .all()
)
sla_at_risk = [
    s for s in latest_scores_raw
    if s.sla_hours_remaining is not None and 0 < s.sla_hours_remaining < settings.sla_warning_hours_before_breach
]
sla_breached = [
    s for s in latest_scores_raw
    if s.sla_hours_remaining is not None and s.sla_hours_remaining <= 0
]
db.close()

# Deduplicate to one score per table (latest)
seen: set[str] = set()
latest_scores: list = []
for s in latest_scores_raw:
    if s.table_name not in seen:
        latest_scores.append(s)
        seen.add(s.table_name)

overall_score = (
    round(sum(s.health_score for s in latest_scores) / len(latest_scores), 1)
    if latest_scores else 0.0
)

# ── KPI row ──────────────────────────────────────────────────────────────────
k1, k2, k3, k4, k5 = st.columns(5)

# Gauge chart for overall health
fig_gauge = go.Figure(go.Indicator(
    mode="gauge+number",
    value=overall_score,
    title={"text": "Pipeline Health", "font": {"size": 14}},
    gauge={
        "axis": {"range": [0, 100], "tickwidth": 1},
        "bar": {"color": (
            "#28a745" if overall_score >= 80
            else "#ffc107" if overall_score >= 60
            else "#dc3545"
        )},
        "steps": [
            {"range": [0, 60],   "color": "#fff0f0"},
            {"range": [60, 80],  "color": "#fff8e1"},
            {"range": [80, 100], "color": "#f0fff4"},
        ],
        "threshold": {"line": {"color": "black", "width": 2}, "value": 80},
    },
    number={"suffix": "/100", "font": {"size": 28}},
))
fig_gauge.update_layout(height=200, margin=dict(t=30, b=0, l=20, r=20))
k1.plotly_chart(fig_gauge, use_container_width=True)

k2.metric("Open Incidents",   len(open_incidents),  delta_color="inverse")
k3.metric("Critical",         len(critical_incidents), delta_color="inverse")
k4.metric("SLA at Risk",      len(sla_at_risk) + len(sla_breached), delta_color="inverse")
k5.metric("Alerts (24h)",     alerts_today)

st.divider()

# ── Health score trend (7-day sparklines) ────────────────────────────────────
col_trend, col_sla = st.columns([3, 2])

with col_trend:
    st.subheader("Health Score Trend — Last 7 Days")
    if score_history:
        hist_df = pd.DataFrame([{
            "scored_at": s.scored_at,
            "table_name": s.table_name,
            "health_score": s.health_score,
            "trend": s.trend,
        } for s in score_history])

        # Pick the 6 most variable tables (most interesting to display)
        variability = (
            hist_df.groupby("table_name")["health_score"]
            .std()
            .nlargest(6)
            .index.tolist()
        )
        plot_df = hist_df[hist_df["table_name"].isin(variability)]

        fig_trend = go.Figure()
        PALETTE = ["#0d6efd", "#dc3545", "#ffc107", "#28a745", "#6f42c1", "#fd7e14"]
        for i, tbl in enumerate(variability):
            tdf = plot_df[plot_df["table_name"] == tbl].sort_values("scored_at")
            fig_trend.add_trace(go.Scatter(
                x=tdf["scored_at"], y=tdf["health_score"],
                mode="lines+markers", name=tbl,
                line={"color": PALETTE[i % len(PALETTE)], "width": 2},
                marker={"size": 4},
            ))
        fig_trend.add_hline(y=80, line_dash="dot", line_color="green",
                            annotation_text="Healthy threshold")
        fig_trend.add_hline(y=60, line_dash="dot", line_color="orange",
                            annotation_text="Warning threshold")
        fig_trend.update_layout(
            height=300, xaxis_title="", yaxis_title="Health Score",
            yaxis_range=[0, 105], legend={"orientation": "h", "y": -0.3},
            margin=dict(t=10, b=0),
        )
        st.plotly_chart(fig_trend, use_container_width=True)
    else:
        st.info("Run `python scripts/seed_demo_data.py` to populate health score history.")

with col_sla:
    st.subheader("SLA Breach Predictions")
    if sla_breached:
        st.error(f"🚨 {len(sla_breached)} SLA(s) already breached!")
    if sla_at_risk:
        sla_rows = []
        for s in sorted(sla_at_risk, key=lambda x: x.sla_hours_remaining):
            sla_rows.append({
                "Table": s.table_name,
                "Health": f"{s.health_score:.0f}/100",
                "Breach In": f"{s.sla_hours_remaining:.1f}h ⚠️",
                "Predicted At": (
                    s.sla_breach_predicted_at.strftime("%H:%M UTC")
                    if s.sla_breach_predicted_at else "—"
                ),
            })
        st.dataframe(pd.DataFrame(sla_rows), use_container_width=True, hide_index=True)
    else:
        st.success("✅ All tables are within SLA parameters.")

    # Worst-5 health tables
    st.subheader("Most Degraded Tables")
    if latest_scores:
        worst = sorted(latest_scores, key=lambda x: x.health_score)[:5]
        for s in worst:
            trend_icon = {"improving": "↑", "degrading": "↓", "stable": "→"}.get(s.trend or "stable", "→")
            color = (
                "#dc3545" if s.health_score < 60
                else "#ffc107" if s.health_score < 80
                else "#28a745"
            )
            st.markdown(
                f"<div style='display:flex;justify-content:space-between;padding:4px 0;'>"
                f"<span><b>{s.table_name}</b> {trend_icon}</span>"
                f"<span style='color:{color};font-weight:bold;'>{s.health_score:.0f}/100</span>"
                f"</div>",
                unsafe_allow_html=True,
            )

st.divider()

# ── Recent critical incidents ────────────────────────────────────────────────
col_inc, col_ai = st.columns([2, 3])

with col_inc:
    st.subheader("🚨 Open Critical Incidents")
    if critical_incidents:
        for inc in critical_incidents:
            age = now - inc.opened_at
            age_str = f"{int(age.total_seconds() // 3600)}h {int((age.total_seconds() % 3600) // 60)}m ago"
            st.markdown(
                f"**{inc.title}**  \n"
                f"<span style='color:#6c757d;font-size:12px;'>{inc.source} · {age_str}</span>",
                unsafe_allow_html=True,
            )
            if inc.root_cause_chain:
                chain_names = [n.split(".")[-1] for n in inc.root_cause_chain]
                st.code(" → ".join(chain_names), language=None)
            st.markdown("---")
    else:
        st.success("No critical incidents open. 🎉")

with col_ai:
    st.subheader("🤖 AI Pipeline Intelligence")
    st.caption("Auto-generated executive summary using Claude AI")

    # Try to generate a live AI summary if API key is set
    @st.cache_data(ttl=3600, show_spinner="Generating AI summary…")
    def generate_pipeline_summary(open_count, critical_count, worst_table, sla_risk_count, score):
        if not settings.anthropic_api_key:
            return None
        try:
            import anthropic
            client = anthropic.Anthropic(api_key=settings.anthropic_api_key)
            prompt = (
                f"You are a data observability platform. Write a 3-sentence executive summary "
                f"of pipeline health. Be direct, specific, and action-oriented. "
                f"Data: open_incidents={open_count}, critical={critical_count}, "
                f"tables_at_sla_risk={sla_risk_count}, "
                f"most_degraded_table={worst_table}, "
                f"overall_health_score={score}/100. "
                f"End with one concrete recommended action for the on-call engineer."
            )
            resp = client.messages.create(
                model=settings.ai_rca_model,
                max_tokens=256,
                messages=[{"role": "user", "content": prompt}],
            )
            return resp.content[0].text.strip()
        except Exception:
            return None

    worst_name = latest_scores[-1].table_name if latest_scores else "N/A"
    ai_text = generate_pipeline_summary(
        len(open_incidents), len(critical_incidents),
        worst_name, len(sla_at_risk), overall_score,
    )

    if ai_text:
        st.info(ai_text)
    else:
        # Fallback: rule-based summary
        if overall_score >= 80:
            summary = (
                f"Pipeline health is **strong** at {overall_score}/100. "
                f"All {len(latest_scores)} monitored tables are within normal parameters."
            )
        elif overall_score >= 60:
            summary = (
                f"Pipeline health is **degraded** at {overall_score}/100 with "
                f"**{len(open_incidents)} open incidents** ({len(critical_incidents)} critical). "
                f"{'SLA breach predicted for ' + str(len(sla_at_risk)) + ' table(s). ' if sla_at_risk else ''}"
                f"Immediate review recommended."
            )
        else:
            summary = (
                f"⚠️ Pipeline health is **critical** at {overall_score}/100. "
                f"**{len(critical_incidents)} critical incidents** are open. "
                f"Escalate to on-call immediately and check upstream data sources."
            )
        st.warning(summary)
        if not settings.anthropic_api_key:
            st.caption("Set `ANTHROPIC_API_KEY` in `.env` to enable AI-generated summaries.")

# ── Table health breakdown ───────────────────────────────────────────────────
st.divider()
st.subheader("All Tables — Health Breakdown")
if latest_scores:
    rows = []
    for s in sorted(latest_scores, key=lambda x: x.health_score):
        trend_icon = {"improving": "↑ improving", "degrading": "↓ degrading", "stable": "→ stable"}.get(
            s.trend or "stable", "→ stable"
        )
        rows.append({
            "Table": s.table_name,
            "Schema": s.schema_name,
            "Health": s.health_score,
            "Freshness": s.freshness_score,
            "Volume": s.volume_score,
            "Schema Stability": s.schema_score,
            "Trend": trend_icon,
            "SLA Risk": (
                f"Breach in {s.sla_hours_remaining:.1f}h"
                if s.sla_hours_remaining is not None and s.sla_hours_remaining > 0
                else "Breached" if s.sla_hours_remaining is not None and s.sla_hours_remaining <= 0
                else "Safe"
            ),
        })
    df = pd.DataFrame(rows)
    st.dataframe(
        df.style.background_gradient(subset=["Health"], cmap="RdYlGn", vmin=0, vmax=100),
        use_container_width=True,
        hide_index=True,
    )
