"""Incidents — Gantt timeline and full incident table."""
from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import streamlit as st

from db.session import SessionLocal
from db.models import Incident

st.set_page_config(page_title="Incidents", layout="wide")
st.header("🚨 Incidents")

db = SessionLocal()
incidents = db.query(Incident).order_by(Incident.opened_at.desc()).all()
db.close()

rows = []
for i in incidents:
    rows.append({
        "id": i.id,
        "opened_at": i.opened_at,
        "resolved_at": i.resolved_at or datetime.utcnow(),
        "source": i.source,
        "severity": i.severity,
        "title": i.title,
        "affected_table": i.affected_table,
        "status": i.status,
        "alert_sent": i.alert_sent,
        "root_cause": " → ".join(i.root_cause_chain) if i.root_cause_chain else "",
    })

df = pd.DataFrame(rows)

if df.empty:
    st.info("No incidents recorded yet. The observability DAG will populate this once run.")
    st.stop()

# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------
col_f1, col_f2, col_f3 = st.columns(3)
with col_f1:
    sev_filter = st.multiselect(
        "Severity", options=["critical", "warning", "info"],
        default=["critical", "warning"],
    )
with col_f2:
    src_filter = st.multiselect(
        "Source", options=df["source"].dropna().unique().tolist(),
        default=df["source"].dropna().unique().tolist(),
    )
with col_f3:
    status_filter = st.multiselect(
        "Status", options=["open", "resolved"],
        default=["open", "resolved"],
    )

filtered = df[
    df["severity"].isin(sev_filter) &
    df["source"].isin(src_filter) &
    df["status"].isin(status_filter)
]

# ---------------------------------------------------------------------------
# KPIs
# ---------------------------------------------------------------------------
k1, k2, k3, k4 = st.columns(4)
k1.metric("Total", len(filtered))
k2.metric("Critical", int((filtered["severity"] == "critical").sum()), delta_color="inverse")
k3.metric("Open", int((filtered["status"] == "open").sum()), delta_color="inverse")
k4.metric("Alert Sent", int(filtered["alert_sent"].sum()))

# ---------------------------------------------------------------------------
# Gantt timeline
# ---------------------------------------------------------------------------
gantt_df = filtered.copy()
gantt_df["opened_at"] = pd.to_datetime(gantt_df["opened_at"])
gantt_df["resolved_at"] = pd.to_datetime(gantt_df["resolved_at"])

if not gantt_df.empty:
    fig = px.timeline(
        gantt_df,
        x_start="opened_at",
        x_end="resolved_at",
        y="title",
        color="severity",
        color_discrete_map={"critical": "#dc3545", "warning": "#ffc107", "info": "#0d6efd"},
        hover_data=["source", "affected_table", "root_cause"],
        title="Incident Timeline",
    )
    fig.update_yaxes(autorange="reversed")
    st.plotly_chart(fig, use_container_width=True)

# ---------------------------------------------------------------------------
# Table
# ---------------------------------------------------------------------------
st.subheader("All Incidents")
st.dataframe(
    filtered[[
        "id", "opened_at", "severity", "source",
        "title", "affected_table", "status", "root_cause",
    ]],
    use_container_width=True,
)
