"""Alert History — audit log of every Slack/email dispatch."""
from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd
import plotly.express as px
import streamlit as st

from db.session import SessionLocal
from db.models import AlertLog, Incident

st.set_page_config(page_title="Alert History", layout="wide")
st.header("📬 Alert History")

db = SessionLocal()
logs = (
    db.query(AlertLog, Incident)
    .join(Incident, AlertLog.incident_id == Incident.id)
    .order_by(AlertLog.sent_at.desc())
    .limit(500)
    .all()
)
db.close()

if not logs:
    st.info("No alerts dispatched yet.")
    st.stop()

rows = []
for log, inc in logs:
    rows.append({
        "sent_at": log.sent_at,
        "channel": log.channel,
        "recipient": log.recipient,
        "status": log.status,
        "response_code": log.response_code,
        "incident_title": inc.title,
        "severity": inc.severity,
        "error": log.error_message,
    })

df = pd.DataFrame(rows)

# KPIs
k1, k2, k3 = st.columns(3)
k1.metric("Total Dispatches", len(df))
k2.metric("Sent Successfully", int((df["status"] == "sent").sum()))
k3.metric("Failed", int((df["status"] == "failed").sum()), delta_color="inverse")

# Channel breakdown
channel_df = df.groupby(["channel", "status"]).size().reset_index(name="count")
fig = px.bar(
    channel_df, x="channel", y="count", color="status",
    color_discrete_map={"sent": "#28a745", "failed": "#dc3545"},
    title="Dispatches by Channel",
    barmode="stack",
)
st.plotly_chart(fig, use_container_width=True)

# Severity breakdown
sev_df = df.groupby("severity").size().reset_index(name="count")
fig2 = px.pie(
    sev_df, names="severity", values="count",
    color="severity",
    color_discrete_map={"critical": "#dc3545", "warning": "#ffc107", "info": "#0d6efd"},
    title="Alerts by Severity",
)
st.plotly_chart(fig2, use_container_width=True)

# Full log
st.subheader("Full Dispatch Log")
st.dataframe(
    df[[
        "sent_at", "channel", "recipient", "status",
        "severity", "incident_title", "error",
    ]],
    use_container_width=True,
)
