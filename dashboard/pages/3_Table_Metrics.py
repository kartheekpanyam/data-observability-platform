"""Table Metrics — freshness status cards, volume trends, schema drift log."""
from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from db.session import SessionLocal
from db.models import TableMetric, SchemaDrift

st.set_page_config(page_title="Table Metrics", layout="wide")
st.header("📊 Table Metrics")

db = SessionLocal()
metrics = db.query(TableMetric).order_by(TableMetric.collected_at.desc()).all()
drifts = db.query(SchemaDrift).order_by(SchemaDrift.detected_at.desc()).limit(200).all()
db.close()

df = pd.DataFrame([{
    "collected_at": m.collected_at,
    "database": m.database,
    "schema_name": m.schema_name,
    "table_name": m.table_name,
    "row_count": m.row_count,
    "freshness_hours": m.freshness_hours,
    "freshness_status": m.freshness_status,
    "size_bytes": m.size_bytes,
} for m in metrics])

# ---------------------------------------------------------------------------
# Freshness status grid
# ---------------------------------------------------------------------------
st.subheader("Freshness Status")
if df.empty:
    st.info("No table metrics yet. Run the observability DAG to populate.")
else:
    latest = (
        df.sort_values("collected_at")
        .groupby("table_name")
        .last()
        .reset_index()
    )

    STATUS_COLOR = {
        "ok": "🟢",
        "warning": "🟡",
        "critical": "🔴",
        "unknown": "⚪",
    }

    cols = st.columns(5)
    for idx, row in latest.iterrows():
        col = cols[idx % 5]
        hours = row.get("freshness_hours")
        delta_str = f"{hours:.1f}h ago" if hours is not None and pd.notna(hours) else "N/A"
        icon = STATUS_COLOR.get(row.get("freshness_status", "unknown"), "⚪")
        col.metric(
            label=f"{icon} {row['table_name']}",
            value=(row.get("freshness_status") or "unknown").upper(),
            delta=delta_str,
        )

    # ---------------------------------------------------------------------------
    # Volume trend
    # ---------------------------------------------------------------------------
    st.subheader("Volume Trend")
    table_options = sorted(df["table_name"].unique().tolist())
    selected_table = st.selectbox("Select table", table_options)

    tdf = (
        df[df["table_name"] == selected_table]
        .sort_values("collected_at")
        .dropna(subset=["row_count"])
    )

    if tdf.empty:
        st.info(f"No row count history for {selected_table}.")
    else:
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=tdf["collected_at"],
            y=tdf["row_count"],
            mode="lines+markers",
            name="Row Count",
            line={"color": "#0d6efd", "width": 2},
            marker={"size": 6},
        ))
        fig.update_layout(
            title=f"Row count over time: {selected_table}",
            xaxis_title="Collected At",
            yaxis_title="Row Count",
            hovermode="x unified",
        )
        st.plotly_chart(fig, use_container_width=True)

# ---------------------------------------------------------------------------
# Schema drift log
# ---------------------------------------------------------------------------
st.subheader("Schema Drift Events")
if drifts:
    drift_df = pd.DataFrame([{
        "detected_at": d.detected_at,
        "table": f"{d.schema_name}.{d.table_name}",
        "drift_type": d.drift_type,
        "column": d.column_name,
        "old_type": d.old_type,
        "new_type": d.new_type,
    } for d in drifts])
    st.dataframe(drift_df, use_container_width=True)
else:
    st.success("No schema drift events detected.")
