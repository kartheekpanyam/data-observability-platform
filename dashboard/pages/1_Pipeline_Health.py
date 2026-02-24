"""Pipeline Health — DAG run KPIs and dbt model outcomes."""
from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd
import plotly.express as px
import streamlit as st

from db.session import SessionLocal
from db.models import AirflowDagRun, DbtModelRun

st.set_page_config(page_title="Pipeline Health", layout="wide")
st.header("🚦 Pipeline Health")

db = SessionLocal()
dag_runs = db.query(AirflowDagRun).order_by(AirflowDagRun.logical_date.desc()).limit(500).all()
dbt_runs = db.query(DbtModelRun).order_by(DbtModelRun.generated_at.desc()).limit(1000).all()
db.close()

# ---------------------------------------------------------------------------
# Airflow KPIs
# ---------------------------------------------------------------------------
dag_df = pd.DataFrame([{
    "dag_id": r.dag_id,
    "state": r.state,
    "logical_date": r.logical_date,
    "duration_s": r.duration_s,
} for r in dag_runs])

st.subheader("Airflow — Last 500 DAG Runs")
if dag_df.empty:
    st.info("No Airflow DAG run data yet. Run the observability DAG to populate.")
else:
    col1, col2, col3, col4 = st.columns(4)
    total = len(dag_df)
    failed = int((dag_df["state"] == "failed").sum())
    success_rate = round((1 - failed / total) * 100, 1) if total else 0
    avg_dur = dag_df["duration_s"].mean()

    col1.metric("Total DAG Runs", total)
    col2.metric("Failed Runs", failed, delta=f"-{failed}", delta_color="inverse")
    col3.metric("Success Rate", f"{success_rate}%")
    col4.metric("Avg Duration", f"{avg_dur:.0f}s" if pd.notna(avg_dur) else "N/A")

    # State distribution
    state_counts = dag_df["state"].value_counts().reset_index()
    state_counts.columns = ["state", "count"]
    fig = px.bar(
        state_counts, x="state", y="count", color="state",
        color_discrete_map={
            "success": "#28a745", "failed": "#dc3545",
            "running": "#0d6efd", "queued": "#6c757d",
        },
        title="DAG Run States",
    )
    st.plotly_chart(fig, use_container_width=True)

    # Per-DAG breakdown
    dag_summary = (
        dag_df.groupby(["dag_id", "state"])
        .size()
        .reset_index(name="count")
    )
    fig2 = px.bar(
        dag_summary, x="dag_id", y="count", color="state",
        color_discrete_map={
            "success": "#28a745", "failed": "#dc3545",
            "running": "#0d6efd", "queued": "#6c757d",
        },
        title="Runs by DAG",
        barmode="stack",
    )
    st.plotly_chart(fig2, use_container_width=True)

# ---------------------------------------------------------------------------
# dbt outcomes
# ---------------------------------------------------------------------------
st.subheader("dbt — Last 1000 Model Results")
dbt_df = pd.DataFrame([{
    "model_name": r.model_name,
    "status": r.status,
    "execution_time_s": r.execution_time_s,
    "failures": r.failures,
    "generated_at": r.generated_at,
} for r in dbt_runs])

if dbt_df.empty:
    st.info("No dbt run data yet.")
else:
    c1, c2, c3 = st.columns(3)
    c1.metric("Models Run", len(dbt_df))
    c2.metric("Errors", int((dbt_df["status"] == "error").sum()), delta_color="inverse")
    c3.metric(
        "Avg Execution",
        f"{dbt_df['execution_time_s'].mean():.1f}s"
        if not dbt_df["execution_time_s"].isna().all() else "N/A",
    )

    status_counts = dbt_df["status"].value_counts().reset_index()
    status_counts.columns = ["status", "count"]
    fig3 = px.pie(
        status_counts, names="status", values="count",
        color="status",
        color_discrete_map={
            "success": "#28a745", "error": "#dc3545", "skipped": "#adb5bd",
        },
        title="dbt Model Status Distribution",
    )
    st.plotly_chart(fig3, use_container_width=True)

    st.dataframe(
        dbt_df.sort_values("generated_at", ascending=False).head(100),
        use_container_width=True,
    )
