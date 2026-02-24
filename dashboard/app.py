"""
Data Observability Platform — Streamlit entry point.
Navigate using the sidebar to explore the 5 monitoring views.
"""
import streamlit as st

st.set_page_config(
    page_title="Data Observability Platform",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("📡 Data Observability Platform")
st.markdown(
    """
    Monitor your data pipelines in real time.

    | Page | Description |
    |---|---|
    | **Pipeline Health** | DAG run success rates, dbt model outcomes |
    | **Incidents** | Gantt timeline of all detected anomalies |
    | **Table Metrics** | Per-table freshness cards and volume trends |
    | **Lineage Explorer** | Interactive dbt lineage graph + root-cause tracer |
    | **Alert History** | Audit log of every Slack/email alert sent |

    Use the sidebar to navigate.
    """
)
