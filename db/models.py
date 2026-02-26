from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    JSON,
    String,
    Text,
)
from sqlalchemy.orm import declarative_base, relationship

Base = declarative_base()


class TableMetric(Base):
    """One row per table per collection run — freshness + volume."""

    __tablename__ = "table_metrics"

    id = Column(Integer, primary_key=True, autoincrement=True)
    collected_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    database = Column(String(128), nullable=False)
    schema_name = Column(String(128), nullable=False)
    table_name = Column(String(256), nullable=False, index=True)
    row_count = Column(Integer)
    max_updated_at = Column(DateTime)
    freshness_hours = Column(Float)
    freshness_status = Column(String(16))   # ok | warning | critical | unknown
    size_bytes = Column(Integer)


class SchemaSnapshot(Base):
    """Column-level schema captured at a point in time."""

    __tablename__ = "schema_snapshots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    snapshotted_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    database = Column(String(128), nullable=False)
    schema_name = Column(String(128), nullable=False)
    table_name = Column(String(256), nullable=False, index=True)
    column_name = Column(String(256), nullable=False)
    data_type = Column(String(64))
    is_nullable = Column(Boolean)
    ordinal_position = Column(Integer)


class SchemaDrift(Base):
    """Detected change between two consecutive schema snapshots."""

    __tablename__ = "schema_drifts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    detected_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    database = Column(String(128))
    schema_name = Column(String(128))
    table_name = Column(String(256), index=True)
    drift_type = Column(String(32))         # added | removed | type_changed
    column_name = Column(String(256))
    old_type = Column(String(64))
    new_type = Column(String(64))


class DbtModelRun(Base):
    """One row per dbt model per run_results.json invocation."""

    __tablename__ = "dbt_model_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    invocation_id = Column(String(128), index=True)
    generated_at = Column(DateTime)
    unique_id = Column(String(512), nullable=False, index=True)
    model_name = Column(String(256))
    status = Column(String(32))             # success | error | skipped
    execution_time_s = Column(Float)
    failures = Column(Integer)
    message = Column(Text)
    compile_started_at = Column(DateTime)
    execute_started_at = Column(DateTime)
    execute_completed_at = Column(DateTime)


class AirflowDagRun(Base):
    """DAG-run level health from Airflow REST API."""

    __tablename__ = "airflow_dag_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    collected_at = Column(DateTime, default=datetime.utcnow)
    dag_id = Column(String(256), nullable=False, index=True)
    dag_run_id = Column(String(512), nullable=False, unique=True)
    state = Column(String(32))              # success | failed | running | queued
    logical_date = Column(DateTime)
    start_date = Column(DateTime)
    end_date = Column(DateTime)
    duration_s = Column(Float)
    conf = Column(JSON)


class Incident(Base):
    """Every detected anomaly/failure that may trigger an alert."""

    __tablename__ = "incidents"

    id = Column(Integer, primary_key=True, autoincrement=True)
    opened_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    resolved_at = Column(DateTime)
    source = Column(String(32))             # dbt | airflow | freshness | volume | schema
    severity = Column(String(16))           # critical | warning | info
    title = Column(String(512))
    description = Column(Text)
    affected_table = Column(String(256), index=True)
    root_cause_chain = Column(JSON)         # ordered list of upstream unique_ids
    status = Column(String(16), default="open")  # open | resolved
    alert_sent = Column(Boolean, default=False)
    suppressed = Column(Boolean, default=False)  # smart router suppressed this alert
    ai_summary = Column(JSON)               # {root_cause_summary, business_impact, remediation_steps, estimated_ttr_hours, confidence}

    alert_logs = relationship("AlertLog", back_populates="incident")


class AlertLog(Base):
    """Audit trail of every alert dispatched."""

    __tablename__ = "alert_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    sent_at = Column(DateTime, default=datetime.utcnow)
    incident_id = Column(Integer, ForeignKey("incidents.id"), index=True)
    channel = Column(String(32))            # slack | email
    recipient = Column(String(256))
    status = Column(String(16))             # sent | failed
    response_code = Column(Integer)
    error_message = Column(Text)

    incident = relationship("Incident", back_populates="alert_logs")


class TableHealthScore(Base):
    """
    Composite 0-100 health score per table, computed every collection cycle.

    Components:
        freshness_score  40%  — ok=100, warning=60, critical=20, unknown=0
        volume_score     35%  — 100 - min(100, |z_score| * 20)
        schema_score     25%  — 100 - (drift_events_last_7d * 20), floored at 0
    """

    __tablename__ = "table_health_scores"

    id = Column(Integer, primary_key=True, autoincrement=True)
    scored_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    database = Column(String(128), nullable=False)
    schema_name = Column(String(128), nullable=False)
    table_name = Column(String(256), nullable=False, index=True)
    health_score = Column(Float, nullable=False)        # 0-100 composite
    freshness_score = Column(Float)                     # 0-100 component
    volume_score = Column(Float)                        # 0-100 component
    schema_score = Column(Float)                        # 0-100 component
    trend = Column(String(16))                          # improving | degrading | stable
    sla_hours_remaining = Column(Float)                 # None = safe / not predicted
    sla_breach_predicted_at = Column(DateTime)          # None = safe
