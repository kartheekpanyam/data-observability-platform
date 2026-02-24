"""
Data Observability Platform — Airflow Orchestration DAG
========================================================
Schedule:  @hourly

Task execution order:
  [collect_airflow, collect_dbt, collect_snowflake]
    >> run_quality_checks
    >> detect_schema_drift
    >> trace_lineage
    >> dispatch_alerts

Each Python callable is self-contained so it can be restarted independently.
XCom keys bridge data between tasks without file I/O.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Configuration — 20 monitored tables across 4 schemas
# ---------------------------------------------------------------------------

MONITORED_DAGS = [
    "dbt_daily_run",
    "raw_ingestion_dag",
    "finance_reporting_dag",
    "marketing_attribution_dag",
]

MONITORED_TABLES = [
    # ANALYTICS schema
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "FCT_ORDERS",      "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "FCT_REVENUE",     "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "FCT_SESSIONS",    "updated_at_col": "session_start_ts"},
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "DIM_CUSTOMERS",   "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "DIM_PRODUCTS",    "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "ANALYTICS", "table": "DIM_DATES",       "updated_at_col": None},
    # STAGING schema
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_EVENTS",      "updated_at_col": "event_ts"},
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_PAYMENTS",    "updated_at_col": "payment_ts"},
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_USERS",       "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_INVENTORY",   "updated_at_col": "snapshot_ts"},
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_SHIPMENTS",   "updated_at_col": "shipped_at"},
    {"database": "PROD_DB", "schema": "STAGING",   "table": "STG_RETURNS",     "updated_at_col": "return_ts"},
    # REPORTING schema
    {"database": "PROD_DB", "schema": "REPORTING", "table": "RPT_DAILY_SALES",          "updated_at_col": "report_date"},
    {"database": "PROD_DB", "schema": "REPORTING", "table": "RPT_WEEKLY_COHORTS",        "updated_at_col": "cohort_week"},
    {"database": "PROD_DB", "schema": "REPORTING", "table": "RPT_MARKETING_ATTRIBUTION", "updated_at_col": "updated_at"},
    {"database": "PROD_DB", "schema": "REPORTING", "table": "RPT_CHURN",                "updated_at_col": "snapshot_date"},
    {"database": "PROD_DB", "schema": "REPORTING", "table": "RPT_LTV",                  "updated_at_col": "calculated_at"},
    # RAW schema
    {"database": "PROD_DB", "schema": "RAW",       "table": "RAW_CLICKSTREAM",  "updated_at_col": "click_ts"},
    {"database": "PROD_DB", "schema": "RAW",       "table": "RAW_CRM_SYNC",     "updated_at_col": "synced_at"},
    {"database": "PROD_DB", "schema": "RAW",       "table": "RAW_ERP_EXPORT",   "updated_at_col": "exported_at"},
    {"database": "PROD_DB", "schema": "RAW",       "table": "RAW_EMAIL_OPENS",  "updated_at_col": "opened_at"},
]

# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------

def task_collect_airflow(**ctx) -> None:
    """Pull DAG-run state from Airflow REST API and persist to SQLite."""
    from collectors.airflow_collector import AirflowCollector
    from db.session import SessionLocal
    from db.models import AirflowDagRun

    collector = AirflowCollector()
    db = SessionLocal()
    failed_run_ids: list[str] = []

    try:
        for dag_id in MONITORED_DAGS:
            try:
                runs = collector.get_dag_runs(dag_id, limit=10)
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning(
                    "Could not fetch runs for %s: %s", dag_id, exc
                )
                continue
            for r in runs:
                exists = db.query(AirflowDagRun).filter_by(dag_run_id=r.dag_run_id).first()
                if not exists:
                    db.add(AirflowDagRun(
                        dag_id=r.dag_id,
                        dag_run_id=r.dag_run_id,
                        state=r.state,
                        logical_date=r.logical_date,
                        start_date=r.start_date,
                        end_date=r.end_date,
                        duration_s=r.duration_s,
                        conf=r.conf,
                    ))
                if r.state == "failed":
                    failed_run_ids.append(r.dag_run_id)
        db.commit()
    finally:
        db.close()

    ctx["ti"].xcom_push(key="failed_dag_run_ids", value=failed_run_ids)


def task_collect_dbt(**ctx) -> None:
    """Parse manifest.json + run_results.json and persist model run records."""
    from collectors.dbt_collector import DbtCollector
    from db.session import SessionLocal
    from db.models import DbtModelRun
    from config.settings import settings

    collector = DbtCollector(settings.dbt_manifest_path, settings.dbt_run_results_path)
    results = collector.parse_run_results()
    db = SessionLocal()

    try:
        for r in results.results:
            exists = (
                db.query(DbtModelRun)
                .filter_by(invocation_id=results.invocation_id, unique_id=r.unique_id)
                .first()
            )
            if not exists:
                db.add(DbtModelRun(
                    invocation_id=results.invocation_id,
                    generated_at=results.generated_at,
                    unique_id=r.unique_id,
                    model_name=r.model_name,
                    status=r.status,
                    execution_time_s=r.execution_time_s,
                    failures=r.failures,
                    message=r.message,
                    compile_started_at=r.compile_started_at,
                    execute_started_at=r.execute_started_at,
                    execute_completed_at=r.execute_completed_at,
                ))
        db.commit()
    finally:
        db.close()

    failed_models = [r.unique_id for r in results.results if r.status == "error"]
    ctx["ti"].xcom_push(key="failed_dbt_models", value=failed_models)
    ctx["ti"].xcom_push(key="dbt_invocation_id", value=results.invocation_id)


def task_collect_snowflake(**ctx) -> None:
    """Query Snowflake for freshness, volume, and schema; persist to SQLite."""
    from collectors.snowflake_collector import SnowflakeCollector
    from db.session import SessionLocal
    from db.models import TableMetric, SchemaSnapshot
    from datetime import datetime as dt

    db = SessionLocal()
    freshness_violations: list[dict] = []

    try:
        with SnowflakeCollector() as sf:
            freshness_records = sf.get_freshness(MONITORED_TABLES)
            volume_records = sf.get_volume(MONITORED_TABLES)
            schema_records = sf.get_schema(MONITORED_TABLES)

        collected_at = dt.utcnow()

        # Build a lookup of volume data
        volume_map = {v.table_name: v for v in volume_records}

        for f in freshness_records:
            vol = volume_map.get(f.table_name)
            db.add(TableMetric(
                collected_at=collected_at,
                database=f.database,
                schema_name=f.schema_name,
                table_name=f.table_name,
                max_updated_at=f.max_updated_at,
                freshness_hours=f.freshness_hours,
                freshness_status=f.freshness_status,
                row_count=vol.row_count if vol else None,
                size_bytes=vol.size_bytes if vol else None,
            ))
            if f.freshness_status != "ok":
                freshness_violations.append({
                    "table": f.table_name,
                    "status": f.freshness_status,
                    "hours": f.freshness_hours,
                })

        for col in schema_records:
            db.add(SchemaSnapshot(
                snapshotted_at=collected_at,
                database=col.database,
                schema_name=col.schema_name,
                table_name=col.table_name,
                column_name=col.column_name,
                data_type=col.data_type,
                is_nullable=col.is_nullable,
                ordinal_position=col.ordinal_position,
            ))

        db.commit()
    finally:
        db.close()

    ctx["ti"].xcom_push(key="freshness_violations", value=freshness_violations)


def task_run_quality_checks(**ctx) -> None:
    """Convert freshness violations and volume anomalies into Incident rows."""
    from checks.freshness_check import FreshnessViolation, freshness_violation_to_incident
    from checks.volume_check import run_volume_check, volume_anomaly_to_incident
    from db.session import SessionLocal
    from db.models import TableMetric, Incident

    violations = ctx["ti"].xcom_pull(
        key="freshness_violations", task_ids="collect_snowflake"
    ) or []

    db = SessionLocal()
    incident_ids: list[int] = []

    try:
        # Freshness incidents
        for v in violations:
            fv = FreshnessViolation(
                table_name=v["table"],
                freshness_hours=v.get("hours"),
                status=v["status"],
                threshold_hours=25 if v["status"] == "warning" else 49,
            )
            inc_data = freshness_violation_to_incident(fv)
            inc = Incident(**inc_data)
            db.add(inc)
            db.flush()
            incident_ids.append(inc.id)

        # Volume anomaly incidents (7-observation rolling window)
        for t in MONITORED_TABLES:
            tbl = t["table"]
            history_rows = (
                db.query(TableMetric.row_count)
                .filter(
                    TableMetric.table_name == tbl,
                    TableMetric.row_count.isnot(None),
                )
                .order_by(TableMetric.collected_at.desc())
                .limit(8)
                .all()
            )
            history = [r[0] for r in history_rows]
            if len(history) < 4:
                continue
            current, past = history[0], history[1:]
            anomaly = run_volume_check(tbl, current, past)
            if anomaly:
                inc = Incident(**volume_anomaly_to_incident(anomaly))
                db.add(inc)
                db.flush()
                incident_ids.append(inc.id)

        db.commit()
    finally:
        db.close()

    ctx["ti"].xcom_push(key="incident_ids", value=incident_ids)


def task_detect_schema_drift(**ctx) -> None:
    """Diff consecutive schema snapshots; create Incident and SchemaDrift rows."""
    from checks.schema_check import detect_schema_drift, drift_event_to_incident
    from collectors.snowflake_collector import ColumnInfo
    from db.session import SessionLocal
    from db.models import SchemaSnapshot, SchemaDrift, Incident

    incident_ids: list[int] = (
        ctx["ti"].xcom_pull(key="incident_ids", task_ids="run_quality_checks") or []
    )
    db = SessionLocal()

    try:
        for t in MONITORED_TABLES:
            tbl = t["table"]
            sch = t["schema"]

            # Two most-recent distinct snapshot timestamps
            snapshots = (
                db.query(SchemaSnapshot.snapshotted_at)
                .filter_by(schema_name=sch, table_name=tbl)
                .distinct()
                .order_by(SchemaSnapshot.snapshotted_at.desc())
                .limit(2)
                .all()
            )
            if len(snapshots) < 2:
                continue

            curr_ts, base_ts = snapshots[0][0], snapshots[1][0]

            def _to_col_info(rows):
                return [
                    ColumnInfo(
                        r.database, r.schema_name, r.table_name,
                        r.column_name, r.data_type, r.is_nullable, r.ordinal_position,
                    )
                    for r in rows
                ]

            current  = _to_col_info(db.query(SchemaSnapshot).filter_by(table_name=tbl, snapshotted_at=curr_ts).all())
            baseline = _to_col_info(db.query(SchemaSnapshot).filter_by(table_name=tbl, snapshotted_at=base_ts).all())

            drifts = detect_schema_drift(baseline, current)
            for d in drifts:
                db.add(SchemaDrift(
                    database=t["database"],
                    schema_name=sch,
                    table_name=tbl,
                    drift_type=d.drift_type,
                    column_name=d.column_name,
                    old_type=d.old_type,
                    new_type=d.new_type,
                ))
                inc = Incident(**drift_event_to_incident(d))
                db.add(inc)
                db.flush()
                incident_ids.append(inc.id)

        db.commit()
    finally:
        db.close()

    ctx["ti"].xcom_push(key="incident_ids_with_drift", value=incident_ids)


def task_trace_lineage(**ctx) -> None:
    """Build dbt lineage graph and trace root causes for all failed models."""
    from collectors.dbt_collector import DbtCollector
    from lineage.graph_builder import LineageGraphBuilder
    from lineage.traversal import LineageTraverser
    from db.session import SessionLocal
    from db.models import Incident
    from config.settings import settings

    failed_models: list[str] = (
        ctx["ti"].xcom_pull(key="failed_dbt_models", task_ids="collect_dbt") or []
    )
    incident_ids: list[int] = (
        ctx["ti"].xcom_pull(key="incident_ids_with_drift", task_ids="detect_schema_drift") or []
    )

    if not failed_models:
        ctx["ti"].xcom_push(key="all_incident_ids", value=incident_ids)
        return

    collector = DbtCollector(settings.dbt_manifest_path, settings.dbt_run_results_path)
    manifest = collector.parse_manifest()
    G = LineageGraphBuilder().build(manifest)
    traverser = LineageTraverser(G)
    failed_set = set(failed_models)

    db = SessionLocal()
    try:
        for node_id in failed_models:
            chain_result = traverser.find_root_cause(node_id, failed_set)
            model_name = node_id.split(".")[-1]
            root_name = chain_result.root_cause_node.split(".")[-1]

            description = (
                f"Model `{model_name}` failed. "
                f"Root cause: `{root_name}` "
                f"({chain_result.depth} hop(s) upstream). "
                f"Affected upstream failures: {len(chain_result.all_upstream_failures)}."
            )

            inc = Incident(
                source="dbt",
                severity="critical",
                title=f"dbt model failure: {model_name}",
                description=description,
                affected_table=model_name,
                root_cause_chain=chain_result.chain,
            )
            db.add(inc)
            db.flush()
            incident_ids.append(inc.id)

        db.commit()
    finally:
        db.close()

    ctx["ti"].xcom_push(key="all_incident_ids", value=incident_ids)


def task_dispatch_alerts(**ctx) -> None:
    """Send Slack + email alerts for all new incidents via AlertManager."""
    from alerting.alert_manager import AlertManager
    from db.session import SessionLocal
    from db.models import Incident

    all_ids: list[int] = (
        ctx["ti"].xcom_pull(key="all_incident_ids", task_ids="trace_lineage") or []
    )
    if not all_ids:
        return

    db = SessionLocal()
    try:
        manager = AlertManager()
        for inc_id in all_ids:
            incident = db.get(Incident, inc_id)
            if incident and not incident.alert_sent:
                manager.dispatch(incident)
    finally:
        db.close()


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

with DAG(
    dag_id="data_observability_platform",
    default_args=default_args,
    description=(
        "Monitors 20+ Snowflake tables for freshness, volume, and schema drift; "
        "traces dbt lineage for root causes; dispatches Slack + email alerts."
    ),
    schedule_interval="@hourly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["observability", "data-quality", "dbt", "snowflake"],
) as dag:

    t_airflow = PythonOperator(
        task_id="collect_airflow",
        python_callable=task_collect_airflow,
    )
    t_dbt = PythonOperator(
        task_id="collect_dbt",
        python_callable=task_collect_dbt,
    )
    t_snow = PythonOperator(
        task_id="collect_snowflake",
        python_callable=task_collect_snowflake,
    )
    t_checks = PythonOperator(
        task_id="run_quality_checks",
        python_callable=task_run_quality_checks,
    )
    t_drift = PythonOperator(
        task_id="detect_schema_drift",
        python_callable=task_detect_schema_drift,
    )
    t_lineage = PythonOperator(
        task_id="trace_lineage",
        python_callable=task_trace_lineage,
    )
    t_alerts = PythonOperator(
        task_id="dispatch_alerts",
        python_callable=task_dispatch_alerts,
    )

    # Fan-in: three independent collectors feed into sequential quality pipeline
    [t_airflow, t_dbt, t_snow] >> t_checks >> t_drift >> t_lineage >> t_alerts
