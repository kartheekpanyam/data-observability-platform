"""
Seed the SQLite database with realistic synthetic data.
Run this once after init_db.py to make the Streamlit dashboard fully explorable
without a live Snowflake or Airflow connection.

Usage:
    python scripts/seed_demo_data.py
"""
from __future__ import annotations

import json
import random
import sys
import os
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db.session import init_db, SessionLocal
from db.models import (
    AirflowDagRun,
    AlertLog,
    DbtModelRun,
    Incident,
    SchemaSnapshot,
    SchemaDrift,
    TableHealthScore,
    TableMetric,
)

random.seed(42)
NOW = datetime.utcnow()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def ago(**kwargs) -> datetime:
    return NOW - timedelta(**kwargs)


def rand_ts(start: datetime, end: datetime) -> datetime:
    delta = (end - start).total_seconds()
    return start + timedelta(seconds=random.uniform(0, delta))


# ---------------------------------------------------------------------------
# Table definitions (mirrors the DAG's MONITORED_TABLES)
# ---------------------------------------------------------------------------

TABLES = [
    ("PROD_DB", "ANALYTICS",  "FCT_ORDERS"),
    ("PROD_DB", "ANALYTICS",  "FCT_REVENUE"),
    ("PROD_DB", "ANALYTICS",  "FCT_SESSIONS"),
    ("PROD_DB", "ANALYTICS",  "DIM_CUSTOMERS"),
    ("PROD_DB", "ANALYTICS",  "DIM_PRODUCTS"),
    ("PROD_DB", "ANALYTICS",  "DIM_DATES"),
    ("PROD_DB", "STAGING",    "STG_EVENTS"),
    ("PROD_DB", "STAGING",    "STG_PAYMENTS"),
    ("PROD_DB", "STAGING",    "STG_USERS"),
    ("PROD_DB", "STAGING",    "STG_INVENTORY"),
    ("PROD_DB", "STAGING",    "STG_SHIPMENTS"),
    ("PROD_DB", "STAGING",    "STG_RETURNS"),
    ("PROD_DB", "REPORTING",  "RPT_DAILY_SALES"),
    ("PROD_DB", "REPORTING",  "RPT_WEEKLY_COHORTS"),
    ("PROD_DB", "REPORTING",  "RPT_MARKETING_ATTRIBUTION"),
    ("PROD_DB", "REPORTING",  "RPT_CHURN"),
    ("PROD_DB", "REPORTING",  "RPT_LTV"),
    ("PROD_DB", "RAW",        "RAW_CLICKSTREAM"),
    ("PROD_DB", "RAW",        "RAW_CRM_SYNC"),
    ("PROD_DB", "RAW",        "RAW_ERP_EXPORT"),
    ("PROD_DB", "RAW",        "RAW_EMAIL_OPENS"),
]

# Base row counts per table (realistic order-of-magnitude)
BASE_COUNTS = {
    "FCT_ORDERS": 2_500_000,   "FCT_REVENUE": 1_800_000,
    "FCT_SESSIONS": 8_000_000, "DIM_CUSTOMERS": 450_000,
    "DIM_PRODUCTS": 12_000,    "DIM_DATES": 3_650,
    "STG_EVENTS": 15_000_000,  "STG_PAYMENTS": 900_000,
    "STG_USERS": 460_000,      "STG_INVENTORY": 85_000,
    "STG_SHIPMENTS": 750_000,  "STG_RETURNS": 120_000,
    "RPT_DAILY_SALES": 730,    "RPT_WEEKLY_COHORTS": 104,
    "RPT_MARKETING_ATTRIBUTION": 2_200, "RPT_CHURN": 48,
    "RPT_LTV": 460_000,        "RAW_CLICKSTREAM": 22_000_000,
    "RAW_CRM_SYNC": 460_000,   "RAW_ERP_EXPORT": 230_000,
    "RAW_EMAIL_OPENS": 5_100_000,
}

# Tables that will have simulated freshness issues
STALE_TABLES = {"RPT_CHURN", "RAW_ERP_EXPORT"}       # critical (>49 h)
WARN_TABLES  = {"RPT_WEEKLY_COHORTS", "DIM_DATES"}    # warning (>25 h)

# ---------------------------------------------------------------------------
# dbt model definitions (matches fixture manifest)
# ---------------------------------------------------------------------------

DBT_MODELS = [
    "model.my_project.stg_orders",
    "model.my_project.stg_customers",
    "model.my_project.stg_payments",
    "model.my_project.stg_events",
    "model.my_project.int_orders_enriched",
    "model.my_project.int_revenue_summary",
    "model.my_project.fct_orders",
    "model.my_project.fct_revenue",
    "model.my_project.fct_sessions",
    "model.my_project.dim_customers",
    "model.my_project.dim_products",
    "model.my_project.rpt_daily_sales",
    "model.my_project.rpt_weekly_cohorts",
]

AIRFLOW_DAGS = [
    "dbt_daily_run",
    "raw_ingestion_dag",
    "finance_reporting_dag",
    "marketing_attribution_dag",
]

ROOT_CAUSE_CHAIN_EXAMPLE = [
    "model.my_project.stg_orders",
    "model.my_project.int_orders_enriched",
    "model.my_project.fct_orders",
]


# ---------------------------------------------------------------------------
# Seeding functions
# ---------------------------------------------------------------------------

def seed_table_metrics(db) -> None:
    print("Seeding table_metrics (7-day history × 21 tables × ~6 runs/day)…")
    rows = []
    for day_offset in range(7, -1, -1):
        for hour_offset in [0, 4, 8, 12, 16, 20]:
            collected = ago(days=day_offset, hours=hour_offset)
            for db_name, schema, table in TABLES:
                base = BASE_COUNTS.get(table, 100_000)
                noise = random.gauss(0, base * 0.005)

                # Inject a volume spike on day 3 for FCT_ORDERS
                if table == "FCT_ORDERS" and day_offset == 3 and hour_offset == 8:
                    noise = base * 0.25

                row_count = max(1, int(base + noise))

                # Freshness
                if table in STALE_TABLES:
                    max_updated_at = collected - timedelta(hours=random.uniform(52, 72))
                    freshness_h = (collected - max_updated_at).total_seconds() / 3600
                    status = "critical"
                elif table in WARN_TABLES:
                    max_updated_at = collected - timedelta(hours=random.uniform(26, 40))
                    freshness_h = (collected - max_updated_at).total_seconds() / 3600
                    status = "warning"
                else:
                    max_updated_at = collected - timedelta(hours=random.uniform(0.5, 18))
                    freshness_h = (collected - max_updated_at).total_seconds() / 3600
                    status = "ok"

                rows.append(TableMetric(
                    collected_at=collected,
                    database=db_name,
                    schema_name=schema,
                    table_name=table,
                    row_count=row_count,
                    max_updated_at=max_updated_at,
                    freshness_hours=freshness_h,
                    freshness_status=status,
                    size_bytes=row_count * random.randint(200, 600),
                ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} TableMetric rows inserted.")


def seed_schema_snapshots(db) -> None:
    print("Seeding schema_snapshots (baseline + current for each table)…")
    rows = []
    snap_times = [ago(days=2), ago(hours=1)]  # baseline then current

    for snap_ts in snap_times:
        for db_name, schema, table in TABLES:
            cols = _make_columns(table, snap_ts == snap_times[1])
            for col in cols:
                rows.append(SchemaSnapshot(
                    snapshotted_at=snap_ts,
                    database=db_name,
                    schema_name=schema,
                    table_name=table,
                    column_name=col["name"],
                    data_type=col["type"],
                    is_nullable=col["nullable"],
                    ordinal_position=col["pos"],
                ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} SchemaSnapshot rows inserted.")


def _make_columns(table: str, is_current: bool) -> list[dict]:
    """Return a realistic column list. Inject a drift on current snapshot for 2 tables."""
    base = [
        {"name": "ID",         "type": "NUMBER",    "nullable": False, "pos": 1},
        {"name": "CREATED_AT", "type": "TIMESTAMP", "nullable": False, "pos": 2},
        {"name": "UPDATED_AT", "type": "TIMESTAMP", "nullable": True,  "pos": 3},
        {"name": "STATUS",     "type": "VARCHAR",   "nullable": True,  "pos": 4},
        {"name": "AMOUNT",     "type": "NUMBER",    "nullable": True,  "pos": 5},
    ]

    if is_current:
        # Inject: type change on FCT_REVENUE.AMOUNT  NUMBER → FLOAT
        if table == "FCT_REVENUE":
            base[4]["type"] = "FLOAT"
        # Inject: new column added to STG_EVENTS
        if table == "STG_EVENTS":
            base.append({"name": "SESSION_ID", "type": "VARCHAR", "nullable": True, "pos": 6})
        # Inject: removed column from RAW_ERP_EXPORT
        if table == "RAW_ERP_EXPORT":
            base = [c for c in base if c["name"] != "STATUS"]

    return base


def seed_schema_drifts(db) -> None:
    print("Seeding schema_drifts…")
    drifts = [
        SchemaDrift(
            detected_at=ago(hours=2),
            database="PROD_DB", schema_name="ANALYTICS", table_name="FCT_REVENUE",
            drift_type="type_changed", column_name="AMOUNT",
            old_type="NUMBER", new_type="FLOAT",
        ),
        SchemaDrift(
            detected_at=ago(hours=2),
            database="PROD_DB", schema_name="STAGING", table_name="STG_EVENTS",
            drift_type="added", column_name="SESSION_ID",
            old_type=None, new_type="VARCHAR",
        ),
        SchemaDrift(
            detected_at=ago(hours=2),
            database="PROD_DB", schema_name="RAW", table_name="RAW_ERP_EXPORT",
            drift_type="removed", column_name="STATUS",
            old_type="VARCHAR", new_type=None,
        ),
    ]
    db.bulk_save_objects(drifts)
    print(f"  → {len(drifts)} SchemaDrift rows inserted.")


def seed_dbt_model_runs(db) -> None:
    print("Seeding dbt_model_runs (10 invocations × 13 models)…")
    rows = []
    for inv_idx in range(10):
        inv_id = f"invocation-{inv_idx:04d}"
        gen_at = ago(hours=inv_idx * 6)

        for uid in DBT_MODELS:
            model_name = uid.split(".")[-1]
            # Inject failures on invocation 0 (most recent) for stg_orders + int_orders_enriched
            if inv_idx == 0 and model_name in ("stg_orders", "int_orders_enriched"):
                status = "error"
                msg = "Database Error: upstream table unavailable"
                failures = 1
            elif inv_idx == 0 and model_name in ("fct_orders", "rpt_daily_sales"):
                status = "skipped"
                msg = "Skipped due to upstream failure"
                failures = None
            else:
                status = "success"
                msg = None
                failures = 0

            exec_time = random.uniform(1.0, 45.0) if status == "success" else random.uniform(0.0, 3.0)
            start = gen_at + timedelta(seconds=random.uniform(0, 60))

            rows.append(DbtModelRun(
                invocation_id=inv_id,
                generated_at=gen_at,
                unique_id=uid,
                model_name=model_name,
                status=status,
                execution_time_s=exec_time,
                failures=failures,
                message=msg,
                compile_started_at=start,
                execute_started_at=start + timedelta(seconds=0.5),
                execute_completed_at=start + timedelta(seconds=0.5 + exec_time),
            ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} DbtModelRun rows inserted.")


def seed_airflow_dag_runs(db) -> None:
    print("Seeding airflow_dag_runs (8 days × 4 DAGs × 1 run/day)…")
    rows = []
    for dag_id in AIRFLOW_DAGS:
        for day_offset in range(8):
            logical = ago(days=day_offset)
            duration = random.uniform(120, 600)
            # Inject failures: raw_ingestion_dag failed 2 days ago
            if dag_id == "raw_ingestion_dag" and day_offset == 2:
                state = "failed"
            elif dag_id == "finance_reporting_dag" and day_offset == 5:
                state = "failed"
            elif day_offset == 0:
                state = random.choice(["success", "running"])
            else:
                state = "success"

            rows.append(AirflowDagRun(
                collected_at=NOW,
                dag_id=dag_id,
                dag_run_id=f"{dag_id}__run_{logical.strftime('%Y%m%dT%H%M%S')}",
                state=state,
                logical_date=logical,
                start_date=logical,
                end_date=logical + timedelta(seconds=duration) if state != "running" else None,
                duration_s=duration if state != "running" else None,
                conf={},
            ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} AirflowDagRun rows inserted.")


def seed_incidents(db) -> list[int]:
    print("Seeding incidents…")
    incidents_data = [
        # dbt lineage failures
        {
            "opened_at": ago(hours=1),
            "resolved_at": None,
            "source": "dbt",
            "severity": "critical",
            "title": "dbt model failure: stg_orders",
            "description": (
                "Model `stg_orders` failed. Root cause: `stg_orders` (0 hops). "
                "Upstream failures: 0."
            ),
            "affected_table": "stg_orders",
            "root_cause_chain": ["model.my_project.stg_orders"],
            "status": "open",
        },
        {
            "opened_at": ago(hours=1),
            "resolved_at": None,
            "source": "dbt",
            "severity": "critical",
            "title": "dbt model failure: int_orders_enriched",
            "description": (
                "Model `int_orders_enriched` failed. "
                "Root cause: `stg_orders` (1 hop upstream). "
                "Affected upstream failures: 1."
            ),
            "affected_table": "int_orders_enriched",
            "root_cause_chain": ROOT_CAUSE_CHAIN_EXAMPLE[:2],
            "status": "open",
        },
        # Freshness issues
        {
            "opened_at": ago(hours=3),
            "resolved_at": None,
            "source": "freshness",
            "severity": "critical",
            "title": "Freshness critical: REPORTING.RPT_CHURN",
            "description": "Table REPORTING.RPT_CHURN last updated 61.2h ago (threshold: 49h).",
            "affected_table": "REPORTING.RPT_CHURN",
            "root_cause_chain": [],
            "status": "open",
        },
        {
            "opened_at": ago(hours=3),
            "resolved_at": None,
            "source": "freshness",
            "severity": "critical",
            "title": "Freshness critical: RAW.RAW_ERP_EXPORT",
            "description": "Table RAW.RAW_ERP_EXPORT last updated 55.7h ago (threshold: 49h).",
            "affected_table": "RAW.RAW_ERP_EXPORT",
            "root_cause_chain": [],
            "status": "open",
        },
        {
            "opened_at": ago(hours=4),
            "resolved_at": ago(hours=1),
            "source": "freshness",
            "severity": "warning",
            "title": "Freshness warning: REPORTING.RPT_WEEKLY_COHORTS",
            "description": "Table REPORTING.RPT_WEEKLY_COHORTS last updated 30.1h ago (threshold: 25h).",
            "affected_table": "REPORTING.RPT_WEEKLY_COHORTS",
            "root_cause_chain": [],
            "status": "resolved",
        },
        # Volume anomaly
        {
            "opened_at": ago(hours=72 - 8),
            "resolved_at": ago(hours=72 - 10),
            "source": "volume",
            "severity": "warning",
            "title": "Volume spike: FCT_ORDERS",
            "description": "Row count 3,125,000 (z=4.12, historical mean=2,500,000, std=12,500).",
            "affected_table": "FCT_ORDERS",
            "root_cause_chain": [],
            "status": "resolved",
        },
        # Schema drifts
        {
            "opened_at": ago(hours=2),
            "resolved_at": None,
            "source": "schema",
            "severity": "warning",
            "title": "Schema drift (type_changed): ANALYTICS.FCT_REVENUE.AMOUNT",
            "description": "Column `AMOUNT` type changed: NUMBER → FLOAT.",
            "affected_table": "ANALYTICS.FCT_REVENUE",
            "root_cause_chain": [],
            "status": "open",
        },
        {
            "opened_at": ago(hours=2),
            "resolved_at": None,
            "source": "schema",
            "severity": "warning",
            "title": "Schema drift (added): STAGING.STG_EVENTS.SESSION_ID",
            "description": "Column `SESSION_ID` (VARCHAR) was added.",
            "affected_table": "STAGING.STG_EVENTS",
            "root_cause_chain": [],
            "status": "open",
        },
        {
            "opened_at": ago(hours=2),
            "resolved_at": None,
            "source": "schema",
            "severity": "warning",
            "title": "Schema drift (removed): RAW.RAW_ERP_EXPORT.STATUS",
            "description": "Column `STATUS` (VARCHAR) was removed.",
            "affected_table": "RAW.RAW_ERP_EXPORT",
            "root_cause_chain": [],
            "status": "open",
        },
        # Airflow DAG failure
        {
            "opened_at": ago(days=2, hours=1),
            "resolved_at": ago(days=2),
            "source": "airflow",
            "severity": "critical",
            "title": "Airflow DAG failed: raw_ingestion_dag",
            "description": "DAG raw_ingestion_dag run failed 2 days ago.",
            "affected_table": None,
            "root_cause_chain": [],
            "status": "resolved",
        },
    ]

    ids = []
    for d in incidents_data:
        inc = Incident(**d)
        db.add(inc)
        db.flush()
        ids.append(inc.id)

    print(f"  → {len(ids)} Incident rows inserted.")
    return ids


def seed_health_scores(db) -> None:
    """Seed 7-day health score history for all tables so 0_Overview.py has data."""
    print("Seeding table_health_scores (7-day history × 21 tables)…")
    rows = []

    # Health profiles: most tables healthy, some degraded for demo effect
    DEGRADED  = {"RPT_CHURN", "RAW_ERP_EXPORT"}       # critical freshness
    WARNED    = {"RPT_WEEKLY_COHORTS", "DIM_DATES"}    # warning freshness
    DRIFTED   = {"FCT_REVENUE", "STG_EVENTS"}          # schema drift → lower schema score

    for day_offset in range(7, -1, -1):
        for hour_offset in [0, 6, 12, 18]:
            scored_at = ago(days=day_offset, hours=hour_offset)
            for db_name, schema, table in TABLES:
                # Freshness score
                if table in DEGRADED:
                    freshness_score = 20.0
                elif table in WARNED:
                    freshness_score = 60.0
                else:
                    freshness_score = 100.0

                # Volume score: inject a spike on day 3 for FCT_ORDERS
                if table == "FCT_ORDERS" and day_offset == 3:
                    volume_score = max(0.0, 100.0 - random.uniform(50, 80))
                else:
                    volume_score = random.uniform(88.0, 100.0)

                # Schema score: drifted tables lose points on recent days
                if table in DRIFTED and day_offset <= 2:
                    schema_score = 80.0
                else:
                    schema_score = 100.0

                health = round(
                    0.40 * freshness_score
                    + 0.35 * volume_score
                    + 0.25 * schema_score,
                    1,
                )
                # Add small random noise to make trends interesting
                health = min(100.0, max(0.0, health + random.gauss(0, 1.5)))

                # Trend
                if table in DEGRADED:
                    trend = "degrading"
                elif table in WARNED and day_offset > 2:
                    trend = "degrading"
                elif table in WARNED and day_offset <= 2:
                    trend = "stable"
                else:
                    trend = random.choice(["stable", "stable", "improving"])

                # SLA data for degraded tables
                sla_hours = None
                sla_breach_at = None
                if table in DEGRADED:
                    sla_hours = round(random.uniform(-12.0, -2.0), 1)  # already breached
                elif table in WARNED:
                    sla_hours = round(random.uniform(1.0, 5.0), 1)
                    sla_breach_at = scored_at + timedelta(hours=sla_hours)

                rows.append(TableHealthScore(
                    scored_at=scored_at,
                    database=db_name,
                    schema_name=schema,
                    table_name=table,
                    health_score=round(health, 1),
                    freshness_score=round(freshness_score, 1),
                    volume_score=round(volume_score, 1),
                    schema_score=round(schema_score, 1),
                    trend=trend,
                    sla_hours_remaining=sla_hours,
                    sla_breach_predicted_at=sla_breach_at,
                ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} TableHealthScore rows inserted.")


def seed_alert_logs(db, incident_ids: list[int]) -> None:
    print("Seeding alert_logs…")
    rows = []
    channels = ["slack", "email"]
    for inc_id in incident_ids:
        for channel in channels:
            recipient = (
                "#data-alerts" if channel == "slack"
                else "oncall@example.com"
            )
            # Simulate occasional send failure
            status = "failed" if (inc_id % 7 == 0 and channel == "email") else "sent"
            rows.append(AlertLog(
                sent_at=ago(minutes=random.randint(1, 180)),
                incident_id=inc_id,
                channel=channel,
                recipient=recipient,
                status=status,
                response_code=200 if status == "sent" else 500,
                error_message=None if status == "sent" else "SMTP connection refused",
            ))

    db.bulk_save_objects(rows)
    print(f"  → {len(rows)} AlertLog rows inserted.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    print("Initialising database schema…")
    init_db()

    db = SessionLocal()
    try:
        # Warn if data already exists
        existing = db.query(TableMetric).count()
        if existing > 0:
            print(f"WARNING: {existing} TableMetric rows already exist. Seeding anyway.")

        seed_table_metrics(db)
        seed_schema_snapshots(db)
        seed_schema_drifts(db)
        seed_dbt_model_runs(db)
        seed_airflow_dag_runs(db)
        inc_ids = seed_incidents(db)
        seed_alert_logs(db, inc_ids)
        seed_health_scores(db)

        db.commit()
        print("\n✅ Seed complete. Run: streamlit run dashboard/app.py")
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    main()
