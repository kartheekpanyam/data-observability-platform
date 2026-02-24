# 📡 Data Observability Platform

> End-to-end pipeline health monitoring — freshness, volume, and schema drift across 20+ Snowflake tables, with a dbt lineage engine for instant root-cause diagnosis and Slack/email alerting.

![Python](https://img.shields.io/badge/Python-3.11%2B-blue?logo=python&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)
![Tests](https://img.shields.io/badge/tests-43%20passed-brightgreen)

---

## Overview

Data pipelines fail silently. A stale table, a dropped column, or a cascading dbt model failure can corrupt downstream reports hours before anyone notices. This platform closes that gap by continuously monitoring your warehouse and tracing failures to their root cause — automatically.

**Three headline results:**

| Outcome | Mechanism |
|---|---|
| Monitors freshness, volume & schema drift across **21 tables** | Hourly Airflow DAG collecting from Snowflake `information_schema` + dbt artifacts |
| Cuts root-cause diagnosis from **hours → minutes** | `networkx` lineage graph traces upstream failures across all dependent dbt models |
| Alerts with **full context** — not just "something broke" | Slack Block Kit + HTML email including the root-cause chain, table name, and dashboard link |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Airflow DAG  (@hourly)                        │
│                                                                   │
│  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐ │
│  │collect_airflow│  │ collect_dbt  │  │  collect_snowflake     │ │
│  │  (REST API)  │  │ (artifacts)  │  │  freshness/volume/     │ │
│  └──────┬───────┘  └──────┬───────┘  │  schema                │ │
│         └─────────────────┴──────────┴──────────┐             │ │
│                                                  ▼             │ │
│                                       ┌──────────────────┐    │ │
│                                       │ run_quality_checks│    │ │
│                                       └────────┬─────────┘    │ │
│                                                ▼              │ │
│                                       ┌──────────────────┐    │ │
│                                       │detect_schema_drift│    │ │
│                                       └────────┬─────────┘    │ │
│                                                ▼              │ │
│                                       ┌──────────────────┐    │ │
│                                       │  trace_lineage   │    │ │
│                                       │  (networkx BFS)  │    │ │
│                                       └────────┬─────────┘    │ │
│                                                ▼              │ │
│                                       ┌──────────────────┐    │ │
│                                       │ dispatch_alerts  │    │ │
│                                       │ Slack + Email    │    │ │
│                                       └──────────────────┘    │ │
└─────────────────────────────────────────────────────────────────┘
         │                    │                    │
         ▼                    ▼                    ▼
   SQLite Store         Streamlit            Jinja2 Alert
   (7 ORM tables)       Dashboard            Templates
                        (5 pages)
```

---

## Features

### 🔍 Three Monitor Types

| Monitor | How it works | Configurable threshold |
|---|---|---|
| **Freshness** | `MAX(updated_at)` per table → staleness in hours | `FRESHNESS_WARNING_HOURS`, `FRESHNESS_CRITICAL_HOURS` |
| **Volume** | Rolling z-score over 7-observation window | `VOLUME_ANOMALY_Z_SCORE` (default ±3σ) |
| **Schema drift** | Column diff between consecutive `information_schema` snapshots | Detects added / removed / type-changed columns |

### 🔗 dbt Lineage Graph Engine

The lineage engine reads `manifest.json`'s `parent_map` to build a `networkx.DiGraph` where edges flow parent → child. When a model fails:

1. `nx.ancestors()` collects the full upstream cone
2. Failed nodes are filtered from that set
3. The root is the upstream failure node with **no failed ancestors of its own**
4. `nx.shortest_path()` produces the ordered chain: `stg_orders → int_orders_enriched → fct_orders`

```python
# Example output
Root cause:   stg_orders
Chain:        stg_orders → int_orders_enriched → fct_orders
Depth:        2 hops upstream
Blast radius: 3 downstream models affected
```

### 📬 Alerts with Context

Every alert includes: severity, source, affected table, description, root-cause chain, and a direct link to the dashboard. Deduplication suppresses repeated alerts for the same incident within a 4-hour window.

**Slack (Block Kit)**

![Slack alert layout](https://via.placeholder.com/600x220/1a1d21/ffffff?text=Slack+Block+Kit+alert+with+root-cause+chain)

**Email (HTML)**

Responsive HTML email with severity badge, metadata table, and root-cause chain rendered as `source → model_1 → failed_model`.

### 📊 Streamlit Dashboard (5 pages)

| Page | What it shows |
|---|---|
| **Pipeline Health** | DAG run KPIs, state distribution, dbt model success/error/skip breakdown |
| **Incidents** | Plotly Gantt timeline, severity/source/status filters, full incident table |
| **Table Metrics** | Per-table freshness status cards, volume trend line chart, schema drift log |
| **Lineage Explorer** | Model selector, ancestor/descendant counts, simulated root-cause chain, blast-radius |
| **Alert History** | Sent/failed counts, channel breakdown, full dispatch audit log |

---

## Project Structure

```
data-observability-platform/
├── config/
│   └── settings.py              # All env-var config (pydantic-settings)
├── db/
│   ├── models.py                # 7 SQLAlchemy ORM tables
│   └── session.py               # Engine + context manager
├── collectors/
│   ├── snowflake_collector.py   # Freshness, volume, schema queries
│   ├── dbt_collector.py         # manifest.json + run_results.json parser
│   └── airflow_collector.py     # Airflow REST API v1 client
├── lineage/
│   ├── graph_builder.py         # nx.DiGraph from dbt parent_map
│   ├── traversal.py             # find_root_cause() — core BFS algorithm
│   └── impact_analyzer.py       # Downstream blast-radius analysis
├── checks/
│   ├── freshness_check.py       # Staleness threshold → FreshnessViolation
│   ├── volume_check.py          # Z-score anomaly detection
│   └── schema_check.py          # Column diff → DriftEvent
├── alerting/
│   ├── alert_manager.py         # Deduplication + dispatch
│   ├── slack_alerter.py         # Block Kit webhook
│   ├── email_alerter.py         # SMTP HTML email
│   └── templates/               # Jinja2 alert templates
├── dashboard/
│   ├── app.py                   # Streamlit entry point
│   └── pages/                   # 5 monitoring pages
├── dags/
│   └── observability_dag.py     # Airflow DAG — 7-task hourly pipeline
├── scripts/
│   ├── init_db.py               # One-time schema creation
│   └── seed_demo_data.py        # Populate DB with synthetic data
└── tests/                       # 43 pytest tests + dbt fixtures
```

---

## Monitored Tables (21)

| Schema | Tables |
|---|---|
| `ANALYTICS` | `FCT_ORDERS`, `FCT_REVENUE`, `FCT_SESSIONS`, `DIM_CUSTOMERS`, `DIM_PRODUCTS`, `DIM_DATES` |
| `STAGING` | `STG_EVENTS`, `STG_PAYMENTS`, `STG_USERS`, `STG_INVENTORY`, `STG_SHIPMENTS`, `STG_RETURNS` |
| `REPORTING` | `RPT_DAILY_SALES`, `RPT_WEEKLY_COHORTS`, `RPT_MARKETING_ATTRIBUTION`, `RPT_CHURN`, `RPT_LTV` |
| `RAW` | `RAW_CLICKSTREAM`, `RAW_CRM_SYNC`, `RAW_ERP_EXPORT`, `RAW_EMAIL_OPENS` |

---

## Quick Start

### 1. Clone and install

```bash
git clone https://github.com/<your-username>/data-observability-platform.git
cd data-observability-platform
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure credentials

```bash
cp .env.example .env
# Edit .env — fill in Snowflake, Airflow, Slack, and SMTP values
```

### 3. Initialize the database

```bash
python scripts/init_db.py
```

### 4. Launch the dashboard (demo mode — no Snowflake needed)

```bash
python scripts/seed_demo_data.py   # populate with synthetic data
streamlit run dashboard/app.py     # opens at http://localhost:8501
```

### 5. Run the full pipeline (requires live credentials)

```bash
# Copy the DAG to your Airflow DAGs folder, then:
airflow dags test data_observability_platform $(date +%Y-%m-%d)
```

---

## Running Tests

```bash
pytest tests/ -v
```

```
tests/test_dbt_collector.py    11 passed   dbt artifact parsing
tests/test_lineage.py          15 passed   graph building + root-cause BFS
tests/test_checks.py           17 passed   freshness / volume / schema checks
─────────────────────────────────────────
43 passed in 0.76s
```

---

## Data Model

Seven SQLite tables store all platform state:

```
table_metrics        Row count, freshness hours, freshness status per run
schema_snapshots     Column-level schema at each collection time
schema_drifts        Added / removed / type-changed column events
dbt_model_runs       Per-model status and timing from run_results.json
airflow_dag_runs     DAG-run state from Airflow REST API
incidents            Every detected anomaly with root_cause_chain (JSON)
alert_logs           Audit trail of every Slack/email dispatch
```

---

## Configuration Reference

All settings are loaded from environment variables (or `.env`):

| Variable | Default | Description |
|---|---|---|
| `SNOWFLAKE_ACCOUNT` | — | Snowflake account identifier |
| `SNOWFLAKE_WAREHOUSE` | `COMPUTE_WH` | Virtual warehouse to use |
| `AIRFLOW_BASE_URL` | `http://localhost:8080` | Airflow webserver URL |
| `SLACK_WEBHOOK_URL` | — | Incoming webhook URL |
| `ALERT_RECIPIENTS` | `[]` | JSON list of email recipients |
| `FRESHNESS_WARNING_HOURS` | `25` | Hours before warning alert |
| `FRESHNESS_CRITICAL_HOURS` | `49` | Hours before critical alert |
| `VOLUME_ANOMALY_Z_SCORE` | `3.0` | Z-score threshold for volume anomalies |
| `SQLITE_DB_PATH` | `observability.db` | Path to SQLite file |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Warehouse | Snowflake (`snowflake-connector-python`) |
| Orchestration | Apache Airflow 2.x |
| Lineage graph | NetworkX |
| ORM / storage | SQLAlchemy 2 + SQLite |
| Config | Pydantic-settings |
| Alerting | Slack Webhooks + SMTP via Jinja2 templates |
| Dashboard | Streamlit + Plotly |
| Testing | pytest (43 tests) |

---

## License

MIT
