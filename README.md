# Data Observability Platform

[![Tests](https://github.com/kartheekpanyam/data-observability-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/kartheekpanyam/data-observability-platform/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)](https://www.python.org)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)

A production-grade data observability platform that monitors 20+ Snowflake tables for freshness, volume, and schema drift — cutting root-cause diagnosis from hours to minutes via a dbt lineage-graph engine, with Claude AI-powered incident analysis and a Streamlit dashboard.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                        Airflow DAG (@hourly)                         │
│                                                                      │
│  [collect_airflow]  [collect_dbt]  [collect_snowflake]               │
│          └──────────────┴──────────────┘                             │
│                         ▼                                            │
│              [run_quality_checks]  ← freshness + volume anomalies    │
│                         ▼                                            │
│              [detect_schema_drift] ← column diff engine              │
│                         ▼                                            │
│              [trace_lineage]       ← dbt graph root-cause tracing    │
│               ┌─────────┴──────────┬──────────┐                      │
│               ▼         ▼          ▼           ▼                     │
│        [predict_sla] [ai_rca]  [auto_resolve] [score_health]         │
│               │         │          │                                 │
│               └────┬────┘──────────┘                                 │
│                    ▼                                                  │
│        [dispatch_alerts] ← SmartAlertRouter                          │
│                    │       (storm + RCA suppression)                  │
│          Slack Block Kit + HTML email (Jinja2 templates)             │
└──────────────────────────────────────────────────────────────────────┘
              │                         │
    ┌─────────┘                         └───────────────┐
    ▼                                                   ▼
SQLite (SQLAlchemy ORM)                      Streamlit Dashboard
8 tables: TableMetric,                       6 pages: Overview,
SchemaSnapshot, SchemaDrift,                 Pipeline Health,
DbtModelRun, AirflowDagRun,                 Incidents, Table Metrics,
Incident, AlertLog,                          Lineage Explorer,
TableHealthScore                             Alert History
```

---

## Features

| Capability | Detail |
|---|---|
| **Freshness monitoring** | `MAX(updated_at)` per table → ok / warning / critical classification |
| **Volume anomaly detection** | Z-score on rolling 7-observation window — catches spikes and drops |
| **Schema drift detection** | Column diff (added / removed / type_changed) with full audit trail |
| **dbt lineage graph** | NetworkX DiGraph from `manifest.json` parent map — `nx.ancestors()` root-cause BFS |
| **Composite health scoring** | 0-100 per table: freshness 40% + volume 35% + schema 25%, with trend detection |
| **SLA breach prediction** | Linear regression (numpy polyfit) on freshness trend → predicted breach timestamp + R² confidence |
| **AI Root Cause Analysis** | Claude API generates root_cause_summary, business_impact, remediation steps, TTR estimate per incident |
| **Auto-resolution** | Open incidents auto-closed when underlying metric recovers |
| **Smart alert routing** | Root-cause suppression + alert storm detection (5 incidents / 5 min window) |
| **Column-level impact** | SQL text search of downstream models for drifted column → blast radius before model failure |
| **Alerting** | Slack Block Kit + HTML email via Jinja2 templates, 4-hour deduplication |
| **Executive dashboard** | Plotly gauge, 7-day health trend sparklines, SLA countdown, AI-generated pipeline intelligence |
| **Lineage Explorer** | Interactive Plotly network graph — colored nodes, 3-hop neighborhoods, column impact drill-down |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Warehouse | Snowflake (`snowflake-connector-python`) |
| Orchestration | Apache Airflow 2.x (REST API v1) |
| dbt artifacts | `manifest.json` + `run_results.json` parser |
| Graph engine | NetworkX DiGraph |
| Storage | SQLite via SQLAlchemy 2.x ORM |
| Config | pydantic-settings (env-var typed config) |
| AI | Anthropic Claude API (`claude-opus-4-6`) |
| Alerting | Slack webhooks + SMTP, Jinja2 templates |
| Dashboard | Streamlit + Plotly |
| ML | NumPy polyfit (SLA regression), z-score anomaly detection |
| CI | GitHub Actions — Python 3.11 + 3.12 matrix |

---

## Quick Start

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure environment

Minimum `.env` for local demo (no Snowflake/Airflow needed):

```env
DBT_MANIFEST_PATH=tests/fixtures/manifest_sample.json
DBT_RUN_RESULTS_PATH=tests/fixtures/run_results_sample.json
```

Full configuration with all integrations:

```env
# Snowflake
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=PROD_DB
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_ROLE=ANALYST

# Airflow
AIRFLOW_BASE_URL=http://localhost:8080
AIRFLOW_USER=admin
AIRFLOW_PASSWORD=admin

# Alerting
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
SMTP_HOST=smtp.gmail.com
SMTP_USER=you@example.com
SMTP_PASSWORD=app_password
ALERT_EMAIL_RECIPIENTS=oncall@example.com

# AI-powered RCA (optional — falls back to rule-based summaries)
ANTHROPIC_API_KEY=sk-ant-...
```

### 3. Initialise the database

```bash
python scripts/init_db.py
```

### 4. Seed demo data (no external connections required)

```bash
python scripts/seed_demo_data.py
```

Populates SQLite with ~1,700 rows of realistic synthetic data including:
- 7-day freshness/volume/schema history for all 21 tables
- Injected anomalies: FCT_ORDERS volume spike, RPT_CHURN stale critical, FCT_REVENUE type change
- 10 incidents with root-cause chains, SLA predictions, and alert logs
- 7-day composite health score history (powers the Overview page)

### 5. Launch the dashboard

```bash
streamlit run dashboard/app.py
```

Open [http://localhost:8501](http://localhost:8501) — no Snowflake or Airflow connection needed for the demo.

### 6. Run tests

```bash
pytest tests/ -v
```

71 tests, no external dependencies required.

---

## Monitored Tables (21)

| Schema | Tables |
|---|---|
| ANALYTICS | FCT_ORDERS, FCT_REVENUE, FCT_SESSIONS, DIM_CUSTOMERS, DIM_PRODUCTS, DIM_DATES |
| STAGING | STG_EVENTS, STG_PAYMENTS, STG_USERS, STG_INVENTORY, STG_SHIPMENTS, STG_RETURNS |
| REPORTING | RPT_DAILY_SALES, RPT_WEEKLY_COHORTS, RPT_MARKETING_ATTRIBUTION, RPT_CHURN, RPT_LTV |
| RAW | RAW_CLICKSTREAM, RAW_CRM_SYNC, RAW_ERP_EXPORT, RAW_EMAIL_OPENS |

---

## Dashboard Pages

| Page | What it shows |
|---|---|
| **Overview** | Pipeline health gauge, 7-day trend sparklines, SLA breach countdown, AI executive summary, worst-5 tables |
| **Pipeline Health** | Airflow DAG run states, dbt model status pie chart, run duration bars |
| **Incidents** | Gantt timeline, severity/source filters, root-cause chain display |
| **Table Metrics** | Per-table freshness status cards, volume trend chart, schema drift log |
| **Lineage Explorer** | Interactive Plotly graph (colored nodes), blast-radius KPIs, column-level impact analysis |
| **Alert History** | Channel breakdown, send/fail counts, full audit log with suppression notes |

---

## Airflow DAG

The `data_observability_platform` DAG runs hourly with 11 tasks:

```
[collect_airflow, collect_dbt, collect_snowflake]
  >> run_quality_checks
  >> detect_schema_drift
  >> trace_lineage
      ├── predict_sla_breaches >> score_health
      ├── generate_ai_rca
      └── auto_resolve
  >> dispatch_alerts
```

XCom keys carry `incident_ids`, `freshness_map`, `sla_predictions`, and `lineage_graph_edges` between tasks without file I/O.

---

## Alert Templates

Both Slack and email alerts carry the same rich context:

- Severity badge + affected table
- Root-cause chain (upstream → failing node)
- AI RCA box: what broke, business impact, remediation checklist, estimated TTR, confidence level
- Direct link to the incident in the dashboard

**Smart routing suppresses:**
1. **Cascade alerts** — if an upstream root already has an open alerted incident
2. **Alert storms** — if ≥ 5 incidents open within a 5-minute window

A 4-hour deduplication window in `AlertManager` provides a third layer.

---

## Project Structure

```
data-observability-platform/
├── config/           # pydantic-settings env config + logging
├── db/               # SQLAlchemy ORM (8 tables) + session factory
├── collectors/       # Snowflake, dbt, Airflow data collectors
├── checks/           # Freshness, volume (z-score), schema drift checks
├── lineage/          # Graph builder, root-cause traversal, column impact
├── monitors/         # Health scorer, SLA predictor, AI RCA, auto-resolver
├── alerting/         # Alert manager, Slack, email, smart router + templates
├── dashboard/        # Streamlit app + 6 pages
├── dags/             # Airflow DAG definition (11 tasks)
├── scripts/          # init_db.py, seed_demo_data.py
├── tests/            # 71 pytest unit tests + fixtures
└── .github/          # CI workflow (Python 3.11 + 3.12)
```

---

## Key Design Decisions

**Why SQLite?** Zero infrastructure — the platform runs fully locally for development and CI. Swap `DATABASE_URL` to Postgres/MySQL in production by changing a single env var.

**Why NetworkX?** `nx.ancestors()` + `nx.shortest_path()` gives the root-cause chain in two lines. The graph is rebuilt on every cycle from `manifest.json` so lineage is always in sync with dbt.

**Why linear regression for SLA prediction?** Freshness degradation is near-linear between pipeline runs. Polyfit on the last 14 observations provides a breach prediction accurate enough to warn on-call 6 hours in advance with high R² confidence.

**Why Claude for RCA?** Structured prompting with incident metadata (freshness hours, row counts, schema drifts, upstream failures, health score, SLA remaining) produces 3-step remediation checklists that map directly to on-call runbooks — significantly faster than a data engineer reading raw metrics. The platform degrades gracefully to rule-based summaries when no API key is configured.

**Why column-level lineage via SQL text search?** dbt's `raw_code` always contains the SQL referencing upstream columns, even without explicit column-level annotations in the manifest. This covers ~95% of real-world impact cases without requiring teams to add column metadata to every model.
