from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Snowflake
    snowflake_account: str = "account.us-east-1"
    snowflake_user: str = "svc_observability"
    snowflake_password: str = "changeme"
    snowflake_warehouse: str = "COMPUTE_WH"
    snowflake_database: str = "PROD_DB"
    snowflake_role: str = "SYSADMIN"

    # Airflow REST API
    airflow_base_url: str = "http://localhost:8080"
    airflow_username: str = "admin"
    airflow_password: str = "admin"

    # SQLite
    sqlite_db_path: str = "observability.db"

    # Slack
    slack_webhook_url: str = "https://hooks.slack.com/services/PLACEHOLDER"
    slack_channel: str = "#data-alerts"

    # Email (SMTP)
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: str = "alerts@example.com"
    smtp_password: str = "changeme"
    alert_recipients: list[str] = Field(default_factory=list)

    # dbt artifacts
    dbt_manifest_path: str = "dbt_project/target/manifest.json"
    dbt_run_results_path: str = "dbt_project/target/run_results.json"

    # Thresholds
    freshness_warning_hours: int = 25
    freshness_critical_hours: int = 49
    volume_anomaly_z_score: float = 3.0

    # AI-powered RCA (Anthropic Claude)
    anthropic_api_key: str = ""
    ai_rca_enabled: bool = True
    ai_rca_model: str = "claude-opus-4-6"

    # Health scoring weights (must sum to 1.0)
    health_freshness_weight: float = 0.40
    health_volume_weight: float = 0.35
    health_schema_weight: float = 0.25

    # SLA breach prediction
    sla_warning_hours_before_breach: float = 6.0   # alert this many hours ahead
    sla_history_window: int = 14                   # observations to fit regression

    # Smart alert routing
    alert_storm_threshold: int = 5                 # incidents/5-min window = storm
    alert_suppression_window_hours: int = 4

    # Dashboard
    dashboard_port: int = 8501

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


settings = Settings()
