"""
Airflow Collector
=================
Reads DAG-run and task-instance state from the Airflow stable REST API (v1).
Requires Airflow >= 2.0 with auth_backend = airflow.api.auth.backend.basic_auth.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

import requests

from config.settings import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class DagRunRecord:
    dag_id: str
    dag_run_id: str
    state: str                      # success | failed | running | queued
    logical_date: Optional[datetime]
    start_date: Optional[datetime]
    end_date: Optional[datetime]
    duration_s: Optional[float]
    conf: dict


@dataclass
class TaskInstanceRecord:
    dag_id: str
    dag_run_id: str
    task_id: str
    state: str
    start_date: Optional[datetime]
    end_date: Optional[datetime]
    duration: Optional[float]
    try_number: int
    operator: str


# ---------------------------------------------------------------------------
# Collector
# ---------------------------------------------------------------------------

class AirflowCollector:
    """REST API client for Airflow >= 2.0."""

    def __init__(self) -> None:
        self._base = f"{settings.airflow_base_url}/api/v1"
        self._session = requests.Session()
        self._session.auth = (settings.airflow_username, settings.airflow_password)
        self._session.headers.update({"Content-Type": "application/json"})

    # ------------------------------------------------------------------
    # DAG listing
    # ------------------------------------------------------------------

    def list_dags(self, only_active: bool = True) -> list[str]:
        """Return all DAG IDs visible to the configured user."""
        resp = self._session.get(
            f"{self._base}/dags",
            params={"only_active": str(only_active).lower(), "limit": 200},
            timeout=30,
        )
        resp.raise_for_status()
        return [d["dag_id"] for d in resp.json().get("dags", [])]

    # ------------------------------------------------------------------
    # DAG runs
    # GET /api/v1/dags/{dag_id}/dagRuns
    # ------------------------------------------------------------------

    def get_dag_runs(
        self,
        dag_id: str,
        limit: int = 10,
        state: Optional[str] = None,
    ) -> list[DagRunRecord]:
        params: dict[str, Any] = {"limit": limit, "order_by": "-execution_date"}
        if state:
            params["state"] = state

        resp = self._session.get(
            f"{self._base}/dags/{dag_id}/dagRuns",
            params=params,
            timeout=30,
        )
        resp.raise_for_status()

        records: list[DagRunRecord] = []
        for r in resp.json().get("dag_runs", []):
            start = _parse_ts(r.get("start_date"))
            end = _parse_ts(r.get("end_date"))
            duration = (end - start).total_seconds() if start and end else None
            records.append(
                DagRunRecord(
                    dag_id=dag_id,
                    dag_run_id=r["dag_run_id"],
                    state=r["state"],
                    logical_date=_parse_ts(
                        r.get("logical_date") or r.get("execution_date")
                    ),
                    start_date=start,
                    end_date=end,
                    duration_s=duration,
                    conf=r.get("conf") or {},
                )
            )
        return records

    # ------------------------------------------------------------------
    # Task instances
    # GET /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances
    # ------------------------------------------------------------------

    def get_task_instances(
        self,
        dag_id: str,
        dag_run_id: str,
    ) -> list[TaskInstanceRecord]:
        resp = self._session.get(
            f"{self._base}/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            timeout=30,
        )
        resp.raise_for_status()

        records: list[TaskInstanceRecord] = []
        for t in resp.json().get("task_instances", []):
            records.append(
                TaskInstanceRecord(
                    dag_id=dag_id,
                    dag_run_id=dag_run_id,
                    task_id=t["task_id"],
                    state=t.get("state") or "none",
                    start_date=_parse_ts(t.get("start_date")),
                    end_date=_parse_ts(t.get("end_date")),
                    duration=t.get("duration"),
                    try_number=t.get("try_number", 1),
                    operator=t.get("operator") or "",
                )
            )
        return records


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_ts(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))
