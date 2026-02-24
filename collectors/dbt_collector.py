"""
dbt Artifact Collector
======================
Parses two dbt-generated JSON artifacts:
  - manifest.json      → full model/source graph with parent_map / child_map
  - run_results.json   → per-model execution status and timing
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class DbtNode:
    unique_id: str
    name: str
    resource_type: str          # model | source | seed | snapshot | test
    database: str
    schema_name: str
    depends_on: list[str]       # upstream unique_ids
    fqn: list[str]
    tags: list[str]
    raw_sql: Optional[str] = None


@dataclass
class DbtManifest:
    invocation_id: str
    generated_at: datetime
    dbt_version: str
    nodes: dict[str, DbtNode]   # unique_id → DbtNode (models, seeds, snapshots, tests)
    sources: dict[str, DbtNode]
    parent_map: dict[str, list[str]]   # child_id → [parent_id, ...]
    child_map: dict[str, list[str]]    # parent_id → [child_id, ...]


@dataclass
class DbtModelResult:
    unique_id: str
    model_name: str
    status: str                 # success | error | skipped | warn
    execution_time_s: float
    failures: Optional[int]
    message: Optional[str]
    compile_started_at: Optional[datetime]
    execute_started_at: Optional[datetime]
    execute_completed_at: Optional[datetime]


@dataclass
class DbtRunResults:
    invocation_id: str
    generated_at: datetime
    elapsed_time: float
    results: list[DbtModelResult]


# ---------------------------------------------------------------------------
# Collector
# ---------------------------------------------------------------------------

class DbtCollector:
    """Parses dbt manifest.json and run_results.json from disk."""

    def __init__(self, manifest_path: str, run_results_path: str) -> None:
        self.manifest_path = Path(manifest_path)
        self.run_results_path = Path(run_results_path)

    # ------------------------------------------------------------------
    # manifest.json
    # ------------------------------------------------------------------

    def parse_manifest(self) -> DbtManifest:
        data = json.loads(self.manifest_path.read_text())
        metadata = data["metadata"]
        generated_at = _parse_iso(metadata["generated_at"])

        nodes: dict[str, DbtNode] = {}
        for uid, raw in data.get("nodes", {}).items():
            rtype = raw.get("resource_type", "")
            if rtype not in ("model", "seed", "snapshot", "test"):
                continue
            nodes[uid] = DbtNode(
                unique_id=uid,
                name=raw["name"],
                resource_type=rtype,
                database=raw.get("database", ""),
                schema_name=raw.get("schema", ""),
                depends_on=raw.get("depends_on", {}).get("nodes", []),
                fqn=raw.get("fqn", []),
                tags=raw.get("tags", []),
                raw_sql=raw.get("raw_code") or raw.get("raw_sql"),
            )

        sources: dict[str, DbtNode] = {}
        for uid, raw in data.get("sources", {}).items():
            sources[uid] = DbtNode(
                unique_id=uid,
                name=raw["name"],
                resource_type="source",
                database=raw.get("database", ""),
                schema_name=raw.get("schema", ""),
                depends_on=[],
                fqn=raw.get("fqn", []),
                tags=raw.get("tags", []),
            )

        logger.info(
            "Parsed manifest: %d models, %d sources (invocation=%s)",
            len(nodes),
            len(sources),
            metadata.get("invocation_id", ""),
        )

        return DbtManifest(
            invocation_id=metadata.get("invocation_id", ""),
            generated_at=generated_at,
            dbt_version=metadata.get("dbt_version", ""),
            nodes=nodes,
            sources=sources,
            parent_map=data.get("parent_map", {}),
            child_map=data.get("child_map", {}),
        )

    # ------------------------------------------------------------------
    # run_results.json
    # ------------------------------------------------------------------

    def parse_run_results(self) -> DbtRunResults:
        data = json.loads(self.run_results_path.read_text())
        metadata = data["metadata"]
        generated_at = _parse_iso(metadata["generated_at"])

        results: list[DbtModelResult] = []
        for r in data.get("results", []):
            timing = {t["name"]: t for t in r.get("timing", [])}
            results.append(
                DbtModelResult(
                    unique_id=r["unique_id"],
                    model_name=r["unique_id"].split(".")[-1],
                    status=r["status"],
                    execution_time_s=float(r.get("execution_time", 0.0)),
                    failures=r.get("failures"),
                    message=r.get("message"),
                    compile_started_at=_parse_iso(
                        timing.get("compile", {}).get("started_at")
                    ),
                    execute_started_at=_parse_iso(
                        timing.get("execute", {}).get("started_at")
                    ),
                    execute_completed_at=_parse_iso(
                        timing.get("execute", {}).get("completed_at")
                    ),
                )
            )

        failed_count = sum(1 for r in results if r.status == "error")
        logger.info(
            "Parsed run_results: %d results, %d errors (invocation=%s)",
            len(results),
            failed_count,
            metadata.get("invocation_id", ""),
        )

        return DbtRunResults(
            invocation_id=metadata.get("invocation_id", ""),
            generated_at=generated_at,
            elapsed_time=float(data.get("elapsed_time", 0.0)),
            results=results,
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_iso(ts_str: Optional[str]) -> Optional[datetime]:
    if not ts_str:
        return None
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
