"""
Snowflake Collector
===================
Queries a Snowflake warehouse for:
  - Freshness  : MAX(updated_at_col) per table → staleness in hours
  - Volume     : COUNT(*) + bytes from information_schema.tables
  - Schema     : columns from information_schema.columns
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

import snowflake.connector
import snowflake.connector.cursor

from config.settings import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class TableFreshness:
    database: str
    schema_name: str
    table_name: str
    max_updated_at: Optional[datetime]
    freshness_hours: Optional[float]
    freshness_status: str   # ok | warning | critical | unknown


@dataclass
class TableVolume:
    database: str
    schema_name: str
    table_name: str
    row_count: int
    size_bytes: int


@dataclass
class ColumnInfo:
    database: str
    schema_name: str
    table_name: str
    column_name: str
    data_type: str
    is_nullable: bool
    ordinal_position: int


# ---------------------------------------------------------------------------
# Collector
# ---------------------------------------------------------------------------

class SnowflakeCollector:
    """
    Context-manager wrapper around a Snowflake connection.

    Usage::

        with SnowflakeCollector() as sf:
            freshness = sf.get_freshness(tables)
            volumes   = sf.get_volume(tables)
            schemas   = sf.get_schema(tables)
    """

    def __init__(self) -> None:
        self._conn: Optional[snowflake.connector.SnowflakeConnection] = None

    def connect(self) -> None:
        self._conn = snowflake.connector.connect(
            account=settings.snowflake_account,
            user=settings.snowflake_user,
            password=settings.snowflake_password,
            warehouse=settings.snowflake_warehouse,
            database=settings.snowflake_database,
            role=settings.snowflake_role,
        )
        logger.info("Snowflake connection established.")

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            logger.info("Snowflake connection closed.")

    def __enter__(self) -> "SnowflakeCollector":
        self.connect()
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _cursor(self) -> snowflake.connector.cursor.DictCursor:
        return self._conn.cursor(snowflake.connector.DictCursor)  # type: ignore[attr-defined]

    # ------------------------------------------------------------------
    # Freshness
    # ------------------------------------------------------------------

    def get_freshness(self, tables: list[dict]) -> list[TableFreshness]:
        """
        Args:
            tables: list of dicts with keys:
                    database, schema, table, updated_at_col (optional)
        """
        results: list[TableFreshness] = []
        with self._cursor() as cur:
            for t in tables:
                db, sch, tbl = t["database"], t["schema"], t["table"]
                ts_col = t.get("updated_at_col")
                try:
                    if ts_col:
                        cur.execute(
                            f'SELECT MAX("{ts_col}") AS max_ts '
                            f'FROM "{db}"."{sch}"."{tbl}"'
                        )
                        row = cur.fetchone()
                        max_ts = row["MAX_TS"] if row else None
                    else:
                        cur.execute(
                            """
                            SELECT LAST_ALTERED AS max_ts
                            FROM   information_schema.tables
                            WHERE  upper(TABLE_CATALOG) = upper(%(db)s)
                              AND  upper(TABLE_SCHEMA)  = upper(%(sch)s)
                              AND  upper(TABLE_NAME)    = upper(%(tbl)s)
                            """,
                            {"db": db, "sch": sch, "tbl": tbl},
                        )
                        row = cur.fetchone()
                        max_ts = row["MAX_TS"] if row else None

                    freshness_h: Optional[float] = None
                    if max_ts:
                        delta = datetime.utcnow() - max_ts.replace(tzinfo=None)
                        freshness_h = delta.total_seconds() / 3600

                    status = _classify_freshness(freshness_h)
                    results.append(TableFreshness(db, sch, tbl, max_ts, freshness_h, status))
                except Exception as exc:
                    logger.warning("Freshness query failed for %s.%s.%s: %s", db, sch, tbl, exc)
        return results

    # ------------------------------------------------------------------
    # Volume
    # ------------------------------------------------------------------

    def get_volume(self, tables: list[dict]) -> list[TableVolume]:
        results: list[TableVolume] = []
        with self._cursor() as cur:
            for t in tables:
                db, sch, tbl = t["database"], t["schema"], t["table"]
                try:
                    cur.execute(f'SELECT COUNT(*) AS cnt FROM "{db}"."{sch}"."{tbl}"')
                    row_count: int = cur.fetchone()["CNT"]

                    cur.execute(
                        """
                        SELECT BYTES AS size_bytes
                        FROM   information_schema.tables
                        WHERE  upper(TABLE_CATALOG) = upper(%(db)s)
                          AND  upper(TABLE_SCHEMA)  = upper(%(sch)s)
                          AND  upper(TABLE_NAME)    = upper(%(tbl)s)
                        """,
                        {"db": db, "sch": sch, "tbl": tbl},
                    )
                    size_row = cur.fetchone()
                    size_bytes: int = size_row["SIZE_BYTES"] if size_row else 0
                    results.append(TableVolume(db, sch, tbl, row_count, size_bytes or 0))
                except Exception as exc:
                    logger.warning("Volume query failed for %s.%s.%s: %s", db, sch, tbl, exc)
        return results

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def get_schema(self, tables: list[dict]) -> list[ColumnInfo]:
        results: list[ColumnInfo] = []
        with self._cursor() as cur:
            for t in tables:
                db, sch, tbl = t["database"], t["schema"], t["table"]
                try:
                    cur.execute(
                        """
                        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION
                        FROM   information_schema.columns
                        WHERE  upper(TABLE_CATALOG) = upper(%(db)s)
                          AND  upper(TABLE_SCHEMA)  = upper(%(sch)s)
                          AND  upper(TABLE_NAME)    = upper(%(tbl)s)
                        ORDER  BY ORDINAL_POSITION
                        """,
                        {"db": db, "sch": sch, "tbl": tbl},
                    )
                    for row in cur.fetchall():
                        results.append(
                            ColumnInfo(
                                database=db,
                                schema_name=sch,
                                table_name=tbl,
                                column_name=row["COLUMN_NAME"],
                                data_type=row["DATA_TYPE"],
                                is_nullable=row["IS_NULLABLE"] == "YES",
                                ordinal_position=row["ORDINAL_POSITION"],
                            )
                        )
                except Exception as exc:
                    logger.warning("Schema query failed for %s.%s.%s: %s", db, sch, tbl, exc)
        return results


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _classify_freshness(hours: Optional[float]) -> str:
    if hours is None:
        return "unknown"
    if hours <= settings.freshness_warning_hours:
        return "ok"
    if hours <= settings.freshness_critical_hours:
        return "warning"
    return "critical"
