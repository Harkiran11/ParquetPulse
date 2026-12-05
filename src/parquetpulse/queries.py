from pathlib import Path
from typing import Any

import duckdb

from parquetpulse.storage import query_parquet, register_events_view


def open_events(data_path: str | Path, *, database: str | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=database or ":memory:")
    con.execute("PRAGMA threads=4")
    register_events_view(con, data_path, view_name="events")
    return con


def dataset_summary(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    rows = query_parquet(
        con,
        """
        SELECT
            COUNT(*) AS event_count,
            COUNT(DISTINCT run_id) AS run_count,
            COUNT(DISTINCT event_name) AS event_name_count,
            CAST(MIN(ts_start) AS VARCHAR) AS min_ts,
            CAST(MAX(ts_end) AS VARCHAR) AS max_ts,
            SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS error_count
        FROM events
        """,
    )
    return rows[0] if rows else {}


def latency_quantiles(
    con: duckdb.DuckDBPyConnection,
    *,
    group_by: str = "event_name",
) -> list[dict[str, Any]]:
    allowed = {"event_name", "stage", "run_id", "host", "device"}
    if group_by not in allowed:
        raise ValueError(f"Unsupported group_by: {group_by}")

    sql = f"""
    SELECT
        {group_by} AS group_key,
        COUNT(*) AS event_count,
        ROUND(AVG(duration_ms), 3) AS avg_ms,
        ROUND(quantile_cont(duration_ms, 0.50), 3) AS p50_ms,
        ROUND(quantile_cont(duration_ms, 0.95), 3) AS p95_ms,
        ROUND(quantile_cont(duration_ms, 0.99), 3) AS p99_ms,
        ROUND(MAX(duration_ms), 3) AS max_ms
    FROM events
    GROUP BY 1
    ORDER BY p99_ms DESC, event_count DESC
    """
    return query_parquet(con, sql)


def run_summary(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    return query_parquet(
        con,
        """
        SELECT
            run_id,
            COUNT(*) AS event_count,
            SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS error_count,
            ROUND(quantile_cont(duration_ms, 0.50), 3) AS p50_ms,
            ROUND(quantile_cont(duration_ms, 0.95), 3) AS p95_ms,
            ROUND(quantile_cont(duration_ms, 0.99), 3) AS p99_ms,
            CAST(MIN(ts_start) AS VARCHAR) AS min_ts,
            CAST(MAX(ts_end) AS VARCHAR) AS max_ts
        FROM events
        GROUP BY run_id
        ORDER BY run_id
        """,
    )


def partition_skew(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    return query_parquet(
        con,
        """
        SELECT
            run_id,
            event_date,
            COUNT(*) AS row_count,
            COUNT(DISTINCT event_name) AS distinct_events,
            ROUND(SUM(COALESCE(bytes_out, 0)) / 1024.0 / 1024.0, 3) AS mb_out
        FROM events
        GROUP BY run_id, event_date
        ORDER BY row_count DESC
        """,
    )


def error_breakdown(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    return query_parquet(
        con,
        """
        SELECT
            COALESCE(error_code, 'UNKNOWN') AS error_code,
            COUNT(*) AS count,
            CAST(MIN(ts_start) AS VARCHAR) AS first_seen,
            CAST(MAX(ts_start) AS VARCHAR) AS last_seen
        FROM events
        WHERE status = 'error'
        GROUP BY 1
        ORDER BY count DESC
        """,
    )
