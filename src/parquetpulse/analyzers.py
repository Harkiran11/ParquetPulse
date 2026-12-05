from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from parquetpulse.queries import dataset_summary, error_breakdown, latency_quantiles, partition_skew


@dataclass
class Finding:
    kind: str
    severity: str
    message: str
    subject: str | None = None
    details: dict[str, Any] | None = None


def summarize_dataset(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    summary = dataset_summary(con)
    return {
        "event_count": int(summary.get("event_count") or 0),
        "run_count": int(summary.get("run_count") or 0),
        "event_name_count": int(summary.get("event_name_count") or 0),
        "error_count": int(summary.get("error_count") or 0),
        "min_ts": summary.get("min_ts"),
        "max_ts": summary.get("max_ts"),
    }


def find_latency_outliers(
    con: duckdb.DuckDBPyConnection,
    *,
    group_by: str = "event_name",
    min_events: int = 5,
    p99_ratio_threshold: float = 3.0,
) -> list[Finding]:
    rows = latency_quantiles(con, group_by=group_by)
    findings: list[Finding] = []
    for row in rows:
        count = int(row.get("event_count") or 0)
        if count < min_events:
            continue
        p50 = float(row.get("p50_ms") or 0.0)
        p99 = float(row.get("p99_ms") or 0.0)
        ratio = p99 / max(p50, 1.0)
        if ratio >= p99_ratio_threshold and p99 >= 10.0:
            findings.append(
                Finding(
                    kind="latency_outlier",
                    severity="warning" if ratio < p99_ratio_threshold * 2 else "error",
                    subject=str(row.get("group_key")),
                    message=(
                        f"{group_by} '{row.get('group_key')}' has heavy-tail latency: "
                        f"p50={p50:.3f}ms p99={p99:.3f}ms ratio={ratio:.2f} (n={count})"
                    ),
                    details={
                        "group_by": group_by,
                        "group_key": row.get("group_key"),
                        "event_count": count,
                        "p50_ms": p50,
                        "p95_ms": float(row.get("p95_ms") or 0.0),
                        "p99_ms": p99,
                        "max_ms": float(row.get("max_ms") or 0.0),
                        "p99_p50_ratio": round(ratio, 3),
                    },
                )
            )
    return findings


def find_partition_skew(
    con: duckdb.DuckDBPyConnection,
    *,
    skew_ratio_threshold: float = 5.0,
    min_partitions: int = 2,
) -> list[Finding]:
    rows = partition_skew(con)
    if len(rows) < min_partitions:
        return []
    counts = [int(r.get("row_count") or 0) for r in rows]
    max_count = max(counts)
    avg = sum(counts) / len(counts)
    if avg <= 0:
        return []
    ratio = max_count / avg
    findings: list[Finding] = []
    if ratio >= skew_ratio_threshold:
        top = rows[0]
        findings.append(
            Finding(
                kind="partition_skew",
                severity="warning",
                subject=f"{top.get('run_id')}/{top.get('event_date')}",
                message=(
                    f"Partition skew detected: max rows={max_count} avg={avg:.1f} "
                    f"ratio={ratio:.2f} across {len(rows)} partitions"
                ),
                details={
                    "max_rows": max_count,
                    "avg_rows": round(avg, 2),
                    "skew_ratio": round(ratio, 3),
                    "partition_count": len(rows),
                    "top_partition": top,
                },
            )
        )
    return findings


def find_error_hotspots(con: duckdb.DuckDBPyConnection, *, min_count: int = 1) -> list[Finding]:
    findings: list[Finding] = []
    for row in error_breakdown(con):
        count = int(row.get("count") or 0)
        if count < min_count:
            continue
        findings.append(
            Finding(
                kind="error_hotspot",
                severity="error",
                subject=str(row.get("error_code")),
                message=f"Error code {row.get('error_code')} occurred {count} time(s)",
                details=row,
            )
        )
    return findings


def inspect_parquet_files(
    data_path: str | Path,
    *,
    small_file_mb: float = 8.0,
    target_min_mb: float = 128.0,
    tiny_row_group_mb: float = 8.0,
    large_row_group_mb: float = 512.0,
) -> dict[str, Any]:
    """Inspect parquet files for small-file fragmentation and row-group sizing."""
    root = Path(data_path)
    files = sorted(root.rglob("*.parquet"))
    file_stats: list[dict[str, Any]] = []
    total_bytes = 0
    total_rows = 0
    total_row_groups = 0
    small_files = 0
    tiny_row_groups = 0
    large_row_groups = 0

    for file_path in files:
        size_bytes = file_path.stat().st_size
        pf = pq.ParquetFile(file_path)
        md = pf.metadata
        rg_sizes: list[int] = []
        for i in range(md.num_row_groups):
            rg = md.row_group(i)
            rg_sizes.append(int(rg.total_byte_size))
            total_row_groups += 1
            rg_mb = rg.total_byte_size / (1024 * 1024)
            if rg_mb < tiny_row_group_mb:
                tiny_row_groups += 1
            if rg_mb > large_row_group_mb:
                large_row_groups += 1
        file_rows = int(md.num_rows)
        total_bytes += size_bytes
        total_rows += file_rows
        size_mb = size_bytes / (1024 * 1024)
        if size_mb < small_file_mb:
            small_files += 1
        file_stats.append(
            {
                "path": str(file_path),
                "size_bytes": size_bytes,
                "size_mb": round(size_mb, 3),
                "rows": file_rows,
                "row_groups": md.num_row_groups,
                "row_group_size_mb": [round(s / (1024 * 1024), 3) for s in rg_sizes],
                "created_by": md.created_by,
                "format_version": md.format_version,
            }
        )

    return {
        "file_count": len(files),
        "total_rows": total_rows,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 3),
        "avg_file_mb": round((total_bytes / len(files)) / (1024 * 1024), 3) if files else 0.0,
        "total_row_groups": total_row_groups,
        "small_file_count": small_files,
        "tiny_row_group_count": tiny_row_groups,
        "large_row_group_count": large_row_groups,
        "small_file_threshold_mb": small_file_mb,
        "target_min_mb": target_min_mb,
        "files": file_stats,
    }


def find_small_file_issues(
    data_path: str | Path,
    *,
    small_file_mb: float = 8.0,
    min_files_for_warning: int = 4,
) -> list[Finding]:
    report = inspect_parquet_files(data_path, small_file_mb=small_file_mb)
    findings: list[Finding] = []
    file_count = int(report["file_count"])
    small_count = int(report["small_file_count"])
    if file_count >= min_files_for_warning and small_count == file_count:
        findings.append(
            Finding(
                kind="small_files",
                severity="warning",
                subject=str(data_path),
                message=(
                    f"All {file_count} parquet files are below {small_file_mb:.0f} MB "
                    f"(avg {report['avg_file_mb']:.2f} MB). Consider compaction."
                ),
                details=report,
            )
        )
    elif small_count > 0 and file_count > 0 and (small_count / file_count) >= 0.5:
        findings.append(
            Finding(
                kind="small_files",
                severity="warning",
                subject=str(data_path),
                message=(
                    f"{small_count}/{file_count} parquet files are below {small_file_mb:.0f} MB "
                    f"(avg {report['avg_file_mb']:.2f} MB)."
                ),
                details=report,
            )
        )

    if int(report["tiny_row_group_count"]) > 0:
        findings.append(
            Finding(
                kind="tiny_row_groups",
                severity="warning",
                subject=str(data_path),
                message=f"{report['tiny_row_group_count']} row group(s) are very small; this can hurt scan efficiency.",
                details={
                    "tiny_row_group_count": report["tiny_row_group_count"],
                    "file_count": file_count,
                },
            )
        )
    return findings


def find_host_device_stalls(
    con: duckdb.DuckDBPyConnection,
    *,
    stall_ms: float = 1000.0,
    min_events: int = 2,
) -> list[Finding]:
    rows = con.execute(
        """
        WITH ordered AS (
            SELECT
                run_id,
                COALESCE(device, host, 'unknown') AS actor,
                event_name,
                ts_start,
                ts_end,
                duration_ms,
                LAG(ts_end) OVER (
                    PARTITION BY run_id, COALESCE(device, host, 'unknown')
                    ORDER BY ts_start, ts_end
                ) AS prev_end
            FROM events
        )
        SELECT
            run_id,
            actor,
            event_name,
            CAST(ts_start AS VARCHAR) AS ts_start,
            CAST(ts_end AS VARCHAR) AS ts_end,
            CAST(prev_end AS VARCHAR) AS prev_end,
            date_diff('millisecond', prev_end, ts_start) AS gap_ms
        FROM ordered
        WHERE prev_end IS NOT NULL
          AND date_diff('millisecond', prev_end, ts_start) >= ?
        ORDER BY gap_ms DESC
        LIMIT 50
        """,
        [stall_ms],
    ).fetchall()
    cols = ["run_id", "actor", "event_name", "ts_start", "ts_end", "prev_end", "gap_ms"]
    findings: list[Finding] = []
    for row in rows:
        item = dict(zip(cols, row, strict=True))
        gap_ms = float(item["gap_ms"] or 0)
        findings.append(
            Finding(
                kind="sync_stall",
                severity="warning" if gap_ms < stall_ms * 5 else "error",
                subject=str(item["actor"]),
                message=(
                    f"Potential host/device stall on {item['actor']} in {item['run_id']}: "
                    f"gap {gap_ms:.1f}ms before '{item['event_name']}'"
                ),
                details=item,
            )
        )

    total = con.execute("SELECT COUNT(*) FROM events").fetchone()
    total_count = int(total[0]) if total else 0
    if total_count < min_events:
        return []
    return findings
