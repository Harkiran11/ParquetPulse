from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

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
