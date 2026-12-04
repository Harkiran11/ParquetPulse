from dataclasses import dataclass
from pathlib import Path
from typing import Any

from parquetpulse.analyzers import inspect_parquet_files
from parquetpulse.queries import open_events, run_summary


@dataclass
class Regression:
    metric: str
    subject: str
    baseline: float | int | None
    candidate: float | int | None
    delta_pct: float | None
    threshold_pct: float
    message: str


@dataclass
class DiffReport:
    baseline_path: str
    candidate_path: str
    regressions: list[Regression]
    metrics: dict[str, Any]

    @property
    def has_regressions(self) -> bool:
        return len(self.regressions) > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "baseline_path": self.baseline_path,
            "candidate_path": self.candidate_path,
            "has_regressions": self.has_regressions,
            "regressions": [r.__dict__ for r in self.regressions],
            "metrics": self.metrics,
        }


DEFAULT_THRESHOLDS: dict[str, float] = {
    "p99_pct": 20.0,
    "p95_pct": 20.0,
    "error_count_pct": 0.0,
    "total_rows_pct": -5.0,
    "file_count_pct": 25.0,
    "small_file_count_pct": 0.0,
    "total_size_pct": 25.0,
}


def diff_runs(
    baseline: str | Path,
    candidate: str | Path,
    *,
    thresholds: dict[str, float] | None = None,
) -> DiffReport:
    """Compare two datasets/runs and return threshold-based regressions."""
    th = dict(DEFAULT_THRESHOLDS)
    if thresholds:
        th.update(thresholds)

    baseline_metrics = _collect_metrics(baseline)
    candidate_metrics = _collect_metrics(candidate)

    regressions: list[Regression] = []

    _check_increase(
        regressions,
        metric="p99_ms",
        subject="overall",
        baseline=_as_float(baseline_metrics["latency"].get("p99_ms")),
        candidate=_as_float(candidate_metrics["latency"].get("p99_ms")),
        threshold_pct=th["p99_pct"],
    )
    _check_increase(
        regressions,
        metric="p95_ms",
        subject="overall",
        baseline=_as_float(baseline_metrics["latency"].get("p95_ms")),
        candidate=_as_float(candidate_metrics["latency"].get("p95_ms")),
        threshold_pct=th["p95_pct"],
    )

    b_errors = _as_float(baseline_metrics["latency"].get("error_count"))
    c_errors = _as_float(candidate_metrics["latency"].get("error_count"))
    if c_errors is not None and b_errors is not None and c_errors > b_errors:
        delta_pct = _pct_change(b_errors, c_errors)
        allowed = th["error_count_pct"]
        if allowed <= 0.0 or (delta_pct is not None and delta_pct > allowed):
            regressions.append(
                Regression(
                    metric="error_count",
                    subject="overall",
                    baseline=b_errors,
                    candidate=c_errors,
                    delta_pct=delta_pct,
                    threshold_pct=allowed,
                    message=f"error_count increased from {b_errors:.0f} to {c_errors:.0f} ({_fmt_pct(delta_pct)})",
                )
            )

    b_rows = _as_float(baseline_metrics["latency"].get("event_count"))
    c_rows = _as_float(candidate_metrics["latency"].get("event_count"))
    if b_rows is not None and c_rows is not None and b_rows > 0:
        delta_pct = _pct_change(b_rows, c_rows)
        drop_threshold = th["total_rows_pct"]
        if delta_pct is not None and delta_pct < drop_threshold:
            regressions.append(
                Regression(
                    metric="event_count",
                    subject="overall",
                    baseline=b_rows,
                    candidate=c_rows,
                    delta_pct=delta_pct,
                    threshold_pct=drop_threshold,
                    message=f"event_count dropped from {b_rows:.0f} to {c_rows:.0f} ({_fmt_pct(delta_pct)})",
                )
            )

    b_files = float(baseline_metrics["files"].get("file_count") or 0)
    c_files = float(candidate_metrics["files"].get("file_count") or 0)
    _check_increase(
        regressions,
        metric="file_count",
        subject="storage",
        baseline=b_files,
        candidate=c_files,
        threshold_pct=th["file_count_pct"],
    )

    b_small = float(baseline_metrics["files"].get("small_file_count") or 0)
    c_small = float(candidate_metrics["files"].get("small_file_count") or 0)
    if c_small > b_small:
        regressions.append(
            Regression(
                metric="small_file_count",
                subject="storage",
                baseline=b_small,
                candidate=c_small,
                delta_pct=_pct_change(b_small, c_small),
                threshold_pct=th["small_file_count_pct"],
                message=f"small_file_count increased from {b_small:.0f} to {c_small:.0f}",
            )
        )

    b_size = _as_float(baseline_metrics["files"].get("total_bytes"))
    c_size = _as_float(candidate_metrics["files"].get("total_bytes"))
    _check_increase(
        regressions,
        metric="total_bytes",
        subject="storage",
        baseline=b_size,
        candidate=c_size,
        threshold_pct=th["total_size_pct"],
    )

    return DiffReport(
        baseline_path=str(baseline),
        candidate_path=str(candidate),
        regressions=regressions,
        metrics={"baseline": baseline_metrics, "candidate": candidate_metrics, "thresholds": th},
    )


def _collect_metrics(path: str | Path) -> dict[str, Any]:
    con = open_events(path)
    try:
        runs = run_summary(con)

        total_events = sum(int(r.get("event_count") or 0) for r in runs)
        total_errors = sum(int(r.get("error_count") or 0) for r in runs)
        p95 = max((float(r["p95_ms"]) for r in runs if r.get("p95_ms") is not None), default=0.0)
        p99 = max((float(r["p99_ms"]) for r in runs if r.get("p99_ms") is not None), default=0.0)
        latency = {
            "event_count": total_events,
            "error_count": total_errors,
            "p95_ms": p95,
            "p99_ms": p99,
            "runs": runs,
        }
    finally:
        con.close()

    files = inspect_parquet_files(path)
    return {"latency": latency, "files": files}


def _check_increase(
    regressions: list[Regression],
    *,
    metric: str,
    subject: str,
    baseline: float | None,
    candidate: float | None,
    threshold_pct: float,
) -> None:
    if baseline is None or candidate is None:
        return
    if baseline == 0:
        if candidate > 0:
            delta_pct = 100.0
        else:
            return
    else:
        delta_pct = ((candidate - baseline) / baseline) * 100.0
    if delta_pct > threshold_pct:
        regressions.append(
            Regression(
                metric=metric,
                subject=subject,
                baseline=baseline,
                candidate=candidate,
                delta_pct=round(delta_pct, 3),
                threshold_pct=threshold_pct,
                message=f"{metric} regressed from {baseline:.3f} to {candidate:.3f} ({_fmt_pct(delta_pct)})",
            )
        )


def _pct_change(baseline: float, candidate: float) -> float | None:
    if baseline == 0:
        return None if candidate == 0 else 100.0
    return round(((candidate - baseline) / baseline) * 100.0, 3)


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except Exception:
        return None


def _fmt_pct(value: float | None) -> str:
    if value is None:
        return "n/a"
    sign = "+" if value > 0 else ""
    return f"{sign}{value:.2f}%"
