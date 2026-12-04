import json
from pathlib import Path
from typing import Any

import typer

from parquetpulse.analyzers import (
    find_error_hotspots,
    find_host_device_stalls,
    find_latency_outliers,
    find_partition_skew,
    find_small_file_issues,
    inspect_parquet_files,
    summarize_dataset,
)
from parquetpulse.diff import diff_runs
from parquetpulse.ingest import ingest_path
from parquetpulse.inspect import inspect_dataset
from parquetpulse.queries import latency_quantiles, open_events, partition_skew, run_summary
from parquetpulse.schema import detect_drift

app = typer.Typer(
    name="parquetpulse",
    help="Analyze pipeline traces and Parquet datasets with DuckDB-powered diagnostics.",
    no_args_is_help=True,
)


@app.command()
def ingest(
    input_path: Path = typer.Argument(
        ..., exists=True, readable=True, help="Input .json/.ndjson/.csv/.parquet file"
    ),
    out: Path = typer.Option(Path("data"), "--out", "-o", help="Output dataset directory"),
    run_id: str | None = typer.Option(None, "--run-id", help="Override run_id for all records"),
    source: str | None = typer.Option(None, "--source", help="Source label stored on records"),
    compression: str = typer.Option(
        "zstd", "--compression", help="Parquet compression codec (zstd/snappy/gzip/none)"
    ),
    json_output: bool = typer.Option(False, "--json", help="Emit machine-readable JSON"),
) -> None:
    """Ingest logs/traces into a partitioned Parquet dataset."""
    result = ingest_path(input_path, out, run_id=run_id, source=source, compression=compression)
    payload = {
        "source": str(result.source),
        "records_read": result.records_read,
        "records_normalized": result.records_normalized,
        "records_written": result.records_written,
        "dead_letters": len(result.dead_letters),
        "dead_letter_path": str(result.dead_letter_path) if result.dead_letter_path else None,
        "drift_added_columns": result.drift_columns_added,
        "drift_missing_columns": result.drift_columns_missing,
        "output_dir": str(out),
    }
    if json_output:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        typer.echo(f"Ingested {result.records_normalized}/{result.records_read} records -> {out}")
        if result.dead_letters:
            typer.echo(
                f"Dead-lettered {len(result.dead_letters)} malformed record(s): {result.dead_letter_path}"
            )
        if result.drift_columns_added or result.drift_columns_missing:
            typer.echo(
                f"Schema drift: added={result.drift_columns_added or []} missing={result.drift_columns_missing or []}"
            )

    if result.records_read > 0 and result.records_normalized == 0:
        raise typer.Exit(code=2)


@app.command()
def audit(
    data_path: Path = typer.Argument(
        ..., exists=True, readable=True, help="Parquet dataset directory or file"
    ),
    format: str = typer.Option("text", "--format", "-f", help="Output format: text|json|markdown"),
    fail_on_error: bool = typer.Option(
        False, "--fail-on-error", help="Exit 1 when error-severity findings exist"
    ),
) -> None:
    """Run diagnostics on a Parquet dataset."""
    con = open_events(data_path)
    try:
        summary = summarize_dataset(con)
        quantiles = latency_quantiles(con, group_by="event_name")
        skew_rows = partition_skew(con)
        findings = []
        findings.extend(find_latency_outliers(con))
        findings.extend(find_partition_skew(con))
        findings.extend(find_error_hotspots(con))
        findings.extend(find_host_device_stalls(con))
    finally:
        con.close()

    findings.extend(find_small_file_issues(data_path))
    file_report = inspect_parquet_files(data_path)

    report = {
        "summary": summary,
        "latency_quantiles": quantiles,
        "partition_skew": skew_rows,
        "file_report": {
            "file_count": file_report["file_count"],
            "total_rows": file_report["total_rows"],
            "total_mb": file_report["total_mb"],
            "avg_file_mb": file_report["avg_file_mb"],
            "small_file_count": file_report["small_file_count"],
            "total_row_groups": file_report["total_row_groups"],
        },
        "findings": [f.__dict__ for f in findings],
    }

    if format == "json":
        typer.echo(json.dumps(report, indent=2, default=str))
    elif format == "markdown":
        typer.echo(_render_markdown_report(report))
    else:
        _print_text_report(report)

    if fail_on_error and any(f["severity"] == "error" for f in report["findings"]):
        raise typer.Exit(code=1)


@app.command()
def diff(
    baseline: Path = typer.Argument(..., exists=True, readable=True, help="Baseline dataset"),
    candidate: Path = typer.Argument(..., exists=True, readable=True, help="Candidate dataset"),
    fail_on: list[str] | None = typer.Option(
        None,
        "--fail-on",
        help="Threshold override like p99_pct:20 or file_count_pct:10. Can be passed multiple times.",
    ),
    json_output: bool = typer.Option(False, "--json", help="Emit machine-readable JSON"),
) -> None:
    """Compare baseline vs candidate and optionally fail on regressions."""
    thresholds = _parse_fail_on(fail_on or [])
    report = diff_runs(baseline, candidate, thresholds=thresholds)
    payload = report.to_dict()

    if json_output:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        _print_diff_report(payload)

    if report.has_regressions:
        raise typer.Exit(code=1)


@app.command("export-report")
def export_report(
    data_path: Path = typer.Argument(
        ..., exists=True, readable=True, help="Dataset directory or file"
    ),
    out: Path = typer.Option(
        Path("benchmarks/sample_report/report.json"), "--out", "-o", help="Output JSON path"
    ),
    baseline: Path | None = typer.Option(
        None, "--baseline", exists=True, readable=True, help="Optional baseline dataset for diff"
    ),
    label: str = typer.Option("ParquetPulse Report", "--label", help="Report label"),
) -> None:
    """Export a static JSON report for the web viewer."""
    con = open_events(data_path)
    try:
        summary = summarize_dataset(con)
        quantiles = latency_quantiles(con, group_by="event_name")
        runs = run_summary(con)
        skew_rows = partition_skew(con)
        findings = []
        findings.extend(find_latency_outliers(con))
        findings.extend(find_partition_skew(con))
        findings.extend(find_error_hotspots(con))
        findings.extend(find_host_device_stalls(con))
    finally:
        con.close()

    findings.extend(find_small_file_issues(data_path))
    files = inspect_dataset(data_path)
    diff_payload = diff_runs(baseline, data_path).to_dict() if baseline else None

    payload = {
        "label": label,
        "dataset": str(data_path),
        "summary": summary,
        "runs": runs,
        "latency_quantiles": quantiles,
        "partition_skew": skew_rows,
        "findings": [f.__dict__ for f in findings],
        "files": {
            "file_count": files["file_count"],
            "total_rows": files["total_rows"],
            "total_size_mb": files["total_size_mb"],
            "codecs": files["codecs"],
            "files": [
                {
                    "path": f["path"],
                    "size_mb": f["size_mb"],
                    "rows": f["rows"],
                    "row_groups": f["row_groups"],
                    "codecs": f["codecs"],
                }
                for f in files["files"]
            ],
        },
        "diff": diff_payload,
    }

    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    typer.echo(f"Report written to {out}")


def _parse_fail_on(values: list[str]) -> dict[str, float]:
    thresholds: dict[str, float] = {}
    for item in values:
        if ":" not in item:
            raise typer.BadParameter(f"Invalid --fail-on value '{item}'. Expected metric:value")
        metric, raw = item.split(":", 1)
        try:
            thresholds[metric.strip()] = float(raw.strip())
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid threshold for '{metric}': {raw}") from exc
    return thresholds


def _print_text_report(report: dict[str, Any]) -> None:
    summary = report["summary"]
    typer.echo("ParquetPulse Audit")
    typer.echo("==================")
    typer.echo(
        f"Events: {summary['event_count']}  Runs: {summary['run_count']}  Errors: {summary['error_count']}"
    )
    typer.echo(f"Window: {summary['min_ts']} -> {summary['max_ts']}")
    typer.echo("")

    typer.echo("Top latency groups (p99):")
    for row in report["latency_quantiles"][:10]:
        typer.echo(
            f"  - {row['group_key']}: p50={row['p50_ms']}ms p95={row['p95_ms']}ms p99={row['p99_ms']}ms (n={row['event_count']})"
        )
    if not report["latency_quantiles"]:
        typer.echo("  (no events)")

    typer.echo("")
    typer.echo("Findings:")
    if not report["findings"]:
        typer.echo("  - none")
    for finding in report["findings"]:
        typer.echo(f"  - [{finding['severity']}] {finding['message']}")


def _render_markdown_report(report: dict[str, Any]) -> str:
    summary = report["summary"]
    lines = [
        "# ParquetPulse Audit",
        "",
        f"- Events: **{summary['event_count']}**",
        f"- Runs: **{summary['run_count']}**",
        f"- Errors: **{summary['error_count']}**",
        f"- Window: `{summary['min_ts']}` -> `{summary['max_ts']}`",
        "",
        "## Latency (by event name)",
        "",
        "| Event | Count | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for row in report["latency_quantiles"][:15]:
        lines.append(
            f"| {row['group_key']} | {row['event_count']} | {row['p50_ms']} | {row['p95_ms']} | {row['p99_ms']} | {row['max_ms']} |"
        )
    if not report["latency_quantiles"]:
        lines.append("| (none) | 0 | - | - | - | - |")

    lines.extend(["", "## Findings", ""])
    if not report["findings"]:
        lines.append("- No findings.")
    else:
        for finding in report["findings"]:
            lines.append(
                f"- **{finding['severity'].upper()}** [{finding['kind']}] {finding['message']}"
            )
    lines.append("")
    return "\n".join(lines)


def _print_diff_report(payload: dict[str, Any]) -> None:
    typer.echo("ParquetPulse Diff")
    typer.echo("=================")
    typer.echo(f"Baseline: {payload['baseline_path']}")
    typer.echo(f"Candidate: {payload['candidate_path']}")
    typer.echo("")
    if not payload["regressions"]:
        typer.echo("No regressions detected.")
        return
    typer.echo("Regressions:")
    for reg in payload["regressions"]:
        delta = reg.get("delta_pct")
        delta_text = f"{delta:+.2f}%" if isinstance(delta, (int, float)) else "n/a"
        typer.echo(
            f"  - [{reg['metric']}] {reg['message']} (threshold {reg['threshold_pct']}%, delta {delta_text})"
        )


if __name__ == "__main__":
    app()
