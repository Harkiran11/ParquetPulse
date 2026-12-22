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
from parquetpulse.flamegraph import build_flamegraph
from parquetpulse.ingest import ingest_path
from parquetpulse.inspect import inspect_dataset
from parquetpulse.queries import (
    latency_quantiles,
    open_events,
    partition_skew,
    run_summary,
    timeline_events,
)
from parquetpulse.roofline import find_copy_inefficiencies, preset_spec, roofline_table

app = typer.Typer(
    name="parquetpulse",
    help="Analyze pipeline traces, PyTorch profiler exports, and Parquet datasets with DuckDB.",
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
    hardware: str = typer.Option("a100_80gb", "--hardware", help="Roofline hardware preset"),
    fail_on_error: bool = typer.Option(
        False, "--fail-on-error", help="Exit 1 when error-severity findings exist"
    ),
) -> None:
    peak_flops, peak_bandwidth = preset_spec(hardware)
    con = open_events(data_path)
    try:
        summary = summarize_dataset(con)
        quantiles = latency_quantiles(con, group_by="event_name")
        skew_rows = partition_skew(con)
        roofline = [
            r.__dict__
            for r in roofline_table(
                con, peak_flops_tflops=peak_flops, peak_bandwidth_gbs=peak_bandwidth
            )
        ]
        findings = []
        findings.extend(find_latency_outliers(con))
        findings.extend(find_partition_skew(con))
        findings.extend(find_error_hotspots(con))
        findings.extend(find_host_device_stalls(con))
        findings.extend(find_copy_inefficiencies(con))
    finally:
        con.close()

    findings.extend(find_small_file_issues(data_path))
    file_report = inspect_parquet_files(data_path)

    report: dict[str, Any] = {
        "summary": summary,
        "latency_quantiles": quantiles,
        "partition_skew": skew_rows,
        "roofline": roofline,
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
def roofline(
    data_path: Path = typer.Argument(
        ..., exists=True, readable=True, help="Parquet dataset directory or file"
    ),
    hardware: str = typer.Option(
        "a100_80gb", "--hardware", help="a100_80gb, h100_80gb, l40s, neuron_core_v2"
    ),
    peak_flops: float | None = typer.Option(None, "--peak-flops", help="Override peak TFLOPS"),
    peak_bandwidth: float | None = typer.Option(
        None, "--peak-bandwidth", help="Override peak GB/s"
    ),
    json_output: bool = typer.Option(False, "--json", help="Emit machine-readable JSON"),
) -> None:
    default_flops, default_bw = preset_spec(hardware)
    flops_peak = peak_flops if peak_flops is not None else default_flops
    bw_peak = peak_bandwidth if peak_bandwidth is not None else default_bw
    con = open_events(data_path)
    try:
        rows = roofline_table(con, peak_flops_tflops=flops_peak, peak_bandwidth_gbs=bw_peak)
        copy_findings = find_copy_inefficiencies(con)
    finally:
        con.close()

    payload = {
        "hardware": hardware,
        "peak_flops_tflops": flops_peak,
        "peak_bandwidth_gbs": bw_peak,
        "ridge_point": round(flops_peak * 1000 / bw_peak, 4),
        "rows": [r.__dict__ for r in rows],
        "copy_findings": [f.__dict__ for f in copy_findings],
    }
    if json_output:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        typer.echo(f"Roofline ({hardware}): ridge={payload['ridge_point']:.2f} FLOP/byte")
        typer.echo(f"{'Operator':<38} {'Intensity':>11} {'Bound':>9} {'Duration ms':>12}")
        for row in rows:
            typer.echo(
                f"{row.event_name[:38]:<38} {row.arithmetic_intensity:>11.3f} "
                f"{row.bound:>9} {row.duration_ms:>12.3f}"
            )
        if copy_findings:
            typer.echo("")
            typer.echo("Copy findings:")
            for finding in copy_findings:
                typer.echo(f"  - [{finding.severity}] {finding.message}")


@app.command()
def flamegraph(
    data_path: Path = typer.Argument(
        ..., exists=True, readable=True, help="Parquet dataset directory or file"
    ),
    out: Path | None = typer.Option(None, "--out", "-o", help="Write flamegraph JSON to a file"),
    max_nodes: int = typer.Option(600, "--max-nodes", help="Maximum nodes in the flame tree"),
    json_output: bool = typer.Option(True, "--json/--no-json", help="Print JSON payload"),
) -> None:
    con = open_events(data_path)
    try:
        rows = timeline_events(con, limit=2000)
    finally:
        con.close()

    graph = build_flamegraph(rows, max_nodes=max_nodes)
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(graph, indent=2, default=str) + "\n", encoding="utf-8")
    if json_output:
        typer.echo(json.dumps(graph, indent=2, default=str))
    else:
        typer.echo(
            f"Flamegraph: {graph['event_count']} events, {len(graph['tracks'])} tracks, "
            f"{graph['total_ms']:.3f} ms span, depth {graph['max_depth']}"
        )
        for track in graph["tracks"]:
            typer.echo(
                f"  - {track['name']}: {track['event_count']} events, {track['total_ms']:.3f} ms"
            )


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
    hardware: str = typer.Option("a100_80gb", "--hardware", help="Roofline hardware preset"),
) -> None:
    peak_flops, peak_bandwidth = preset_spec(hardware)
    con = open_events(data_path)
    try:
        summary = summarize_dataset(con)
        quantiles = latency_quantiles(con, group_by="event_name")
        runs = run_summary(con)
        skew_rows = partition_skew(con)
        roofline_rows = [
            r.__dict__
            for r in roofline_table(
                con, peak_flops_tflops=peak_flops, peak_bandwidth_gbs=peak_bandwidth
            )
        ]
        graph_events = timeline_events(con, limit=2000)
        findings = []
        findings.extend(find_latency_outliers(con))
        findings.extend(find_partition_skew(con))
        findings.extend(find_error_hotspots(con))
        findings.extend(find_host_device_stalls(con))
        copy_findings = find_copy_inefficiencies(con)
        findings.extend(copy_findings)
    finally:
        con.close()

    findings.extend(find_small_file_issues(data_path))
    files = inspect_dataset(data_path)
    diff_payload = diff_runs(baseline, data_path).to_dict() if baseline else None
    graph = build_flamegraph(graph_events, max_nodes=600)

    payload = {
        "label": label,
        "dataset": str(data_path),
        "hardware": hardware,
        "summary": summary,
        "runs": runs,
        "latency_quantiles": quantiles,
        "partition_skew": skew_rows,
        "roofline": roofline_rows,
        "copy_findings": [f.__dict__ for f in copy_findings],
        "flamegraph": graph,
        "timeline": graph["tracks"],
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
    thresholds = _parse_fail_on(fail_on or [])
    report = diff_runs(baseline, candidate, thresholds=thresholds)
    payload = report.to_dict()

    if json_output:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        _print_diff_report(payload)

    if report.has_regressions:
        raise typer.Exit(code=1)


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
    typer.echo("Roofline rows:")
    for row in report["roofline"][:10]:
        typer.echo(
            f"  - {row['event_name']}: intensity={row['arithmetic_intensity']} "
            f"bound={row['bound']} duration={row['duration_ms']}ms"
        )
    if not report["roofline"]:
        typer.echo("  (no operator work estimates)")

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

    lines.extend(
        [
            "",
            "## Roofline",
            "",
            "| Operator | Category | Intensity | Bound | Duration (ms) |",
            "|---|---|---:|---|---:|",
        ]
    )
    for row in report["roofline"][:15]:
        lines.append(
            f"| {row['event_name']} | {row['kernel_category']} | {row['arithmetic_intensity']} | "
            f"{row['bound']} | {row['duration_ms']} |"
        )
    if not report["roofline"]:
        lines.append("| (none) | - | - | - | - |")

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
    typer.echo(f"Baseline:  {payload['baseline_path']}")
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
