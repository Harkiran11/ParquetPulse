import json
from pathlib import Path

from typer.testing import CliRunner

from parquetpulse.cli import app
from parquetpulse.diff import diff_runs
from parquetpulse.schema import EventRecord
from parquetpulse.storage import write_partitioned_parquet

runner = CliRunner()


def _write_dataset(path: Path, run_id: str, durations: list[float], errors: int = 0) -> None:
    records: list[EventRecord] = []
    for i, dur in enumerate(durations):
        status = "error" if i < errors else "ok"
        records.append(
            EventRecord(
                run_id=run_id,
                event_id=f"{run_id}-{i}",
                event_name="transform",
                stage="transform",
                status=status,
                error_code="E_FAIL" if status == "error" else None,
                ts_start=f"2026-11-20T10:00:{i:02d}Z",
                ts_end=f"2026-11-20T10:00:{i:02d}.{int(min(dur, 999)):03d}Z",
                duration_ms=dur,
                rows_out=100,
                source="test",
            )
        )
    write_partitioned_parquet(records, path)


def test_diff_detects_p99_regression(tmp_path: Path) -> None:
    baseline = tmp_path / "baseline"
    candidate = tmp_path / "candidate"
    _write_dataset(baseline, "base", [100, 110, 120, 130, 140])
    _write_dataset(candidate, "cand", [100, 110, 120, 130, 500])

    report = diff_runs(baseline, candidate, thresholds={"p99_pct": 20.0})
    assert report.has_regressions
    metrics = [r.metric for r in report.regressions]
    assert "p99_ms" in metrics


def test_cli_diff_exit_code(tmp_path: Path) -> None:
    baseline = tmp_path / "baseline"
    candidate = tmp_path / "candidate"
    _write_dataset(baseline, "base", [100, 100, 100, 100, 100])
    _write_dataset(candidate, "cand", [100, 100, 100, 100, 400])

    result = runner.invoke(app, ["diff", str(baseline), str(candidate), "--fail-on", "p99_pct:20"])
    assert result.exit_code == 1
    assert "Regressions" in result.stdout


def test_cli_ingest_and_export_report(tmp_path: Path) -> None:
    input_path = tmp_path / "events.ndjson"
    rows = [
        {
            "run_id": "r1",
            "event_id": "e1",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:00Z",
            "duration_ms": 100,
            "status": "ok",
        },
        {
            "run_id": "r1",
            "event_id": "e2",
            "event_name": "load",
            "ts_start": "2026-11-20T10:00:01Z",
            "duration_ms": 200,
            "status": "ok",
        },
    ]
    input_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out_dir = tmp_path / "dataset"
    ingest_res = runner.invoke(app, ["ingest", str(input_path), "--out", str(out_dir), "--json"])
    assert ingest_res.exit_code == 0
    payload = json.loads(ingest_res.stdout)
    assert payload["records_written"] == 2

    report_path = tmp_path / "report.json"
    export_res = runner.invoke(app, ["export-report", str(out_dir), "--out", str(report_path)])
    assert export_res.exit_code == 0
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["summary"]["event_count"] == 2
    assert "latency_quantiles" in report
