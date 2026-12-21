import json
from pathlib import Path

from parquetpulse.dead_letter import read_dead_letters
from parquetpulse.ingest import ingest_path
from parquetpulse.queries import dataset_summary, open_events


def test_ingest_ndjson_with_dead_letters(tmp_path: Path) -> None:
    input_path = tmp_path / "events.ndjson"
    rows = [
        {
            "run_id": "run_1",
            "event_id": "e1",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:00Z",
            "ts_end": "2026-11-20T10:00:01Z",
            "duration_ms": 1000,
            "status": "ok",
            "rows_out": 100,
        },
        {
            "run_id": "run_1",
            "event_id": "e2",
            "event_name": "transform",
            "status": "ok",
            "duration_ms": 200,
        },
        {
            "run_id": "run_1",
            "event_id": "e3",
            "event_name": "load",
            "ts_start": "2026-11-20T10:00:03Z",
            "duration_ms": 500,
            "status": "failed",
            "error_code": "DB_TIMEOUT",
        },
    ]
    input_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out_dir = tmp_path / "out"
    result = ingest_path(input_path, out_dir)

    assert result.records_read == 3
    assert result.records_normalized == 2
    assert result.records_written == 2
    assert len(result.dead_letters) == 1
    assert result.dead_letter_path is not None

    dead_letters = read_dead_letters(result.dead_letter_path)
    assert len(dead_letters) == 1
    assert dead_letters[0]["record"]["event_name"] == "transform"

    con = open_events(out_dir)
    try:
        summary = dataset_summary(con)
        assert summary["event_count"] == 2
        assert summary["error_count"] == 1
    finally:
        con.close()


def test_ingest_pytorch_trace_json(tmp_path: Path) -> None:
    payload = {
        "traceEvents": [
            {
                "ph": "X",
                "name": "aten::matmul",
                "cat": "cpu_op",
                "ts": 1000,
                "dur": 500,
                "pid": 1,
                "tid": 1,
            },
            {
                "ph": "X",
                "name": "cudaLaunchKernel",
                "cat": "cuda_runtime",
                "ts": 1600,
                "dur": 200,
                "pid": 1,
                "tid": 2,
            },
        ]
    }
    input_path = tmp_path / "trace.json"
    input_path.write_text(json.dumps(payload), encoding="utf-8")

    out_dir = tmp_path / "out"
    result = ingest_path(input_path, out_dir, run_id="trace_run")

    assert result.records_read == 2
    assert result.records_normalized == 2
    assert result.dead_letters == []

    con = open_events(out_dir)
    try:
        summary = dataset_summary(con)
        assert summary["event_count"] == 2
        assert summary["run_count"] == 1
    finally:
        con.close()


def test_ingest_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "jobs.csv"
    csv_path.write_text(
        "run_id,event_name,start_time,duration_ms,status,rows_out\n"
        "run_csv,extract,2026-11-20T10:00:00Z,120,success,1000\n"
        "run_csv,load,2026-11-20T10:00:01Z,80,success,1000\n",
        encoding="utf-8",
    )
    result = ingest_path(csv_path, tmp_path / "out")
    assert result.records_normalized == 2
    assert result.records_written == 2


def test_pytorch_trace_extracts_work_and_copy_metadata(tmp_path: Path) -> None:
    fixtures = Path(__file__).resolve().parents[1] / "benchmarks" / "fixtures"
    result = ingest_path(fixtures / "pytorch_trace.json", tmp_path / "out", run_id="pt_trace")
    assert result.dead_letters == []
    assert result.records_written == 13

    con = open_events(result.write_result.out_dir)
    try:
        rows = con.execute(
            """
            SELECT event_name, track, kernel_category, flops, bytes_moved,
                   copy_bytes, copy_direction, parent_id
            FROM events ORDER BY ts_start
            """
        ).fetchall()
        cols = [
            "event_name",
            "track",
            "kernel_category",
            "flops",
            "bytes_moved",
            "copy_bytes",
            "copy_direction",
            "parent_id",
        ]
        by_name = [dict(zip(cols, row, strict=False)) for row in rows]
        gemm = next(r for r in by_name if r["event_name"] == "ampere_gemm_f16")
        assert gemm["flops"] == 2 * 1024 * 1024 * 1024
        assert gemm["kernel_category"] == "gemm"
        assert gemm["parent_id"] == "10"
        memcpy = next(r for r in by_name if r["event_name"] == "Memcpy HtoD")
        assert memcpy["copy_bytes"] == 8388608
        assert memcpy["copy_direction"] == "h2d"
    finally:
        con.close()


def test_neuron_parquet_table_ingest(tmp_path: Path) -> None:
    fixtures = Path(__file__).resolve().parents[1] / "benchmarks" / "fixtures"
    result = ingest_path(fixtures / "neuron_profile", tmp_path / "out", run_id="neuron_run")
    assert result.dead_letters == []
    assert result.records_written == 15

    con = open_events(result.write_result.out_dir)
    try:
        rows = con.execute(
            "SELECT event_name, stage, bytes_moved, copy_bytes, copy_direction FROM events"
        ).fetchall()
        stages = {row[1] for row in rows}
        assert {"dma", "instruction", "cc_op", "summary"}.issubset(stages)
        assert any(row[2] == 8388608 and row[4] == "h2d" for row in rows)
    finally:
        con.close()
