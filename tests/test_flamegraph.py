from pathlib import Path

from parquetpulse.flamegraph import build_flamegraph
from parquetpulse.ingest import ingest_path
from parquetpulse.queries import open_events, timeline_events

FIXTURES = Path(__file__).resolve().parents[1] / "benchmarks" / "fixtures"


def test_flamegraph_empty() -> None:
    graph = build_flamegraph([])
    assert graph["event_count"] == 0
    assert graph["root"] is None
    assert graph["tracks"] == []


def test_flamegraph_parent_links_and_exclusive_time() -> None:
    rows = [
        {
            "event_id": "parent",
            "parent_id": None,
            "event_name": "train_step",
            "stage": "cpu_op",
            "track": "annotation",
            "ts_start": "2026-11-20T10:00:00Z",
            "duration_ms": 10.0,
            "kernel_category": "annotation",
            "flops": 0,
            "bytes_moved": 0,
            "copy_bytes": 0,
            "copy_direction": None,
        },
        {
            "event_id": "child",
            "parent_id": "parent",
            "event_name": "gemm",
            "stage": "kernel",
            "track": "gpu_kernel",
            "ts_start": "2026-11-20T10:00:00.002Z",
            "duration_ms": 6.0,
            "kernel_category": "gemm",
            "flops": 2048.0,
            "bytes_moved": 1024,
            "copy_bytes": 0,
            "copy_direction": None,
        },
    ]
    graph = build_flamegraph(rows)
    root = graph["root"]
    assert root is not None
    assert root["name"] == "trace"
    assert root["duration_ms"] == 10.0
    assert root["exclusive_ms"] == 0.0
    assert root["children"][0]["name"] == "train_step"
    assert root["children"][0]["exclusive_ms"] == 4.0
    assert root["children"][0]["children"][0]["name"] == "gemm"
    assert graph["max_depth"] == 2
    assert {track["name"] for track in graph["tracks"]} == {"annotation", "gpu_kernel"}


def test_flamegraph_and_timeline_from_pytorch_trace(tmp_path: Path) -> None:
    out = tmp_path / "dataset"
    ingest_path(FIXTURES / "pytorch_trace.json", out, run_id="pt_trace")
    con = open_events(out)
    try:
        rows = timeline_events(con)
    finally:
        con.close()

    graph = build_flamegraph(rows, max_nodes=20)
    assert graph["event_count"] == 13
    assert graph["total_ms"] > 0
    assert graph["root"] is not None
    assert graph["max_depth"] >= 2
    tracks = {track["name"]: track for track in graph["tracks"]}
    assert "cpu" in tracks
    assert "gpu_kernel" in tracks
    assert "copy" in tracks
    assert tracks["copy"]["events"][0]["copy_direction"] == "h2d"
