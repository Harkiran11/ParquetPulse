from pathlib import Path

from parquetpulse.analyzers import (
    find_error_hotspots,
    find_host_device_stalls,
    find_latency_outliers,
    inspect_parquet_files,
)
from parquetpulse.queries import open_events
from parquetpulse.schema import EventRecord
from parquetpulse.storage import write_partitioned_parquet


def _records() -> list[EventRecord]:
    base = [
        EventRecord(
            run_id="run_a",
            event_id=f"fast-{i}",
            event_name="extract",
            stage="extract",
            ts_start=f"2026-11-20T10:00:{i:02d}Z",
            ts_end=f"2026-11-20T10:00:{i:02d}.100Z",
            duration_ms=100,
            source="test",
            host="node-1",
        )
        for i in range(6)
    ]
    base.append(
        EventRecord(
            run_id="run_a",
            event_id="slow-1",
            event_name="extract",
            stage="extract",
            ts_start="2026-11-20T10:00:10Z",
            ts_end="2026-11-20T10:00:12Z",
            duration_ms=2000,
            source="test",
            host="node-1",
        )
    )
    base.append(
        EventRecord(
            run_id="run_a",
            event_id="err-1",
            event_name="load",
            stage="load",
            status="error",
            error_code="DB_TIMEOUT",
            ts_start="2026-11-20T10:00:20Z",
            ts_end="2026-11-20T10:00:21Z",
            duration_ms=1000,
            source="test",
            host="node-1",
        )
    )
    return base


def test_latency_outlier_and_error_hotspot(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_partitioned_parquet(_records(), out)
    con = open_events(out)
    try:
        outliers = find_latency_outliers(
            con, group_by="event_name", min_events=5, p99_ratio_threshold=3.0
        )
        assert any(f.subject == "extract" for f in outliers)

        errors = find_error_hotspots(con)
        assert len(errors) == 1
        assert errors[0].subject == "DB_TIMEOUT"
    finally:
        con.close()


def test_stall_detection(tmp_path: Path) -> None:
    records = [
        EventRecord(
            run_id="run_stall",
            event_id="s1",
            event_name="step1",
            ts_start="2026-11-20T10:00:00Z",
            ts_end="2026-11-20T10:00:00.100Z",
            duration_ms=100,
            host="gpu-box",
            device="cuda:0",
            source="test",
        ),
        EventRecord(
            run_id="run_stall",
            event_id="s2",
            event_name="step2",
            ts_start="2026-11-20T10:00:03Z",
            ts_end="2026-11-20T10:00:03.100Z",
            duration_ms=100,
            host="gpu-box",
            device="cuda:0",
            source="test",
        ),
    ]
    out = tmp_path / "out"
    write_partitioned_parquet(records, out)
    con = open_events(out)
    try:
        stalls = find_host_device_stalls(con, stall_ms=1000)
        assert len(stalls) >= 1
        assert stalls[0].kind == "sync_stall"
    finally:
        con.close()


def test_inspect_parquet_files(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_partitioned_parquet(_records(), out)
    report = inspect_parquet_files(out)
    assert report["file_count"] == 1
    assert report["total_rows"] == len(_records())
    assert report["files"][0]["row_groups"] >= 1
