import json
from pathlib import Path

import pyarrow.parquet as pq

from parquetpulse.ingest import ingest_path
from parquetpulse.queries import dataset_summary, open_events
from parquetpulse.schema import EventRecord, detect_drift


def test_empty_ndjson_and_zero_byte_files(tmp_path: Path) -> None:
    empty = tmp_path / "empty.ndjson"
    empty.write_bytes(b"")
    out = tmp_path / "out"

    result = ingest_path(empty, out)
    assert result.records_read == 0
    assert result.records_written == 0
    assert result.write_result is None

    con = open_events(out)
    try:
        assert dataset_summary(con)["event_count"] == 0
    finally:
        con.close()


def test_null_heavy_and_nan_values(tmp_path: Path) -> None:
    input_path = tmp_path / "null_heavy.ndjson"
    rows = [
        {
            "run_id": "run_null",
            "event_id": "e1",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:00Z",
            "duration_ms": 100,
            "rows_in": None,
            "rows_out": None,
            "host": None,
            "device": None,
            "error_code": None,
        },
        {
            "run_id": "run_null",
            "event_id": "e2",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:01Z",
            "duration_ms": 200,
            "rows_in": 10,
            "rows_out": None,
        },
    ]
    input_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out = tmp_path / "out"
    result = ingest_path(input_path, out)
    assert result.records_normalized == 2

    con = open_events(out)
    try:
        assert dataset_summary(con)["event_count"] == 2
    finally:
        con.close()

    files = list((out / "events").rglob("*.parquet"))
    assert len(files) == 1
    table = pq.ParquetFile(files[0]).read()
    assert table.column("rows_out").null_count == 2


def test_mixed_timezone_timestamps_normalize_to_utc(tmp_path: Path) -> None:
    rows = [
        {
            "run_id": "run_tz",
            "event_id": "e1",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:00Z",
            "duration_ms": 100,
        },
        {
            "run_id": "run_tz",
            "event_id": "e2",
            "event_name": "extract",
            "ts_start": "2026-11-20T05:00:00-05:00",
            "duration_ms": 100,
        },
    ]
    input_path = tmp_path / "tz.ndjson"
    input_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out = tmp_path / "out"
    result = ingest_path(input_path, out)
    assert result.records_normalized == 2

    files = list((out / "events").rglob("*.parquet"))
    assert len(files) == 1
    assert "event_date=2026-11-20" in str(files[0])


def test_schema_evolution_added_and_renamed_columns() -> None:
    v1 = [{"run_id": "r", "event_id": "e1", "duration_ms": 100}]
    v2 = [{"run_id": "r", "event_id": "e2", "elapsed_ms": 200, "new_metric": 42}]

    ref = detect_drift(v1)
    evolved = detect_drift(v2, reference_columns=ref.observed_columns)

    assert "elapsed_ms" in evolved.added_columns
    assert "new_metric" in evolved.added_columns
    assert "duration_ms" in evolved.missing_columns
    assert evolved.has_drift


def test_event_record_accepts_epoch_and_naive_timestamps() -> None:
    a = EventRecord(
        run_id="r",
        event_id="e1",
        event_name="step",
        ts_start=1795168800,
        duration_ms=10,
    )
    b = EventRecord(
        run_id="r",
        event_id="e2",
        event_name="step",
        ts_start="2026-11-20 10:00:01",
        duration_ms=10,
    )
    assert a.ts_start.year == 2026
    assert b.ts_start.tzinfo is not None
