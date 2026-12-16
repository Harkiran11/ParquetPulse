from datetime import UTC

import pytest
from pydantic import ValidationError

from parquetpulse.schema import EventRecord, detect_drift


def test_event_record_normalizes_timestamps_and_status() -> None:
    record = EventRecord(
        run_id="run_1",
        event_id="evt_1",
        event_name="extract",
        status="success",
        ts_start="2026-11-20T10:00:00Z",
        ts_end="2026-11-20T10:00:01.500Z",
        duration_ms=0,
    )

    assert record.status.value == "ok"
    assert record.ts_start.tzinfo == UTC
    assert record.ts_end is not None
    assert record.duration_ms == 1500.0
    assert record.partition_date() == "2026-11-20"


def test_event_record_rejects_negative_duration() -> None:
    with pytest.raises(ValidationError):
        EventRecord(
            run_id="run_1",
            event_id="evt_1",
            event_name="extract",
            ts_start="2026-11-20T10:00:00Z",
            duration_ms=-1,
        )


def test_event_record_rejects_end_before_start() -> None:
    with pytest.raises(ValidationError):
        EventRecord(
            run_id="run_1",
            event_id="evt_1",
            event_name="extract",
            ts_start="2026-11-20T10:00:02Z",
            ts_end="2026-11-20T10:00:01Z",
            duration_ms=1,
        )


def test_detect_drift_flags_added_missing_and_mixed_types() -> None:
    records = [
        {
            "run_id": "run_1",
            "event_id": "evt_1",
            "event_name": "extract",
            "ts_start": "2026-11-20T10:00:00Z",
            "duration_ms": 100,
            "extra_field": "surprise",
        },
        {
            "run_id": "run_1",
            "event_id": "evt_2",
            "event_name": "load",
            "ts_start": "2026-11-20T10:00:01Z",
            "duration_ms": "slow",
        },
    ]

    report = detect_drift(records, run_id="run_1")

    assert report.has_drift
    assert "extra_field" in report.added_columns
    assert "status" in report.missing_columns
    assert "duration_ms" in report.type_mismatches
    kinds = {issue.kind for issue in report.issues}
    assert "added_column" in kinds
    assert "missing_column" in kinds
    assert "mixed_types" in kinds
