from pathlib import Path

from parquetpulse.queries import dataset_summary, latency_quantiles, open_events, partition_skew
from parquetpulse.schema import EventRecord
from parquetpulse.storage import write_partitioned_parquet


def _sample_records() -> list[EventRecord]:
    return [
        EventRecord(
            run_id="run_a",
            event_id="evt_1",
            event_name="extract",
            stage="ingest",
            status="ok",
            ts_start="2026-11-20T10:00:00Z",
            ts_end="2026-11-20T10:00:00.100Z",
            duration_ms=100,
            rows_out=1000,
            bytes_out=1024,
            source="test",
        ),
        EventRecord(
            run_id="run_a",
            event_id="evt_2",
            event_name="transform",
            stage="transform",
            status="ok",
            ts_start="2026-11-20T10:00:01Z",
            ts_end="2026-11-20T10:00:01.400Z",
            duration_ms=400,
            rows_in=1000,
            rows_out=1000,
            bytes_out=2048,
            source="test",
        ),
        EventRecord(
            run_id="run_a",
            event_id="evt_3",
            event_name="load",
            stage="load",
            status="error",
            ts_start="2026-11-20T10:00:02Z",
            ts_end="2026-11-20T10:00:02.250Z",
            duration_ms=250,
            rows_in=1000,
            error_code="DB_TIMEOUT",
            source="test",
        ),
    ]


def test_write_and_query_round_trip(tmp_path: Path) -> None:
    result = write_partitioned_parquet(_sample_records(), tmp_path)

    assert result.rows_written == 3
    assert result.partitions_written == 1
    assert len(result.files_written) == 1
    assert result.files_written[0].exists()

    con = open_events(tmp_path)
    try:
        summary = dataset_summary(con)
        assert summary["event_count"] == 3
        assert summary["run_count"] == 1
        assert summary["error_count"] == 1

        quantiles = latency_quantiles(con, group_by="event_name")
        names = {row["group_key"] for row in quantiles}
        assert names == {"extract", "transform", "load"}

        skew = partition_skew(con)
        assert len(skew) == 1
        assert skew[0]["row_count"] == 3
    finally:
        con.close()


def test_write_is_idempotent_for_same_input(tmp_path: Path) -> None:
    records = _sample_records()
    first = write_partitioned_parquet(records, tmp_path)
    second = write_partitioned_parquet(records, tmp_path)

    assert first.rows_written == 3
    assert second.rows_written == 3

    con = open_events(tmp_path)
    try:
        summary = dataset_summary(con)
        assert summary["event_count"] == 3
    finally:
        con.close()
