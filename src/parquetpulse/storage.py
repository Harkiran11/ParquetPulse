import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parquetpulse.schema import CANONICAL_COLUMNS, EventRecord


@dataclass(frozen=True)
class WriteResult:
    out_dir: Path
    files_written: list[Path]
    rows_written: int
    partitions_written: int


def _table_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("run_id", pa.string()),
            pa.field("event_id", pa.string()),
            pa.field("parent_id", pa.string()),
            pa.field("event_name", pa.string()),
            pa.field("stage", pa.string()),
            pa.field("status", pa.string()),
            pa.field("ts_start", pa.timestamp("us", tz="UTC")),
            pa.field("ts_end", pa.timestamp("us", tz="UTC")),
            pa.field("duration_ms", pa.float64()),
            pa.field("rows_in", pa.int64()),
            pa.field("rows_out", pa.int64()),
            pa.field("bytes_in", pa.int64()),
            pa.field("bytes_out", pa.int64()),
            pa.field("error_code", pa.string()),
            pa.field("error_message", pa.string()),
            pa.field("host", pa.string()),
            pa.field("device", pa.string()),
            pa.field("source", pa.string()),
            pa.field("track", pa.string()),
            pa.field("kernel_category", pa.string()),
            pa.field("flops", pa.float64()),
            pa.field("bytes_moved", pa.int64()),
            pa.field("copy_bytes", pa.int64()),
            pa.field("copy_direction", pa.string()),
            pa.field("event_date", pa.string()),
        ]
    )


def records_to_table(records: list[EventRecord]) -> pa.Table:
    rows: dict[str, list[Any]] = {name: [] for name in CANONICAL_COLUMNS}
    rows["event_date"] = []

    for record in records:
        data = record.model_dump(mode="python")
        for col in CANONICAL_COLUMNS:
            value = data.get(col)
            if col == "status" and value is not None and hasattr(value, "value"):
                value = value.value
            rows[col].append(value)
        rows["event_date"].append(record.partition_date())

    return pa.Table.from_pydict(rows, schema=_table_schema())


def dedupe_records(records: list[EventRecord]) -> list[EventRecord]:
    """Drop duplicate events by (run_id, event_id), keeping the latest record."""
    seen: dict[tuple[str, str], EventRecord] = {}
    for record in records:
        seen[(record.run_id, record.event_id)] = record

    return sorted(seen.values(), key=lambda r: (r.ts_start, r.run_id, r.event_id))


def write_partitioned_parquet(
    records: list[EventRecord],
    out_dir: str | Path,
    *,
    compression: str = "zstd",
    dedupe: bool = True,
) -> WriteResult:
    base = Path(out_dir)
    events_dir = base / "events"
    events_dir.mkdir(parents=True, exist_ok=True)

    normalized = dedupe_records(records) if dedupe else list(records)
    if not normalized:
        return WriteResult(out_dir=base, files_written=[], rows_written=0, partitions_written=0)

    table = records_to_table(normalized)

    partitions: dict[tuple[str, str], list[int]] = {}
    run_ids = table.column("run_id").to_pylist()
    dates = table.column("event_date").to_pylist()
    for idx, (run_id, event_date) in enumerate(zip(run_ids, dates, strict=True)):
        partitions.setdefault((str(run_id), str(event_date)), []).append(idx)

    files: list[Path] = []
    for (run_id, event_date), indices in sorted(partitions.items()):
        part_dir = (
            events_dir / f"run_id={_safe_partition_value(run_id)}" / f"event_date={event_date}"
        )
        part_dir.mkdir(parents=True, exist_ok=True)
        part_table = table.take(indices)

        out_path = part_dir / "part-0000.parquet"
        tmp_path = part_dir / ".part-0000.parquet.tmp"
        pq.write_table(
            part_table,
            tmp_path,
            compression=compression,
            use_dictionary=True,
            write_statistics=True,
            version="2.6",
        )
        tmp_path.replace(out_path)
        files.append(out_path)

    _write_manifest(base, normalized, files)
    return WriteResult(
        out_dir=base,
        files_written=files,
        rows_written=len(normalized),
        partitions_written=len(files),
    )


def _safe_partition_value(value: str) -> str:

    return "".join(ch if ch.isalnum() or ch in {"-", "_", "."} else "_" for ch in value)


def _write_manifest(base: Path, records: list[EventRecord], files: list[Path]) -> None:
    manifest_dir = base / "_manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    run_ids = sorted({r.run_id for r in records})
    payload = {
        "generated_at": datetime.now(UTC).isoformat(),
        "run_ids": run_ids,
        "rows": len(records),
        "files": [str(p.relative_to(base)) for p in files],
    }

    name = (
        run_ids[0] if len(run_ids) == 1 else f"batch-{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}"
    )
    path = manifest_dir / f"{_safe_partition_value(name)}.json"
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def connect_duckdb(database: str | None = None) -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection. Use None for in-memory analysis."""
    con = duckdb.connect(database=database or ":memory:")
    con.execute("PRAGMA threads=4")
    con.execute("SET TimeZone='UTC'")
    return con


def register_events_view(
    con: duckdb.DuckDBPyConnection,
    data_path: str | Path,
    *,
    view_name: str = "events",
) -> None:
    path = Path(data_path)
    if path.is_dir():
        candidates = sorted(path.glob("events/**/*.parquet"))
        if not candidates:
            candidates = sorted(path.glob("**/*.parquet"))
        matches = candidates
    else:
        matches = [path] if path.exists() else []

    if not matches:
        con.execute(
            f"""
            CREATE OR REPLACE VIEW {view_name} AS
            SELECT
                CAST(NULL AS VARCHAR) AS run_id,
                CAST(NULL AS VARCHAR) AS event_id,
                CAST(NULL AS VARCHAR) AS parent_id,
                CAST(NULL AS VARCHAR) AS event_name,
                CAST(NULL AS VARCHAR) AS stage,
                CAST(NULL AS VARCHAR) AS status,
                CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS ts_start,
                CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS ts_end,
                CAST(NULL AS DOUBLE) AS duration_ms,
                CAST(NULL AS BIGINT) AS rows_in,
                CAST(NULL AS BIGINT) AS rows_out,
                CAST(NULL AS BIGINT) AS bytes_in,
                CAST(NULL AS BIGINT) AS bytes_out,
                CAST(NULL AS VARCHAR) AS error_code,
                CAST(NULL AS VARCHAR) AS error_message,
                CAST(NULL AS VARCHAR) AS host,
                CAST(NULL AS VARCHAR) AS device,
                CAST(NULL AS VARCHAR) AS source,
                CAST(NULL AS VARCHAR) AS track,
                CAST(NULL AS VARCHAR) AS kernel_category,
                CAST(NULL AS DOUBLE) AS flops,
                CAST(NULL AS BIGINT) AS bytes_moved,
                CAST(NULL AS BIGINT) AS copy_bytes,
                CAST(NULL AS VARCHAR) AS copy_direction,
                CAST(NULL AS VARCHAR) AS event_date
            WHERE FALSE
            """
        )
        return

    if path.is_dir() and len(matches) > 200:
        glob = "'" + str(path / "events" / "**" / "*.parquet").replace("'", "''") + "'"
        source_expr = glob
    else:
        glob = ",".join("'" + str(p).replace("'", "''") + "'" for p in matches)
        source_expr = f"[{glob}]"

    con.execute(
        f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT * FROM read_parquet({source_expr}, hive_partitioning=false, union_by_name=true)
        """
    )


def query_parquet(
    con: duckdb.DuckDBPyConnection, sql: str, params: list[Any] | None = None
) -> list[dict[str, Any]]:
    rel = con.execute(sql, params or [])
    columns = [desc[0] for desc in rel.description]
    rows = rel.fetchall()
    return [dict(zip(columns, row, strict=True)) for row in rows]
