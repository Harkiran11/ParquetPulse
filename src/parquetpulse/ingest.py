import csv
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from parquetpulse.dead_letter import DeadLetter, append_dead_letters
from parquetpulse.roofline import estimate_op_work
from parquetpulse.schema import EventRecord, detect_drift
from parquetpulse.storage import WriteResult, write_partitioned_parquet

NEURON_TABLES = (
    "dmAPACKET",
    "INSTRUCTION",
    "CC_OP",
    "SEMAPHORE_UPDATE",
    "FRAMEWORK_NODE",
    "HLO_INSTRUCTION",
    "SUMMARY",
    "METADATA",
    "SCHEMA_FIELDS",
    "DIAGNOSTIC",
)

COPY_KIND_DIRECTIONS = {
    "1": "h2d",
    "2": "d2h",
    "3": "h2h",
    "4": "d2d",
    "9": "d2d",
    "htod": "h2d",
    "dtoh": "d2h",
    "h2d": "h2d",
    "d2h": "d2h",
    "d2d": "d2d",
    "host_to_device": "h2d",
    "device_to_host": "d2h",
    "host_to_host": "h2h",
    "device_to_device": "d2d",
}


@dataclass
class IngestResult:
    source: Path
    records_read: int = 0
    records_normalized: int = 0
    records_written: int = 0
    dead_letters: list[DeadLetter] = field(default_factory=list)
    dead_letter_path: Path | None = None
    write_result: WriteResult | None = None
    drift_columns_added: list[str] = field(default_factory=list)
    drift_columns_missing: list[str] = field(default_factory=list)


def ingest_path(
    input_path: str | Path,
    out_dir: str | Path,
    *,
    run_id: str | None = None,
    source: str | None = None,
    dead_letter_path: str | Path | None = None,
    compression: str = "zstd",
) -> IngestResult:
    path = Path(input_path)
    result = IngestResult(source=path)
    raw_records = list(load_raw_records(path))
    result.records_read = len(raw_records)

    drift = detect_drift(raw_records, run_id=run_id)
    result.drift_columns_added = drift.added_columns
    result.drift_columns_missing = drift.missing_columns

    external_links: dict[str, str] = {}
    if any(r.get("__source_kind__") == "pytorch_trace" for r in raw_records):
        for index, raw in enumerate(raw_records, start=1):
            if raw.get("id") is not None:
                external_links[str(raw["id"])] = str(raw.get("id") or f"pt-{index}")

    normalized_by_key: dict[tuple[str, str], EventRecord] = {}
    normalized_order: list[tuple[str, str]] = []
    for index, raw in enumerate(raw_records, start=1):
        try:
            record = normalize_record(raw, run_id=run_id, source=source or path.name, index=index)
            raw_args = raw.get("args")
            external_id = raw_args.get("External id") if isinstance(raw_args, dict) else None
            if external_id is not None and str(external_id) in external_links:
                candidate = external_links[str(external_id)]
                if candidate != record.event_id:
                    record.parent_id = candidate
            key = (record.run_id, record.event_id)
            if key not in normalized_by_key:
                normalized_order.append(key)
            normalized_by_key[key] = record
            result.records_normalized += 1
        except Exception as exc:
            result.dead_letters.append(
                DeadLetter(
                    source=str(path),
                    line_number=raw.get("__line_number__") if isinstance(raw, dict) else index,
                    error=str(exc),
                    record=_safe_record(raw),
                )
            )

    normalized = [normalized_by_key[k] for k in normalized_order]
    del normalized_by_key
    del normalized_order
    del raw_records

    if normalized:
        result.write_result = write_partitioned_parquet(
            normalized, out_dir, compression=compression
        )
        result.records_written = result.write_result.rows_written

    if result.dead_letters:
        dlq_path = (
            Path(dead_letter_path)
            if dead_letter_path
            else Path(out_dir) / "_dead_letter" / "dead_letter.jsonl"
        )
        append_dead_letters(result.dead_letters, dlq_path)
        result.dead_letter_path = dlq_path

    return result


def load_raw_records(path: Path) -> Iterator[dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix == ".ndjson" or suffix == ".jsonl":
        yield from _read_ndjson(path)
        return
    if suffix == ".json":
        yield from _read_json(path)
        return
    if suffix == ".csv":
        yield from _read_csv(path)
        return
    if suffix == ".parquet":
        yield from _read_parquet(path)
        return
    raise ValueError(f"Unsupported input format: {path.suffix}")


def _read_ndjson(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            text = line.strip()
            if not text:
                continue
            obj = json.loads(text)
            if isinstance(obj, dict):
                obj.setdefault("__line_number__", line_no)
                yield obj
            else:
                yield {"__line_number__": line_no, "value": obj}


def _read_json(path: Path) -> Iterator[dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(payload, list):
        for i, item in enumerate(payload, start=1):
            if isinstance(item, dict):
                item.setdefault("__line_number__", i)
                yield item
            else:
                yield {"__line_number__": i, "value": item}
        return
    if isinstance(payload, dict):
        if "traceEvents" in payload and isinstance(payload["traceEvents"], list):
            for i, item in enumerate(payload["traceEvents"], start=1):
                if isinstance(item, dict):
                    row = dict(item)
                    row.setdefault("__line_number__", i)
                    row.setdefault("__source_kind__", "pytorch_trace")
                    yield row
            return

        payload.setdefault("__line_number__", 1)
        yield payload
        return
    raise ValueError("JSON input must be an object or array")


def _read_csv(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            cleaned: dict[str, Any] = {
                k: _empty_to_none(v) for k, v in row.items() if k is not None
            }
            cleaned["__line_number__"] = i
            yield cleaned


def _read_parquet(path: Path) -> Iterator[dict[str, Any]]:
    table = pq.read_table(path)
    for i, batch in enumerate(table.to_batches(max_chunksize=1024), start=0):
        for row in batch.to_pylist():
            row["__line_number__"] = i + 1
            yield row


def normalize_record(
    raw: dict[str, Any],
    *,
    run_id: str | None = None,
    source: str,
    index: int,
) -> "EventRecord":
    """Normalize a raw record from supported formats into the canonical schema."""
    if raw.get("__source_kind__") == "pytorch_trace" or _looks_like_pytorch_trace(raw):
        data = _normalize_pytorch_trace(raw, run_id=run_id, source=source, index=index)
    else:
        data = _normalize_generic(raw, run_id=run_id, source=source, index=index)

    data.pop("__line_number__", None)
    data.pop("__source_kind__", None)
    return EventRecord.model_validate(data)


def _normalize_generic(
    raw: dict[str, Any], *, run_id: str | None, source: str, index: int
) -> dict[str, Any]:

    run = (
        run_id
        or _pick(raw, ["run_id", "run", "pipeline_run_id", "job_id", "trace_id"])
        or "default"
    )
    event_id = _pick(raw, ["event_id", "id", "span_id", "eventId"]) or f"{run}-evt-{index}"
    event_name = (
        _pick(raw, ["event_name", "name", "op_name", "operation", "span_name", "step"]) or "event"
    )
    stage = _pick(raw, ["stage", "phase", "component", "category"]) or _infer_stage(str(event_name))
    ts_start = _pick(raw, ["ts_start", "start_ts", "start_time", "timestamp", "ts", "time"])
    ts_end = _pick(raw, ["ts_end", "end_ts", "end_time"])
    duration_ms = _pick(raw, ["duration_ms", "duration", "elapsed_ms", "latency_ms"])
    status = _pick(raw, ["status", "state", "outcome"]) or "ok"
    error_code = _pick(raw, ["error_code", "error_type", "exception_code"])
    error_message = _pick(raw, ["error_message", "error", "exception", "message_text"])
    rows_in = _to_int(_pick(raw, ["rows_in", "input_rows", "records_in", "count_in"]))
    rows_out = _to_int(
        _pick(raw, ["rows_out", "output_rows", "records_out", "count_out", "row_count"])
    )
    bytes_in = _to_int(_pick(raw, ["bytes_in", "input_bytes", "size_in"]))
    bytes_out = _to_int(_pick(raw, ["bytes_out", "output_bytes", "size_bytes", "bytes"]))

    if ts_start is None:
        ts_start = _pick(raw, ["date", "event_date"])
    if ts_start is None:
        raise ValueError("record is missing a start timestamp (ts_start/start_time/timestamp)")

    duration_val = _to_float(duration_ms)
    if duration_val is None and ts_end is None:
        duration_val = 0.0
    if duration_val is None:
        duration_val = 0.0

    if (
        duration_val > 0
        and duration_val < 1000
        and _pick(raw, ["duration_s", "elapsed_s"]) is not None
    ):
        duration_val = duration_val * 1000

    if (
        duration_val > 0
        and duration_val <= 600
        and ts_end is None
        and "duration_ms" not in raw
        and "elapsed_ms" not in raw
        and "latency_ms" not in raw
        and _pick(raw, ["duration", "elapsed"]) is not None
    ):
        duration_val = duration_val * 1000

    return {
        "run_id": str(run),
        "event_id": str(event_id),
        "parent_id": _pick(raw, ["parent_id", "parent_span_id"]),
        "event_name": str(event_name),
        "stage": str(stage),
        "status": str(status),
        "ts_start": ts_start,
        "ts_end": ts_end,
        "duration_ms": duration_val,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "bytes_in": bytes_in,
        "bytes_out": bytes_out,
        "error_code": None if error_code is None else str(error_code),
        "error_message": None if error_message is None else str(error_message),
        "host": _pick(raw, ["host", "hostname", "node", "machine"]),
        "device": _pick(raw, ["device", "device_type", "gpu"]),
        "source": source,
    }


def _looks_like_pytorch_trace(raw: dict[str, Any]) -> bool:
    return "ph" in raw and "ts" in raw and ("name" in raw or "cat" in raw)


def _normalize_pytorch_trace(
    raw: dict[str, Any],
    *,
    run_id: str | None,
    source: str,
    index: int,
) -> dict[str, Any]:
    name = str(raw.get("name") or raw.get("cat") or "pytorch_event")
    ts_us = raw.get("ts")
    dur_us = raw.get("dur", 0)
    if ts_us is None:
        raise ValueError("pytorch trace event missing ts")
    ts_start = datetime.fromtimestamp(float(ts_us) / 1_000_000, tz=UTC)
    duration_ms = float(dur_us or 0) / 1_000
    ts_end = datetime.fromtimestamp((float(ts_us) + float(dur_us or 0)) / 1_000_000, tz=UTC)

    raw_args = raw.get("args")
    args: dict[str, Any] = dict(raw_args) if isinstance(raw_args, dict) else {}
    cat = str(raw.get("cat") or "pytorch")
    event_id = str(raw.get("id") or f"pt-{index}")
    device = raw.get("tid")
    if args.get("device") is not None:
        device = args["device"]
    elif args.get("stream") is not None:
        device = args["stream"]
    if cat in {"kernel", "gpu_memcpy", "gpu_memset"} and args.get("device") is None:
        device = "cuda:0"

    flops, bytes_moved, category = estimate_op_work(name, args)
    is_copy = "memcpy" in cat.lower() or "memcpy" in name.lower() or category == "copy"
    copy_bytes = _to_int(args.get("bytes") or args.get("copy_bytes")) if is_copy else None
    if is_copy and bytes_moved is None:
        bytes_moved = copy_bytes
    copy_direction = None
    if is_copy:
        copy_direction = _normalize_copy_direction(
            args.get("copy kind") or args.get("copy_kind") or args.get("direction")
        )

    track = _pytorch_track(cat, name)
    return {
        "run_id": str(run_id or raw.get("pid") or "pytorch_run"),
        "event_id": event_id,
        "parent_id": None,
        "event_name": name,
        "stage": cat,
        "status": "ok",
        "ts_start": ts_start,
        "ts_end": ts_end,
        "duration_ms": max(duration_ms, 0.0),
        "rows_in": None,
        "rows_out": None,
        "bytes_in": None,
        "bytes_out": None,
        "error_code": None,
        "error_message": None,
        "host": str(raw["pid"]) if raw.get("pid") is not None else None,
        "device": str(device) if device is not None else None,
        "source": source,
        "track": track,
        "kernel_category": category or cat,
        "flops": flops,
        "bytes_moved": bytes_moved,
        "copy_bytes": copy_bytes,
        "copy_direction": copy_direction,
    }


def _pytorch_track(cat: str, name: str) -> str:
    lowered = cat.lower()
    if "memcpy" in lowered or "memset" in lowered or "memcpy" in name.lower():
        return "copy"
    if lowered == "kernel":
        return "gpu_kernel"
    if "runtime" in lowered or "driver" in lowered:
        return "runtime"
    if "annotation" in lowered:
        return "annotation"
    return "cpu"


def _infer_stage(name: str) -> str:
    lowered = name.lower()
    if any(token in lowered for token in ["read", "extract", "ingest", "load_input"]):
        return "extract"
    if any(token in lowered for token in ["transform", "map", "clean", "normalize"]):
        return "transform"
    if any(token in lowered for token in ["write", "load", "sink", "publish"]):
        return "load"
    if any(token in lowered for token in ["validate", "quality", "check"]):
        return "validate"
    return "unknown"


def _pick(raw: dict[str, Any], keys: list[str]) -> Any:
    for key in keys:
        if key in raw and raw[key] not in (None, ""):
            return raw[key]
    return None


def _to_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except Exception:
        return None


def _to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except Exception:
        return None


def _normalize_copy_direction(value: Any) -> str | None:
    if value is None or value == "":
        return None
    text = str(value).strip().lower().replace("-", "").replace(" ", "")
    if text in COPY_KIND_DIRECTIONS:
        return COPY_KIND_DIRECTIONS[text]
    if "host" in text and "device" in text:
        return "h2d" if text.startswith(("host", "h2d")) else "d2h"
    if "h2d" in text:
        return "h2d"
    if "d2h" in text:
        return "d2h"
    if "d2d" in text:
        return "d2d"
    return text


def _empty_to_none(value: Any) -> Any:
    if isinstance(value, str) and value.strip() == "":
        return None
    return value


def _safe_record(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, dict):
        safe: dict[str, Any] = {}
        for k, v in raw.items():
            if str(k).startswith("__"):
                continue
            try:
                json.dumps(v)
                safe[str(k)] = v
            except Exception:
                safe[str(k)] = str(v)
        return safe
    return None
