# Architecture

ParquetPulse is a local analyzer for pipeline traces, PyTorch profiler exports, and Neuron profile tables. It runs from a single Python package with DuckDB and PyArrow, then exports a static JSON report for the React viewer.

## Flow

```text
PyTorch Chrome trace JSON / Neuron Parquet tables / NDJSON / CSV / Parquet
        |
        v
Normalization, drift checks, dead-letter capture
        |
        v
Partitioned Parquet snapshots (run_id / event_date)
        |
        v
DuckDB SQL: quantiles, skew, stalls, roofline, timeline
        |
        v
Flamegraph builder + copy checks + diff gate
        |
        v
Static report.json -> React viewer on GitHub Pages
```

## Design goals

- Zero lock-in: inputs and outputs are plain JSON and Parquet files.
- Local first: DuckDB runs in process with no database server.
- Deterministic: the same input yields the same rows, partition layout, and findings.
- CI friendly: `diff` and `audit --fail-on-error` return non-zero exit codes on regressions.
- Inspectable: reports include the SQL and Parquet file evidence behind a finding.

## Canonical event fields

Core pipeline fields: `run_id`, `event_id`, `parent_id`, `event_name`, `stage`, `status`, `ts_start`, `ts_end`, `duration_ms`, `rows_in`, `rows_out`, `bytes_in`, `bytes_out`, `error_code`, `error_message`, `host`, `device`, `source`.

Trace and roofline fields: `track`, `kernel_category`, `flops`, `bytes_moved`, `copy_bytes`, `copy_direction`.

Timestamps are UTC aware datetimes stored as microsecond Parquet timestamps. `duration_ms` is derived from `ts_end - ts_start` when missing.

## Core modules

- `schema.py`: Pydantic event model, timestamp coercion, drift detection.
- `ingest.py`: format loaders, PyTorch `args` extraction, Neuron Parquet table mapping.
- `dead_letter.py`: JSONL capture for malformed records.
- `storage.py`: partitioned Parquet writer, atomic file replacement, DuckDB view registration.
- `queries.py`: parameterized SQL for quantiles, skew, errors, and timeline rows.
- `analyzers.py`: outliers, skew, small files, row groups, stall detection.
- `roofline.py`: FLOP and byte estimates, ridge classification, copy inefficiency checks.
- `flamegraph.py`: hierarchical flame nodes, inclusive and exclusive time, timeline tracks.
- `inspect.py`: row-group, codec, null count, and min/max statistics.
- `diff.py`: baseline vs candidate regression gates.
- `cli.py`: `ingest`, `audit`, `roofline`, `flamegraph`, `diff`, `export-report`.

## Storage layout

```text
<out>/
  events/
    run_id=<run_id>/
      event_date=<yyyy-mm-dd>/
        part-0000.parquet
  _manifests/
    <run_id>.json
  _dead_letter/
    dead_letter.jsonl
```

Partitioning by `run_id` and `event_date` keeps audit queries cheap and makes it simple to compare runs or prune old snapshots. Parquet files are written with statistics enabled so DuckDB can prune row groups on timestamp and duration predicates.

## Non-goals

- No hosted backend, auth, or multi-tenant control plane.
- No distributed execution engine. DuckDB is single node by design.
- No attempt to replace OpenTelemetry collection or hardware counter profiling.
