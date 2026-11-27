# Architecture

ParquetPulse is a local-first observability analyzer for pipeline and trace events.
It is designed to be easy to run in CI, cheap to host, and honest about trade-offs.

## Flow

```text
Raw logs / traces (JSON, NDJSON, CSV, Parquet, PyTorch profiler JSON)
        |
        v
Schema normalization + drift checks + dead-letter capture
        |
        v
Partitioned Parquet snapshots (run_id / event_date)
        |
        v
DuckDB SQL diagnostics (quantiles, skew, error breakdown, file stats)
        |
        v
Diff gate (baseline vs candidate) + static JSON/HTML report
        |
        v
Static viewer (GitHub Pages / Cloudflare Pages)
```

## Design goals

- **Zero lock-in**: inputs and outputs are plain files (JSON, Parquet, Markdown, HTML).
- **Local-first**: works on a laptop with DuckDB; no service required.
- **Deterministic**: same input produces the same normalized rows and partition layout.
- **CI-friendly**: diff commands return non-zero exit codes on regressions.
- **Inspectable**: reports include the SQL and file-level evidence behind a finding.

## Core modules

- `schema.py` - normalized event model, timestamp coercion, schema drift detection.
- `storage.py` - partitioned Parquet writer and DuckDB dataset registration.
- `queries.py` - reusable SQL diagnostics for latency, skew, and error summaries.
- `analyzers.py` - bottleneck detection (outliers, small files, stalls).
- `diff.py` - baseline vs candidate regression checks.
- `cli.py` - user-facing commands (`ingest`, `audit`, `diff`, `export-report`).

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

Partitioning by `run_id` and `event_date` keeps common audit queries cheap and makes
it easy to compare runs or prune old snapshots.

## Non-goals (v0.1)

- No hosted backend, auth, or multi-tenant control plane.
- No distributed execution engine; DuckDB runs single-node by design.
- No attempt to be a full OpenTelemetry collector.
