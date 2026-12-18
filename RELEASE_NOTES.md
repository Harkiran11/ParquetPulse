# v0.1.0 : Initial public release

ParquetPulse is a zero-lock-in SQL/pipeline trace and Parquet/DuckDB observability analyzer.
It ingests messy logs into partitioned Parquet snapshots, runs DuckDB diagnostics, enforces CI
regression gates, and exports a static JSON report for an instant-loading web viewer.

## Features

- **Ingestion**: JSON, NDJSON, CSV, Parquet, and PyTorch/Chrome trace JSON with normalization to a
  canonical event model; malformed records go to `_dead_letter/dead_letter.jsonl`.
- **Idempotent storage**: deterministic dedupe by `(run_id, event_id)` and partitioned Parquet output
  (`run_id=/event_date=`), Snappy/ZSTD/Gzip codecs enabled.
- **Diagnostics**: DuckDB latency quantiles (p50/p95/p99), partition skew, error hotspots,
  host/device stall detection, small-file and row-group sizing.
- **Parquet internals**: row-group, codec, null-count, and min/max statistics inspection plus a
  predicate-pushdown pruning proof (`benchmarks/pushdown_proof.py`).
- **CI gate**: `parquetpulse diff baseline candidate --fail-on p99_pct:20` exits 1 on regressions.
- **Static viewer**: React + TypeScript + Vite report UI reading `report.json`, deployed via GitHub Pages.

## Benchmarks (100K / 1M events)

| Case | Input | Parquet | Wall time | Throughput |
|---|---:|---:|---:|---:|
| 100K | 41.67 MB | 2.51 MB | 1.54 s | 65,284 rows/s |
| 1M | 412.82 MB | 16.84 MB | 14.72 s | 68,267 rows/s |

See [BENCHMARKS.md](BENCHMARKS.md) for hardware specs, RSS, codec comparison, and row-group pruning results.

## Quickstart

```bash
pip install -e .
parquetpulse ingest benchmarks/fixtures/sample_events.ndjson --out data/
parquetpulse audit data/ --format markdown
parquetpulse export-report data/ --out web/public/report.json
```

## Known limitations

- In-memory ingest path increases RSS on wide JSON and very large batches.
- Naive timestamps are interpreted as UTC; severe cross-host clock skew affects stall detection.
- Single-node DuckDB engine (by design); no hosted backend, auth, or multi-tenancy.

## Artifacts

- Static report fixture: `benchmarks/sample_report/report.json`
- Live viewer: https://Harkiran11.github.io/parquetpulse/
