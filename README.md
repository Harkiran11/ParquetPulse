# ParquetPulse

**Zero-lock-in SQL/pipeline trace & Parquet/DuckDB observability analyzer: ingest messy logs, detect real bottlenecks, and publish an instant static report with no backend.**

[![CI](https://github.com/Harkiran11/parquetpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/Harkiran11/parquetpulse/actions/workflows/ci.yml)
[![mypy](https://img.shields.io/badge/mypy-strict-2A6F9B?logo=python&logoColor=white)](https://mypy-lang.org/)
[![ruff](https://img.shields.io/badge/ruff-linted-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/License-MIT-1f7a5c.svg)](LICENSE)
[![DuckDB](https://img.shields.io/badge/engine-DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

**Live interactive report:** https://Harkiran11.github.io/parquetpulse/
**GitHub repository:** https://github.com/Harkiran11/parquetpulse

> Replace `Harkiran11` in the badges/links above with your GitHub handle after pushing.

---

## Architecture

```text
Raw logs / traces (JSON, NDJSON, CSV, Parquet, PyTorch profiler JSON)
        |
        v
Schema + Dead-Letter Validator  (pydantic normalization, drift detection)
        |
        v
Partitioned Parquet Writer  (run_id/ + event_date/, idempotent, ZSTD/Snappy)
        |
        v
DuckDB Analyzer + Diff Gate  (quantiles, skew, row-group/codec stats, CI exit codes)
        |
        v
Static Report Viewer  (exported report.json -> GitHub Pages / Cloudflare Pages)
```

## 30-second quickstart

```bash
pip install -e .
parquetpulse ingest benchmarks/fixtures/sample_events.ndjson --out data/
parquetpulse audit data/ --format markdown
```

Export the static JSON consumed by the viewer:

```bash
parquetpulse export-report data/ --out web/public/report.json
```

Run the CI regression gate (exits `1` when p99 jumps > 20%):

```bash
parquetpulse diff benchmarks/demo_data/baseline benchmarks/demo_data/candidate --fail-on p99_pct:20
```

Ingest is idempotent: re-running `ingest` on the same input produces identical row counts.
Malformed records are routed to `_dead_letter/dead_letter.jsonl` instead of crashing the batch.

## What it detects

- **Latency outliers:** high `p99/p50` stage ratios via DuckDB `quantile_cont`.
- **Schema drift:** added/missing columns and mixed types against the canonical event model.
- **Duplicate keys:** deterministic dedupe by `(run_id, event_id)` before writing Parquet.
- **Small-file fragmentation:** file size and row-group size checks via `pyarrow.parquet`.
- **Host/device sync stalls:** lead-lag gap detection per `(run_id, device/host)`.
- **Run regressions:** `diff` checks `p99`, `p95`, error count, row drop, file count, small files, and bytes.

## Reproducible benchmark table

See [BENCHMARKS.md](BENCHMARKS.md) for full methodology, hardware specs, and codec comparison.

| Case | Input | Parquet | Wall time | Throughput | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 100K events | 41.67 MB NDJSON | 2.51 MB | 1.54 s | 65,284 rows/s | 566 MB |
| 1M events | 412.82 MB NDJSON | 16.84 MB | 14.72 s | 68,267 rows/s | 4.83 GB |

Codecs on the 100K case: Snappy 3.63 MB (1.40 s), ZSTD 2.51 MB (1.37 s), Gzip 2.65 MB (1.50 s).

## Engineering trade-offs & known limitations

- **DuckDB over Spark:** single-node local analysis avoids cluster setup and network overhead; datasets up to ~millions of rows fit comfortably on a laptop. Spark wins when the data cannot fit on one machine.
- **ZSTD vs Snappy:** ZSTD produced the smallest files at comparable speed on this workload; Snappy is preferable when CPU is constrained or compatibility matters.
- **In-memory ingest:** the v0.1 validator materializes records in Python before writing Parquet. Wide/deeply nested JSON increases peak RSS; 1M events consumed ~4.8 GB process RSS. Chunked/streaming compaction is the next optimization.
- **Clock skew:** timestamps are normalized to UTC; naive timestamps are treated as UTC. Out-of-order events are handled by sorting normalized rows, but severe clock skew across hosts can distort stall detection.
- **Schema evolution:** added/missing columns are reported as drift; downstream SQL expects the canonical column set.
- **No auth or hosted backend:** by design. Outputs are plain files so anyone can run the CLI or inspect the static report.

## Repository layout

```text
src/parquetpulse/
  cli.py            # ingest, audit, diff, export-report
  schema.py         # normalized event model + drift rules
  ingest.py         # format loaders and normalization
  storage.py        # partitioned Parquet writer + DuckDB registration
  queries.py        # parameterized SQL diagnostics
  analyzers.py      # quantiles, skew, small files, stalls
  inspect.py        # row-group / codec inspection
  diff.py           # baseline vs candidate regression engine
  dead_letter.py    # malformed-record capture
benchmarks/         # fixtures, generator, benchmark script, sample_report/
web/                # TypeScript + React + Vite static report viewer
tests/              # unit, edge-case, and CLI integration tests
docs/               # architecture notes
```

## Roadmap (open-core)

Free/local engine first. If adoption happens, optional hosted team alerts and scheduled CI report diffing can be layered on top without changing file formats.

## License

MIT : see [LICENSE](LICENSE).
