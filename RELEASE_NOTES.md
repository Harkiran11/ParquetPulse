# v0.1.0

ParquetPulse is a local SQL and Parquet trace analyzer with a Trace to Roofline profiler and an interactive flamegraph viewer.

## Features

- Ingestion for NDJSON, JSON, CSV, Parquet, PyTorch Chrome trace JSON, and Neuron Explorer Parquet tables, normalized into one canonical event model. Bad rows go to `_dead_letter/dead_letter.jsonl`.
- Idempotent partitioned Parquet output (`run_id` and `event_date`) with deterministic dedupe and ZSTD, Snappy, and Gzip codecs.
- Roofline profiling: FLOP and byte estimates from PyTorch `Input Dims` and `Input type` or Neuron `Instruction` and `DmaPacket` fields, bound classification against A100, H100, L40S, and Neuron Core v2 presets.
- Copy checks for slow host to device transfers and bursts of small packets.
- Flamegraph and timeline built from `parent_id` links (PyTorch `External id`, Neuron `framework_node_id`) or grouped by execution track, with inclusive and exclusive durations.
- DuckDB diagnostics for latency quantiles, partition skew, error hotspots, sync stalls, small files, row groups, and codecs.
- CI gate: `parquetpulse diff baseline candidate --fail-on p99_pct:20` exits 1 on regressions.
- Static React and TypeScript viewer reading `report.json`, deployed on GitHub Pages.

## Benchmarks

| Case | Input | Parquet | Wall time | Throughput |
|---|---:|---:|---:|---:|
| 100K events | 41.67 MB | 2.51 MB | 1.54 s | 65,284 rows/s |
| 1M events | 412.82 MB | 16.84 MB | 14.72 s | 68,267 rows/s |

See [BENCHMARKS.md](BENCHMARKS.md) for hardware specs, RSS, codec comparison, and row-group pruning results.

## Quickstart

```bash
pip install -e .
parquetpulse ingest benchmarks/fixtures/pytorch_trace.json --out data/ --run-id pytorch_step
parquetpulse ingest benchmarks/fixtures/neuron_profile --out data/ --run-id neuron_step
parquetpulse roofline data/
parquetpulse export-report data/ --out web/public/report.json
```

## Known limits

- Shape based roofline estimates are not hardware counters. Fused kernels and cache effects will differ from a real roofline plot.
- Ingest validates records in memory, which raises RSS on very wide JSON and large batches.
- Naive timestamps are treated as UTC; severe cross host clock skew affects gap based stall detection.
- Single node DuckDB engine by design, with no hosted backend or multi-tenancy.

## Artifacts

- Sample report: `benchmarks/sample_report/report.json`
- Live viewer: https://harkiran11.github.io/parquetpulse/
