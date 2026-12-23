# Benchmarks

Reproducible local benchmarks for ParquetPulse ingest and Parquet compaction.

## Method

- Input: synthetic NDJSON events from `benchmarks/generate_workload.py` with a fixed seed.
- The workload includes duplicate keys (~0.5%), drift fields (~1%), naive timestamps and clock skew, error events (~1%), and latency spikes.
- Measured path: `ingest_path()` covering normalization, validation, dedupe, and partitioned Parquet write.
- Metrics: wall clock seconds, process peak RSS from `resource.getrusage` (bytes on macOS, kilobytes on Linux), input and output sizes, rows read and written.
- Reference machine: Apple arm64, 18 cores, macOS 27.0.1, Python 3.13.18, DuckDB 1.5.2, PyArrow 23.0.1.

## Ingest results

| Case | Events read | Rows written | Input NDJSON | Parquet output | Wall time | Throughput | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100K | 100,502 | 100,000 | 41.67 MB | 2.51 MB | 1.54 s | 65,284 rows/s | 566 MB |
| 1M | 1,004,954 | 1,000,000 | 412.82 MB | 16.84 MB | 14.72 s | 68,267 rows/s | 4.83 GB |

Peak RSS is process level and includes Python, DuckDB, and PyArrow runtime overhead. The 1M case shows the current limit: ingest validates records as Python objects before writing Parquet. Chunked streaming is the next step.

## Codec comparison on 100K events

| Codec | Wall time | Parquet size | Notes |
|---|---:|---:|---|
| Snappy | 1.40 s | 3.63 MB | Fast, larger files |
| ZSTD | 1.37 s | 2.51 MB | Smallest output at similar speed |
| Gzip | 1.50 s | 2.65 MB | Smaller than Snappy, slower than ZSTD |

## Row-group pruning proof

`benchmarks/pushdown_proof.py` writes a file sorted by `duration_ms` in 10,000-row row groups, then compares a selective range predicate with a full scan using `parquet_metadata()` statistics and `EXPLAIN ANALYZE`.

| Query | Predicate | Row groups scanned | Row groups skipped | Wall time |
|---|---|---:|---:|---:|
| Selective | `duration_ms >= 120000 AND duration_ms < 120100` | 1 / 20 | 19 / 20 | 0.64 ms |
| Full scan | `duration_ms >= 0` | 20 / 20 | 0 / 20 | 0.82 ms |

Run it with `PYTHONPATH=src python benchmarks/pushdown_proof.py`.

## Reproduce

```bash
python benchmarks/generate_workload.py --out benchmarks/fixtures/events_100k.ndjson --run-id run_100k --count 100000
python benchmarks/generate_workload.py --out benchmarks/fixtures/events_1m.ndjson --run-id run_1m --count 1000000
PYTHONPATH=src python benchmarks/run_benchmarks.py
```

Trace fixtures are smaller and fast to ingest:

```bash
PYTHONPATH=src python benchmarks/generate_neuron_fixture.py
parquetpulse ingest benchmarks/fixtures/pytorch_trace.json --out data/ --run-id pytorch_step
parquetpulse ingest benchmarks/fixtures/neuron_profile --out data/ --run-id neuron_step
parquetpulse roofline data/
parquetpulse flamegraph data/ --no-json
```

## What to watch

- ZSTD gave the best size on this workload without a wall time penalty. Snappy remains a safe default when CPU is tight.
- Rows written lower than rows read shows duplicate event IDs were compacted deterministically.
- Wide JSON and large batches increase RSS because records are validated in memory before the Arrow allocation.
