# Benchmarks

Reproducible local benchmarks for ParquetPulse ingest + Parquet compaction.

## Methodology

- Input: synthetic NDJSON events generated with `benchmarks/generate_workload.py` (seeded).
- Workload includes realistic failure modes: duplicate keys (~0.5%), schema drift fields (~1%), naive timestamps/clock-skew samples, error events (~1%), and latency spikes.
- Command path: `ingest_path()` (normalize + validate + dedupe + write partitioned Parquet).
- Metrics captured:
  - wall-clock seconds
  - process peak RSS (from `resource.getrusage`, macOS reports bytes)
  - input size vs output Parquet size
  - rows read / rows written (dedupe visible)
- Hardware/OS for the reference run below:
  - Machine: Apple arm64 (18 CPU cores)
  - OS: macOS 27.0.1 (arm64)
  - Python: 3.13.18
  - DuckDB: 1.5.2
  - PyArrow: 23.0.1

## Results (reference run)

| Case | Events (read) | Rows written | Input NDJSON | Parquet output | Wall time | Throughput | Peak RSS (process) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100K | 100,502 | 100,000 | 41.67 MB | 2.51 MB | 1.54 s | 65,284 rows/s | 566 MB |
| 1M | 1,004,954 | 1,000,000 | 412.82 MB | 16.84 MB | 14.72 s | 68,267 rows/s | 4.83 GB |

> Note: peak RSS is process-level and includes Python + DuckDB + PyArrow runtime overhead. The 1M case exposes a known limitation: the current ingest path materializes records in memory before writing. For larger-than-RAM workloads, the next step is chunked/streaming compaction.

## Codec comparison (100K case)

| Codec | Wall time | Parquet size | Notes |
|---|---:|---:|---|
| Snappy | 1.40 s | 3.63 MB | Fast default; larger files |
| ZSTD | 1.37 s | 2.51 MB | Best size in this run, similar speed |
| Gzip | 1.50 s | 2.65 MB | Smaller than Snappy, slower than ZSTD |

## Reproduce

```bash
# generate fixtures
python benchmarks/generate_workload.py --out benchmarks/fixtures/events_100k.ndjson --run-id run_100k --count 100000
python benchmarks/generate_workload.py --out benchmarks/fixtures/events_1m.ndjson --run-id run_1m --count 1000000

# run benchmark script
PYTHONPATH=src python benchmarks/run_benchmarks.py
```

For 5M events, generate with `--count 5000000` and run the same script. Expect higher RSS with the current in-memory ingest path.

## What to watch

- **Compression trade-off:** ZSTD gave the best size on this workload without a wall-time penalty; Snappy remains a safe default when CPU is tight.
- **Deduplication:** rows written < rows read shows duplicate event IDs were compacted deterministically.
- **Memory:** wide JSON and large batches increase RSS because records are validated as Python objects before Parquet write.
