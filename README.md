# ParquetPulse

Local SQL and Parquet trace analyzer with a Trace to Roofline profiler and interactive flamegraph. Ingest PyTorch profiler exports or Neuron Explorer Parquet tables, classify operators as memory bound or compute bound, catch wasteful host to device copies, and publish a static React report with no backend.

[![CI](https://github.com/Harkiran11/ParquetPulse/actions/workflows/ci.yml/badge.svg)](https://github.com/Harkiran11/ParquetPulse/actions/workflows/ci.yml)
[![mypy](https://img.shields.io/badge/mypy-strict-2A6F9B?logo=python&logoColor=white)](https://mypy-lang.org/)
[![ruff](https://img.shields.io/badge/ruff-linted-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/License-MIT-1f7a5c.svg)](LICENSE)
[![DuckDB](https://img.shields.io/badge/engine-DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

**[Live demo](https://harkiran11.github.io/ParquetPulse/)**

![ParquetPulse trace report](docs/report-preview.jpg)

## How it works

```text
PyTorch Chrome trace JSON / Neuron Parquet tables / NDJSON / CSV
        |
        v
Normalization + drift checks + dead-letter capture
        |
        v
Partitioned Parquet snapshots (run_id / event_date)
        |
        v
DuckDB SQL: quantiles, roofline, copy findings, flamegraph and timeline
        |
        v
Diff gate + static report.json -> React and TypeScript viewer
```

The canonical event row keeps the usual pipeline fields (`run_id`, `event_id`, `parent_id`, `stage`, `status`, timestamps, row and byte counters) plus trace fields: `track`, `kernel_category`, `flops`, `bytes_moved`, `copy_bytes`, and `copy_direction`. Everything is derived from trace metadata and operator shapes, not hardware counters. That tradeoff is documented in [docs/NEURON_EXPLORER.md](docs/NEURON_EXPLORER.md).

## Quickstart

```bash
pip install -e ".[dev]"

parquetpulse ingest benchmarks/fixtures/pytorch_trace.json --out data/ --run-id pytorch_step
parquetpulse ingest benchmarks/fixtures/neuron_profile --out data/ --run-id neuron_step
parquetpulse roofline data/ --hardware a100_80gb
parquetpulse flamegraph data/ --no-json
parquetpulse audit data/ --format markdown
parquetpulse export-report data/ --out web/public/report.json
```

The two fixture ingests can point at the same `data/` directory to combine a PyTorch training step with Neuron device tables in one report.

Run the CI regression gate:

```bash
parquetpulse diff benchmarks/demo_data/baseline benchmarks/demo_data/candidate --fail-on p99_pct:20
```

Ingest is idempotent by `(run_id, event_id)`. Malformed records go to `_dead_letter/dead_letter.jsonl` instead of stopping the batch.

## Trace to Roofline profiler

`parquetpulse roofline` groups operators with DuckDB, estimates FLOPs and bytes from PyTorch `Input Dims` and `Input type` or Neuron `Instruction` and `DmaPacket` fields, and compares arithmetic intensity with a hardware ridge point.

```text
Roofline (a100_80gb): ridge=153.02 FLOP/byte
Operator                                 Intensity     Bound  Duration ms
aten::linear                               341.333   compute        1.200
ampere_gemm_f16                            341.333   compute        0.900
aten::relu                                   0.167    memory        0.300
Memcpy HtoD                                  0.000    memory        2.250

Copy findings:
  - [warning] h2d achieved 3.87 GB/s across 6 copies
  - [warning] 5/6 h2d transfers are below 1 MB
```

Hardware presets: `a100_80gb`, `h100_80gb`, `l40s`, `neuron_core_v2`. Override with `--peak-flops` and `--peak-bandwidth`.

Copy checks flag two patterns: host to device transfers whose achieved bandwidth is far below the device peak, and bursts of small transfers that should be batched.

## Flamegraph and timeline

`parquetpulse flamegraph` builds a hierarchy from `parent_id` links (PyTorch `External id`, Neuron `framework_node_id`) or groups flat events by track. Inclusive and exclusive durations are computed for every node, and timeline lanes come from the same DuckDB query.

The static viewer renders:

- a clickable flamegraph with breadcrumb zoom and category colors
- a timeline with per-track lanes, zoom controls, and copy direction tooltips
- a sortable roofline table with bound badges
- copy findings, latency quantiles, Parquet file stats, and baseline diffs

## What it detects

- Latency outliers from DuckDB `quantile_cont` p99 to p50 ratios.
- Memory bound and compute bound operators from estimated arithmetic intensity.
- Inefficient host to device copies, both low bandwidth and small transfers.
- Schema drift against the canonical column set, plus dead-letter capture.
- Duplicate keys, compacted deterministically before the Parquet write.
- Small-file fragmentation and row-group sizing via `pyarrow.parquet`.
- Host and device sync stalls using a lead-lag gap query.
- Run regressions across p99, p95, error count, row count, file count, small files, and bytes.

## Benchmarks

Measured on an Apple arm64 machine (18 cores, macOS 27.0.1, Python 3.13.18, DuckDB 1.5.2, PyArrow 23.0.1):

| Case | Input | Parquet | Wall time | Throughput | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 100K events | 41.67 MB NDJSON | 2.51 MB | 1.54 s | 65,284 rows/s | 566 MB |
| 1M events | 412.82 MB NDJSON | 16.84 MB | 14.72 s | 68,267 rows/s | 4.83 GB |

Codecs on the 100K case: Snappy 3.63 MB (1.40 s), ZSTD 2.51 MB (1.37 s), Gzip 2.65 MB (1.50 s). Full method and row-group pruning proof in [BENCHMARKS.md](BENCHMARKS.md).

## Tradeoffs and limits

- DuckDB keeps setup to zero. Spark is the better choice when data cannot fit on one machine.
- ZSTD gave the smallest files at comparable speed here. Snappy is preferable when CPU is tight.
- Ingest validates records as Python objects before writing Parquet, so wide JSON raises peak RSS. Chunked streaming is the next optimization.
- FLOPs and bytes are semantic estimates from shapes and trace fields. Without hardware counters, fused kernels and indirect memory access will be approximate.
- Timestamps normalize to UTC; naive values are treated as UTC. Severe clock skew across hosts distorts gap based stall detection.
- No auth or hosted backend by design. Outputs are plain files.

## Repository layout

```text
src/parquetpulse/
  cli.py            ingest, audit, roofline, flamegraph, diff, export-report
  schema.py         canonical event model and drift checks
  ingest.py         loaders for NDJSON, CSV, JSON, Parquet, PyTorch and Neuron traces
  storage.py        partitioned Parquet writer and DuckDB view registration
  queries.py        parameterized SQL diagnostics and timeline query
  analyzers.py      quantiles, skew, small files, stalls
  roofline.py       FLOP and byte estimates, bound classification, copy checks
  flamegraph.py     hierarchical flame nodes, exclusive time, timeline tracks
  inspect.py        row-group and codec inspection
  diff.py           baseline vs candidate regression gate
  dead_letter.py    malformed-record capture
benchmarks/         fixtures, generator, benchmark scripts, sample_report/
web/                React and TypeScript static viewer
tests/              unit, edge-case, roofline, flamegraph, and CLI tests
docs/               architecture, Neuron Explorer notes, commit plan
```

## License

MIT, see [LICENSE](LICENSE).
