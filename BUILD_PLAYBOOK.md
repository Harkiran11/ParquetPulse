# Build playbook

Notes on how ParquetPulse is put together, why each dependency is there, and how to keep the commit history clean while working on it.

## The project in one paragraph

ParquetPulse takes messy execution logs, PyTorch profiler JSON, and Neuron Explorer Parquet tables, normalizes them into one event schema, writes partitioned Parquet snapshots, and answers performance questions with DuckDB SQL. On top of that it classifies operators by arithmetic intensity, flags bad host to device copies, builds an interactive flamegraph and timeline, checks baseline versus candidate regressions, and exports a static JSON report for a React viewer. There is no backend and no hosted database.

## Dependencies and why

| Choice | Reason |
|---|---|
| DuckDB | Reads Parquet directly in process, has `quantile_cont` and `parquet_metadata()`, no server to run |
| PyArrow | Writes partitioned Parquet with row-group statistics, dictionary encoding, and selectable codecs |
| Pydantic v2 | Validates messy input and gives clear errors for the dead-letter path |
| Typer | Typed CLI options, `--help`, exit codes, easy `CliRunner` tests |
| React, TypeScript, Vite | Builds a static bundle that GitHub Pages serves directly from `web/dist` |

## Local quality gate

Run this before any commit:

```bash
ruff check . && ruff format --check . && mypy src && pytest -q && (cd web && npm run build)
```

## Working in small commits

The history is organized as small steps that each add one behavior with its tests or documentation. The helper script supports that workflow without writing commits for you:

```bash
./scripts/daily_commit.sh plan
./scripts/daily_commit.sh commit
./scripts/daily_commit.sh install-reminder
./scripts/daily_commit.sh uninstall-reminder
```

A good step changes one coherent area, such as a loader, an analyzer, its tests, or a viewer panel. Avoid mixing unrelated modules or dumping a full rewrite into a single commit. When you change logic, update the tests in the same commit so intermediate checkouts stay meaningful.

## Module walkthrough

1. `schema.py` defines `EventRecord` and the canonical column list. Validators coerce epoch seconds, milliseconds, microseconds, and nanoseconds to UTC, normalize status aliases, and derive `duration_ms` from `ts_end - ts_start` when missing. `detect_drift` compares raw input columns with the canonical schema.
2. `ingest.py` reads NDJSON, JSON, CSV, and Parquet, including a directory of Neuron tables. PyTorch events map `ts` and `dur` from microseconds, pull `Input Dims`, `Input type`, `bytes`, and `copy kind` out of `args`, and link kernels to CPU ops through `External id`. Neuron tables map `start_ts`, `end_ts`, `duration_ns`, `engine`, `opcode`, `bytes`, and `framework_node_id`.
3. `dead_letter.py` appends failed rows as JSONL with source, line number, validation error, and the original record. One bad line never stops a batch.
4. `storage.py` dedupes by `(run_id, event_id)`, groups by `(run_id, event_date)`, and writes one Parquet file per partition through a temporary file and atomic rename. `register_events_view` exposes the dataset to DuckDB as a view named `events`, including an empty typed view when no files exist.
5. `queries.py` holds parameterized SQL for summary stats, quantiles, run summaries, partition skew, error breakdown, and timeline rows. `group_by` is allowlisted so identifiers cannot be injected.
6. `analyzers.py` turns query output into `Finding` objects for latency tails, partition skew, error hotspots, sync stalls, small files, and tiny row groups.
7. `roofline.py` estimates FLOPs and bytes for GEMM, conv2d, elementwise ops, and copies. It computes arithmetic intensity against a hardware ridge point and classifies each operator as memory bound or compute bound. It also flags low bandwidth copies and bursts of small transfers.
8. `flamegraph.py` builds a hierarchy from `parent_id` links or groups flat events by track, computes inclusive and exclusive durations, prunes to a node budget, and emits timeline lanes.
9. `inspect.py` exposes low level Parquet metadata: schema types, physical types, codecs, compressed sizes, null counts, and min/max statistics.
10. `diff.py` compares baseline and candidate datasets on latency, errors, rows, files, small files, and bytes, returning non-zero CLI exit codes on regressions.
11. `cli.py` ties everything together behind `ingest`, `audit`, `roofline`, `flamegraph`, `diff`, and `export-report`.

## Viewer notes

`web/src/App.tsx` fetches `report.json` relative to the page URL and renders the KPI row, flamegraph, timeline, roofline table, copy findings, latency bars, diff table, and Parquet file stats. The flamegraph uses a flat layout list computed from the focused subtree, so clicking any bar zooms with breadcrumbs. The timeline supports zoom in, zoom out, reset, and click to zoom on a single bar. Colors encode compute bound, memory bound, copy, and host activity.

## Concepts worth knowing

- Parquet row groups hold horizontal slices of rows. Column chunks carry min/max statistics and null counts that let DuckDB skip irrelevant row groups.
- Partition pruning skips whole directories when a predicate filters on `run_id` or `event_date`.
- Snappy favors CPU speed, ZSTD favors compression ratio. On the synthetic workload ZSTD was smaller at similar wall time.
- Schema drift means added, missing, renamed, or mixed type columns across batches. A canonical schema plus a dead-letter path keeps batches moving.
- Idempotency comes from deterministic dedupe and atomic replacement of one file per partition.
- Clock skew across hosts affects lead-lag stall detection. Normalize to UTC and treat large gaps as hints rather than proof.

## Limitations

- Ingest holds validated records in memory. The 1M event synthetic case used about 4.8 GB process RSS.
- Roofline numbers are shape estimates, not hardware counters. Cache reuse, fused kernels, and indirect memory accesses will differ.
- Host and device clocks are aligned best effort, especially between PyTorch CPU ops and device kernels.
- There is no auth, hosted backend, or team alerting by design.
