# Neuron Explorer and PyTorch trace notes

ParquetPulse borrows its trace mental model from AWS Neuron Explorer and PyTorch profiler exports. Both produce tabular execution records that can be stored as Parquet and queried with SQL.

## Official references

- Profile Parquet schema reference: https://awsdocs-neuron.readthedocs-hosted.com/en/latest/tools/neuron-explorer/profile-schema-reference.html
- How to analyze profile output: https://awsdocs-neuron.readthedocs-hosted.com/en/latest/tools/neuron-explorer/how-to-analyze-profile-output.html
- Getting started: https://awsdocs-neuron.readthedocs-hosted.com/en/latest/tools/neuron-explorer/get-started.html
- Device profile overview: https://awsdocs-neuron.readthedocs-hosted.com/en/latest/tools/neuron-explorer/overview-device-profiles.html
- Unified trace viewer: https://awsdocs-neuron.readthedocs-hosted.com/en/latest/tools/neuron-explorer/overview-unified-trace-viewer.html
- PyTorch profiler recipe: https://docs.pytorch.org/tutorials/recipes/recipes/profiler_recipe.md

## What Neuron Explorer writes

Neuron Explorer outputs a set of Parquet tables rather than one log file. The schema evolves by SDK release, and `neuron-explorer view --show-profile-schema` prints the exact OpenAPI schema for an installed version.

Common tables:

| Table | What it holds |
|---|---|
| `Instruction` | Device instructions with `start_ts`, `end_ts`, `duration_ns`, `engine`, `opcode`, `pc` |
| `DmaPacket` and `DmaPacketAggregated` | DMA transfers with byte counts, source and destination, engine, timestamps |
| `SemaphoreUpdate` | Synchronization events between engines |
| `CcOp` | Control core operations |
| `FrameworkNode` and `HloInstruction` | Framework and compiler level hierarchy that gives parent links |
| `Summary` | Aggregated profile metrics |

Timestamps are nanoseconds in `start_ts`, `end_ts`, and `duration_ns`. Percentage fields are stored as fractions from 0 to 1. Host and device clocks are aligned best effort, so exact overlap between host spans and device kernels is approximate.

ParquetPulse reads these tables directly, whether given one file or a directory of tables. `ingest.py` recognizes table names from the file stem (underscores are ignored), converts nanosecond timestamps to UTC, maps `engine` to `track` and `device`, maps `opcode` to `event_name`, and maps `bytes` or `coll_bytes` on `DmaPacket` to `copy_bytes` and `bytes_moved`. `framework_node_id` and `hlo_instruction_id` provide `parent_id` for flamegraph hierarchy. Summary percentage columns are ignored during normalization and reported as drift on the raw input.

## What PyTorch exports

`torch.profiler` can write Chrome trace JSON with `prof.export_chrome_trace("trace.json")`. The top-level `traceEvents` array contains timed spans with `ph`, `cat`, `name`, `ts`, `dur`, `pid`, `tid`, and `args`. `ts` and `dur` are microseconds. Useful `args` include `External id`, `Input Dims`, `Input type`, `bytes`, and `copy kind`.

ParquetPulse maps these into the same canonical schema:

- `cpu_op` and `user_annotation` go to the `cpu` or `annotation` track.
- `kernel` goes to `gpu_kernel`, and `gpu_memcpy` or `gpu_memset` go to `copy`.
- `ts` and `dur` become UTC `ts_start`, `ts_end`, and `duration_ms`.
- `External id` links a CUDA runtime or kernel event to its CPU op as `parent_id`.
- `Input Dims` and `Input type` drive FLOP and byte estimates.
- `bytes` and `copy kind` on memcpy events drive `copy_bytes` and `copy_direction` (`1` is host to device, `2` is device to host, `4` is device to device).

## Roofline classification

For each operator we estimate work from shapes:

- GEMM or matmul: `2 * M * N * K` FLOPs, input, weight, and output elements times dtype size for bytes.
- conv2d: `2 * N * C_out * H_out * W_out * C_in * K_h * K_w` FLOPs, activation and weight bytes.
- elementwise: one read, one write, and one output per element for bytes.
- copies and DMA: zero FLOPs and the packet byte count.

Arithmetic intensity equals `flops / bytes_moved`. The ridge point equals `peak_flops_tflops * 1000 / peak_bandwidth_gbs`. Intensity at or above the ridge is compute bound; below it is memory bound. These are shape based estimates, not hardware counters, so fused kernels, cache hits, and indirect accesses will differ from a real roofline plot. Hardware presets for A100, H100, L40S, and Neuron Core v2 are in `src/parquetpulse/roofline.py`.

## View mental models

Neuron Explorer's unified trace viewer pairs a timeline with tables of aggregated operators and device events. ParquetPulse follows that layout in the static viewer: a flamegraph for hierarchy and exclusive time, a per track timeline for overlap and idle gaps, a sortable roofline table for bound classification, and a copy findings list for host to device transfers. All of these views are produced by DuckDB queries over the same partitioned Parquet dataset, so the numbers agree with the CLI output.
