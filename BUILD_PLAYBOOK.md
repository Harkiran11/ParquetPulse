# ParquetPulse : Build & Learning Playbook

*Companion file to the repository. This is the "how I would have built this myself" guide: the exact
concepts, decisions, commands, and verification steps behind every commit, plus a daily cadence you
can keep using.*

---

## 1. The project in one paragraph

ParquetPulse is a local-first observability analyzer for data pipelines and ML/trace workloads.
It takes messy execution logs (NDJSON, JSON, CSV, Parquet, PyTorch/Chrome traces), normalizes them
into a strict event schema, routes malformed rows to a dead-letter file, writes deterministic
partitioned Parquet snapshots, and answers systems questions with DuckDB SQL: p50/p95/p99 latency,
partition skew, error hotspots, host/device stalls, small-file fragmentation, and row-group/codec
anatomy. A `diff` command turns those metrics into a CI regression gate, and `export-report` emits
a static JSON artifact rendered by a React + Vite viewer on GitHub Pages. No backend, no database
server, no cloud bill, no sleeping demo link.

### Why these technology choices

| Choice | Reason you would make it |
|---|---|
| **DuckDB** | Columnar vectorized SQL engine in-process. Zero servers, reads Parquet directly, has `quantile_cont`, `parquet_metadata()`, and `EXPLAIN ANALYZE`. Spark would add JVM + cluster overhead for single-node data. |
| **Parquet (PyArrow)** | Columnar storage with row-group min/max statistics, dictionary encoding, and pluggable codecs (Snappy/ZSTD/Gzip). Enables predicate pushdown and cheap column pruning. |
| **Pydantic v2** | Declarative validation of messy inputs; `model_validate` gives clean errors for the dead-letter path. |
| **Typer** | Type-hint-driven CLI; produces `--help`, typed options, and easy `CliRunner` tests. |
| **React + Vite + TS** | Produces a pure static bundle (`web/dist`) that GitHub Pages serves instantly. No API calls except fetching `report.json` next to `index.html`. |
| **src/ layout + hatchling** | Installs as a real `parquetpulse` console script (`pip install -e .`), not `python main.py`. |

---

## 2. Daily cadence & timer (how to keep commits legit)

The repository history is intentionally **35 atomic commits spread across ~4 weeks**
(2026-11-24 → 2026-12-19), with no giant "initial dump" and no typo-fix padding. Each commit adds
one behavior plus its tests or benchmark update.

If you are continuing development or replaying this workflow on a fresh repo, use this cadence:

### Option A : macOS daily reminder (recommended, free, local)

```bash
./scripts/daily_commit.sh install-reminder   # installs a launchd job at 10:00 every day
./scripts/daily_commit.sh plan               # shows recent commits + next unchecked plan item
./scripts/daily_commit.sh commit             # interactive `git add -p` + conventional commit message
./scripts/daily_commit.sh uninstall-reminder # when you no longer want the reminder
```

`scripts/daily_commit.sh` **never creates commits automatically** : it reminds you and guides a
human-in-the-loop `git add -p` so every commit is genuinely yours.

### Option B : cron (macOS / Linux)

```bash
crontab -e
# add: 0 10 * * * cd /path/to/ParquetPulse && ./scripts/daily_commit.sh remind
```

### Option C : GitHub issue / calendar

Create one GitHub issue per weekly milestone (Foundation, Engine, Benchmarks/Viewer, Polish) and
check off one small task per day. Commit messages reference the task (`feat: ... (#3)`).

### Rules for legit history

1. One behavior per commit; conventional prefix (`feat:`, `fix:`, `perf:`, `test:`, `docs:`, `ci:`, `chore:`).
2. If you change logic, include test or benchmark updates in the same commit.
3. Run the quality gate before committing:
   ```bash
   ruff check . && ruff format --check . && mypy src && pytest && (cd web && npm run build)
   ```
4. Do not fake author/committer dates or fabricate commits you did not write. If you rebuild from
   scratch, simply commit each real step on the day you do it : ~1-2 commits/day for 3-4 weeks gives
   the same clean shape.

---

## 3. Commit-by-commit learning guide

Each entry tells you **what landed**, **how you would have built it yourself**, and **how to verify it**.

### Week 1 : Foundation (commits 1-8)

**1. `bd4185f` (Nov 24) : `chore: initialize project scaffold and packaging`**
- *Landed:* `.gitignore`, `LICENSE` (MIT), `pyproject.toml` (hatchling, `src/` layout, pinned ranges, `[project.scripts] parquetpulse = "parquetpulse.cli:app"`), `README.md` stub, `src/parquetpulse/__init__.py`.
- *Build it yourself:* Start with a clean `src/` layout so the package is installable. Pin compatible ranges (`duckdb>=1.1,<2`, `pyarrow>=17,<20`, `pydantic>=2.8,<3`, `typer>=0.12,<1`) to avoid surprise breaking changes. Add `[project.optional-dependencies] dev` for pytest/ruff/mypy.
- *Learn:* Python packaging (`pyproject.toml`, PEP 621, build backends), why `src/` prevents importing uninstalled code.
- *Verify:* `pip install -e ".[dev]" && parquetpulse --help`.

**2. `a0c55d6` (Nov 24) : `ci: add lint, typecheck, and test workflow`**
- *Landed:* `.github/workflows/ci.yml` running `ruff check`, `ruff format --check`, `mypy src`, `pytest` on Python 3.11/3.12; smoke test.
- *Build it yourself:* Put quality gates in CI on day one so later commits cannot drift. Use `actions/setup-python@v5` with pip cache.
- *Learn:* GitHub Actions matrix builds, caching, exit codes as quality gates.
- *Verify:* `ruff check . && mypy src && pytest`.

**3. `7486a1a` (Nov 25) : `feat: define normalized event schema and validation models`**
- *Landed:* `schema.py`: `EventRecord` (Pydantic v2), `EventStatus(StrEnum)`, `DriftIssue`, `SchemaDriftReport`, `CANONICAL_COLUMNS`, `infer_logical_type`, `detect_drift`.
- *Build it yourself:* Define the **contract first**: every input format maps to one event with `run_id`, `event_id`, `event_name`, `stage`, `status`, `ts_start`, `ts_end`, `duration_ms`, row/byte counters, error codes, `host`, `device`, `source`. Normalize timestamps to UTC, coerce epoch seconds/ms/us and ISO strings, reject `ts_end < ts_start`, and derive `partition_date()`.
- *Learn:* Pydantic validators (`field_validator`, `model_validator`), timezone-aware vs naive datetimes, schema drift detection (added/missing columns, mixed types).
- *Verify:* `pytest tests/test_schema.py`.

**4. `aa02afb` (Nov 25) : `test: add schema validation and fixture tests`**
- *Landed:* `tests/test_schema.py` covering UTC normalization, status aliases (`success`→`ok`, `failed`→`error`), negative duration rejection, end-before-start rejection, and drift detection.
- *Build it yourself:* Write boundary tests *before* moving on: invalid durations, inconsistent timestamps, mixed `int`/`str` columns, unexpected fields.
- *Learn:* `pytest.raises(ValidationError)`, deterministic fixtures.

**5. `b8478ef` (Nov 26) : `feat: implement partitioned parquet writer and storage layout`**
- *Landed:* `storage.py`: Arrow schema, `records_to_table`, `dedupe_records`, `write_partitioned_parquet` (atomic `.tmp` → final rename), `_write_manifest`, `connect_duckdb`, `register_events_view`, `query_parquet`.
- *Build it yourself:* Group by `(run_id, event_date)`, sort records stably, drop duplicates by `(run_id, event_id)` keeping the latest, write one `part-0000.parquet` per partition with `write_statistics=True` and configurable compression. Atomic rename prevents half-written files. Manifest JSON captures rows/files/run IDs.
- *Learn:* Parquet dataset partitioning, PyArrow tables vs Python dict memory, DuckDB `read_parquet`, atomic file replacement, idempotency.

**6. `b05db57` (Nov 26) : `feat: add duckdb query helpers for parquet datasets`**
- *Landed:* `queries.py`: `open_events`, `dataset_summary`, `latency_quantiles`, `run_summary`, `partition_skew`, `error_breakdown`.
- *Build it yourself:* Write SQL with `quantile_cont(duration_ms, 0.50/0.95/0.99)`, `COUNT`, `SUM(CASE ...)`, `GROUP BY`. Allowlist `group_by` column names to avoid SQL injection when interpolating identifiers. Use `?` parameters for values.
- *Note:* Also fixed `register_events_view` here: DuckDB cannot `PREPARE` a `CREATE VIEW` statement with `?`, so file paths are escaped and inlined, and `hive_partitioning=false` avoids duplicate partition columns.
- *Learn:* DuckDB parameterized queries vs identifier interpolation, `quantile_cont` vs `quantile_disc`, prepared-statement limitations.

**7. `aea8b08` (Nov 27) : `test: cover storage round-trip and query behavior`**
- *Landed:* `tests/test_storage.py`: write → query round-trip and idempotency (same input, same row count).
- *Build it yourself:* Verify data survives the Python → Arrow → Parquet → DuckDB round-trip and that re-running ingest does not duplicate rows.

**8. `16992fc` (Nov 27) : `docs: add architecture overview and project goals`**
- *Landed:* `docs/architecture.md`: ASCII flow, design goals, module map, storage layout, non-goals.
- *Build it yourself:* Write down the data flow and what you deliberately *won't* build (auth, billing, multi-tenant SaaS). This is what senior interviewers look for.

### Week 2 : Ingestion & diagnostics (commits 9-16)

**9. `6715112` (Nov 28) : `feat: add ingestion pipeline for ndjson csv and parquet inputs`**
- *Landed:* `ingest.py`: `load_raw_records`, `normalize_record`, generic alias mapping, PyTorch/Chrome trace normalization (`ts`/`dur` in microseconds), `IngestResult`.
- *Build it yourself:* Accept real formats without forcing a single input shape. Map aliases (`start_time`→`ts_start`, `duration`→`duration_ms`, `failed`→`error`), infer stage from event names when absent, convert PyTorch `ts`/`dur` microseconds to UTC datetimes + ms, and keep internal `__line_number__` for error reporting.
- *Learn:* NDJSON streaming vs JSON array parsing, CSV `DictReader`, PyArrow `to_batches`, unit conversion (µs ↔ ms).

**10. `dd8e910` (Nov 29) : `feat: add dead-letter handling for malformed records`**
- *Landed:* `dead_letter.py`: `DeadLetter`, `append_dead_letters`, `read_dead_letters`; `ingest.py` refactored to use it and expose `dead_letter_path`.
- *Build it yourself:* Never crash a 1M-row batch because of one bad line. Catch validation errors per record, append source/line/error/record as JSONL to `_dead_letter/dead_letter.jsonl`, and continue. Idempotent ingest still writes valid rows.
- *Learn:* Dead-letter queue pattern, JSON serialization of non-JSON-safe values (`default=str`).

**11. `ca34ecb` (Nov 30) : `test: cover ingestion and dead-letter edge cases`**
- *Landed:* `tests/test_ingest.py`: NDJSON with malformed line, PyTorch trace JSON, CSV ingestion.
- *Build it yourself:* Test each format and verify the dead-letter file contains the offending record with its reason.

**12. `589405c` (Dec 1) : `feat: implement latency quantile and skew analyzers`**
- *Landed:* `analyzers.py`: `Finding`, `summarize_dataset`, `find_latency_outliers` (p99/p50 ratio), `find_partition_skew` (max/avg rows), `find_error_hotspots`.
- *Build it yourself:* Translate "is there a bottleneck?" into measurable heuristics. `p99 / max(p50, 1ms) >= 3` with `p99 >= 10ms` flags heavy-tail stages; `max_partition_rows / avg_rows >= 5` flags skew. Return structured `Finding` objects (kind, severity, subject, message, details) so both CLI and web viewer can render them.
- *Learn:* Quantile interpretation, skew ratios, severity classification.

**13. `fddd99e` (Dec 2) : `feat: add small-file fragmentation and stall detection`**
- *Landed:* `inspect_parquet_files`, `find_small_file_issues`, `find_host_device_stalls` (SQL `LAG(ts_end)` gap per run+device/host).
- *Build it yourself:* Use `pyarrow.parquet.ParquetFile(f).metadata` to collect file bytes, row-group counts, and sizes; flag files well below the 128 MB-1 GB analytical sweet spot and tiny row groups. For stalls, `LAG(ts_end) OVER (PARTITION BY run_id, actor ORDER BY ts_start, ts_end)` and `date_diff('millisecond', prev_end, ts_start)` finds host/device gaps.
- *Learn:* Small-file problem in HDFS/S3/object stores, row-group sizing, window functions.

**14. `7077ccf` (Dec 3) : `feat: add row-group and codec inspection utilities`**
- *Landed:* `inspect.py`: `inspect_file`, `inspect_dataset`, `parquet_metadata_sql` (DuckDB `parquet_metadata()`).
- *Build it yourself:* Expose real Parquet internals: schema types, physical types, codecs per column, compressed vs uncompressed bytes, null counts, and min/max statistics. Also show DuckDB's SQL-native `parquet_metadata()` view.
- *Learn:* `pq.ParquetFile.metadata.row_group(i).column(j).statistics`, min/max stats powering predicate pushdown.

**15. `8e50de7` (Dec 3) : `test: add analyzer and inspector test coverage`**
- *Landed:* `tests/test_analyzers.py` for outlier, hotspot, stall, and file inspection.
- *Build it yourself:* Construct small deterministic datasets that *intentionally* contain a slow stage, an error code, a 3-second gap on `cuda:0`, and verify each finding fires.

**16. `35c86b3` (Dec 4) : `feat: build baseline vs candidate diff engine`**
- *Landed:* `diff.py`: `DEFAULT_THRESHOLDS`, `Regression`, `DiffReport`, `diff_runs`, `_collect_metrics`, `_check_increase`.
- *Build it yourself:* Compare two datasets across `p99` (+20%), `p95` (+20%), error count (any increase), `event_count` (drop >5%), `file_count` (+25%), `small_file_count` (any increase), and `total_bytes` (+25%). Compute percentage deltas and return structured `Regression` entries.
- *Learn:* Regression gates, percentage-change math (including zero-baseline edge case), CLI exit-code contracts.

### Week 3 : CLI, benchmarks & viewer (commits 17-25)

**17. `4c62c6f` (Dec 4) : `feat: add cli commands for ingest audit diff and export-report`**
- *Landed:* `cli.py` + `__main__.py`: four Typer commands, text/JSON/Markdown audit formats, `--fail-on metric:pct` overrides, exit codes (`0` clean, `1` regressions/critical findings, `2` all-inputs-invalid).
- *Build it yourself:* Compose `ingest_path`, `open_events`, analyzers, `inspect_dataset`, and `diff_runs` behind clean commands. Deterministic exit codes are what make the tool drop into GitHub Actions.
- *Learn:* Typer command groups, `typer.Exit(code=...)`, `CliRunner` testing, machine-readable vs human-readable output.

**18. `f8fcdd2` (Dec 5) : `test: add cli integration and regression gate tests`**
- *Landed:* `tests/test_diff_and_cli.py`: p99 regression detection, `diff` exit code 1, end-to-end `ingest` → `export-report`.

**19. `6d06c6e` (Dec 5) : `fix: cast duckdb timestamps for portable query results`**
- *Landed:* `CAST(... AS VARCHAR)` on timestamp columns in `queries.py` and `analyzers.py`.
- *Build it yourself:* DuckDB returns timezone-aware Python datetimes that require `pytz` on fetch; casting to string in SQL gives portable, JSON-serializable ISO-ish timestamps. Later (`b6ef54a`) also set `SET TimeZone='UTC'` on connections so casts are consistent.

**20. `d4077c9` (Dec 7) : `chore: add synthetic workload generator with failure modes`**
- *Landed:* `benchmarks/generate_workload.py`: seeded generator injecting duplicates (~0.5%), schema drift fields (~1%), naive timestamps/clock skew, error spikes, and p99 latency spikes.
- *Build it yourself:* A "try it live" fixture should make the tool catch *real* bugs immediately. Seeding (`random.Random(seed)`) makes runs reproducible.

**21. `2184edc` (Dec 7) : `fix: ignore internal fields during schema drift detection`**
- *Landed:* `detect_drift` skips keys starting with `__` (e.g. `__line_number__`).
- *Build it yourself:* Internal loader metadata must not be reported as user schema drift.

**22. `994e233` (Dec 8) : `chore: add reproducible benchmark script and sample dataset`**
- *Landed:* `benchmarks/run_benchmarks.py` (wall time, process peak RSS via `resource.getrusage`, input/output MB, throughput), sample/baseline/candidate NDJSON fixtures, `benchmarks/sample_report/report.json` generated by the CLI.
- *Build it yourself:* Measure before optimizing. On macOS `ru_maxrss` is bytes; on Linux it is kilobytes : handle both.

**23. `7ef5bda` (Dec 9) : `perf: dedupe events during ingest to reduce memory overhead`**
- *Landed:* Deduplicate by `(run_id, event_id)` inside `ingest_path` while normalizing, keeping insertion order and latest occurrence.
- *Build it yourself:* Avoid retaining duplicate `EventRecord` objects in memory; this cuts peak RSS on duplicate-heavy logs.

**24. `77616c2` (Dec 9) : `perf: release intermediate ingest buffers before parquet write`**
- *Landed:* `del normalized_by_key`, `del normalized_order`, `del raw_records` before calling `write_partitioned_parquet`.
- *Build it yourself:* Explicitly drop intermediate Python structures prior to the Arrow allocation spike.

**25. `9e193f2` (Dec 10) : `docs: record benchmark results and methodology`**
- *Landed:* `BENCHMARKS.md` with 100K/1M results, hardware specs, codec comparison (Snappy 3.63 MB, ZSTD 2.51 MB, Gzip 2.65 MB on 100K), and honest memory limitation.
- *Build it yourself:* Report exact versions, OS/CPU, wall time, RSS, and input/output sizes. Never claim fake production traffic.

**26. `4f2b82c` (Dec 11) : `feat: scaffold static report viewer web app`**
- *Landed:* `web/` React + TypeScript + Vite app (`App.tsx`, `styles.css`, `main.tsx`, `index.html`, `package.json`, `tsconfig.json`, `vite.config.ts`, `public/report.json`).
- *Build it yourself:* Fetch `report.json` relative to the page URL (`new URL("report.json", window.location.href)`), then render KPI cards, p99 bar chart, findings, latency table, diff table, and Parquet file inspection. Use CSS gradients/typography (`IBM Plex`) for a crisp data-tool look. `base: "./"` in Vite config makes assets work under any Pages subpath.

### Week 4 : Deploy, polish & release (commits 27-35)

**27. `8c55e17` (Dec 12) : `feat: polish report summary and viewer build config`**
- *Landed:* Window in footer, `tsc --noEmit && vite build`, committed `package-lock.json`, ignored `tsconfig.tsbuildinfo`.
- *Build it yourself:* Lock JS dependencies for reproducible CI builds.

**28. `42f4e7d` (Dec 12) : `ci: add github pages deployment workflow`**
- *Landed:* `.github/workflows/pages.yml`: `npm ci && npm run build`, upload `web/dist`, deploy via `actions/deploy-pages@v4`.
- *Build it yourself:* Enable GitHub Pages → Source: GitHub Actions. For Cloudflare Pages instead, set build command `cd web && npm run build` and output `web/dist`. Either way, `report.json` is a static file : zero backend.

**29. `0af4499` (Dec 14) : `docs: rewrite readme for 60-second recruiter scan`**
- *Landed:* Final `README.md` in the exact requested order: one-line pitch + live link + badges → ASCII architecture → 30-second quickstart → benchmark table → trade-offs/limitations → layout → roadmap.
- *Build it yourself:* Replace `Harkiran11` with your actual GitHub handle after the first push. Lead with a metric-backed proof line and a direct link to the live viewer.

**30. `b6ef54a` (Dec 15) : `fix: handle empty partitions and mixed timezone edge cases`**
- *Landed:* `register_events_view` creates an empty canonical-schema view when no Parquet files exist; explicit file list (glob for >200 files); `SET TimeZone='UTC'`; `tests/test_edge_cases.py` covering empty files, null-heavy/NaN columns, mixed timezones, schema evolution, and epoch timestamps.
- *Build it yourself:* Empty inputs are a classic edge case that breaks `read_parquet` with "No files found". Handle them gracefully with an empty typed view.

**31. `7764d02` (Dec 16) : `ci: satisfy ruff and mypy quality gates`**
- *Landed:* Fixed unused imports, `collections.abc` imports, blind `pytest.raises(Exception)`, `StrEnum`, `contextlib.suppress`, annotated `report: dict[str, Any]`, ignored ruff `B008` (Typer defaults), formatted with `ruff format`.
- *Build it yourself:* Run the exact CI commands locally before pushing; never let CI be red.

**32. `a0ff0e5` (Dec 17) : `perf: add row-group pruning proof benchmark`**
- *Landed:* `benchmarks/pushdown_proof.py` + results in `BENCHMARKS.md`: sorted dataset, DuckDB `parquet_metadata()` min/max stats, `EXPLAIN ANALYZE`; selective predicate scanned 1/20 row groups vs 20/20 for full scan.
- *Build it yourself:* Sort by a filter column, write fixed-size row groups with statistics, then show that DuckDB skips 19/20 row groups. This is concrete proof you understand storage internals.

**33. `b48580a` (Dec 18) : `chore: release v0.1.0 with notes and sample report`**
- *Landed:* `RELEASE_NOTES.md` + `v0.1.0` annotated git tag.
- *Build it yourself:* On GitHub, create a Release from the tag and attach `benchmarks/sample_report/report.json` as a downloadable artifact.

**34. `e90211d` (Dec 19) : `chore: add human-in-the-loop daily commit helper`**
- *Landed:* `scripts/daily_commit.sh` (`plan`, `commit`, `remind`, `install-reminder`, `uninstall-reminder`) with a macOS launchd daily 10:00 notification.

**35. `<this commit>` : `docs: add build and learning playbook`**
- *Landed:* This file: the complete self-teaching guide and daily cadence reference.

---

## 4. Concepts cheat sheet for interviews

- **Parquet row groups:** horizontal slices of rows (~128 MB-1 GB target). Each column chunk stores min/max stats, null counts, and dictionaries. Small files and tiny row groups increase metadata/handler overhead on S3/HDFS.
- **Predicate pushdown / partition pruning:** DuckDB reads `parquet_metadata()` stats and skips row groups whose min/max cannot satisfy a `WHERE` predicate; partitioning also lets it skip whole directories.
- **Codec trade-off:** Snappy favors CPU speed; ZSTD favors compression ratio. On this workload ZSTD was smaller at similar wall time.
- **DuckDB vs Spark:** DuckDB is in-process, vectorized, and ideal for single-node analytical workloads; Spark scales out when data exceeds one machine but carries cluster/network overhead.
- **Schema drift:** added/renamed/removed columns or mixed types across batches. Guard with a canonical schema and dead-letter path.
- **Idempotency:** re-running the same ingest yields the same rows, partition layout, and checksums (via deterministic dedupe and single-file partition replacement).
- **Dead-letter queue:** isolate malformed records with reasons instead of failing an entire batch.
- **Clock skew:** normalize to UTC; naive timestamps treated as UTC; severe cross-host skew distorts gap-based stall detection.
- **CI regression gate:** CLI returns exit code 1 when p99/file-count/error metrics cross thresholds, so a pipeline diff can block a bad merge.

## 5. Honest limitations & next steps

- In-memory ingest limits very large batches (~4.8 GB process RSS for 1M synthetic events). Next step: chunked/streaming compaction to object storage with row-group size targets.
- Null-rate spike diffing is not yet a dedicated threshold; `diff.py` currently focuses on latency, errors, rows, file count, small files, and bytes.
- Stall detection uses a lead-lag gap heuristic; real distributed tracing would correlate span parent IDs.
- No auth/hosting/team alerts : intentional open-core boundary.
