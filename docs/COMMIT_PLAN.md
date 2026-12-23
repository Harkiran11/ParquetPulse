# Next steps

Use `scripts/daily_commit.sh plan` to see the next unchecked item and recent commits. The helper only guides interactive commits, it never writes commits on its own.

- [ ] Add null-rate spike threshold to `diff.py` with a CLI override and regression tests
- [ ] Stream NDJSON ingest in fixed chunks to reduce peak RSS on datasets above 1M events
- [ ] Add a `verify` command that checks manifest row counts against Parquet files
- [ ] Add Cloudflare Pages config and preview deployment notes
- [ ] Compare shape estimates against Nsight Systems or Neuron hardware counters on real workloads
- [ ] Publish v0.1.1 after streaming ingest and add matching benchmarks
