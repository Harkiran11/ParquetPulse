# Ongoing Commit Plan (after v0.1.0)

Use `scripts/daily_commit.sh plan` to view the next unchecked step and `scripts/daily_commit.sh commit` to create one clean commit.

- [ ] Add null-rate spike threshold to `diff.py` with `p99_pct`-style CLI override and regression tests
- [ ] Stream NDJSON ingest in fixed-size chunks to reduce peak RSS on >1M events
- [ ] Add checksum/manifest verification command (`parquetpulse verify`) for idempotency proof
- [ ] Add Cloudflare Pages `wrangler.toml` and preview deployment docs
- [ ] Add a `docs/TRADEOFFS.md` deep dive on codec choice and row-group sizing
- [ ] Publish v0.1.1 release with updated BENCHMARKS.md after streaming ingest
