import argparse
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


def generate_events(
    *,
    run_id: str,
    count: int,
    seed: int = 42,
    error_rate: float = 0.01,
    duplicate_rate: float = 0.005,
    drift_rate: float = 0.01,
    spike_every: int = 250,
) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    base = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)
    stages = ["extract", "transform", "validate", "load"]
    hosts = ["worker-1", "worker-2", "worker-3"]
    devices = ["cpu", "cpu", "cuda:0"]

    events: list[dict[str, Any]] = []
    for i in range(count):
        stage = stages[i % len(stages)]
        ts_start = base + timedelta(milliseconds=i * 20 + rng.randint(0, 5))
        duration = rng.uniform(20, 120)
        if spike_every > 0 and i % spike_every == 0 and i > 0:
            duration = rng.uniform(1500, 4000)
        ts_end = ts_start + timedelta(milliseconds=duration)
        status = "error" if rng.random() < error_rate else "ok"
        event = {
            "run_id": run_id,
            "event_id": f"{run_id}-{i:07d}",
            "parent_id": None,
            "event_name": f"{stage}_step",
            "stage": stage,
            "status": status,
            "ts_start": ts_start.isoformat(),
            "ts_end": ts_end.isoformat(),
            "duration_ms": round(duration, 3),
            "rows_in": rng.randint(500, 2000),
            "rows_out": rng.randint(500, 2000),
            "bytes_in": rng.randint(1024, 1024 * 64),
            "bytes_out": rng.randint(1024, 1024 * 64),
            "error_code": "PIPELINE_ERROR" if status == "error" else None,
            "error_message": "synthetic failure" if status == "error" else None,
            "host": rng.choice(hosts),
            "device": rng.choice(devices),
            "source": "synthetic",
        }

        if rng.random() < drift_rate:
            event["debug_tag"] = f"drift-{rng.randint(1, 999)}"

        if i % 500 == 0 and i > 0:
            event["ts_start"] = ts_start.replace(tzinfo=None).isoformat()
            event["clock_skew_note"] = "naive_ts"

        events.append(event)

        if rng.random() < duplicate_rate:
            events.append(dict(event))

    return events


def write_ndjson(events: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event, default=str) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic ParquetPulse workload events.")
    parser.add_argument("--out", default="benchmarks/fixtures/events_100k.ndjson")
    parser.add_argument("--run-id", default="run_synth")
    parser.add_argument("--count", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    events = generate_events(run_id=args.run_id, count=args.count, seed=args.seed)
    out = Path(args.out)
    write_ndjson(events, out)
    print(f"Wrote {len(events)} events to {out}")


if __name__ == "__main__":
    main()
