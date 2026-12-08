import argparse
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

from parquetpulse import __version__


def _rss_mb() -> float:

    import resource

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return rss / (1024 * 1024)
    return rss / 1024


def _dir_size_mb(path: Path) -> float:
    total = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return total / (1024 * 1024)


def run_case(input_path: Path, out_dir: Path, label: str) -> dict[str, object]:
    from parquetpulse.ingest import ingest_path

    if out_dir.exists():
        for p in sorted(out_dir.rglob("*"), reverse=True):
            if p.is_file():
                p.unlink()
            elif p.is_dir():
                try:
                    p.rmdir()
                except OSError:
                    pass

    t0 = time.perf_counter()
    rss_before = _rss_mb()
    result = ingest_path(input_path, out_dir)
    elapsed = time.perf_counter() - t0
    rss_after = _rss_mb()

    return {
        "label": label,
        "input_mb": round(input_path.stat().st_size / (1024 * 1024), 3),
        "output_mb": round(_dir_size_mb(out_dir), 3),
        "records_read": result.records_read,
        "records_written": result.records_written,
        "dead_letters": len(result.dead_letters),
        "wall_seconds": round(elapsed, 3),
        "peak_rss_mb_process": round(max(rss_before, rss_after), 2),
        "rows_per_second": round(result.records_read / elapsed) if elapsed > 0 else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run reproducible ParquetPulse benchmarks.")
    parser.add_argument("--fixtures-dir", default="benchmarks/fixtures")
    parser.add_argument("--out-dir", default="benchmarks/results")
    parser.add_argument("--json-out", default="benchmarks/results/benchmark_results.json")
    args = parser.parse_args()

    fixtures_dir = Path(args.fixtures_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    cases = [
        ("100k", fixtures_dir / "events_100k.ndjson"),
        ("1m", fixtures_dir / "events_1m.ndjson"),
        ("5m", fixtures_dir / "events_5m.ndjson"),
    ]

    results = []
    for label, input_path in cases:
        if not input_path.exists():
            print(f"skip {label}: {input_path} not found (generate it first)")
            continue
        print(f"running {label}...")
        case_out = out_dir / label
        case_out.mkdir(parents=True, exist_ok=True)
        results.append(run_case(input_path, case_out, label))

    meta = {
        "parquetpulse_version": __version__,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cases": results,
    }

    json_out = Path(args.json_out)
    json_out.parent.mkdir(parents=True, exist_ok=True)
    json_out.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
