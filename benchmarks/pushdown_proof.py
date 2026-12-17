import argparse
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def build_sorted_dataset(out_path: Path, *, rows: int = 200_000, batch_rows: int = 10_000) -> None:
    """Write a dataset sorted by duration_ms so row-group min/max stats are tight."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    writer: pq.ParquetWriter | None = None
    for start in range(0, rows, batch_rows):
        n = min(batch_rows, rows - start)
        durations = [float(start + i) for i in range(n)]
        run_ids = [f"run_{idx // 50_000}" for idx in range(start, start + n)]
        batch = pa.table(
            {
                "run_id": pa.array(run_ids, type=pa.string()),
                "event_id": pa.array([f"e-{i}" for i in range(start, start + n)], type=pa.string()),
                "event_name": pa.array(["stage"] * n, type=pa.string()),
                "duration_ms": pa.array(durations, type=pa.float64()),
                "rows_out": pa.array([100] * n, type=pa.int64()),
            }
        )
        if writer is None:
            writer = pq.ParquetWriter(
                out_path, batch.schema, compression="snappy", write_statistics=True
            )
        writer.write_table(batch)
    if writer is not None:
        writer.close()


def measure_pushdown(path: Path, *, predicate: str) -> dict[str, object]:
    con = duckdb.connect(database=":memory:")
    try:
        sql = f"SELECT COUNT(*), SUM(rows_out) FROM read_parquet('{path}') WHERE {predicate}"

        con.execute(sql).fetchall()

        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        wall = time.perf_counter() - t0

        explain = con.execute(f"EXPLAIN ANALYZE {sql}").fetchall()[0][1]
        meta = con.execute(
            """
            SELECT row_group_id, path_in_schema, stats_min, stats_max
            FROM parquet_metadata(?)
            WHERE path_in_schema = 'duration_ms'
            ORDER BY row_group_id
            """,
            [str(path)],
        ).fetchall()
    finally:
        con.close()

    low, high = _predicate_bounds(predicate)
    scanned = 0
    skipped = 0
    per_rg: dict[int, dict[str, float]] = {}
    for rg_id, _col, min_val, max_val in meta:
        per_rg[int(rg_id)] = {"min": float(min_val), "max": float(max_val)}
        if low is None or high is None:
            scanned += 1
            continue
        if float(max_val) >= low and float(min_val) <= high:
            scanned += 1
        else:
            skipped += 1

    return {
        "predicate": predicate,
        "result": rows,
        "wall_ms": round(wall * 1000, 3),
        "row_groups_total": len(per_rg),
        "row_groups_scanned_estimate": scanned,
        "row_groups_skipped_estimate": skipped,
        "explain_analyze_excerpt": "\n".join(str(explain).splitlines()[:12]),
    }


def _predicate_bounds(predicate: str) -> tuple[float | None, float | None]:

    import re

    low: float | None = None
    high: float | None = None
    ge = re.search(r"duration_ms\s*>=\s*([0-9.]+)", predicate)
    gt = re.search(r"duration_ms\s*>\s*([0-9.]+)", predicate)
    le = re.search(r"duration_ms\s*<=\s*([0-9.]+)", predicate)
    lt = re.search(r"duration_ms\s*<\s*([0-9.]+)", predicate)
    if ge:
        low = float(ge.group(1))
    elif gt:
        low = float(gt.group(1)) + 0.001
    if le:
        high = float(le.group(1))
    elif lt:
        high = float(lt.group(1)) - 0.001
    return low, high


def main() -> None:
    parser = argparse.ArgumentParser(description="Demonstrate row-group min/max pruning in DuckDB.")
    parser.add_argument("--path", default="benchmarks/results/pushdown_sorted.parquet")
    parser.add_argument("--rows", type=int, default=200_000)
    args = parser.parse_args()

    path = Path(args.path)
    if not path.exists():
        build_sorted_dataset(path, rows=args.rows)
        print(f"Wrote sorted dataset: {path}")

    selective = measure_pushdown(path, predicate="duration_ms >= 120000 AND duration_ms < 120100")
    full = measure_pushdown(path, predicate="duration_ms >= 0")
    print("\nSelective predicate (min/max pruning):")
    for k, v in selective.items():
        print(f"  {k}: {v}")
    print("\nFull scan:")
    for k, v in full.items():
        print(f"  {k}: {v}")


if __name__ == "__main__":
    main()
