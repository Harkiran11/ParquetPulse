from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq


def inspect_file(path: str | Path) -> dict[str, Any]:
    """Return low-level Parquet metadata for a single file."""
    file_path = Path(path)
    pf = pq.ParquetFile(file_path)
    md = pf.metadata
    schema = pf.schema_arrow

    row_groups: list[dict[str, Any]] = []
    for i in range(md.num_row_groups):
        rg = md.row_group(i)
        columns: list[dict[str, Any]] = []
        for j in range(rg.num_columns):
            col = rg.column(j)
            stats = col.statistics
            columns.append(
                {
                    "name": col.path_in_schema,
                    "physical_type": str(col.physical_type),
                    "codec": str(col.compression),
                    "total_compressed_bytes": int(col.total_compressed_size),
                    "total_uncompressed_bytes": int(col.total_uncompressed_size),
                    "null_count": None if stats is None else stats.null_count,
                    "min": None
                    if stats is None or not stats.has_min_max
                    else _safe_scalar(stats.min),
                    "max": None
                    if stats is None or not stats.has_min_max
                    else _safe_scalar(stats.max),
                }
            )
        row_groups.append(
            {
                "index": i,
                "num_rows": int(rg.num_rows),
                "total_byte_size": int(rg.total_byte_size),
                "total_mb": round(rg.total_byte_size / (1024 * 1024), 4),
                "columns": columns,
            }
        )

    codecs = sorted({c["codec"] for rg in row_groups for c in rg["columns"]})
    return {
        "path": str(file_path),
        "size_bytes": file_path.stat().st_size,
        "size_mb": round(file_path.stat().st_size / (1024 * 1024), 4),
        "rows": int(md.num_rows),
        "row_groups": int(md.num_row_groups),
        "created_by": md.created_by,
        "format_version": md.format_version,
        "schema": [{"name": field.name, "type": str(field.type)} for field in schema],
        "codecs": codecs,
        "row_group_details": row_groups,
    }


def inspect_dataset(path: str | Path) -> dict[str, Any]:
    root = Path(path)
    files = sorted(root.rglob("*.parquet")) if root.is_dir() else [root]
    reports = [inspect_file(f) for f in files]
    return {
        "path": str(root),
        "file_count": len(reports),
        "total_rows": sum(r["rows"] for r in reports),
        "total_size_bytes": sum(r["size_bytes"] for r in reports),
        "total_size_mb": round(sum(r["size_bytes"] for r in reports) / (1024 * 1024), 4),
        "codecs": sorted({codec for r in reports for codec in r["codecs"]}),
        "files": reports,
    }


def parquet_metadata_sql(path: str | Path) -> list[dict[str, Any]]:
    """Use DuckDB's parquet_metadata() for a SQL-native metadata view."""
    con = duckdb.connect(database=":memory:")
    try:
        rows = con.execute(
            """
            SELECT * FROM parquet_metadata(?)
            """,
            [str(path)],
        ).fetchall()
        cols = [d[0] for d in con.description]
        return [dict(zip(cols, row, strict=True)) for row in rows]
    finally:
        con.close()


def _safe_scalar(value: Any) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)
