from pathlib import Path

import pytest

from parquetpulse.ingest import ingest_path
from parquetpulse.queries import open_events
from parquetpulse.roofline import (
    classify_bound,
    estimate_op_work,
    find_copy_inefficiencies,
    preset_spec,
    roofline_table,
)
from parquetpulse.schema import EventRecord
from parquetpulse.storage import write_partitioned_parquet

FIXTURES = Path(__file__).resolve().parents[1] / "benchmarks" / "fixtures"


def test_classify_bound_and_presets() -> None:
    intensity, ridge, bound = classify_bound(2.147e9, 6_291_456, 312.0, 2039.0)
    assert intensity > ridge
    assert bound == "compute"

    intensity, ridge, bound = classify_bound(16384.0, 393_216, 312.0, 2039.0)
    assert intensity < ridge
    assert bound == "memory"

    assert preset_spec("neuron_core_v2") == (88.0, 340.0)
    with pytest.raises(ValueError):
        preset_spec("unknown_device")


def test_estimate_op_work_shapes_and_copies() -> None:
    flops, bytes_moved, category = estimate_op_work(
        "aten::mm", {"Input Dims": [[1024, 1024], [1024, 1024]], "Input type": ["torch.float16"]}
    )
    assert category == "gemm"
    assert flops == 2 * 1024 * 1024 * 1024
    assert bytes_moved == 3 * 1024 * 1024 * 2

    flops, bytes_moved, category = estimate_op_work(
        "aten::conv2d",
        {"Input Dims": [[1, 3, 32, 32], [8, 3, 3, 3]], "Input type": ["torch.float32"]},
    )
    assert category == "conv"
    assert flops is not None and flops > 0
    assert bytes_moved is not None and bytes_moved > 0

    flops, bytes_moved, category = estimate_op_work("Memcpy HtoD", {"bytes": 65536})
    assert (flops, bytes_moved, category) == (0.0, 65536, "copy")


def test_pytorch_trace_roofline_and_copy_findings(tmp_path: Path) -> None:
    out = tmp_path / "dataset"
    result = ingest_path(FIXTURES / "pytorch_trace.json", out, run_id="pt_trace")
    assert result.dead_letters == []
    assert result.records_written == 13

    con = open_events(out)
    try:
        rows = roofline_table(con, peak_flops_tflops=312.0, peak_bandwidth_gbs=2039.0)
        by_name = {row.event_name: row for row in rows}
        assert by_name["ampere_gemm_f16"].bound == "compute"
        assert by_name["vectorized_relu"].bound == "memory"
        assert by_name["Memcpy HtoD"].bytes_moved > 0
        assert by_name["Memcpy HtoD"].bound == "memory"

        findings = find_copy_inefficiencies(con)
        kinds = {f.kind for f in findings}
        assert "low_copy_bandwidth" in kinds
        assert "small_copies" in kinds
    finally:
        con.close()


def test_neuron_parquet_tables_roofline(tmp_path: Path) -> None:
    out = tmp_path / "dataset"
    result = ingest_path(FIXTURES / "neuron_profile", out, run_id="neuron_run")
    assert result.dead_letters == []
    assert result.records_written == 15

    con = open_events(out)
    try:
        rows = roofline_table(con, peak_flops_tflops=88.0, peak_bandwidth_gbs=340.0)
        by_name = {row.event_name: row for row in rows}
        assert by_name["MATMUL_F16"].bound == "compute"
        assert by_name["DMA_H2D"].bytes_moved > 0
        assert by_name["DMA_H2D"].bound == "memory"
        findings = find_copy_inefficiencies(con)
        assert any(f.kind == "low_copy_bandwidth" for f in findings)
    finally:
        con.close()


def test_roofline_empty_dataset(tmp_path: Path) -> None:
    records = [
        EventRecord(
            run_id="r",
            event_id="e1",
            event_name="step",
            ts_start="2026-11-20T10:00:00Z",
            duration_ms=10,
        )
    ]
    write_partitioned_parquet(records, tmp_path / "out")
    con = open_events(tmp_path / "out")
    try:
        assert roofline_table(con) == []
        assert find_copy_inefficiencies(con) == []
    finally:
        con.close()
