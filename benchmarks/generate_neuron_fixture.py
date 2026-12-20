from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BASE_NS = 1_795_178_400_000_000_000


def _ts(offset_ns: int) -> int:
    return BASE_NS + offset_ns


def write_fixture(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    instruction = pa.table(
        {
            "start_ts": pa.array(
                [_ts(0), _ts(2_000_000), _ts(3_200_000), _ts(3_800_000)], type=pa.int64()
            ),
            "end_ts": pa.array(
                [_ts(2_000_000), _ts(3_200_000), _ts(3_800_000), _ts(4_100_000)], type=pa.int64()
            ),
            "duration_ns": pa.array([2_000_000, 1_200_000, 600_000, 300_000], type=pa.int64()),
            "engine": pa.array(["engine_0", "engine_1", "engine_0", "engine_1"]),
            "opcode": pa.array(["MATMUL_F16", "MATMUL_F16", "VECTOR_ADD", "RELU"]),
            "pc": pa.array([1024, 1536, 2048, 2560], type=pa.int64()),
            "flops": pa.array(
                [2_147_483_648.0, 536_870_912.0, 16_384.0, 16_384.0], type=pa.float64()
            ),
            "bytes_moved": pa.array([6_291_456, 3_145_728, 393_216, 393_216], type=pa.int64()),
            "framework_node_id": pa.array([100, 101, 102, 103], type=pa.int64()),
        }
    )
    pq.write_table(instruction, out_dir / "Instruction.parquet", compression="zstd")

    dma = pa.table(
        {
            "start_ts": pa.array(
                [
                    _ts(100_000),
                    _ts(1_000_000),
                    _ts(4_500_000),
                    _ts(5_000_000),
                    _ts(5_200_000),
                    _ts(5_400_000),
                    _ts(5_600_000),
                    _ts(5_800_000),
                ],
                type=pa.int64(),
            ),
            "end_ts": pa.array(
                [
                    _ts(1_000_000),
                    _ts(4_500_000),
                    _ts(5_000_000),
                    _ts(5_050_000),
                    _ts(5_250_000),
                    _ts(5_450_000),
                    _ts(5_650_000),
                    _ts(5_850_000),
                ],
                type=pa.int64(),
            ),
            "duration_ns": pa.array(
                [900_000, 3_500_000, 500_000, 50_000, 50_000, 50_000, 50_000, 50_000],
                type=pa.int64(),
            ),
            "engine": pa.array(["dma_0"] * 8),
            "opcode": pa.array(
                [
                    "DMA_H2D",
                    "DMA_H2D",
                    "DMA_D2H",
                    "DMA_H2D",
                    "DMA_H2D",
                    "DMA_H2D",
                    "DMA_H2D",
                    "DMA_H2D",
                ]
            ),
            "dma_type": pa.array(["H2D", "H2D", "D2H", "H2D", "H2D", "H2D", "H2D", "H2D"]),
            "src": pa.array(["host", "host", "device", "host", "host", "host", "host", "host"]),
            "dst": pa.array(
                ["device", "device", "host", "device", "device", "device", "device", "device"]
            ),
            "bytes": pa.array(
                [2_097_152, 8_388_608, 1_048_576, 65_536, 65_536, 65_536, 65_536, 65_536],
                type=pa.int64(),
            ),
            "dma_id": pa.array(list(range(1, 9)), type=pa.int64()),
            "framework_node_id": pa.array(
                [100, 100, 103, 101, 101, 101, 102, 102], type=pa.int64()
            ),
        }
    )
    pq.write_table(dma, out_dir / "DmaPacket.parquet", compression="zstd")

    cc_op = pa.table(
        {
            "start_ts": pa.array([_ts(4_200_000), _ts(4_300_000)], type=pa.int64()),
            "end_ts": pa.array([_ts(4_300_000), _ts(4_400_000)], type=pa.int64()),
            "duration_ns": pa.array([100_000, 100_000], type=pa.int64()),
            "engine": pa.array(["cc_0", "cc_0"]),
            "opcode": pa.array(["WAIT_DMA", "SIGNAL_SEMAPHORE"]),
            "cc_op_id": pa.array([1, 2], type=pa.int64()),
            "flops": pa.array([0.0, 0.0], type=pa.float64()),
            "bytes_moved": pa.array([0, 0], type=pa.int64()),
        }
    )
    pq.write_table(cc_op, out_dir / "CcOp.parquet", compression="zstd")

    summary = pa.table(
        {
            "start_ts": pa.array([_ts(0)], type=pa.int64()),
            "end_ts": pa.array([_ts(6_000_000)], type=pa.int64()),
            "duration_ns": pa.array([6_000_000], type=pa.int64()),
            "engine": pa.array(["system"]),
            "opcode": pa.array(["PROFILE_SUMMARY"]),
            "total_flops_percent": pa.array([0.84], type=pa.float64()),
            "total_duration_percent": pa.array([0.96], type=pa.float64()),
        }
    )
    pq.write_table(summary, out_dir / "Summary.parquet", compression="zstd")


if __name__ == "__main__":
    write_fixture(Path(__file__).parent / "fixtures" / "neuron_profile")
