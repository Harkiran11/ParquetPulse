from dataclasses import dataclass
from typing import Any

DTYPE_BYTES: dict[str, int] = {
    "float16": 2,
    "bfloat16": 2,
    "half": 2,
    "float32": 4,
    "float": 4,
    "float64": 8,
    "double": 8,
    "int8": 1,
    "uint8": 1,
    "int16": 2,
    "int32": 4,
    "int64": 8,
    "bool": 1,
}

HARDWARE_PRESETS: dict[str, tuple[float, float]] = {
    "a100_80gb": (312.0, 2039.0),
    "h100_80gb": (989.0, 3350.0),
    "l40s": (362.0, 864.0),
    "neuron_core_v2": (88.0, 340.0),
}


@dataclass
class RooflineRow:
    event_name: str
    kernel_category: str
    event_count: int
    duration_ms: float
    flops: float
    bytes_moved: float
    arithmetic_intensity: float
    ridge_point: float
    achieved_tflops: float
    achieved_gb_s: float
    bound: str


def preset_spec(name: str) -> tuple[float, float]:
    if name not in HARDWARE_PRESETS:
        raise ValueError(f"Unknown hardware preset: {name}. Choose from {sorted(HARDWARE_PRESETS)}")
    return HARDWARE_PRESETS[name]


def classify_bound(
    flops: float, bytes_moved: float, peak_flops_tflops: float, peak_bandwidth_gbs: float
) -> tuple[float, float, str]:
    ridge = (peak_flops_tflops * 1000.0) / peak_bandwidth_gbs
    if bytes_moved <= 0:
        return (0.0, ridge, "unknown" if flops <= 0 else "compute")
    intensity = flops / bytes_moved
    bound = "compute" if intensity >= ridge else "memory"
    return (round(intensity, 4), round(ridge, 4), bound)


def estimate_op_work(
    name: str, args: dict[str, Any]
) -> tuple[float | None, int | None, str | None]:
    lowered = name.lower()
    dims = args.get("Input Dims") or args.get("input_dims") or args.get("shapes")
    types = args.get("Input type") or args.get("input_types") or args.get("dtypes")
    elem_bytes = _element_size(types)

    if "memcpy" in lowered or "copy" in lowered or "dma" in lowered:
        size = _first_int(args.get("bytes") or args.get("coll_bytes") or args.get("copy_bytes"))
        if size is None:
            return (0.0, None, "copy")
        return (0.0, size, "copy")

    if isinstance(dims, list) and dims:
        shape = _first_shape(dims)
        if shape:
            if any(
                token in lowered for token in ("mm", "matmul", "linear", "gemm", "bmm", "addmm")
            ):
                return _gemm_work(shape, elem_bytes)
            if any(token in lowered for token in ("conv", "convolution")):
                return _conv_work(shape, dims, elem_bytes)
            elements = _product(shape)
            if elements > 0:
                return (float(elements), elements * elem_bytes * 3, "elementwise")

    flops = _first_float(args.get("flops"))
    bytes_moved = _first_int(args.get("bytes_moved") or args.get("bytes"))
    if flops is not None or bytes_moved is not None:
        return (flops, bytes_moved, None)
    return (None, None, None)


def _element_size(types: Any) -> int:
    if isinstance(types, list) and types:
        first = str(types[0]).lower().replace("torch.", "")
        return DTYPE_BYTES.get(first, 4)
    if isinstance(types, str):
        return DTYPE_BYTES.get(types.lower().replace("torch.", ""), 4)
    return 4


def _first_shape(dims: Any) -> list[int] | None:
    candidates = dims if isinstance(dims, list) and dims and isinstance(dims[0], list) else [dims]
    for candidate in candidates:
        if (
            isinstance(candidate, list)
            and candidate
            and all(isinstance(x, int) and x > 0 for x in candidate)
        ):
            return candidate
    return None


def _gemm_work(shape: list[int], elem_bytes: int) -> tuple[float | None, int | None, str | None]:
    if len(shape) == 2:
        m, k = shape
        n = k
    elif len(shape) >= 3:
        m, k, n = shape[-3], shape[-2], shape[-1]
    else:
        return (None, None, None)
    flops = 2.0 * m * n * k
    bytes_moved = (m * k + k * n + m * n) * elem_bytes
    return (flops, bytes_moved, "gemm")


def _conv_work(
    shape: list[int], dims: list[Any], elem_bytes: int
) -> tuple[float | None, int | None, str]:
    weight = None
    for candidate in dims:
        if isinstance(candidate, list) and len(candidate) == 4 and candidate is not shape:
            weight = candidate
            break
    if weight is None or len(shape) != 4:
        return (None, None, "conv")
    n, c_in, h_in, w_in = shape
    c_out, c_w, k_h, k_w = weight[0], weight[1], weight[2], weight[3]
    h_out = max(h_in - k_h + 1, 1)
    w_out = max(w_in - k_w + 1, 1)
    flops = 2.0 * n * c_out * h_out * w_out * c_w * k_h * k_w
    bytes_moved = (
        n * c_in * h_in * w_in + c_out * c_w * k_h * k_w + n * c_out * h_out * w_out
    ) * elem_bytes
    return (flops, bytes_moved, "conv")


def _product(values: list[int]) -> int:
    result = 1
    for value in values:
        result *= value
    return result


def _first_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, list) and value:
        return _first_int(value[0])
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _first_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, list) and value:
        return _first_float(value[0])
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
