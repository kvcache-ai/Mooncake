"""Validate the tensor object prefix shared by the C++ and Rust stores.

The wire layout matches TensorMetadata in mooncake-store-rs-tensor and
integration_utils.h. A stored object is the 304-byte metadata prefix
followed by the tensor payload. Unused shape slots are not checked because
Rust writers store 0 and C++ writers store -1.
"""

from __future__ import annotations

import struct

TENSOR_OBJECT_MAGIC = 0x4D4F4F4E
TENSOR_OBJECT_VERSION = 1
TENSOR_METADATA_WIRE_SIZE = 304
MAX_TENSOR_DIMS = 8
MAX_LAYOUT_AXES = 4
LAYOUT_FULL = 0
LAYOUT_SHARD = 1

_GLOBAL_SHAPE_OFFSET = 40
_LOCAL_SHAPE_OFFSET = 104
_AXIS_COUNT_OFFSET = 168

_DTYPE_INFO = {
    0: ("float32", 4),
    1: ("float64", 8),
    2: ("int8", 1),
    3: ("uint8", 1),
    4: ("int16", 2),
    5: ("uint16", 2),
    6: ("int32", 4),
    7: ("uint32", 4),
    8: ("int64", 8),
    9: ("uint64", 8),
    10: ("bool", 1),
    11: ("float16", 2),
    12: ("bfloat16", 2),
    13: ("float8_e4m3fn", 1),
    14: ("float8_e5m2", 1),
}


def dtype_name(dtype_code: int) -> str | None:
    info = _DTYPE_INFO.get(int(dtype_code))
    if info is None:
        return None
    return info[0]


def element_size(dtype_code: int) -> int | None:
    info = _DTYPE_INFO.get(int(dtype_code))
    if info is None:
        return None
    return info[1]


def parse_tensor_payload(raw):
    """Return the payload, local shape, and torch dtype name.

    Raises ValueError when the prefix is truncated or inconsistent with the
    object length, dtype, or declared dimensions.
    """
    if isinstance(raw, memoryview):
        view = raw
    elif isinstance(raw, (bytes, bytearray)):
        view = memoryview(raw)
    else:
        view = memoryview(bytes(raw))
    if len(view) < TENSOR_METADATA_WIRE_SIZE:
        raise ValueError(
            "raw data too short for tensor metadata: "
            f"need at least {TENSOR_METADATA_WIRE_SIZE} bytes, got {len(view)}"
        )

    magic, version, header_size = struct.unpack_from("<IHH", view, 0)
    dtype_code, ndim = struct.unpack_from("<ii", view, 8)
    layout_kind, _reserved_flags = struct.unpack_from("<II", view, 16)
    data_offset, data_bytes = struct.unpack_from("<QQ", view, 24)
    axis_count = struct.unpack_from("<I", view, _AXIS_COUNT_OFFSET)[0]

    if magic != TENSOR_OBJECT_MAGIC:
        raise ValueError(f"bad tensor magic: {magic:#x}")
    if version != TENSOR_OBJECT_VERSION:
        raise ValueError(f"unsupported tensor metadata version: {version}")
    if header_size != TENSOR_METADATA_WIRE_SIZE:
        raise ValueError(
            "invalid tensor header_size: "
            f"expected {TENSOR_METADATA_WIRE_SIZE}, got {header_size}"
        )
    if ndim < 0 or ndim > MAX_TENSOR_DIMS:
        raise ValueError(f"invalid tensor ndim: {ndim}")
    if layout_kind not in (LAYOUT_FULL, LAYOUT_SHARD):
        raise ValueError(f"invalid tensor layout kind: {layout_kind}")
    if axis_count > MAX_LAYOUT_AXES:
        raise ValueError(f"invalid tensor axis count: {axis_count}")
    if layout_kind == LAYOUT_SHARD and axis_count == 0:
        raise ValueError("sharded tensor metadata has no layout axes")
    if data_offset < TENSOR_METADATA_WIRE_SIZE:
        raise ValueError(
            "tensor data_offset is inside the metadata header: "
            f"{data_offset}"
        )
    if data_offset > len(view) or data_bytes > len(view) - data_offset:
        raise ValueError(
            "tensor payload extends past the object: "
            f"offset {data_offset}, length {data_bytes}, object {len(view)}"
        )
    if data_offset + data_bytes != len(view):
        raise ValueError(
            "tensor payload size does not match object size: "
            f"offset {data_offset}, length {data_bytes}, object {len(view)}"
        )

    dtype = dtype_name(dtype_code)
    width = element_size(dtype_code)
    if dtype is None or width is None:
        raise ValueError(f"unsupported dtype code: {dtype_code}")

    shape = []
    numel = 1
    for index in range(ndim):
        local_dim = struct.unpack_from("<q", view, _LOCAL_SHAPE_OFFSET + index * 8)[0]
        global_dim = struct.unpack_from(
            "<q", view, _GLOBAL_SHAPE_OFFSET + index * 8
        )[0]
        if local_dim < 0 or global_dim < 0:
            raise ValueError(
                "tensor metadata has a negative dimension: "
                f"local {local_dim}, global {global_dim}"
            )
        shape.append(local_dim)
        numel *= local_dim
    if data_bytes != numel * width:
        raise ValueError(
            "tensor data length does not match shape and dtype: "
            f"declared {data_bytes}, expected {numel * width}"
        )

    payload = bytearray(view[data_offset : data_offset + data_bytes])
    return payload, shape, dtype
