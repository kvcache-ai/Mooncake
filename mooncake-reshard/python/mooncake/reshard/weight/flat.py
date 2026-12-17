"""Zero-copy lowering of flat local intervals to logical N-D placement boxes."""

from __future__ import annotations

from math import prod
from typing import Optional

from .types import (
    ParallelRank,
    PlacementFragment,
    TensorDescriptor,
    _require_integer,
    _require_integer_tuple,
)


def flat_interval_fragments(
    tensor: TensorDescriptor,
    *,
    rank: ParallelRank,
    start: int,
    end: int,
    region_offset: Optional[tuple[int, ...]] = None,
    region_shape: Optional[tuple[int, ...]] = None,
    storage_offset_bytes: int = 0,
    storage_nbytes: Optional[int] = None,
) -> tuple[tuple[PlacementFragment, int], ...]:
    """Lower [start, end) in a C-order region, returning (box, byte offset).

    Offsets are relative to the backing allocation; the interval's first
    element starts at storage_offset_bytes. Extra allocation bytes are padding
    and produce no fragments. A TP-local region can retain global N-D identity
    by supplying its rectangular global region_offset and region_shape.
    """
    _require_integer(start, "flat start", minimum=0)
    _require_integer(end, "flat end", minimum=0)
    _require_integer(storage_offset_bytes, "storage_offset_bytes", minimum=0)
    if (region_offset is None) != (region_shape is None):
        raise ValueError("region_offset and region_shape must be provided together")
    offset = (
        (0,) * len(tensor.global_shape)
        if region_offset is None
        else _require_integer_tuple(region_offset, "region_offset", minimum=0)
    )
    shape = (
        tensor.global_shape
        if region_shape is None
        else _require_integer_tuple(region_shape, "region_shape", minimum=1)
    )
    if len(shape) != len(tensor.global_shape) or len(offset) != len(shape):
        raise ValueError("flat region rank mismatch")
    if any(a + b > total for a, b, total in zip(offset, shape, tensor.global_shape)):
        raise ValueError("flat region is out of bounds")
    if start > end or end > prod(shape):
        raise ValueError("flat interval is out of bounds")
    if storage_nbytes is not None:
        _require_integer(storage_nbytes, "storage_nbytes", minimum=0)
        if storage_offset_bytes + (end - start) * tensor.itemsize > storage_nbytes:
            raise ValueError("flat interval exceeds backing storage")
    result: list[tuple[PlacementFragment, int]] = []
    cursor = start
    while cursor < end:
        remainder = cursor
        coordinate: list[int] = []
        for dim in range(len(shape)):
            stride = prod(shape[dim + 1 :])
            coordinate.append(remainder // stride)
            remainder %= stride
        for dim in range(len(shape)):
            stride = prod(shape[dim + 1 :])
            if any(coordinate[dim + 1 :]) or end - cursor < stride:
                continue
            count = min(shape[dim] - coordinate[dim], (end - cursor) // stride)
            box_shape = (1,) * dim + (count,) + shape[dim + 1 :]
            nbytes = prod(box_shape) * tensor.itemsize
            fragment = PlacementFragment(
                tensor_id=tensor.tensor_id,
                global_offset=tuple(a + b for a, b in zip(offset, coordinate)),
                local_shape=box_shape,
                nbytes=nbytes,
                rank=rank,
            )
            result.append(
                (fragment, storage_offset_bytes + (cursor - start) * tensor.itemsize)
            )
            cursor += prod(box_shape)
            break
    return tuple(result)
