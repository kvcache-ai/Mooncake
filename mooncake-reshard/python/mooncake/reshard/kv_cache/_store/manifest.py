"""Address-free, N-dimensional byte geometry of an object or a local view."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from functools import cached_property
from itertools import product
from math import prod

from ...geometry import box_contains, boxes_overlap
from ..types import require_integer

_MAX_SLICES = 100_000
_MAX_RUNS = 1_000_000
_MAX_BYTES = 1 << 40


def integer(value: object, name: str, minimum: int = 0) -> int:
    result = require_integer(value, name, minimum=minimum)
    if result > (1 << 63) - 1:
        raise ValueError(f"invalid {name}")
    return result


def _axis_tuple(value: Sequence[int], name: str, minimum: int) -> tuple[int, ...]:
    if not isinstance(value, (tuple, list)) or not 1 <= len(value) <= 32:
        raise ValueError(f"invalid {name} rank")
    return tuple(integer(n, name, minimum) for n in value)


@dataclass(frozen=True)
class ByteSlice:
    """A logical box in an extent; its origin maps to offset, strides are bytes."""

    origin: tuple[int, ...]
    shape: tuple[int, ...]
    offset: int
    strides: tuple[int, ...]
    extent: int = 0

    def __post_init__(self) -> None:
        for name, minimum in (("origin", 0), ("shape", 1), ("strides", -_MAX_BYTES)):
            object.__setattr__(
                self, name, _axis_tuple(getattr(self, name), name, minimum)
            )
        if len(self.origin) != len(self.shape) or len(self.shape) != len(self.strides):
            raise ValueError("slice dimensions differ")
        integer(self.offset, "slice offset")
        integer(self.extent, "extent index")

    def byte_at(self, coord: tuple[int, ...]) -> int:
        return self.offset + sum(
            (i - o) * s
            for i, o, s in zip(coord, self.origin, self.strides, strict=True)
        )


def _runs(
    shape: tuple[int, ...],
    width: int,
    src: int,
    ss: tuple[int, ...],
    dst: int,
    ds: tuple[int, ...],
    limit: int,
) -> Iterator[tuple[int, int, int]]:
    """Collapse axes contiguous on both sides, then enumerate only the remaining runs."""
    axes: list[int] = []
    for j in sorted(range(len(shape)), key=lambda i: abs(ss[i])):
        n = shape[j]
        if n == 1:
            continue
        if ss[j] == ds[j] and abs(ss[j]) == width:
            if ss[j] < 0:
                src += (n - 1) * ss[j]
                dst += (n - 1) * ds[j]
            width *= n
        else:
            axes.append(j)
    if prod(shape[j] for j in axes) > limit:
        raise ValueError("byte range expansion limit exceeded")
    if not axes:
        yield src, dst, width
        return

    # Keep the original enumeration order. Only the innermost index
    # changes between successive runs in the same outer row.
    inner = axes[0]
    outer = axes[:0:-1]
    for indices in product(*(range(shape[j]) for j in outer)):
        source, target = src, dst
        for index, axis in zip(indices, outer, strict=True):
            source += index * ss[axis]
            target += index * ds[axis]
        for _ in range(shape[inner]):
            yield source, target, width
            source += ss[inner]
            target += ds[inner]


def disjoint(spans: list[tuple[int, int]]) -> None:
    spans.sort()
    end = 0
    for lo, hi in spans:
        if lo < end:
            raise ValueError("overlapping physical bytes")
        end = hi


@dataclass(frozen=True)
class ObjectGeometry:
    """Logical tensor space and its byte slices. A destination may request a subset."""

    shape: tuple[int, ...]
    element_bytes: int
    part_sizes: tuple[int, ...]
    slices: tuple[ByteSlice, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "shape", _axis_tuple(self.shape, "tensor shape", 1))
        integer(self.element_bytes, "element bytes", 1)
        if (
            not 0 < len(self.part_sizes) <= _MAX_SLICES
            or not 0 < len(self.slices) <= _MAX_SLICES
        ):
            raise ValueError("empty or excessive tensor geometry")
        sizes = tuple(integer(n, "extent bytes", 1) for n in self.part_sizes)
        if (
            sum(sizes) > _MAX_BYTES
            or prod(self.shape) * self.element_bytes > _MAX_BYTES
        ):
            raise ValueError("tensor exceeds byte budget")
        object.__setattr__(self, "part_sizes", sizes)
        pieces = tuple(self.slices)
        boxes: list[tuple[tuple[int, ...], tuple[int, ...]]] = []
        for s in pieces:
            if (
                not isinstance(s, ByteSlice)
                or len(s.shape) != len(self.shape)
                or s.extent >= len(sizes)
            ):
                raise ValueError("invalid tensor slice or extent")
            if not box_contains((0,) * len(self.shape), self.shape, s.origin, s.shape):
                raise ValueError("slice outside logical tensor")
            boxes.append((s.origin, s.shape))
        if boxes_overlap(boxes):
            raise ValueError("overlapping logical slices")
        object.__setattr__(self, "slices", pieces)
        self.physical_spans()  # Validate offsets and overlap before exposing the geometry.

    def physical_spans(self) -> tuple[tuple[tuple[int, int], ...], ...]:
        spans: dict[int, list[tuple[int, int]]] = {}
        work = 0
        for s in self.slices:
            physical = spans.setdefault(s.extent, [])
            for off, _, length in _runs(
                s.shape,
                self.element_bytes,
                s.offset,
                s.strides,
                s.offset,
                s.strides,
                _MAX_RUNS - work,
            ):
                if off < 0 or off + length > self.part_sizes[s.extent]:
                    raise ValueError("slice exceeds backing extent")
                physical.append((off, off + length))
                work += 1
        result: list[tuple[tuple[int, int], ...]] = []
        for extent in range(len(self.part_sizes)):
            intervals = spans.get(extent, [])
            disjoint(intervals)
            merged: list[tuple[int, int]] = []
            for start, stop in intervals:
                if merged and start == merged[-1][1]:
                    merged[-1] = (merged[-1][0], stop)
                else:
                    merged.append((start, stop))
            result.append(tuple(merged))
        return tuple(result)

    @cached_property
    def useful_bytes(self) -> int:
        return sum(prod(s.shape) for s in self.slices) * self.element_bytes

    def require_complete(self) -> None:
        if self.useful_bytes != prod(self.shape) * self.element_bytes:
            raise ValueError("source slices do not cover the tensor")
