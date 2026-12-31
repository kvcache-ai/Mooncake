"""Intersect anonymous logical boxes and lower them to byte transfers."""

from __future__ import annotations

from typing import NamedTuple

from ...geometry import box_intersection
from .manifest import ObjectGeometry, _runs, integer


class ByteRange(NamedTuple):
    source_extent: int
    source_offset: int
    target_extent: int
    target_offset: int
    nbytes: int


def plan_byte_ranges(
    source: ObjectGeometry, target: ObjectGeometry, *, max_ranges: int = 1_000_000
) -> tuple[ByteRange, ...]:
    source.require_complete()
    if source.shape != target.shape or source.element_bytes != target.element_bytes:
        raise ValueError("source and target tensor geometry differ")
    integer(max_ranges, "range budget", 1)
    if len(source.slices) * len(target.slices) > 10_000_000:
        raise ValueError("slice comparison budget exceeded")
    # Source boxes are disjoint. An exact match rules out any other intersection.
    by_box = (
        {(s.origin, s.shape): s for s in source.slices}
        if len(source.slices) > 1 and len(target.slices) > 1
        else {}
    )
    rows: list[ByteRange] = []
    for t in target.slices:
        match = by_box.get((t.origin, t.shape))
        candidates = (match,) if match is not None else source.slices
        for s in candidates:
            box = box_intersection(s.origin, s.shape, t.origin, t.shape)
            if box is None:
                continue
            start, end = box
            shape = tuple(b - a for a, b in zip(start, end, strict=True))
            for so, to, n in _runs(
                shape,
                source.element_bytes,
                s.byte_at(start),
                s.strides,
                t.byte_at(start),
                t.strides,
                max_ranges - len(rows),
            ):
                rows.append(ByteRange(s.extent, so, t.extent, to, n))
    merged: list[ByteRange] = []
    for r in sorted(rows):
        if merged:
            p = merged[-1]
            if (
                p.source_extent == r.source_extent
                and p.target_extent == r.target_extent
                and p.source_offset + p.nbytes == r.source_offset
                and p.target_offset + p.nbytes == r.target_offset
            ):
                merged[-1] = p._replace(nbytes=p.nbytes + r.nbytes)
                continue
        merged.append(r)
    return tuple(merged)
