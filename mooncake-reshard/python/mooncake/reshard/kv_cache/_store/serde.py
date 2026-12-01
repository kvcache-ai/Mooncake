"""Canonical compact JSON for byte geometry. Strides with identical shapes are shared."""

from __future__ import annotations

import json
from itertools import accumulate, groupby
from typing import cast

from .manifest import _MAX_SLICES, ByteSlice, ObjectGeometry, integer

_MAX_ENCODING = 16 << 20


def encode_geometry(layout: ObjectGeometry, *, flatten: bool = False) -> bytes:
    layout.require_complete()
    bases = tuple(accumulate(layout.part_sizes, initial=0))
    n = (sum(layout.part_sizes),) if flatten else layout.part_sizes
    groups: list[list[object]] = []
    ordered = sorted(layout.slices, key=lambda s: (s.shape, s.strides, s.origin))
    for (shape, strides), pieces in groupby(ordered, lambda s: (s.shape, s.strides)):
        rows = [
            [
                s.origin,
                s.offset + (bases[s.extent] if flatten else 0),
                *([s.extent] if len(n) > 1 else []),
            ]
            for s in pieces
        ]
        groups.append([shape, strides, rows])
    body = json.dumps(
        [layout.shape, layout.element_bytes, n, groups], separators=(",", ":")
    ).encode()
    if len(body) > _MAX_ENCODING:
        raise ValueError("geometry encoding exceeds size limit")
    return body


def _array(v: object, limit: int = _MAX_SLICES) -> list[object]:
    if not isinstance(v, list) or len(cast(list[object], v)) > limit:
        raise ValueError("invalid geometry array")
    return cast(list[object], v)


def _ints(v: object, limit: int, minimum: int) -> tuple[int, ...]:
    return tuple(integer(i, "geometry integer", minimum) for i in _array(v, limit))


def decode_geometry(body: bytes) -> ObjectGeometry:
    if len(body) > _MAX_ENCODING:
        raise ValueError("geometry encoding exceeds size limit")
    try:
        shape, elem, sizes, groups = _array(json.loads(body), 4)
        extents = _ints(sizes, _MAX_SLICES, 1)
        slices: list[ByteSlice] = []
        for g in _array(groups):
            box, steps, items = _array(g, 3)
            box_shape = _ints(box, 32, 1)
            strides = _ints(steps, 32, -(1 << 40))
            for row in _array(items, _MAX_SLICES - len(slices)):
                entry = _array(row, 3)
                if len(entry) != (3 if len(extents) > 1 else 2):
                    raise ValueError("invalid slice fields")
                slices.append(
                    ByteSlice(
                        _ints(entry[0], 32, 0),
                        box_shape,
                        integer(entry[1], "offset"),
                        strides,
                        integer(entry[2], "extent") if len(extents) > 1 else 0,
                    )
                )
        result = ObjectGeometry(
            _ints(shape, 32, 1),
            integer(elem, "element bytes", 1),
            extents,
            tuple(slices),
        )
        result.require_complete()
        return result
    except (RecursionError, UnicodeDecodeError) as e:
        raise ValueError("invalid byte geometry encoding") from e
