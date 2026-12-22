from dataclasses import replace
from unittest.mock import patch

import pytest
from _store_test_utils import ORDERS, SOURCE, build
from mooncake.reshard.kv_cache import (
    ByteSlice,
    ObjectGeometry,
    decode_geometry,
    encode_geometry,
    plan_byte_ranges,
)
from mooncake.reshard.kv_cache._store import planner


def test_unlabelled_boxes_and_column_major_subset():
    geometry = ObjectGeometry(
        (2, 4),
        1,
        (8,),
        (ByteSlice((0, 0), (2, 2), 0, (2, 1)), ByteSlice((0, 2), (2, 2), 4, (2, 1))),
    )
    target = ObjectGeometry((2, 4), 1, (4,), (ByteSlice((0, 1), (2, 2), 0, (1, 2)),))
    result = bytearray(4)
    for _, s, _, d, n in plan_byte_ranges(geometry, target):
        result[d : d + n] = b"abefcdgh"[s : s + n]
    assert result == b"bfcg"
    with pytest.raises(ValueError, match="budget|limit"):
        plan_byte_ranges(geometry, target, max_ranges=1)


@pytest.mark.parametrize(
    "box",
    [
        ((0, 0), (2, 3), 0, (2, 1)),  # logical out of bounds
        ((0, 0), (2, 2), 3, (2, 1)),  # physical out of bounds
        ((0, 0), (2, 2), 0, (1, 1)),  # overlapping bytes
        ((0, 0), (2, 2), 0, (-2, 1)),  # underflow
        ((0, 0), (2, 2), 0, (0, 1)),  # alias
    ],
)
def test_invalid_slice_rejected(box):
    with pytest.raises(ValueError):
        ObjectGeometry((2, 2), 1, (4,), (ByteSlice(*box),))


def test_logical_alias_and_partial_source_rejected():
    b = ByteSlice((0,), (2,), 0, (1,))
    with pytest.raises(ValueError, match="logical"):
        ObjectGeometry((4,), 1, (4,), (b, replace(b, offset=2)))
    partial = ObjectGeometry((4,), 1, (2,), (b,))
    with pytest.raises(ValueError, match="cover"):
        encode_geometry(partial)
    with pytest.raises(ValueError, match="cover"):
        plan_byte_ranges(partial, partial)


def test_signed_strides_and_multipart_serde():
    full = ObjectGeometry((4,), 1, (4,), (ByteSlice((0,), (4,), 3, (-1,)),))
    native = ObjectGeometry((4,), 1, (4,), (ByteSlice((0,), (4,), 0, (1,)),))
    assert [
        r.source_offset
        for r in sorted(plan_byte_ranges(full, native), key=lambda r: r.target_offset)
    ] == [3, 2, 1, 0]
    assert plan_byte_ranges(full, full) == ((0, 0, 0, 0, 4),)
    src, _ = build(ORDERS[1], SOURCE)
    restored = decode_geometry(encode_geometry(src))
    assert encode_geometry(restored) == encode_geometry(src)
    assert plan_byte_ranges(src, restored) == plan_byte_ranges(src, src)
    assert encode_geometry(src) == encode_geometry(
        replace(src, slices=tuple(reversed(src.slices)))
    )
    with pytest.raises(ValueError, match="differ"):
        plan_byte_ranges(full, replace(native, shape=(5,)))


def test_bounds_work_before_expanding_irregular_cells():
    with pytest.raises(ValueError, match="limit"):
        ObjectGeometry(
            (1_000_001,), 1, (2_000_002,), (ByteSlice((0,), (1_000_001,), 0, (2,)),)
        )


def test_signed_inner_stride_restarts_at_each_outer_row():
    shape = (2, 3, 2)
    src = ObjectGeometry(shape, 1, (12,), (ByteSlice((0, 0, 0), shape, 4, (6, -2, 1)),))
    dst = ObjectGeometry(shape, 1, (12,), (ByteSlice((0, 0, 0), shape, 6, (-6, 2, 1)),))
    assert plan_byte_ranges(src, dst, max_ranges=6) == tuple(
        (0, i, 0, 10 - i, 2) for i in range(0, 12, 2)
    )
    with pytest.raises(ValueError, match="expansion limit"):
        plan_byte_ranges(src, dst, max_ranges=5)


def test_exact_matches_avoid_rescanning_unrelated_slices():
    pieces = tuple(ByteSlice((i,), (2,), i, (1,)) for i in range(0, 8, 2))
    source = ObjectGeometry((8,), 1, (8,), pieces)
    # The outer slices swap places. The middle slice spans two source boxes.
    target = replace(
        source,
        slices=(
            replace(pieces[3], offset=0),
            ByteSlice((2,), (4,), 2, (1,)),
            replace(pieces[0], offset=6),
        ),
    )
    with patch.object(
        planner, "box_intersection", wraps=planner.box_intersection
    ) as intersect:
        assert plan_byte_ranges(source, target) == (
            (0, 0, 0, 6, 2),
            (0, 2, 0, 2, 4),
            (0, 6, 0, 0, 2),
        )
    assert intersect.call_count <= 2 + len(pieces)
