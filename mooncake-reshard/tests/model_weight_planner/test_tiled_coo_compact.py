from dataclasses import FrozenInstanceError, replace
import sys

import pytest

from mooncake.reshard.weight import (
    ParallelRank,
    PlacementFragment,
    TiledCOOIndexRange,
    TiledCOOLayout,
    plan_tiled_coo_read,
)
from mooncake.reshard.weight.tiled_coo import _PackedRows


def make_plan(empty=False):
    layout = TiledCOOLayout.build(["x", "y"], [(128, 128), (4, 8)], [(0, 0), (0, 0)])
    targets = [
        PlacementFragment("x", (0, 0), (64, 128), 16384, ParallelRank(tp=0)),
        PlacementFragment("x", (64, 0), (64, 128), 16384, ParallelRank(tp=1)),
        PlacementFragment("y", (0, 0), (4, 8), 64, ParallelRank(tp=0)),
    ]
    return plan_tiled_coo_read(layout, [] if empty else targets)


@pytest.mark.parametrize("empty", [False, True])
def test_compact_public_binding_equivalence(empty):
    original = make_plan(empty)
    compact = original.compact()
    assert compact.compact() is compact
    assert compact.empty == original.empty
    assert not hasattr(compact, "tile_runs")
    for name in (
        "offset_indices",
        "offset_ranges",
        "offset_gather_indices",
        "record_numels",
    ):
        assert tuple(getattr(compact, name)) == getattr(original, name)
    for records in (None, [], [0], [1], [1, 0], [0, 0, 1]):
        assert compact.bind_dense(records, 2) == original.bind_dense(records, 2)
    for values in (
        list(range(len(original.offset_indices))),
        [0] * len(original.offset_indices),
    ):
        expected, actual = original.bind_offsets(values), compact.bind_offsets(values)
        assert actual.read_plan is compact
        assert replace(actual, read_plan=original) == expected
    with pytest.raises(FrozenInstanceError):
        compact.offset_buffer_elements = 1
    if compact.offset_indices:
        with pytest.raises(TypeError):
            compact.offset_indices[0] = 1


def test_compact_validation_equivalence():
    original = make_plan()
    for plan in (original, original.compact()):
        for records, size in (
            ([True], 2),
            ([-1], 2),
            ([2], 2),
            (None, True),
            (None, 0),
        ):
            with pytest.raises(ValueError):
                plan.bind_dense(records, size)
        for values in (
            [],
            [-1] * len(plan.offset_indices),
            [True] * len(plan.offset_indices),
            list(reversed(range(len(plan.offset_indices)))),
        ):
            with pytest.raises(ValueError):
                plan.bind_offsets(values)


def test_compact_preserves_arbitrary_precision_geometry():
    original = replace(make_plan(), record_numels=(2**80, 32))
    compact = original.compact()
    assert tuple(compact.record_numels) == original.record_numels
    assert compact.bind_dense([0, 1], 2) == original.bind_dense([0, 1], 2)


def test_compact_retains_geometry_without_source_target_graph():
    layout = TiledCOOLayout.build(
        ["x"] * 256,
        [(128, 128)] * 256,
        [(i * 128, 0) for i in range(256)],
    )
    target = PlacementFragment("x", (0, 0), (32768, 128), 8388608, ParallelRank())
    original = plan_tiled_coo_read(layout, [target])
    compact = original.compact()

    def retained(root):
        seen, names = set(), set()

        def visit(value):
            if id(value) in seen or isinstance(value, type):
                return 0
            seen.add(id(value))
            names.add(type(value).__name__)
            children = (
                value.values()
                if isinstance(value, dict)
                else value
                if isinstance(value, (tuple, list))
                else (vars(value),)
                if hasattr(value, "__dict__")
                else ()
            )
            return sys.getsizeof(value) + sum(visit(child) for child in children)

        return visit(root), names

    original_size, _ = retained(original)
    compact_size, names = retained(compact)
    assert compact_size < original_size // 2
    assert not names.intersection(
        {
            "TiledCOOTileRun",
            "TiledCOORecord",
            "PlacementFragment",
            "_TiledCOODenseGeometry",
            "TiledCOOReadPlan",
        }
    )
    assert compact == original.compact()


def test_compact_unsorted_targets_coalescing_and_duplicates():
    # Unsorted target insertion order ("z", "a", "m") + duplicate records.
    layout = TiledCOOLayout.build(["z", "a", "m"], [(4, 8)] * 3, [(0, 0)] * 3)
    targets = [
        PlacementFragment("z", (0, 0), (4, 8), 64, ParallelRank(tp=1)),
        PlacementFragment("a", (0, 0), (4, 8), 64, ParallelRank(tp=0)),
        PlacementFragment("m", (0, 0), (4, 8), 64, ParallelRank(tp=0)),
    ]
    orig = plan_tiled_coo_read(layout, targets)
    compact = orig.compact()
    assert compact._dense_geometry.target_ids == tuple(
        sorted(compact._dense_geometry.target_ids)
    )
    for records in (None, [0, 0, 1], [1, 0, 0], [2, 0, 1, 2, 0]):
        assert compact.bind_dense(records, 2) == orig.bind_dense(records, 2)

    # Adjacent coalescing [0, 1] vs different source_row_elements [2] and splits.
    layout2 = TiledCOOLayout.build(
        ["x", "x", "x", "y"],
        [(32, 64), (32, 64), (32, 32), (8, 64)],
        [(0, 0), (32, 0), (64, 0), (0, 0)],
    )
    t_x = PlacementFragment("x", (0, 0), (96, 64), 96 * 64 * 2, ParallelRank(tp=0))
    t_y = PlacementFragment("y", (0, 0), (8, 64), 8 * 64 * 2, ParallelRank(tp=0))
    orig2 = plan_tiled_coo_read(layout2, [t_x, t_y])
    compact2 = orig2.compact()
    merged = compact2.bind_dense(None, 2)
    assert merged == orig2.bind_dense(None, 2)
    x_frags = [f for f in merged if f.target_fragment_id == t_x.placement_fragment_id]
    assert [f.row_count for f in x_frags] == [64, 32]
    for records in ([0, 3, 1], [1, 0], [0, 1, 2], [0, 0, 1]):
        actual = compact2.bind_dense(records, 2)
        assert actual == orig2.bind_dense(records, 2)
        if records in ([0, 3, 1], [1, 0]):
            assert (
                len(
                    [
                        f
                        for f in actual
                        if f.target_fragment_id == t_x.placement_fragment_id
                    ]
                )
                == 2
            )


def test_compact_overflow_tuple_fallback_and_packed_rows():
    big = 2**70
    orig = make_plan()
    big_geom = tuple(
        tuple(replace(g, source_row_offset=g.source_row_offset + big) for g in rows)
        for rows in orig._dense_geometry
    )
    big_plan = replace(orig, record_numels=(big, 32), _dense_geometry=big_geom)
    compact = big_plan.compact()
    assert isinstance(compact.record_numels.values, tuple)
    assert isinstance(compact._dense_geometry.rows.values, tuple)
    for records in (None, [0, 1], [1, 0], [0, 0, 1]):
        assert compact.bind_dense(records, 2) == big_plan.bind_dense(records, 2)

    tuple_pos = replace(
        orig.compact(),
        _offset_positions=_PackedRows(
            tuple(v for row in orig._offset_positions for v in row), 2
        ),
    )
    values = list(range(len(orig.offset_indices)))
    assert replace(tuple_pos.bind_offsets(values), read_plan=orig) == orig.bind_offsets(
        values
    )

    for raw in ((10, -20, 30), (big, -big, 5)):
        p = _PackedRows.build(raw)
        assert (list(p), p[0], p[-1], p[1:3], p[::-1]) == (
            list(raw),
            raw[0],
            raw[-1],
            raw[1:3],
            raw[::-1],
        )
        with pytest.raises(IndexError):
            _ = p[3]
        with pytest.raises(IndexError):
            _ = p[-4]
        pf = _PackedRows.build(raw, 1, lambda v: v + 1)
        assert (list(pf), pf[1], pf[-1], pf[:2]) == (
            [v + 1 for v in raw],
            raw[1] + 1,
            raw[-1] + 1,
            (raw[0] + 1, raw[1] + 1),
        )

    for base in (0, big):
        pr = _PackedRows[TiledCOOIndexRange].build(
            (base + 1, 2, 3, base + 4, 5, 6), 3, TiledCOOIndexRange
        )
        exp = [TiledCOOIndexRange(base + 1, 2, 3), TiledCOOIndexRange(base + 4, 5, 6)]
        assert (list(pr), pr[0], pr[-1], pr[:]) == (exp, exp[0], exp[-1], tuple(exp))
        pq = _PackedRows.build((base + 1, 2, 3, 4, 5, 6, 7, 8), 4)
        assert (list(pq), pq[0], pq[-1], pq[1:]) == (
            [(base + 1, 2, 3, 4), (5, 6, 7, 8)],
            (base + 1, 2, 3, 4),
            (5, 6, 7, 8),
            ((5, 6, 7, 8),),
        )
        with pytest.raises(IndexError):
            _ = pq[-3]

    for width in (1, 2, 8):
        empty = _PackedRows.build((), width)
        assert (len(empty), list(empty), empty[:]) == (0, [], ())
        with pytest.raises(IndexError):
            _ = empty[0]


def test_compact_bind_dense_single_pass_validation_and_unsorted_legacy_fallback():
    layout = TiledCOOLayout.build(["z", "a"], [(4, 8), (4, 8)], [(0, 0), (0, 0)])
    targets = [
        PlacementFragment("z", (0, 0), (4, 8), 64, ParallelRank(tp=1)),
        PlacementFragment("a", (0, 0), (4, 8), 64, ParallelRank(tp=0)),
    ]
    orig = plan_tiled_coo_read(layout, targets)
    compact = orig.compact()

    # One-shot iterator must be consumed once and produce exact baseline fragments.
    got_rev = compact.bind_dense(reversed([0, 1]), 2)  # type: ignore[arg-type]
    exp_rev = orig.bind_dense([1, 0], 2)
    assert len(got_rev) == len(exp_rev) == 2
    assert got_rev == exp_rev
    assert [f.source_byte_offset for f in got_rev] == [
        f.source_byte_offset for f in exp_rev
    ]

    # Mutating sequence that would yield invalid bool/negative on a second pass
    # must only be iterated once; invalid entries on first pass must raise.
    class MutatingRecords:
        def __init__(self, first, second):
            self.passes = [first, second]
            self.calls = 0

        def __iter__(self):
            idx = min(self.calls, len(self.passes) - 1)
            self.calls += 1
            return iter(self.passes[idx])

    mut_ok = MutatingRecords([1, 0], [True, -1])
    got_mut = compact.bind_dense(mut_ok, 2)  # type: ignore[arg-type]
    assert mut_ok.calls == 1
    assert got_mut == exp_rev

    for bad in ([-1], [True], [False], [2], [0, -1], [0, True]):
        with pytest.raises(ValueError, match="outside the source directory"):
            compact.bind_dense(bad, 2)

    # Legacy pickled compact plan whose target_ids are not lexicographically sorted
    # must fall back cleanly to generic bind_dense and preserve sorted output order.
    unsorted_target_ids = (
        compact._dense_geometry.target_ids[1],
        compact._dense_geometry.target_ids[0],
    )
    swapped_rows = []
    for row in compact._dense_geometry.rows:
        r = list(row)
        r[3] = 1 - r[3]
        swapped_rows.extend(r)
    legacy_compact = replace(
        compact,
        _dense_geometry=replace(
            compact._dense_geometry,
            rows=_PackedRows.build(swapped_rows, 8),
            target_ids=unsorted_target_ids,
        ),
    )
    assert (
        legacy_compact._dense_geometry.target_ids[0]
        > legacy_compact._dense_geometry.target_ids[1]
    )
    got_legacy = legacy_compact.bind_dense([1, 0], 2)
    assert len(got_legacy) == len(exp_rev) == 2
    assert got_legacy == exp_rev
    assert [f.source_byte_offset for f in got_legacy] == [
        f.source_byte_offset for f in exp_rev
    ]
