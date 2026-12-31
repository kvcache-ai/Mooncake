from dataclasses import FrozenInstanceError, replace
import sys

import pytest

from mooncake.reshard.weight import (
    ParallelRank,
    PlacementFragment,
    TiledCOOLayout,
    plan_tiled_coo_read,
)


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
