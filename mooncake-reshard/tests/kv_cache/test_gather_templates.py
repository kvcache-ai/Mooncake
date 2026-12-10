"""Optional Store binding and Gather template dispatch contracts."""

import ctypes

import pytest
from mooncake.reshard.kv_cache import (
    GatherPageReader,
    StoreReadTarget,
    encode_gather_object_header,
)
from mooncake.reshard.kv_cache._store.range_template import (
    _SnapshotRangeExecutor,
    select_range_executor,
)
from test_gather_basic import Store, target_geometry


class RecordingTemplateStore(Store):
    """Record template applications; snapshot reads still copy the actual bytes."""

    def __init__(self, objects):
        super().__init__(objects)
        self.executor = _SnapshotRangeExecutor(self)
        self.compiles = 0
        self.submissions = []

    def prepare_get_into_ranges_template(self, dst, src, sizes):
        self.compiles += 1
        return self.executor.prepare_get_into_ranges_template(dst, src, sizes)

    def get_into_ranges_from_template(
        self, snap, templates, pointers, indices, keys, offsets
    ):
        self.submissions.append(list(offsets))
        return self.executor.get_into_ranges_from_template(
            snap, templates, pointers, indices, keys, offsets
        )


def test_templates_reuse_geometry_across_slots_and_verify_each_actual_prefix():
    header = encode_gather_object_header(target_geometry(1, 4))
    store = RecordingTemplateStore({"x": header + b"abcd", "y": header + b"WXYZ"})
    memory = bytearray(64)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(memory))
    target = StoreReadTarget(target_geometry(1, 64), ptr)
    reader = GatherPageReader(store, target, bytearray(4096))
    assert reader.batch_get_into(["x", "y"], [ptr, ptr + 4], [4, 4]) == [4, 4]
    assert memory[:8] == b"abcdWXYZ"
    assert reader.batch_get_into_targets(
        ["y", "x"], [ptr + 16, ptr + 8], [4, 4], targets=[target, target]
    ) == [4, 4]
    assert memory[16:20] == b"WXYZ" and memory[8:12] == b"abcd"
    assert store.compiles == 2  # One proof and one layout.
    assert [row[:2] for row in store.submissions] == [[0, 4], [16, 8]]
    # The payload length still matches, but its source changed after planning.
    store.swap = {"x": b"!" + store.objects["x"][1:]}
    assert reader.batch_get_into(["x", "y"], [ptr, ptr + 4], [4, 4]) == [-1, -1]


def test_large_custom_budgets_keep_the_ordinary_snapshot_api():
    store = RecordingTemplateStore({})
    assert select_range_executor(store, max_ops=100001, max_bytes=8192) is not store
    assert (
        select_range_executor(store, max_ops=100, max_bytes=(1 << 40) + 1) is not store
    )


def test_native_template_creation_checks_range_shape_and_bounds():
    native = pytest.importorskip("mooncake._store")
    client = native.MooncakeDistributedStore()
    prepare = getattr(client, "prepare_get_into_ranges_template", None)
    if prepare is None:
        pytest.skip("optional native range templates are unavailable")
    template = prepare([0, 16], [64, 32], [8, 4])
    assert template.range_count == 2
    with pytest.raises(AttributeError):
        template.range_count = 9
    for dst, src, sizes in [
        ([], [], []),
        ([0, 1], [0], [1]),
        ([0], [0], [0]),
        ([0], [0], [1 << 41]),
    ]:
        with pytest.raises(ValueError):
            prepare(dst, src, sizes)
