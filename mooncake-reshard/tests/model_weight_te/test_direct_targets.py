from __future__ import annotations

import ctypes
from dataclasses import replace
from itertools import islice
import tracemalloc

import pytest

from mooncake.reshard.contracts import RuntimeBindingFragment
from mooncake.reshard.transfer_engine import (
    RegisteredTransferEngine,
    TransferCompletionUnknownError,
)
from mooncake.reshard.weight.dense_bindings import (
    DenseBindingGeometry,
    DenseBindingSnapshot,
)
from mooncake.reshard.weight.direct_targets import (
    RegisteredDenseTargets,
    dense_fragment_spans,
)
from mooncake.reshard.weight.tiled_coo import TiledCOODenseFragment
from reshard_transfer_engine.test_registered import CopyEngine, Ticket


def binding(owner, *, name="view", shape=(2, 3), strides=(5, 1), offset=1):
    return RuntimeBindingFragment(
        name,
        name + "-runtime",
        ctypes.addressof(owner) + offset,
        shape[0] * shape[1],
        "worker",
        "local",
        "cpu",
        1,
        shape,
        strides,
        ctypes.addressof(owner),
        ctypes.sizeof(owner),
        offset,
        owner,
    )


def fragment(*, name="view", rows=2, columns=3, width=3, source=0):
    return TiledCOODenseFragment(
        source, rows * columns, rows, columns, name, 0, 0, 0, width
    )


@pytest.mark.parametrize("strides", [(5, 1), (3, 1)])
def test_copy_strided_offset_alias_and_reuse(strides):
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(b"abcdef")
    owner = ctypes.create_string_buffer(16)
    view = binding(owner, strides=strides)
    alias = replace(view, placement_fragment_id="alias", fragment_id="alias-runtime")
    metrics = targets.begin([view, alias])
    assert metrics["registered_owner_count"] == 1
    assert len(engine.registrations) == 1
    assert targets.read_dense(
        "remote", ctypes.addressof(source), 6, [fragment()], 1
    ) == (None, 6)
    for row in range(2):
        for col in range(3):
            assert (
                owner.raw[1 + row * strides[0] + col * strides[1]]
                == source.raw[row * 3 + col]
            )
    targets.end(retain_registration=True)
    assert targets.begin([view])["registration_reused_owner_count"] == 1
    targets.end()
    transport.close()


@pytest.mark.parametrize("retain_registration", [False, True])
@pytest.mark.parametrize("terminal", [False, True])
def test_repeated_end_does_not_poison_completed_generation(
    retain_registration, terminal
):
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    targets.begin([view])
    targets.end(retain_registration=retain_registration)
    with pytest.raises(RuntimeError):
        targets.end(terminal=terminal)
    assert not targets.poisoned
    targets.begin([view])
    targets.end()
    transport.close()


def test_end_before_begin_does_not_poison_targets():
    transport = RegisteredTransferEngine(CopyEngine(), endpoint="local")
    targets = RegisteredDenseTargets(transport)
    with pytest.raises(RuntimeError):
        targets.end()
    assert not targets.poisoned
    owner = ctypes.create_string_buffer(16)
    targets.begin([binding(owner)])
    targets.end()
    transport.close()


def test_nonterminal_end_keeps_active_generation_poisoned():
    transport = RegisteredTransferEngine(CopyEngine(), endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    targets.begin([binding(owner)])
    with pytest.raises(RuntimeError):
        targets.end(terminal=False)
    assert targets.poisoned
    assert transport.drain_pending() == ()
    with pytest.raises(RuntimeError):
        targets.begin([binding(owner)])
    transport.close()


@pytest.mark.parametrize("strides", [(1, 3), (6, 2)])
def test_nonunit_inner_stride_is_rejected_before_registration(strides):
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    with pytest.raises(ValueError, match="innermost"):
        targets.begin([binding(owner), binding(owner, name="strided", strides=strides)])
    assert engine.registrations == []
    assert engine.calls == []
    assert not targets.active and not targets.poisoned
    targets.begin([binding(owner)])
    targets.end()
    transport.close()


def test_preflight_all_fragments_before_first_batch():
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(20000)
    targets.begin([binding(owner, shape=(9000, 1), strides=(2, 1), offset=0)])
    good = fragment(rows=9000, columns=1, width=1)
    with pytest.raises(ValueError):
        targets.read_dense(
            "remote", 1024, 9000, [good, replace(good, source_byte_offset=9000)], 1
        )
    assert engine.calls == []
    assert not targets.poisoned
    targets.end()
    transport.close()


def test_second_batch_failure_poison_stays_after_transport_drain():
    engine = CopyEngine()
    engine.fail_call = 2
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(9000)
    owner = ctypes.create_string_buffer(18000)
    targets.begin([binding(owner, shape=(9000, 1), strides=(2, 1), offset=0)])
    with pytest.raises(Exception):
        targets.read_dense(
            "remote",
            ctypes.addressof(source),
            9000,
            [fragment(rows=9000, columns=1, width=1)],
            1,
        )
    assert len(engine.calls) == 2
    assert max(len(call[3]) for call in engine.calls) <= 8192
    assert targets.poisoned
    assert transport.drain_pending() == ()
    with pytest.raises(RuntimeError):
        targets.end()
    with pytest.raises(RuntimeError):
        targets.release()
    transport.close()


def test_framework_layout_validation_and_owner_replacement():
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    targets.begin([view])

    def stale(_binding):
        raise ValueError("framework layout changed")

    with pytest.raises(ValueError, match="layout changed"):
        targets.read_dense("remote", 1024, 6, [fragment()], 1, validate_target=stale)
    assert engine.calls == []
    targets.end(retain_registration=True)
    replacement = object()
    changed = replace(view, owner=replacement)
    targets.begin([changed])
    assert engine.unregistrations == [view.storage_address]
    assert len(engine.registrations) == 2
    targets.end()
    transport.close()


def test_second_batch_unknown_keeps_generation_poisoned_after_terminal_drain():
    engine = CopyEngine()
    engine.unknown_call = 2
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(9000)
    owner = ctypes.create_string_buffer(18000)
    targets.begin([binding(owner, shape=(9000, 1), strides=(2, 1), offset=0)])
    with pytest.raises(TransferCompletionUnknownError):
        targets.read_dense(
            "remote",
            ctypes.addressof(source),
            9000,
            [fragment(rows=9000, columns=1, width=1)],
            1,
        )
    assert targets.poisoned and transport.poisoned
    with pytest.raises(RuntimeError):
        transport.close()
    engine.ticket.status = "FAILED_DRAINED"
    assert transport.drain_pending() == ()
    assert not transport.poisoned and targets.poisoned
    with pytest.raises(RuntimeError):
        targets.begin([])
    transport.close()


@pytest.mark.parametrize(
    "change",
    [
        {"row_count": 0},
        {"source_byte_offset": -1},
        {"source_byte_count": 5},
        {"target_column_offset": 1},
        {"source_column_offset": 1},
        {"target_fragment_id": "missing"},
        {"row_count": True},
    ],
)
def test_invalid_dense_geometry_submits_nothing(change):
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    targets.begin([binding(owner)])
    with pytest.raises(ValueError):
        targets.read_dense("remote", 1024, 6, [replace(fragment(), **change)], 1)
    assert engine.calls == []
    targets.end()
    transport.close()


def test_million_row_lowering_does_not_allocate_row_fragments():
    owner = ctypes.create_string_buffer(2_000_000)
    view = binding(owner, shape=(1_000_000, 1), strides=(2, 1), offset=0)
    dense = fragment(rows=1_000_000, columns=1, width=1)
    tracemalloc.start()
    try:
        spans = dense_fragment_spans(dense, view)
        assert sum(size for _, _, size in islice(spans, 8192)) == 8192
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 256 * 1024


class _ScatterCopyEngine(CopyEngine):
    def __init__(self):
        super().__init__()
        self.scatter_groups = []

    def scatter_transfer_sync_read_with_ticket(
        self,
        endpoint,
        local_bases,
        local_caps,
        remote_bases,
        remote_caps,
        local_offsets,
        remote_offsets,
        sizes,
    ):
        self.scatter_groups.append((len(local_bases), sum(len(s) for s in sizes)))
        for l_base, r_base, l_offs, r_offs, szs in zip(
            local_bases, remote_bases, local_offsets, remote_offsets, sizes
        ):
            for l_off, r_off, sz in zip(l_offs, r_offs, szs):
                ctypes.memmove(l_base + l_off, r_base + r_off, sz)
        self.ticket = Ticket("COMPLETED")
        return self.ticket


@pytest.mark.parametrize("use_snapshot", [False, True])
def test_strided_multi_batch_scatter_memmove_and_coalescing(use_snapshot):
    engine = _ScatterCopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    rows, src_cols, sc, width, stride = 3000, 8, 2, 4, 6
    src_bytes = bytearray(((i * 37 + 13) % 251) for i in range(3 * rows * src_cols))
    source = ctypes.create_string_buffer(bytes(src_bytes), len(src_bytes))
    alloc1 = ctypes.create_string_buffer(
        b"\xaa" * (2 * rows * stride), 2 * rows * stride
    )
    alloc2 = ctypes.create_string_buffer(b"\xbb" * (rows * stride), rows * stride)
    views = (
        binding(alloc1, name="t0", shape=(rows, width), strides=(stride, 1), offset=0),
        binding(
            alloc1,
            name="t1",
            shape=(rows, width),
            strides=(stride, 1),
            offset=rows * stride,
        ),
        binding(alloc2, name="t2", shape=(rows, width), strides=(stride, 1), offset=0),
    )
    if use_snapshot:
        bound = DenseBindingSnapshot(
            geometry=DenseBindingGeometry(
                tuple(v.placement_fragment_id for v in views),
                tuple(v.fragment_id for v in views),
                tuple(v.worker_id for v in views),
                tuple(v.endpoint for v in views),
            ),
            allocations=(
                (ctypes.addressof(alloc1), ctypes.sizeof(alloc1), alloc1),
                (ctypes.addressof(alloc2), ctypes.sizeof(alloc2), alloc2),
            ),
            allocation_indices=(0, 0, 1),
            addresses=tuple(v.address for v in views),
            nbytes=tuple(v.nbytes for v in views),
            devices=tuple(v.device for v in views),
            itemsizes=tuple(v.itemsize for v in views),
            local_shapes=tuple(v.local_shape for v in views),
            strides_bytes=tuple(v.strides_bytes for v in views),
            storage_offsets=tuple(v.storage_offset_bytes for v in views),
        )
    else:
        bound = views
    targets.begin(bound)
    frags = [
        TiledCOODenseFragment(
            i * rows * src_cols,
            rows * src_cols,
            rows,
            src_cols,
            f"t{i}",
            0,
            0,
            sc,
            width,
        )
        for i in range(3)
    ]
    assert targets.read_dense(
        "remote", ctypes.addressof(source), len(src_bytes), frags, 1
    ) == (None, 3 * rows * width)
    assert engine.scatter_groups == [(2, 8192), (1, 808)]
    assert targets.metrics["transfer_segments"] == 3 * rows
    expected1 = bytearray()
    for i in range(2):
        base_off = i * rows * src_cols
        for r in range(rows):
            row_start = base_off + r * src_cols + sc
            expected1.extend(src_bytes[row_start : row_start + width])
            expected1.extend(b"\xaa\xaa")
    expected2 = bytearray()
    base_off = 2 * rows * src_cols
    for r in range(rows):
        row_start = base_off + r * src_cols + sc
        expected2.extend(src_bytes[row_start : row_start + width])
        expected2.extend(b"\xbb\xbb")
    assert alloc1.raw == bytes(expected1)
    assert alloc2.raw == bytes(expected2)
    targets.end()
    transport.close()


def test_read_into_targets_coalesces_consecutive_spans_and_dedups_owners():
    engine = _ScatterCopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    source = ctypes.create_string_buffer(b"abcdefghijkl")
    dst1 = ctypes.create_string_buffer(b"\x00" * 12, 12)
    dst2 = ctypes.create_string_buffer(b"\x00" * 12, 12)
    p1, p2 = ctypes.addressof(dst1), ctypes.addressof(dst2)
    transport.register_buffer(p1, 12, dst1)
    transport.register_buffer(p2, 12, dst2)
    seen_resources = []
    orig_exec = transport.execute_batch

    def spy_exec(batch, direction, resources=()):
        seen_resources.append(resources)
        return orig_exec(batch, direction, resources=resources)

    transport.execute_batch = spy_exec
    transport.read_into_targets(
        "remote",
        ctypes.addressof(source),
        12,
        [
            (0, p1 + 0, 2, dst1),
            (2, p1 + 4, 2, dst1),
            (4, p2 + 2, 2, dst2),
            (6, p2 + 6, 2, dst2),
            (8, p1 + 8, 2, dst1),
        ],
    )
    assert engine.scatter_groups == [(3, 5)]
    assert seen_resources == [(dst1, dst2)]
    assert dst1.raw == b"ab\x00\x00cd\x00\x00ij\x00\x00"
    assert dst2.raw == b"\x00\x00ef\x00\x00gh\x00\x00\x00\x00"
    transport.close()


def test_overlapping_owner_registrations_reject_before_any_transfer():
    engine = _ScatterCopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(b"\x01" * (8192 * 4 + 16))
    # Two registrations on the same owner: [base, base+100) and [base+50, base+150)
    # overlap at base+60 (mirroring [1000,1100) / [1050,1150) targeting 1060).
    ok_buf = ctypes.create_string_buffer(8192 * 4)
    overlap_buf = ctypes.create_string_buffer(200)
    overlap_base = ctypes.addressof(overlap_buf)
    views = (
        binding(ok_buf, name="ok", shape=(8192, 2), strides=(4, 1), offset=0),
        binding(overlap_buf, name="ambig", shape=(1, 4), strides=(4, 1), offset=60),
    )
    # Manually register overlapping second window on the same owner after begin().
    targets.begin(views)
    transport._owner_allocations[id(overlap_buf)][overlap_base] = 100
    transport.registered[overlap_base] = 100
    transport.register_buffer(overlap_base + 50, 100, owner=overlap_buf)
    overlap_view = RuntimeBindingFragment(
        placement_fragment_id="ambig",
        fragment_id="ambig",
        worker_id="w0",
        endpoint="local",
        address=overlap_base + 60,
        nbytes=4,
        device="cpu",
        itemsize=1,
        local_shape=(1, 4),
        strides_bytes=(4, 1),
        storage_address=overlap_base,
        storage_nbytes=100,
        storage_offset_bytes=60,
        owner=overlap_buf,
    )
    targets.bindings["ambig"] = overlap_view
    frags = [
        TiledCOODenseFragment(0, 8192 * 4, 8192, 4, "ok", 0, 0, 0, 2),
        TiledCOODenseFragment(8192 * 4, 4, 1, 4, "ambig", 0, 0, 0, 4),
    ]
    with pytest.raises(ValueError, match="one retained registration"):
        targets.read_dense("remote", ctypes.addressof(source), len(source), frags, 1)
    assert engine.scatter_groups == []
    assert not targets.poisoned
    transport.unregister_buffer(overlap_base + 50)
    targets.end()
    transport.close()


@pytest.mark.parametrize(
    "rows,expected_groups", [(8192, [(1, 8192)]), (8193, [(1, 8192), (1, 1)])]
)
def test_read_dense_8192_batch_boundary(rows, expected_groups):
    engine = _ScatterCopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(rows * 4)
    dst = ctypes.create_string_buffer(rows * 4)
    targets.begin((binding(dst, name="t0", shape=(rows, 2), strides=(4, 1), offset=0),))
    frag = TiledCOODenseFragment(0, rows * 4, rows, 4, "t0", 0, 0, 0, 2)
    assert targets.read_dense(
        "remote", ctypes.addressof(source), len(source), [frag], 1
    ) == (
        None,
        rows * 2,
    )
    assert engine.scatter_groups == expected_groups
    targets.end()
    transport.close()
