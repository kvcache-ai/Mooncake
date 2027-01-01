"""Prefix, range-completion and lifetime contracts using an independent byte oracle."""

import ctypes
from dataclasses import replace
from threading import Barrier, Event
from unittest.mock import patch

import pytest
from _store_test_utils import ORDERS, SOURCE, TARGET, build
from mooncake.reshard.kv_cache import (
    ByteSlice,
    GatherPageReader,
    ObjectGeometry,
    StoreReadTarget,
    encode_gather_object_header,
)
from mooncake.reshard.kv_cache._store import gather


class Store:
    def __init__(self, objects):
        self.objects = objects
        self.swap = None

    def prepare_get_into_ranges_snapshot(self, keys):
        return self.objects

    def get_into_ranges_from_snapshot(self, snap, ptrs, keys, dst, src, sizes):
        if len(ptrs) == 2 and self.swap:
            snap.update(self.swap)
        results = []
        for ptr, names, ds, ss, nn in zip(ptrs, keys, dst, src, sizes, strict=True):
            group = []
            for name, offsets, starts, lengths in zip(names, ds, ss, nn, strict=True):
                buf = snap.get(name, b"")
                actual = []
                for off, start, n in zip(offsets, starts, lengths, strict=True):
                    data = buf[start : start + n]
                    ctypes.memmove(ptr + off, bytes(data), len(data))
                    actual.append(len(data))
                group.append(actual)
            results.append(group)
        return results


def test_gather_cache_source_only_and_plans_per_binding():
    src, buf = build(ORDERS[2], SOURCE, pad=2)
    blob = encode_gather_object_header(src) + b"".join(buf)
    store = Store({"a": blob, "b": blob})
    targets = []
    owners = []
    expected = []
    for selection, order in zip(TARGET[:2], ORDERS[:2]):
        dst, mem = build(order, [selection], pad=3, fill=False)
        _, oracle = build(order, [selection], pad=3)
        owners.append(mem[0])
        expected.append(oracle[0])
        targets.append(
            StoreReadTarget(dst, ctypes.addressof(ctypes.c_char.from_buffer(mem[0])))
        )
    reader = GatherPageReader(
        store, targets[0], bytearray(4096), additional_targets=targets[1:]
    )
    with (
        patch.object(gather, "decode_geometry", wraps=gather.decode_geometry) as decode,
        patch.object(reader, "_plan", wraps=reader._plan) as plan,
    ):
        for target, mem, want in zip(targets, owners, expected):
            for key in ["a", "b"]:
                mem[:] = bytes([255]) * len(mem)
                assert reader.batch_get_into(
                    [key], [target.address], [len(mem)], target_manifest=target
                ) == [target.geometry.useful_bytes]
                assert mem == want
        assert decode.call_count == 1 and plan.call_count == 2
        second, buf = build(ORDERS[1], SOURCE, pad=2)
        next_blob = encode_gather_object_header(second) + b"".join(buf)
        store.swap = {"a": next_blob}
        assert reader.batch_get_into(
            ["a"], [target.address], [len(mem)], target_manifest=target
        ) == [-1]
        store.swap = None
        assert reader.batch_get_into(
            ["a"], [target.address], [len(mem)], target_manifest=target
        ) == [target.geometry.useful_bytes]
        assert decode.call_count == 2 and plan.call_count == 3
        assert reader.batch_get_into(
            ["missing"], [target.address], [len(mem)], target_manifest=target
        ) == [-1]
        with pytest.raises(ValueError, match="unknown target"):
            reader.batch_get_into(
                ["a"], [target.address], [len(mem)], target_manifest=replace(target)
            )


def test_short_reads_invalid_destinations_and_oversize_pages():
    src, data = build(ORDERS[0], SOURCE, pad=2)
    dst, mem = build(ORDERS[3], [TARGET[0]], pad=2, fill=False)
    size = len(mem[0])
    pool = bytearray(2 * size)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    target = StoreReadTarget(replace(dst, part_sizes=(len(pool),)), ptr)
    blob = encode_gather_object_header(src) + b"".join(data)
    s = Store({"ok": blob, "short": blob[: len(encode_gather_object_header(src))]})
    r = GatherPageReader(s, target, bytearray(4096))
    assert r.batch_get_into(["ok", "short"], [ptr, ptr + size], [size, size]) == [
        dst.useful_bytes,
        -1,
    ]
    with pytest.raises(ValueError, match="overlap"):
        r.batch_get_into(["ok", "ok"], [ptr, ptr], [size, size])
    with pytest.raises(ValueError, match="outside"):
        r.batch_get_into(["ok"], [ptr - 1], [size])
    with pytest.raises(ValueError, match="budget"):
        GatherPageReader(
            s, target, bytearray(4096), max_batch_operations=1
        ).batch_get_into(["ok"], [ptr], [size])


def test_layer_first_slots_check_live_intervals_without_expansion():
    src = ObjectGeometry((6,), 1, (6,), (ByteSlice((0,), (6,), 0, (1,)),))
    header = encode_gather_object_header(src)
    store = Store({name: header + name.encode() * 6 for name in "abc"})
    pool = bytearray(37)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    layout = ObjectGeometry(
        (6,),
        1,
        (len(pool),),
        (ByteSlice((0,), (2,), 1, (1,)), ByteSlice((2,), (4,), 15, (1,))),
    )
    reader = GatherPageReader(store, StoreReadTarget(layout, ptr), bytearray(4096))

    def read(*offsets):
        return reader.batch_get_into(
            list("abc"[: len(offsets)]),
            [ptr + off for off in offsets],
            [19] * len(offsets),
        )

    # The last copy of the first span ends exactly where the second starts.
    with patch.object(gather, "disjoint", side_effect=AssertionError("expanded slots")):
        assert read(12, 0, 4) == [6] * 3
        assert pool[13:15] == b"aa" and pool[15:23] == b"bbbbcccc"
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        read(12, 0, 3)  # Only the wider second span overlaps.
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        read(12, 0, 0)

    # Spans from different slots can also interleave. The general check
    # must still distinguish touching endpoints from a one-byte overlap.
    assert read(0, 18) == [6, 6]
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        read(0, 17)
    reader.close()


def test_gather_interleaved_slots():
    src = ObjectGeometry((4,), 1, (4,), (ByteSlice((0,), (4,), 0, (1,)),))
    header = encode_gather_object_header(src)
    store = Store({name: header + name.encode() * 4 for name in "abc"})
    pool = bytearray(17)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    # Slots at offsets 0 and 4 are disjoint at bytes 0, 5, 10, 12.
    layout = ObjectGeometry(
        (4,),
        1,
        (len(pool),),
        (ByteSlice((0,), (3,), 0, (5,)), ByteSlice((3,), (1,), 12, (1,))),
    )
    reader = GatherPageReader(store, StoreReadTarget(layout, ptr), bytearray(4096))
    with patch.object(gather, "disjoint", wraps=gather.disjoint) as check:
        assert reader.batch_get_into(["a", "b"], [ptr, ptr + 4], [13, 13]) == [4, 4]
        check.assert_not_called()
    assert pool[10:17] == b"a\0a\0b\0b"
    # Three slots leave just the final two spans interleaved.
    with patch.object(gather, "disjoint", wraps=gather.disjoint) as check:
        assert (
            reader.batch_get_into(["a", "b", "c"], [ptr, ptr + 4, ptr + 1], [13] * 3)
            == [4] * 3
        )
        assert len(check.call_args.args[0]) == 6
    assert pool[10:17] == b"acacb\0b"
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        reader.batch_get_into(["a", "b", "c"], [ptr, ptr + 4, ptr + 2], [13] * 3)
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        reader.batch_get_into(["a", "b"], [ptr, ptr + 2], [13, 13])
    reader.close()


def test_gather_periodic_slots_check_wraparound():
    # Width 2 at offsets 0, 7, 14. Slot starts 6, 9 and 18 occupy
    # residues 6, 2 and 4, including a lane crossing the period boundary.
    src = ObjectGeometry((3, 2), 1, (6,), (ByteSlice((0, 0), (3, 2), 0, (2, 1)),))
    header = encode_gather_object_header(src)
    store = Store({name: header + name.encode() * 6 for name in "abc"})
    pool = bytearray(34)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    layout = ObjectGeometry(
        (3, 2), 1, (len(pool),), (ByteSlice((0, 0), (3, 2), 0, (7, 1)),)
    )
    reader = GatherPageReader(store, StoreReadTarget(layout, ptr), bytearray(4096))
    with patch.object(gather, "disjoint", wraps=gather.disjoint) as check:
        assert (
            reader.batch_get_into(
                ["a", "b", "c"], [ptr + 6, ptr + 9, ptr + 18], [16] * 3
            )
            == [6] * 3
        )
        check.assert_not_called()
    assert pool[18:25] == b"ccaa\0bb"
    # Starts 6 and 14 have residues 6 and 0 and meet at byte 14.
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        reader.batch_get_into(["a", "b", "c"], [ptr + 6, ptr + 9, ptr + 14], [16] * 3)
    reader.close()


def test_gather_slot_stride():
    src = ObjectGeometry((3,), 1, (3,), (ByteSlice((0,), (3,), 0, (1,)),))
    header = encode_gather_object_header(src)
    keys = list("abcd")
    store = Store({name: header + name.encode() * 3 for name in keys})
    pool = bytearray(18)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    layout = ObjectGeometry((3,), 1, (18,), (ByteSlice((0,), (3,), 0, (4,)),))
    reader = GatherPageReader(store, StoreReadTarget(layout, ptr), bytearray(4096))
    # Slot stride 3 and span stride 4 give distinct residues of 0, 1 and 2.
    with patch.object(gather, "disjoint", wraps=gather.disjoint) as check:
        assert (
            reader.batch_get_into(keys, [ptr, ptr + 3, ptr + 6, ptr + 9], [9] * 4)
            == [3] * 4
        )
        check.assert_not_called()
    assert pool[::3] == b"abcd\0\0"
    assert pool[4::3] == b"abcd\0"
    assert pool[8::3] == b"abcd"
    # A stride of two repeats lanes. The third slot aliases byte 4 of the first.
    with pytest.raises(ValueError, match="overlapping physical bytes"):
        reader.batch_get_into(keys, [ptr, ptr + 2, ptr + 4, ptr + 6], [9] * 4)
    reader.close()


def test_gather_alias_budget_only_for_intersecting_extents():
    # 3200 slots x 3200 spans exceeds the expansion budget.
    n = 3200
    spans = tuple((2 * i, 2 * i + 1) for i in range(n))
    extent = spans[-1][1]
    offsets = [i * extent for i in range(n)]
    gather._check_slot_spans(offsets, spans)
    offsets[-1] -= 1
    with pytest.raises(ValueError, match="Gather alias validation budget exceeded"):
        gather._check_slot_spans(offsets, spans)


def test_long_header_and_bad_body():
    n = 1100
    geo = ObjectGeometry(
        (n,), 1, (n,), tuple(ByteSlice((i,), (1,), n - i - 1, (1,)) for i in range(n))
    )
    header = encode_gather_object_header(geo)
    assert len(header) > 4096
    corrupt = bytearray(header)
    corrupt[gather._PREFIX.size] ^= 1
    s = Store({"x": corrupt + bytes(n)})
    pool = bytearray(n)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    target = StoreReadTarget(
        ObjectGeometry((n,), 1, (n,), (ByteSlice((0,), (n,), 0, (1,)),)), ptr
    )
    reader = GatherPageReader(s, target, bytearray(4096))
    assert reader.batch_get_into(["x"], [ptr], [n]) == [-1]
    data = bytes(i % 251 for i in range(n))
    s.objects["x"] = header + data
    assert reader.batch_get_into(["x"], [ptr], [n]) == [n]
    assert pool == data[::-1]


def test_bounded_caches_evict_and_reread_fingerprints():
    dst = ObjectGeometry((1,), 1, (1,), (ByteSlice((0,), (1,), 0, (1,)),))
    pool = bytearray(1)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    store = Store({})
    reader = GatherPageReader(store, StoreReadTarget(dst, ptr), bytearray(4096))
    with (
        patch.object(gather, "decode_geometry", wraps=gather.decode_geometry) as decode,
        patch.object(reader, "_plan", wraps=reader._plan) as plan,
    ):
        for padding in [*range(65), 0]:
            geometry = ObjectGeometry(
                (1,), 1, (padding + 1,), (ByteSlice((0,), (1,), padding, (1,)),)
            )
            store.objects["page"] = (
                encode_gather_object_header(geometry)
                + bytes(padding)
                + bytes([padding])
            )
            assert (
                reader.batch_get_into(["page"], [ptr], [1]) == [1]
                and pool[0] == padding
            )
        assert decode.call_count == plan.call_count == 66
        assert len(reader._cache) == len(reader._plans) == 64


def test_gather_encoding_stops_at_its_body_limit(monkeypatch):
    from mooncake.reshard.kv_cache._store import serde

    geo = ObjectGeometry((1,), 1, (1,), (ByteSlice((0,), (1,), 0, (1,)),))
    canonical = serde.encode_geometry(geo)
    monkeypatch.setattr(serde, "_MAX_BODY", len(canonical))
    header = encode_gather_object_header(geo)
    assert (
        header[gather._PREFIX.size : gather._PREFIX.size + len(canonical)] == canonical
    )
    monkeypatch.setattr(serde, "_MAX_BODY", len(canonical) - 1)
    with pytest.raises(ValueError, match="encoding exceeds"):
        encode_gather_object_header(geo)
    assert serde.encode_geometry(geo) == canonical


def test_recommended_scratch_reads_max_manifest_in_one_body_request():
    import hashlib

    from mooncake.reshard.kv_cache import GATHER_HEADER_BYTES, encode_geometry
    from mooncake.reshard.kv_cache._store import serde

    geo = ObjectGeometry((1,), 1, (1,), (ByteSlice((0,), (1,), 0, (1,)),))
    # JSON permits trailing whitespace. Exercise the real wire ceiling while
    # keeping the test geometry small and the expected payload unambiguous.
    body = encode_geometry(geo).ljust(serde._MAX_BODY, b" ")
    prefix = gather._PREFIX.pack(b"MCOB", len(body), hashlib.sha256(body).digest())
    key = "large"
    store = Store({key: prefix + body + b"x"})
    pool = bytearray(1)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    binding = StoreReadTarget(geo, ptr)
    with pytest.raises(ValueError, match="insufficient"):
        GatherPageReader(store, binding, bytearray(GATHER_HEADER_BYTES - 1))
    assert GatherPageReader.scratch_bytes(30000) == 30000 * gather._PREFIX.size
    reader = GatherPageReader(
        store, binding, bytearray(GatherPageReader.scratch_bytes(1))
    )
    with patch.object(
        store,
        "get_into_ranges_from_snapshot",
        wraps=store.get_into_ranges_from_snapshot,
    ) as read:
        assert reader.batch_get_into([key], [ptr], [1]) == [1]
        assert [call.args[5] for call in read.call_args_list] == [
            [[[len(prefix)]]],
            [[[len(body)]]],
            [[[1]], [[len(prefix)]]],
        ]
    assert pool == b"x"


def _fragmented_reader(*, scratch_size=16384, **kwargs):
    shape = (8, 8)
    source = ObjectGeometry(shape, 1, (64,), (ByteSlice((0, 0), shape, 0, (1, 8)),))
    keys = [str(i) for i in range(33)]
    header = encode_gather_object_header(source)
    store = Store({k: header + bytes(range(i, i + 64)) for i, k in enumerate(keys)})
    pool = bytearray(len(keys) * 64)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    target = ObjectGeometry(
        shape, 1, (len(pool),), (ByteSlice((0, 0), shape, 0, (8, 1)),)
    )
    reader = GatherPageReader(
        store, StoreReadTarget(target, ptr), bytearray(scratch_size), **kwargs
    )
    ptrs = [ptr + i * 64 for i in reversed(range(len(keys)))]
    return reader, store, pool, (keys, ptrs, [64] * len(keys))


@pytest.mark.parametrize("width", [0, -1, True, None, 2.0, "2"])
def test_invalid_parallelism(width):
    with pytest.raises(ValueError, match="max_inflight_batches"):
        _fragmented_reader(max_inflight_batches=width)


@pytest.mark.parametrize(
    "kwargs", [{}, {"max_inflight_batches": 2, "scratch_size": 4096}]
)
def test_serial_default_and_small_scratch_fallback(kwargs):
    reader, _, pool, args = _fragmented_reader(**kwargs)
    assert reader.max_inflight_batches == kwargs.get("max_inflight_batches", 1)
    for _ in range(2):
        assert reader.batch_get_into(*args) == [64] * 33
    assert reader._workers is None
    reader.close()


@pytest.mark.parametrize("width", [2, 4])
def test_parallel_payloads_use_distinct_snapshots_and_scratch(width):
    reader, store, pool, args = _fragmented_reader(max_inflight_batches=width)
    assert reader.batch_get_into(*args) == [64] * 33
    pool[:] = bytes(len(pool))
    gate = Barrier(width)
    scratch = set()
    snapshots = []
    read = store.get_into_ranges_from_snapshot

    def observe(snapshot, ptrs, *rest):
        if len(ptrs) == 2:
            snapshots.append(snapshot)
            scratch.add(ptrs[-1])
            gate.wait(timeout=5)
        return read(snapshot, ptrs, *rest)

    with patch.object(
        store,
        "prepare_get_into_ranges_snapshot",
        side_effect=lambda keys: store.objects.copy(),
    ), patch.object(store, "get_into_ranges_from_snapshot", side_effect=observe):
        assert reader.batch_get_into(*args) == [64] * 33
    assert len({id(s) for s in snapshots}) == len(scratch) == width
    assert pool == bytes(
        i + j * 8 + k for i in reversed(range(33)) for k in range(8) for j in range(8)
    )
    keys, ptrs, sizes = args
    with pytest.raises(ValueError, match="overlap"):
        reader.batch_get_into(keys, ptrs[:-1] + [ptrs[0]], sizes)
    store.objects["9"] = store.objects["9"][:-1]
    assert reader.batch_get_into(*args) == [64] * 9 + [-1] * 24
    reader.close()
    reader.close()
    with pytest.raises(RuntimeError, match="closed"):
        reader.batch_get_into(*args)


def test_parallel_read_drains_siblings_before_propagating_errors():
    reader, store, _, args = _fragmented_reader(max_inflight_batches=2)
    assert reader.batch_get_into(*args) == [64] * 33
    ready = Barrier(2)
    drained = Event()
    read = store.get_into_ranges_from_snapshot

    def fail_one(snapshot, ptrs, keys, *rest):
        if len(ptrs) == 2:
            ready.wait(timeout=5)
            if keys[0][0] == "0":
                raise RuntimeError("payload failure")
            try:
                return read(snapshot, ptrs, keys, *rest)
            finally:
                drained.set()
        return read(snapshot, ptrs, keys, *rest)

    with patch.object(store, "get_into_ranges_from_snapshot", side_effect=fail_one):
        with pytest.raises(RuntimeError, match="payload failure"):
            reader.batch_get_into(*args)
    assert drained.is_set()
    assert reader.batch_get_into(*args) == [64] * 33
    reader.close()


def test_parallel_hint_never_replaces_current_layout_or_duplicate_key_checks():
    reader, store, pool, args = _fragmented_reader(max_inflight_batches=2)
    keys, ptrs, sizes = args
    assert reader.batch_get_into(*args) == [64] * 33
    assert reader.batch_get_into(["0"] * 33, ptrs, sizes) == [64] * 33
    assert reader._workers is None
    assert reader.batch_get_into(keys[:4], ptrs[:4], sizes[:4]) == [64] * 4
    assert reader._workers is None
    dense = ObjectGeometry((8, 8), 1, (64,), (ByteSlice((0, 0), (8, 8), 0, (8, 1)),))
    store.objects["32"] = encode_gather_object_header(dense) + bytes(range(64))
    with patch.object(
        gather, "decode_geometry", wraps=gather.decode_geometry
    ) as decode:
        assert reader.batch_get_into(*args) == [64] * 33
        assert decode.call_count == 1
    assert pool[:64] == bytes(range(64))
    reader.close()


@pytest.mark.parametrize("width", [1, 2, 4])
@pytest.mark.parametrize("failure", ["header", "budget"])
@pytest.mark.parametrize("gap", ["missing", "short"])
def test_incomplete_page_precedes_invalid_suffix(width, failure, gap):
    shape = (8, 8, 2)

    def blob(strides):
        source = ObjectGeometry(
            shape, 1, (128,), (ByteSlice((0, 0, 0), shape, 0, strides),)
        )
        return encode_gather_object_header(source) + bytes(range(128))

    keys = [str(i) for i in range(33)]
    # 64 ranges and a prefix fit exactly. The second layout needs 128 ranges.
    store = Store(dict.fromkeys(keys, blob((2, 16, 1))))
    pool = bytearray(128 * len(keys))
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(pool))
    target = ObjectGeometry(
        shape, 1, (len(pool),), (ByteSlice((0, 0, 0), shape, 0, (16, 2, 1)),)
    )
    reader = GatherPageReader(
        store,
        StoreReadTarget(target, ptr),
        bytearray(16384),
        max_batch_operations=65,
        max_inflight_batches=width,
    )
    args = (keys, [ptr + 128 * i for i in range(len(keys))], [128] * len(keys))
    try:
        assert reader.batch_get_into(*args) == [128] * 33
        valid = store.objects.pop("9")
        if gap == "short":
            store.objects["9"] = valid[:-1]
        store.objects["25"] = (
            b"!" + valid[1:] if failure == "header" else blob((1, 8, 64))
        )
        pool[:] = bytes(len(pool))
        assert reader.batch_get_into(*args) == [128] * 9 + [-1] * 24
        expected = bytes(
            (j * 8 + i) * 2 + k for i in range(8) for j in range(8) for k in range(2)
        )
        assert pool[: 9 * 128] == expected * 9
        store.objects["9"] = valid
        with pytest.raises(
            ValueError, match="prefix" if failure == "header" else "transfer budget"
        ):
            reader.batch_get_into(*args)
    finally:
        reader.close()


def test_parallel_suffix_still_reports_store_errors():
    reader, store, pool, args = _fragmented_reader(max_inflight_batches=2)
    try:
        assert reader.batch_get_into(*args) == [64] * 33
        del store.objects["9"]

        def prepare(keys):
            if "25" in keys:
                raise ValueError("backend failure")
            return store.objects

        with patch.object(
            store, "prepare_get_into_ranges_snapshot", side_effect=prepare
        ):
            with pytest.raises(ValueError, match="backend failure"):
                reader.batch_get_into(*args)
    finally:
        reader.close()


def test_distinct_cold_manifests_can_read_concurrently():
    reader, store, pool, args = _fragmented_reader(max_inflight_batches=4)
    gate = Barrier(4)
    read = store.get_into_ranges_from_snapshot

    def observe(snapshot, ptrs, keys, dst, src, sizes):
        if len(ptrs) == 1 and src[0][0][0] == gather._PREFIX.size:
            gate.wait(timeout=5)
        return read(snapshot, ptrs, keys, dst, src, sizes)

    try:
        assert reader.batch_get_into(*args) == [64] * 33
        # The first page of each worker introduces a separate fingerprint.
        for i in (0, 8, 16, 24):
            source = ObjectGeometry(
                (8, 8), 1, (65 + i,), (ByteSlice((0, 0), (8, 8), i + 1, (1, 8)),)
            )
            store.objects[str(i)] = (
                encode_gather_object_header(source)
                + bytes(i + 1)
                + bytes(range(i, i + 64))
            )
        pool[:] = bytes(len(pool))
        with patch.object(store, "get_into_ranges_from_snapshot", side_effect=observe):
            assert reader.batch_get_into(*args) == [64] * 33
        assert pool == bytes(
            i + j * 8 + k
            for i in reversed(range(33))
            for k in range(8)
            for j in range(8)
        )
    finally:
        reader.close()


@pytest.mark.parametrize("first_short", [False, True])
def test_same_cold_prefix_shares_work_but_not_an_incomplete_read(first_short):
    reader, store, pool, args = _fragmented_reader(max_inflight_batches=2)
    waiting = Event()
    wait = reader._plan_ready.wait
    read = store.get_into_ranges_from_snapshot
    body_keys = []

    def notify_waiter(*args, **kwargs):
        waiting.set()
        return wait(*args, **kwargs)

    def observe(snapshot, ptrs, keys, dst, src, sizes):
        if len(ptrs) == 1 and src[0][0][0] == gather._PREFIX.size:
            body_keys.append(keys[0][0])
            if len(body_keys) == 1:
                assert waiting.wait(timeout=5)
                if first_short:
                    return [[[0]]]
        return read(snapshot, ptrs, keys, dst, src, sizes)

    try:
        assert reader.batch_get_into(*args) == [64] * 33
        dense = ObjectGeometry(
            (8, 8), 1, (64,), (ByteSlice((0, 0), (8, 8), 0, (8, 1)),)
        )
        header = encode_gather_object_header(dense)
        for i in (0, 16):
            store.objects[str(i)] = header + bytes(range(64))
        with patch.object(
            reader._plan_ready, "wait", side_effect=notify_waiter
        ), patch.object(
            store, "get_into_ranges_from_snapshot", side_effect=observe
        ), patch.object(reader, "_plan", wraps=reader._plan) as plan:
            result = reader.batch_get_into(*args)
        assert plan.call_count == 1
        if first_short:
            assert sorted(body_keys) == ["0", "16"]
            first = int(body_keys[0])
            assert result == [64] * first + [-1] * (33 - first)
        else:
            assert len(body_keys) == 1
            assert result == [64] * 33
    finally:
        reader.close()
