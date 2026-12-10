"""Prefix, range-completion and lifetime contracts using an independent byte oracle."""

import ctypes
from dataclasses import replace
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


def target_geometry(width, n, stride=None):
    return ObjectGeometry(
        (4,),
        width,
        (n,),
        (ByteSlice((0,), (4,), 0, (width if stride is None else stride,)),),
    )


class CountingStore(Store):
    def __init__(self, objects):
        super().__init__(objects)
        self.snapshots = 0
        self.payloads = 0
        self.damage = None

    def prepare_get_into_ranges_snapshot(self, keys):
        self.snapshots += 1
        return super().prepare_get_into_ranges_snapshot(keys)

    def get_into_ranges_from_snapshot(self, snap, ptrs, keys, dst, src, sizes):
        r = super().get_into_ranges_from_snapshot(snap, ptrs, keys, dst, src, sizes)
        if len(ptrs) > 1:
            self.payloads += 1
            if self.damage == "partial":
                r[1][0][0] -= 1
            if self.damage == "proof":
                ctypes.memset(ptrs[-1] + dst[-1][1][0], 0x66, sizes[-1][1][0])
        return r


@pytest.mark.parametrize("damage", [None, "partial", "proof", "missing"])
def test_mixed_targets_report_independent_completions(damage):
    buf = bytearray(80)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
    # Interleaved views within a single registration; different element widths.
    a = StoreReadTarget(target_geometry(1, 80, 3), ptr)
    b = StoreReadTarget(target_geometry(2, 79, 3), ptr + 1)
    sa, sb = target_geometry(1, 4), target_geometry(2, 8)
    objs = {
        "x": encode_gather_object_header(sa) + b"ABCD",
        "y": encode_gather_object_header(sb) + b"01234567",
    }
    st = CountingStore(objs)
    r = GatherPageReader(st, a, bytearray(4096), additional_targets=(b,))

    def read(x):
        return r.batch_get_into(
            ["x", "y"], [ptr + x, ptr + x + 1], [12, 11], targets=[a, b]
        )

    assert read(0) == [4, 8] and buf[:12] == b"A01B23C45D67"
    st.snapshots = st.payloads = 0
    st.damage = damage
    if damage == "missing":
        del st.objects["y"]
    assert read(12) == ([4, 8] if damage is None else [4, -1])
    assert (st.snapshots, st.payloads) == (1, 1)
    with pytest.raises(ValueError):
        r.batch_get_into(["x", "y"], [ptr, ptr + 80], [12, 11], targets=[a, b])


def test_ordered_pages_and_independent_objects_report_short_reads():
    buf = bytearray(20)
    target = StoreReadTarget.from_host_buffer(
        target_geometry(1, 16), memoryview(buf)[4:]
    )
    ptr = target.address
    assert ptr == ctypes.addressof(ctypes.c_char.from_buffer(buf)) + 4
    header = encode_gather_object_header(target_geometry(1, 4))
    store = CountingStore({"a": header + b"abcd", "b": header + b"WXYZ"})
    reader = GatherPageReader(store, target, bytearray(4096))
    args = (["a", "missing", "b"], [ptr, ptr + 4, ptr + 8], [4, 4, 4])
    assert reader.batch_get_into(*args, target_manifest=target) == [4, -1, -1]
    assert reader.batch_get_into(*args, targets=[target] * 3) == [4, -1, 4]
    assert buf[12:16] == b"WXYZ" and buf[:4] == bytes(4)
    assert reader.batch_get_into([], [], [], targets=[]) == []
    with pytest.raises(ValueError, match="either target_manifest or targets"):
        reader.batch_get_into(*args, target_manifest=target, targets=[target] * 3)
    with pytest.raises(ValueError, match="length"):
        reader.batch_get_into(*args, targets=[target])


def test_overlapping_targets_are_ordered_and_combined_budget_is_bounded():
    buf = bytearray(32)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
    a = StoreReadTarget(target_geometry(1, 32), ptr)
    head = encode_gather_object_header(target_geometry(1, 4))
    st = CountingStore({"x": head + b"abcd", "y": head + b"WXYZ"})
    r = GatherPageReader(st, a, bytearray(4096), max_batch_operations=2)
    assert r.batch_get_into_targets(
        ["x", "y"], [ptr, ptr + 2], [4, 4], targets=[a, a]
    ) == [4, 4]
    assert buf[:6] == b"abWXYZ" and st.snapshots == 2
    st.snapshots = st.payloads = 0
    assert r.batch_get_into_targets(
        ["x", "y"], [ptr, ptr + 4], [4, 4], targets=[a, a]
    ) == [4, 4]
    assert buf[:8] == b"abcdWXYZ" and (st.snapshots, st.payloads) == (1, 2)


@pytest.mark.parametrize(
    "mode", ["compact", "no_numpy", "small_scratch", "address_only"]
)
def test_coalesced_reads_verify_each_page_before_scattering(mode, monkeypatch):
    from mooncake.reshard.kv_cache._store import coalesced_read

    if mode == "no_numpy":
        monkeypatch.setattr(coalesced_read, "find_spec", lambda _: None)
    import numpy as np

    shape = (32, 8, 16)
    page = np.arange(4096, dtype=np.uint16).astype(np.uint8).reshape(shape)
    source = ObjectGeometry(
        shape, 1, (page.nbytes,), (ByteSlice((0, 0, 0), shape, 0, page.strides),)
    )
    header = encode_gather_object_header(source)
    target_strides = (16, 32 * 16, 1)
    memory = np.full((3, 8, 32, 16), 211, dtype=np.uint8)
    geometry = ObjectGeometry(
        shape, 1, (memory.nbytes,), (ByteSlice((0, 0, 0), shape, 0, target_strides),)
    )
    target = (
        StoreReadTarget(geometry, memory.ctypes.data)
        if mode == "address_only"
        else StoreReadTarget.from_host_buffer(geometry, memoryview(memory))
    )
    keys = ["a", "b", "c"]
    store = Store({key: header + (page + i).tobytes() for i, key in enumerate(keys)})
    reader = GatherPageReader(
        store, target, bytearray(4096 if mode == "small_scratch" else 64 << 10)
    )
    order = [2, 0, 1]
    addresses = [memory[i].ctypes.data for i in order]
    assert (
        reader.batch_get_into(keys, addresses, [page.nbytes] * 3) == [page.nbytes] * 3
    )
    plan = next(iter(reader._plans.values()))
    if mode != "compact":
        assert plan.coalesced_read is None
    else:
        assert plan.coalesced_read is not None and len(plan.coalesced_read.src) == 1
    for i, slot in enumerate(order):
        np.testing.assert_array_equal(memory[slot], (page + i).transpose(1, 0, 2))
    memory.fill(211)
    store.objects["b"] = store.objects["b"][:-1]
    assert reader.batch_get_into(keys, addresses, [page.nbytes] * 3) == [
        page.nbytes,
        -1,
        -1,
    ]
    if mode == "compact":
        assert np.all(memory[order[1:]] == 211)


def test_host_buffer_must_match_the_registration():
    data = bytearray(32)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(data))
    geom = target_geometry(1, 16)
    for view in (
        memoryview(bytes(data)),
        memoryview(data)[::2],
        memoryview(data)[:8],
        memoryview(data)[1:],
    ):
        with pytest.raises(ValueError, match="host_buffer"):
            StoreReadTarget(geom, ptr, host_buffer=view)
    for view in (memoryview(bytes(data)), memoryview(data)[::2], memoryview(data)[:8]):
        with pytest.raises(ValueError, match="host_buffer"):
            StoreReadTarget.from_host_buffer(geom, view)
    source = memoryview(data)
    target = StoreReadTarget(geom, ptr, host_buffer=source)
    source.release()
    assert target.host_buffer is not None
    target.host_buffer[0] = 31
    assert data[0] == 31


@pytest.mark.parametrize("rank", [30, 31, 32])
def test_high_rank_gather_into_strided_host_slots(rank):
    np = pytest.importorskip("numpy")
    shape = (2,) * 6 + (1,) * (rank - 6)
    origin = (0,) * rank
    strides = (64, 32, 16, 8, 4, 2) + (2,) * (rank - 6)
    width, payload_size, slot_size = 2, 128, 256
    source = ObjectGeometry(
        shape, width, (payload_size,), (ByteSlice(origin, shape, 0, strides),)
    )
    header = encode_gather_object_header(source)
    payloads = [bytes(range(payload_size)), bytes(reversed(range(payload_size)))]
    keys = ["first", "second"]
    store = Store(
        {key: header + data for key, data in zip(keys, payloads, strict=True)}
    )
    memory = bytearray([211]) * (3 * slot_size)
    expected = memory.copy()
    dest_strides = tuple(2 * step for step in strides)
    geometry = ObjectGeometry(
        shape, width, (len(memory),), (ByteSlice(origin, shape, 0, dest_strides),)
    )
    target = StoreReadTarget.from_host_buffer(geometry, memoryview(memory))
    reader = GatherPageReader(store, target, bytearray(4096))
    offsets = [2 * slot_size, 0]
    for base, data in zip(offsets, payloads, strict=True):
        for i in range(0, payload_size, width):
            expected[base + 2 * i : base + 2 * i + width] = data[i : i + width]

    assert (
        reader.batch_get_into(
            keys, [target.address + base for base in offsets], [slot_size] * 2
        )
        == [payload_size] * 2
    )
    assert memory == expected
    plan = next(iter(reader._plans.values()))
    assert plan.range_count == 64
    if rank <= 30 or int(np.__version__.split(".")[0]) >= 2:
        assert plan.coalesced_read is not None and len(plan.coalesced_read.src) == 1
    else:
        assert plan.coalesced_read is None
