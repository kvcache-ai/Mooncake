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
