"""Unit tests for registry discovery, Store adapter, P/D, and paged codecs."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import ctypes
import gc
import weakref
from threading import Event
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import types
from unittest.mock import patch

import pytest

from mooncake.compression import (
    DEFLATE_RAW_FORMAT_ID,
    ENTRY_POINT_GROUP,
    KV_CODEC_FORMAT_ID,
    PD_PROTOCOL_VERSION,
    BatchSlicer,
    BoundedSlotPool,
    CodecCapabilities,
    CodecRegistry,
    CompressedChunkResult,
    CompressionError,
    CapacityExceededError,
    FormatMismatchError,
    HostBufferView,
    HostDeflateProvider,
    HostStoreAdapter,
    PagedStoreAdapter,
    PartialBatchError,
    StoreCompressionAdapter,
    StoreManifest,
    TensorViewSpec,
    UnsupportedCapabilityError,
    build_pd_registration,
    coerce_host_view,
    plan_host_views,
    create_codec,
    negotiate_pd_peer,
    plan_pd_transfer_blocks,
    validate_pd_frame_header,
)


def _make_fake_structured_provider() -> object:
    class _FakeStructured:
        capabilities = CodecCapabilities(
            format_id="fp8-e4m3fn-v1-g64",
            supported_paths=frozenset({"store"}),
            memory_domain="host",
            layout_mode="tensor_structured",
            wire_framing="self_framed",
            supports_decode_into=True,
            requires_layout_metadata=True,
        )

        def format_id(self) -> str:
            return self.capabilities.format_id

        def encoded_bound(
            self, raw_bytes: int, spec: TensorViewSpec | None = None
        ) -> int:
            return raw_bytes + 4

        def encode(self, src: HostBufferView) -> bytes:
            assert src.tensor_spec is not None
            return b"ST!" + src.snapshot_bytes()

        def decode(self, frame, max_output=None, spec=None) -> bytes:
            data = memoryview(frame)
            if data[:3].tobytes() != b"ST!":
                raise FormatMismatchError("bad frame")
            return data[3:].tobytes()

        def decode_into(self, frame, dst, spec=None) -> int:
            data = self.decode(frame, spec=spec)
            dst[: len(data)] = data
            return len(data)

    return _FakeStructured()


def test_lazy_import_and_entry_point_discovery() -> None:
    src_python = str(Path(__file__).resolve().parents[2])
    code = (
        "import sys, mooncake.compression as mc\n"
        "codecs = mc.list_codecs()\n"
        "assert 'deflate-raw-v1' in codecs \n"
        "assert 'torch' not in sys.modules and 'kvserve_v1' not in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        env=dict(os.environ, PYTHONPATH=src_python),
    )

    registry = CodecRegistry(register_defaults=True)
    assert "kvserve" not in registry.list_providers(discover=False)
    with pytest.raises(TypeError, match="level"):
        registry.resolve("deflate", discover=False, level=3)
    loaded: list[str] = []

    class _MockEP:
        name = "custom-codec"
        value = "pkg:factory"

        def load(self):
            loaded.append(self.name)
            return HostDeflateProvider

    with patch("mooncake.compression.registry.entry_points", return_value=[_MockEP()]):
        assert "custom-codec" in registry.list_providers(discover=True)
        assert loaded == []
        inst = registry.resolve("custom-codec", backend="qat")
        assert isinstance(inst, HostDeflateProvider) and inst.backend == "qat"
        assert loaded == ["custom-codec"]

    deflate = create_codec("deflate")
    assert deflate.format_id() == DEFLATE_RAW_FORMAT_ID
    with pytest.raises(UnsupportedCapabilityError, match="PR #6029"):
        deflate.encode(HostBufferView(b"abc"))
    assert registry.unregister("custom-codec")


def test_native_deflate_bridge_and_refusal() -> None:
    class _LegacyStore:
        def batch_put(self, keys, vals):
            return [0] * len(keys)

        def batch_get(self, keys):
            return [b""] * len(keys)

    with pytest.raises(UnsupportedCapabilityError, match="refusing silent"):
        StoreCompressionAdapter(_LegacyStore())
    with patch.dict(os.environ, {"MOONCAKE_STORE_BACKEND": "rs"}):
        with pytest.raises(UnsupportedCapabilityError, match="rs"):
            StoreCompressionAdapter(_LegacyStore())

    class _NativeStore:
        def __init__(self) -> None:
            self.data: dict[str, bytes] = {}

        def compressed_storage_key(self, key: str) -> str:
            return f"__mc_codec__/deflate-raw-v1/{key}"

        def put_compressed(
            self, k: str, v: bytes, backend: str = "cpu", config=None
        ) -> int:
            self.data[self.compressed_storage_key(k)] = b"MCKD:" + bytes(v)
            return 0

        def get_compressed(
            self, k: str, max_output: int, backend: str = "cpu"
        ) -> bytes | None:
            raw = self.data.get(self.compressed_storage_key(k))
            if raw is None:
                return None
            if not raw.startswith(b"MCKD:"):
                raise FormatMismatchError("corrupt frame")
            return raw[5:]

        def put_compressed_batch(self, ks, vs, backend="cpu", config=None) -> int:
            for k, v in zip(ks, vs, strict=True):
                self.put_compressed(k, v, backend=backend)
            return 0

        def get_compressed_batch(self, ks, max_output: int, backend="cpu"):
            return [self.get_compressed(k, max_output, backend=backend) for k in ks]

    store = _NativeStore()
    adapter = StoreCompressionAdapter(store)
    assert isinstance(adapter, HostStoreAdapter)
    assert all(r.ok for r in adapter.put_batch(["a", "b"], [b"hello-a", b"hello-b"]))
    store.data[store.compressed_storage_key("b")] = b"CORRUPT"
    dst_a = bytearray(16)
    res = adapter.get_batch(
        ["a", "b", "missing"], dsts=[dst_a, None, None], strict=False
    )
    assert res[0].ok and res[0].bytes_read == 7 and dst_a[:7] == b"hello-a"
    assert not res[1].ok and isinstance(res[1].error, FormatMismatchError)
    assert res[2].ok and res[2].value is None
    with pytest.raises(PartialBatchError) as exc_info:
        adapter.get_batch(["a", "b"], strict=True)
    assert exc_info.value.failed_indices == (1,)

    buf = ctypes.create_string_buffer(7)
    for dest in [
        (ctypes.addressof(buf), 7),
        HostBufferView(ctypes.addressof(buf), 7),
        bytearray(7),
    ]:
        buf.raw = bytes(7)
        assert adapter.get_batch(["a"], dsts=[dest])[0].ok
        assert (bytes(dest) if isinstance(dest, bytearray) else buf.raw) == b"hello-a"

    def into(keys, ptrs, capacities, backend):
        assert (
            keys == ["a", "b", "missing", "small"]
            and capacities == [7, 7, 7, 7]
            and backend == "cpu"
        )
        ctypes.memmove(ptrs[0], b"hello-a", 7)
        return [7, -801, -704, -10]

    store.batch_get_compressed_into = into
    targets = [bytearray(12) for _ in range(5)] + [b"readonly"]
    with patch.object(store, "get_compressed_batch", side_effect=AssertionError):
        res = adapter.get_batch(
            ["a", "b", "missing", "small", "", "readonly"], dsts=targets, max_output=7
        )
        assert res[0].bytes_read == 7 and targets[0][:7] == b"hello-a"
        assert (
            isinstance(res[1].error, FormatMismatchError)
            and res[2].ok
            and res[2].bytes_read == 0
        )
        assert isinstance(res[3].error, CapacityExceededError)
        assert not res[4].ok and not res[5].ok
    cfg = types.SimpleNamespace(session_ids=["s1", "s2"], replica_num=2)
    calls = []

    def partial(keys, values, *, backend, config):
        calls.append((keys, config.session_ids))
        _NativeStore.put_compressed(store, keys[0], values[0])
        return -1

    def single(key, value, *, backend, config):
        calls.append(([key], config.session_ids))
        return 0 if key == "a" else -1

    store.put_compressed_batch = partial
    store.put_compressed = single
    res = adapter.put_batch(["a", "b"], [b"1", b"2"], replicate_config=cfg)
    assert [r.ok for r in res] == [True, False]
    assert calls == [(["a", "b"], ["s1", "s2"]), (["a"], ["s1"]), (["b"], ["s2"])]
    calls.clear()
    adapter.put_batch(
        ["a", "b"], [b"1", b"2"], replicate_config=cfg, per_item_fallback=False
    )
    assert len(calls) == 1


def test_tensor_storage_survives_view_conversions():
    class Tensor:
        def __init__(self):
            self.data = ctypes.create_string_buffer(b"KV", 2)

        def data_ptr(self):
            return ctypes.addressof(self.data)

        def numel(self):
            return 2

        def element_size(self):
            return 1

    tensor = Tensor()
    owner, storage = weakref.ref(tensor), weakref.ref(tensor.data)
    view = coerce_host_view(tensor)
    del tensor
    gc.collect()
    assert owner() is not None and storage() is not None
    view = coerce_host_view(view, tensor_spec=TensorViewSpec("fp16", 1))
    (view,) = plan_host_views([view], capabilities=HostDeflateProvider.capabilities)
    assert view.tensor_spec is None and owner() is not None
    exported = view.as_memoryview()
    del view
    assert owner() is not None and bytes(exported) == b"KV"
    del exported
    gc.collect()
    assert owner() is storage() is None


def test_discovery_waits_and_retries(monkeypatch):
    registry = CodecRegistry()
    started, release, second = Event(), Event(), Event()

    def scan(group):
        started.set()
        assert release.wait(5)
        return [
            types.SimpleNamespace(name="plug", value="mod:factory", load=lambda: 42)
        ]

    def lookup():
        second.set()
        return registry.resolve("plug")

    with patch("mooncake.compression.registry.entry_points", side_effect=ValueError):
        with pytest.raises(ValueError):
            registry.list_providers()
    monkeypatch.setattr("mooncake.compression.registry.entry_points", scan)
    with ThreadPoolExecutor(2) as pool:
        a = pool.submit(registry.resolve, "plug")
        try:
            assert started.wait(2)
            b = pool.submit(lookup)
            assert second.wait(2)
        finally:
            release.set()
        assert a.result() == b.result() == 42


def test_host_close_waits_for_decode():
    entered, resume, shutdown = Event(), Event(), Event()
    provider = _make_fake_structured_provider()

    def decode(*args, **kw):
        entered.set()
        assert resume.wait(5)
        return b"ok"

    provider.decode = decode
    closing, finish = Event(), Event()

    def stop():
        closing.set()
        assert finish.wait(5)
        shutdown.set()

    provider.shutdown = stop
    store = types.SimpleNamespace(
        put_batch=lambda *args: 0, batch_get_buffer=lambda keys: [b"x"]
    )
    adapter = StoreCompressionAdapter(store, provider)
    with ThreadPoolExecutor(1) as pool:
        task = pool.submit(adapter.get_batch, ["key"])
        try:
            assert entered.wait(2)
            with pytest.raises(TimeoutError):
                adapter.close(drain_timeout=0)
            assert not shutdown.is_set()
            with pytest.raises(RuntimeError):
                adapter.get_batch(["key"])
        finally:
            resume.set()
        assert task.result()[0].value == b"ok"
        teardown = pool.submit(adapter.close)
        try:
            assert closing.wait(2)
            with pytest.raises(TimeoutError):
                adapter.close(drain_timeout=0)
        finally:
            finish.set()
        teardown.result()
    adapter.close()
    assert shutdown.is_set()
    with pytest.raises(RuntimeError):
        adapter.put_batch([], [])


def test_self_framed_put_fallback_and_partial_isolation() -> None:
    class _CppLikeStore:
        def __init__(self) -> None:
            self.objects: dict[str, bytes] = {}
            self.fail_key = "__mc_codec__/fp8-e4m3fn-v1-g64/bad"

        def batch_is_exist(self, keys: list[str]) -> list[int]:
            return [1 if k in self.objects else 0 for k in keys]

        def put_batch(self, keys: list[str], values: list[bytes]) -> int:
            return -1

        def put(self, key: str, value: bytes) -> int:
            if key == self.fail_key:
                return -5
            self.objects[key] = bytes(value)
            return 0

        def batch_get_buffer(self, keys: list[str]):
            return [self.objects.get(k) for k in keys]

    spec = TensorViewSpec(dtype="bf16", element_count=4, shape=(2, 2))
    store = _CppLikeStore()
    adapter = StoreCompressionAdapter(store, _make_fake_structured_provider())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="TensorViewSpec"):
        adapter.put_batch(["bad"], [b"12345678"])

    put_res = adapter.put_batch(
        ["ok1", "bad", "ok2"],
        [b"12345678", b"87654321", b"abcdefgh"],
        tensor_specs=[spec, spec, spec],
    )
    assert [r.ok for r in put_res] == [True, False, True]
    assert adapter.batch_is_exist(["ok1", "bad", "ok2"]) == [1, 0, 1]

    store.objects["__mc_codec__/fp8-e4m3fn-v1-g64/ok2"] = b"BADFRAME"
    dst = bytearray(8)
    read_res = adapter.get_batch(
        ["ok1", "missing", "ok2"],
        dsts=[dst, None, None],
        tensor_specs=[spec, spec, spec],
        strict=False,
    )
    assert read_res[0].ok and read_res[0].bytes_read == 8 and bytes(dst) == b"12345678"
    assert read_res[1].ok and read_res[1].value is None
    assert not read_res[2].ok and isinstance(read_res[2].error, FormatMismatchError)


class _PagedCodec:
    capabilities = CodecCapabilities(
        KV_CODEC_FORMAT_ID,
        frozenset({"pd", "store"}),
        "device",
        "kv_paged",
        "manifest_inline",
    )
    wire_profile = hashlib.sha256(b"test-profile").hexdigest()
    alternatives = ()

    def __init__(self, slots=1):
        self.slots = [ctypes.create_string_buffer(320) for _ in range(slots)]
        self.restores = []

    def slot_count(self):
        return len(self.slots)

    def slot_buffers(self, sid):
        addr = ctypes.addressof(self.slots[sid])
        return ((addr, 256), (addr + 256, 64), (0, 0))

    def plan_chunk(self, sid, blocks, part, valid):
        return sid, blocks[0][0], part

    def compress(self, plan):
        sid, block, part = plan
        ptr = ctypes.addressof(self.slots[sid])
        ctypes.memmove(ptr, bytes((block, part)), 2)
        ctypes.memmove(ptr + 256, b"AUX0", 4)
        desc = StoreManifest(part, (2, 4, 0), 64, bytes.fromhex(self.wire_profile))
        return CompressedChunkResult(
            ((ptr, 2), (ptr + 256, 4), (0, 0)), desc.to_bytes(), 64
        )

    def decompress(self, plan, lengths, desc, *, synchronize):
        sid, block, part = plan
        payload = self.slots[sid][: lengths[0]]
        assert payload == bytes((block, part))
        self.restored = (
            sid,
            part,
            lengths[0],
            StoreManifest.from_bytes(desc).decoded_bytes,
            payload,
        )
        self.restores.append((block, part))

    def synchronize_slot(self, sid):
        pass


class _InlineStore:
    def get_into_ranges(self, ptrs, keys, dst, src, sizes):
        names = [key for [key] in keys]
        self.reads.append(names)
        assert dst == src == [[[0]]] * len(names) and sizes == [[[64]]] * len(names)
        out = []
        for addr, key in zip(ptrs, names, strict=True):
            data = self.kv.get(key, b"")[:64]
            ctypes.memmove(addr, data, len(data))
            out.append([[len(data) or -1]])
        return out


def test_pd_session_and_kv_codec_adapter():
    profile_hex = _PagedCodec.wire_profile

    class _MultiBufStore(_InlineStore):
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.registered: set[int] = set()
            self.reads = []
            self.writes = []

        def register_buffer(self, addr: int, size: int) -> int:
            self.registered.add(addr)
            return 0

        def unregister_buffer(self, addr: int) -> int:
            self.registered.discard(addr)
            return 0

        def batch_is_exist(self, keys: list[str]) -> list[int]:
            return [1 if k in self.kv else 0 for k in keys]

        def batch_put_from_multi_buffers(self, ks, ptrs_l, sizes_l):
            self.writes.append(list(ks))
            for k, ps, ss in zip(ks, ptrs_l, sizes_l, strict=True):
                self.kv[k] = b"".join(
                    ctypes.string_at(p, s) for p, s in zip(ps, ss, strict=True)
                )
            return [0] * len(ks)

        def batch_get_into_multi_buffers(self, ks, ptrs_l, sizes_l):
            self.reads.append(list(ks))
            out = []
            for k, ps, ss in zip(ks, ptrs_l, sizes_l, strict=True):
                blob = self.kv.get(k)
                if blob is None or len(blob) != sum(ss):
                    out.append(-1)
                    continue
                off = 0
                for p, s in zip(ps, ss, strict=True):
                    ctypes.memmove(p, blob[off : off + s], s)
                    off += s
                out.append(off)
            return out

    rt = provider = _PagedCodec()
    reg = build_pd_registration(provider, page_size=16, execution="decode")
    assert (
        reg["version"] == PD_PROTOCOL_VERSION
        and reg["static_offset_prefetch_supported"] is False
    )
    for local in ("encode", "decode", "both"):
        for remote in ("encode", "decode", "both", "invalid"):
            other = dict(reg, execution=remote)
            if remote == "invalid" or (remote == local and local != "both"):
                with pytest.raises(UnsupportedCapabilityError):
                    negotiate_pd_peer([profile_hex], other, local_role=local)
            else:
                negotiate_pd_peer([profile_hex], other, local_role=local)
    peer = negotiate_pd_peer(
        [profile_hex], reg, local_role="encode", expected_page_size=16
    )
    credit = peer.credits.acquire()
    assert (
        len(
            plan_pd_transfer_blocks(
                [(0x500000, 128), (0x600000, 16), (0, 0)], peer, credit
            )
        )
        == 2
    )
    peer.credits.release(credit)
    for invalid in (-1, peer.credits.slot_count, credit):
        with pytest.raises(ValueError):
            plan_pd_transfer_blocks([(42, 1), (0, 0), (0, 0)], peer, invalid)
    peer.credits.quarantine(credit)
    with pytest.raises((ValueError, RuntimeError)):
        plan_pd_transfer_blocks([(42, 1), (0, 0), (0, 0)], peer, credit)
    slot_id, lengths = validate_pd_frame_header(
        {
            "version": PD_PROTOCOL_VERSION,
            "epoch": "e1",
            "profile": profile_hex,
            "slot_id": 0,
            "lengths": [6, 4, 0],
        },
        expected_epoch="e1",
        expected_profiles=[profile_hex],
        slot_pool=BoundedSlotPool(1),
        slot_capacities=[256, 64, 0],
    )
    assert (slot_id, lengths) == (0, (6, 4, 0))

    store = _MultiBufStore()
    adapter = StoreCompressionAdapter(store, provider)
    assert len(adapter.register_header_buffers()) == 1
    st_p, written = adapter.put_paged_blocks(
        ["r1"], [[[0, 1]]], valid_tokens_by_group=[{0: 16}], parts=(0,)
    )
    assert st_p == [0] and written > 0
    assert adapter.batch_is_exist(["r1"], parts=(0,)) == [1]
    assert f"__mc_codec__/{KV_CODEC_FORMAT_ID}/{profile_hex[:16]}/r1:k" in store.kv
    rt.slots[0][:256] = b"\xff" * 256
    st_g, total_r = adapter.get_paged_blocks(
        ["r1"], [[[0, 1]]], valid_tokens_by_group=[{0: 16}], parts=(0,)
    )
    assert st_g == [0] and total_r > 0 and rt.restored == (0, 0, 2, 64, b"\x00\x00")
    # A replacement after the range read may have the same size but new boundaries.
    key = adapter.key_for_part("r1", 0)
    original = store.batch_get_into_multi_buffers

    def replace_before_read(*args):
        store.kv[key] = (
            StoreManifest(0, (3, 3, 0), 64, bytes.fromhex(profile_hex)).to_bytes()
            + b"abcdef"
        )
        return original(*args)

    store.batch_get_into_multi_buffers = replace_before_read
    rt.restores.clear()
    assert adapter.get_paged_blocks(
        ["r1"], [[[0, 1]]], valid_tokens_by_group=[{0: 16}], parts=(0,)
    )[0] == [-1]
    assert not rt.restores
    adapter.close()
    assert store.registered == set()

    batch_rt = _PagedCodec(slots=2)
    batch_store = _MultiBufStore()
    batch_adapter = StoreCompressionAdapter(batch_store, batch_rt)
    batch_adapter.register_header_buffers()
    keys = ["a", "b", "c"]
    blocks = [[[i]] for i in range(3)]
    valid = [{0: 16}] * 3
    statuses, written = batch_adapter.put_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid
    )
    assert statuses == [0, 0, 0] and written == 6 * (64 + 6)
    assert [len(call) for call in batch_store.writes] == [2, 2, 1, 1]
    assert len(batch_store.kv) == 6 and not any(
        k.endswith(":manifest") for k in batch_store.kv
    )
    # All six manifests are fetched together, then payloads double-buffer at slots//2=1.
    statuses, read = batch_adapter.get_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid
    )
    assert statuses == [0, 0, 0] and read == written + 6 * 64
    assert [len(call) for call in batch_store.reads] == [6, 1, 1, 1, 1, 1, 1]
    assert set(batch_store.reads[0]) == set(batch_store.kv)
    assert sorted(batch_rt.restores) == [
        (i, part) for i in range(3) for part in range(2)
    ]
    # Missing and corrupt manifests fail independently; the good page is restored.
    del batch_store.kv[batch_adapter.key_for_part("a", 0)]
    batch_store.kv[batch_adapter.key_for_part("b", 1)] = b"x" * 64
    batch_rt.restores.clear()
    statuses, _ = batch_adapter.get_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid
    )
    assert statuses == [-1, -1, 0] and batch_rt.restores == [(2, 0), (2, 1)]
    cfg = types.SimpleNamespace(
        session_ids=["s0", "s1", "s2"],
        prefix_positions=[0, 16, 32],
        group_ids=["a", "b", "c"],
        kv_cache_kinds=[1, 2, 3],
        residency_affinity_ids=["a", "b", "c"],
        per_key_preferred_hca_names=[["a"], ["b"], ["c"]],
        replica_num=2,
    )
    submitted = []

    def put(ks, ps, ss, config):
        submitted.append(config)
        return [-1 if "/a:" in k else 0 for k in ks]

    batch_store.batch_put_from_multi_buffers = put
    batch_adapter.slicer = BatchSlicer(3, 1024)
    statuses, _ = batch_adapter.put_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid, replicate_config=cfg
    )
    assert statuses == [-1, 0, 0]
    assert [c.group_ids for c in submitted] == [["a", "b"], ["b"], ["c"], ["c"]]
    assert submitted[0].prefix_positions == [0, 16]
    assert submitted[0].kv_cache_kinds == [1, 2] and submitted[0].replica_num == 2
    assert submitted[1].per_key_preferred_hca_names == [["b"]]
    assert cfg.group_ids == keys
    batch_adapter.close()
    assert not batch_store.registered
    narrow = StoreCompressionAdapter(batch_store, batch_rt, slicer=BatchSlicer(1, 64))
    narrow.register_header_buffers()
    statuses, _ = narrow.get_paged_blocks(
        keys[2:], blocks[2:], valid_tokens_by_group=valid[2:]
    )
    assert statuses == [0]
    assert all(len(call) == 1 for call in batch_store.reads[-4:])
    narrow.close()


def test_compression_packaging_rules() -> None:
    try:
        import tomllib
    except ModuleNotFoundError:
        import tomli as tomllib

    repo_root = Path(__file__).resolve().parents[3]
    project = tomllib.loads((repo_root / "pyproject.toml").read_text())
    assert "torch" not in project["project"]["dependencies"]
    assert (
        "../python/mooncake/compression/"
        in (repo_root / "mooncake-integration" / "CMakeLists.txt").read_text()
    )
    assert (
        'COMPRESSION_SOURCE_DIR="python/mooncake/compression"'
        in (repo_root / "scripts" / "build_wheel.sh").read_text()
    )
    assert ENTRY_POINT_GROUP == "mooncake.compression.providers"
    assert StoreManifest(0, (1,), 2, b"a" * 32).component_id == 0


def test_store_alternatives_and_async_wave_overlap() -> None:
    primary, alt = "ab" * 32, "cd" * 32
    started, overlapped = Event(), Event()

    class _Event:
        def synchronize(self):
            assert overlapped.wait(3)

    class _PipeRuntime(_PagedCodec):
        wire_profile = primary
        alternatives = (alt,)

        def __init__(self):
            super().__init__(4)
            self.seen_profiles = []

        def decompress(self, plan, lengths, desc, *, synchronize):
            if lengths[1] != 4:
                raise FormatMismatchError("wrong auxiliary size")
            self.seen_profiles.append(StoreManifest.from_bytes(desc).profile.hex())
            started.set()
            return _Event()

    class _PipeStore(_InlineStore):
        def __init__(self, rt: _PipeRuntime) -> None:
            self.rt = rt
            self.kv: dict[str, bytes] = {}
            self.reads: list[list[str]] = []

        def batch_put_from_multi_buffers(self, ks, ptrs_l, sizes_l):
            return [0] * len(ks)

        def batch_get_into_multi_buffers(self, ks, ptrs_l, sizes_l):
            self.reads.append(list(ks))
            if ks[0].endswith(":v") and not overlapped.is_set():
                assert started.wait(3)
                overlapped.set()
            out = []
            for k, ps, ss in zip(ks, ptrs_l, sizes_l, strict=True):
                blob = self.kv.get(k)
                if blob is None or len(blob) != sum(ss):
                    out.append(-1)
                    continue
                off = 0
                for p, s in zip(ps, ss, strict=True):
                    ctypes.memmove(p, blob[off : off + s], s)
                    off += s
                out.append(off)
            return out

    rt = _PipeRuntime()
    store = _PipeStore(rt)
    adapter = StoreCompressionAdapter(store, rt)
    adapter.register_header_buffers()
    # Store 5 keys (odd tail < bank_w=2) under alternate profile tag; verify fallback + overlap.
    alt_bytes = bytes.fromhex(alt)
    for i in range(5):
        for p in (0, 1):
            pk = adapter.key_for_part(f"k{i}", p, profile_tag=alt[:16])
            store.kv[pk] = (
                StoreManifest(p, (2, 4, 0), 64, alt_bytes).to_bytes() + b"ABAUX0"
            )
    statuses, read_b = adapter.get_paged_blocks(
        [f"k{i}" for i in range(5)],
        [[[i]] for i in range(5)],
        valid_tokens_by_group=[{0: 16}] * 5,
    )
    assert statuses == [0, 0, 0, 0, 0] and read_b == 10 * (128 + 6)
    assert overlapped.is_set()
    assert rt.seen_profiles == [alt] * 10
    store.batch_is_exist = lambda keys: [int(k in store.kv) for k in keys]
    assert adapter.batch_is_exist(["k0", "missing"]) == [1, 0]

    def read(keys, parts=(0,)):
        return adapter.get_paged_blocks(
            keys,
            [[[i]] for i in range(len(keys))],
            valid_tokens_by_group=[{0: 16}] * len(keys),
            parts=parts,
        )[0]

    mk = adapter.key_for_part("k0", 0)
    store.kv[mk] = StoreManifest(0, (3, 4, 0), 64, bytes.fromhex(primary)).to_bytes()
    assert read(["k0"]) == [0] and rt.seen_profiles[-1] == alt
    store.kv[mk] = StoreManifest(0, (3, 3, 0), 64, bytes.fromhex(primary)).to_bytes()
    store.kv[mk] += b"ABC123"
    before = len(rt.seen_profiles)
    assert read(["k0", "k1"]) == [-1, 0]
    assert len(rt.seen_profiles) == before + 1
    adapter.close()


def test_self_framed_uses_decode_into_batch_and_overlaps() -> None:
    calls: list[int] = []

    class _BatchProvider:
        capabilities = CodecCapabilities(
            "batch-host-v1",
            frozenset({"store"}),
            "host",
            "raw_bytes",
            "self_framed",
            True,
        )

        def format_id(self) -> str:
            return "batch-host-v1"

        def encoded_bound(self, raw_bytes: int, spec=None) -> int:
            return raw_bytes

        def encode(self, src: HostBufferView) -> bytes:
            return src.snapshot_bytes()

        def decode(self, frame, max_output=None, spec=None) -> bytes:
            raise AssertionError("should use decode_into_batch")

        def decode_into(self, frame, dst, spec=None) -> int:
            raise AssertionError("should use decode_into_batch")

        def decode_into_batch(self, frames, dsts, *, specs=None):
            calls.append(len(frames))
            out = []
            for f, d in zip(frames, dsts, strict=True):
                d[: len(f)] = f
                out.append((True, len(f), None))
            return out

    class _Store:
        def __init__(self):
            self.kv = {
                f"__mc_codec__/batch-host-v1/k{i}": f"v{i}".encode() for i in range(4)
            }

        def put_batch(self, ks, vs):
            return [0] * len(ks)

        def batch_get_buffer(self, ks):
            return [self.kv[k] for k in ks]

    dsts = [bytearray(2) for _ in range(4)]
    adapter = StoreCompressionAdapter(
        _Store(), _BatchProvider(), slicer=BatchSlicer(2, 1024)
    )  # type: ignore[arg-type]
    res = adapter.get_batch([f"k{i}" for i in range(4)], dsts=dsts, strict=True)
    assert [bytes(d) for d in dsts] == [b"v0", b"v1", b"v2", b"v3"]
    assert all(r.ok and r.bytes_read == 2 for r in res) and calls == [2, 2]
    adapter.close()


def test_host_config_slicing_and_invalid_destination():
    provider = _make_fake_structured_provider()
    ids = []

    def put(ks, vs, config):
        ids.append(config.session_ids)
        return 0

    store = types.SimpleNamespace(
        put_batch=put, batch_get_buffer=lambda keys: [b"ST!ok"] * len(keys)
    )
    adapter = StoreCompressionAdapter(store, provider, slicer=BatchSlicer(1))
    keys = ["x", "y"]
    adapter.put_batch(
        keys,
        [b"ab", b"cd"],
        tensor_specs=[TensorViewSpec("fp16", 1)] * 2,
        replicate_config=types.SimpleNamespace(session_ids=keys),
    )
    assert ids == [["x"], ["y"]]
    dst = bytearray(2)
    assert not adapter.get_batch(["x"], dsts=[dst], max_output=1)[0].ok
    assert dst == bytes(2)
    adapter.close()


def test_failed_launch_drains_next_bank(monkeypatch):
    from mooncake.compression import paged_adapter as store_adapter

    started, resume, drained = Event(), Event(), Event()
    profile = "ab" * 32

    def fetch(keys, ptrs, sizes):
        for k, ps in zip(keys, ptrs, strict=True):
            desc = StoreManifest(
                int(k.endswith(":v")), (2, 0, 0), 64, bytes.fromhex(profile)
            )
            ctypes.memmove(ps[0], desc.to_bytes(), 64)
            if len(ps) > 1 and k.endswith(":v"):
                started.set()
                assert resume.wait(5)
                drained.set()
        return list(map(sum, sizes))

    def fail(*args, **kw):
        assert started.wait(2)
        raise RuntimeError("launch failed")

    buffers = [ctypes.create_string_buffer(2) for _ in range(2)]
    store = types.SimpleNamespace(
        batch_put_from_multi_buffers=lambda: None,
        batch_get_into_multi_buffers=fetch,
        get_into_ranges=lambda ptrs, ks, dst, src, ss: [
            [[n]]
            for n in fetch([k[0] for k in ks], [[p] for p in ptrs], [s[0] for s in ss])
        ],
    )
    provider = types.SimpleNamespace(
        capabilities=_PagedCodec.capabilities,
        wire_profile=profile,
        slot_count=lambda: 2,
        slot_buffers=lambda i: ((ctypes.addressof(buffers[i]), 2), (0, 0), (0, 0)),
        plan_chunk=lambda *args: None,
        decompress=fail,
        synchronize_slot=lambda i: None,
    )
    adapter = StoreCompressionAdapter(store, provider)
    drain = store_adapter._drain

    def observe(future):
        resume.set()
        drain(future)
        assert future is not None and drained.is_set()

    monkeypatch.setattr(store_adapter, "_drain", observe)
    try:
        with pytest.raises(RuntimeError, match="launch failed"):
            adapter.get_paged_blocks(["old"], [[[0]]], valid_tokens_by_group=[{0: 16}])
        assert drained.is_set() and adapter._slot_pool.active_count == 0
    finally:
        resume.set()
        adapter.close()


def test_paged_concurrent_headers_and_registration():
    entered, resume = Event(), Event()
    addresses = []

    def put(keys, ptrs, sizes):
        addr = ptrs[0][0]
        addresses.append(addr)
        if "/a:" in keys[0]:
            entered.set()
            assert resume.wait(3)
        assert ctypes.string_at(ptrs[0][1], 2) == bytes(
            (1 if "/a:" in keys[0] else 2, 0)
        )
        return [0]

    store = types.SimpleNamespace(
        get_into_ranges=lambda *a: [],
        batch_put_from_multi_buffers=put,
        batch_get_into_multi_buffers=lambda *args: [],
        register_buffer=lambda *args: 0,
        unregister_buffer=lambda addr: 0,
    )
    a = StoreCompressionAdapter(store, _PagedCodec(2), slicer=BatchSlicer(2))
    [(base, size)] = a.register_header_buffers()
    assert not a.register_header_buffers()

    def write(key, i):
        return a.put_paged_blocks(
            [key], [[[i]]], valid_tokens_by_group=[{0: 16}], parts=(0,)
        )[0]

    with ThreadPoolExecutor(1) as ex:
        first = ex.submit(write, "a", 1)
        try:
            assert entered.wait(2)
            with pytest.raises(RuntimeError, match="idle"):
                a.unregister_header_buffers()
            assert write("b", 2) == [0]
            assert len(set(addresses)) == 2 and all(
                base <= p < base + size for p in addresses
            )
        finally:
            resume.set()
        assert first.result() == [0]
    a.close()


def test_header_capacity_and_retryable_cleanup():
    released = []

    def unregister(addr):
        released.append(addr)
        return -1 if len(released) == 1 else 0

    def read(ptrs, keys, dst, src, sizes):
        assert ptrs == [base] and sizes == [[[size]]]
        return [[[-1]]]

    store = types.SimpleNamespace(
        batch_put_from_multi_buffers=lambda *args: [],
        get_into_ranges=read,
        batch_get_into_multi_buffers=lambda *args: [],
        register_buffer=lambda *args: 0,
        unregister_buffer=unregister,
    )
    provider = _PagedCodec(2)
    stopped = []
    provider.shutdown = lambda: stopped.append(True)
    a = StoreCompressionAdapter(store, provider, slicer=BatchSlicer(1))
    assert isinstance(a, PagedStoreAdapter)
    [(base, size)] = a.register_header_buffers()
    a.slicer.max_items = 32
    assert a.get_paged_blocks(
        ["a", "b"], [[[0]], [[1]]], valid_tokens_by_group=[{0: 1}] * 2
    )[0] == [-1, -1]
    with pytest.raises(IndexError):
        a._hdr_span(1)
    with patch.object(
        a._slot_pool,
        "begin_close",
        wraps=a._slot_pool.begin_close,
        side_effect=RuntimeError("slot drain"),
    ) as drain:
        with pytest.raises(CompressionError, match="slot drain.*unregister_buffer"):
            a.close(drain_timeout=1)
        drain.assert_called_once_with(drain_timeout=1)
        assert stopped == [True] and released == [base]
        drain.side_effect = None
        a.close(drain_timeout=2)
        drain.assert_called_with(drain_timeout=2)
    a.close()
    assert stopped == [True] and released == [base, base]


def test_close_drains_header_registration():
    entered, release = Event(), Event()
    calls = []

    def register(addr, size):
        calls.append(addr)
        entered.set()
        assert release.wait(3)
        return 0

    store = types.SimpleNamespace(
        batch_put_from_multi_buffers=lambda *a: [],
        batch_get_into_multi_buffers=lambda *a: [],
        get_into_ranges=lambda *a: [],
        register_buffer=register,
        unregister_buffer=calls.append,
    )
    adapter = StoreCompressionAdapter(store, _PagedCodec())
    with ThreadPoolExecutor(1) as pool:
        task = pool.submit(adapter.register_header_buffers)
        try:
            assert entered.wait(2)
            with pytest.raises(RuntimeError, match="idle"):
                adapter.register_header_buffers()
            with pytest.raises(TimeoutError):
                adapter.close(drain_timeout=0)
        finally:
            release.set()
        [(addr, _)] = task.result()
    adapter.close()
    assert calls == [addr, addr]


def test_inline_embedded_store():
    try:
        from mooncake.store import MooncakeDistributedStore
    except ImportError as exc:
        pytest.skip(str(exc))
    store = MooncakeDistributedStore()
    assert (
        store.setup(
            "localhost",
            "P2PHANDSHAKE",
            64 << 20,
            16 << 20,
            "tcp",
            "",
            "",
            enable_embedded_master=True,
        )
        == 0
    )
    codec = _PagedCodec(2)
    adapter = StoreCompressionAdapter(store, codec)
    registered = []
    try:
        adapter.register_header_buffers()
        for slot in codec.slots:
            addr = ctypes.addressof(slot)
            assert store.register_buffer(addr, len(slot)) == 0
            registered.append(addr)
        keys = ["first", "second"]
        blocks = [[[7]], [[9]]]
        valid = [{0: 16}] * 2
        assert adapter.put_paged_blocks(keys, blocks, valid_tokens_by_group=valid) == (
            [0, 0],
            4 * 70,
        )
        for slot in codec.slots:
            slot[:] = bytes(len(slot))
        assert adapter.batch_is_exist(keys) == [1, 1]
        assert adapter.get_paged_blocks(keys, blocks, valid_tokens_by_group=valid) == (
            [0, 0],
            4 * 134,
        )
        assert sorted(codec.restores) == [(7, 0), (7, 1), (9, 0), (9, 1)]
    finally:
        adapter.close()
        for addr in registered:
            store.unregister_buffer(addr)
        store.close()
