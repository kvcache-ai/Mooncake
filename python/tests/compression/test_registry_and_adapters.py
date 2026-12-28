"""Unit tests for registry discovery, Store adapter, P/D, and optional KVServe."""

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
    FormatMismatchError,
    HostBufferView,
    HostDeflateProvider,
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
from mooncake.compression.providers.kvserve import KVServePagedProvider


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
        "assert 'deflate-raw-v1' in codecs and 'kvserve' in codecs\n"
        "assert 'torch' not in sys.modules and 'kvserve_v1' not in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        env=dict(os.environ, PYTHONPATH=src_python),
    )

    registry = CodecRegistry(register_defaults=True)
    loaded: list[str] = []

    class _MockEP:
        name = "custom-codec"
        value = "pkg:factory"

        def load(self):
            loaded.append(self.name)
            return lambda level=5: HostDeflateProvider(level=level)

    with patch("mooncake.compression.registry.entry_points", return_value=[_MockEP()]):
        assert "custom-codec" in registry.list_providers(discover=True)
        assert loaded == []
        inst = registry.resolve("custom-codec", level=3)
        assert isinstance(inst, HostDeflateProvider) and inst.level == 3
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


def test_pd_session_and_kv_codec_adapter() -> None:
    profile_hex = hashlib.sha256(b"test-profile").hexdigest()

    class _Buf:
        def __init__(self, b: bytearray) -> None:
            self._b = b
            self._arr = (ctypes.c_uint8 * len(b)).from_buffer(b)

        def data_ptr(self) -> int:
            return ctypes.addressof(self._arr)

        def numel(self) -> int:
            return len(self._b)

        def element_size(self) -> int:
            return 1

    class _Runtime:
        wire_profile = profile_hex
        standard_wire_profile = hashlib.sha256(b"fallback-profile").hexdigest()

        def __init__(self, slots=1):
            self.slots = [
                types.SimpleNamespace(
                    arena_a=_Buf(bytearray(256)), aux=_Buf(bytearray(64)), raw_tail=None
                )
                for _ in range(slots)
            ]
            self.restores = []

        def aux_bytes(self, kv_part, valid_tokens) -> int:
            return 4

        def compress(self, slot_id, blocks, kv_part, *, valid_tokens_by_group):
            slot = self.slots[slot_id]
            slot.arena_a._b[:2] = bytes((blocks[0][0], kv_part))
            slot.aux._b[:4] = b"AUX0"
            return types.SimpleNamespace(
                codec_bytes=2, u8_bytes=64, raw_tail_bytes=0, event=None
            )

        def compress_into(
            self, slot_id, blocks, kv_part, *, valid_tokens_by_group, output, auxiliary
        ):
            output._b[:6] = b"BANKED"
            auxiliary._b[:4] = b"AUXB"
            self.used_output_bank = True
            return types.SimpleNamespace(
                codec_bytes=6, u8_bytes=64, raw_tail_bytes=0, event=None
            )

        def decompress(
            self,
            slot_id,
            blocks,
            kv_part,
            cbytes,
            dbytes,
            *,
            valid_tokens_by_group,
            wire_profile=None,
        ):
            payload = bytes(self.slots[slot_id].arena_a._b[:cbytes])
            assert payload == bytes((blocks[0][0], kv_part))
            self.restored = (slot_id, kv_part, cbytes, dbytes, payload)
            self.restored_wire_profile = wire_profile
            self.restores.append((blocks[0][0], kv_part))

    class _MultiBufStore:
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

    rt = _Runtime()
    provider = KVServePagedProvider(rt)
    reg = build_pd_registration(provider, page_size=16, execution="decode")
    assert (
        reg["version"] == PD_PROTOCOL_VERSION
        and reg["static_offset_prefetch_supported"] is False
    )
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
    assert (
        f"__mc_codec__/{KV_CODEC_FORMAT_ID}/{profile_hex[:16]}/r1:k:manifest"
        in store.kv
    )
    rt.slots[0].arena_a._b[:] = b"\xff" * 256
    st_g, total_r = adapter.get_paged_blocks(
        ["r1"], [[[0, 1]]], valid_tokens_by_group=[{0: 16}], parts=(0,)
    )
    assert st_g == [0] and total_r > 0 and rt.restored == (0, 0, 2, 64, b"\x00\x00")
    adapter.close()
    assert store.registered == set()

    batch_rt = _Runtime(slots=2)
    batch_store = _MultiBufStore()
    batch_adapter = StoreCompressionAdapter(batch_store, KVServePagedProvider(batch_rt))
    batch_adapter.register_header_buffers()
    keys = ["a", "b", "c"]
    blocks = [[[i]] for i in range(3)]
    valid = [{0: 16}] * 3
    statuses, written = batch_adapter.put_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid
    )
    assert statuses == [0, 0, 0] and written == 6 * (76 + 6)
    assert [len(call) for call in batch_store.writes] == [4, 4, 2, 2]
    # All six manifests are fetched together, then payloads double-buffer at slots//2=1.
    statuses, read = batch_adapter.get_paged_blocks(
        keys, blocks, valid_tokens_by_group=valid
    )
    assert statuses == [0, 0, 0] and read == written
    assert [len(call) for call in batch_store.reads] == [6, 1, 1, 1, 1, 1, 1]
    assert all(key.endswith(":manifest") for key in batch_store.reads[0])
    assert sorted(batch_rt.restores) == [
        (i, part) for i in range(3) for part in range(2)
    ]
    # Missing and corrupt manifests fail independently; the good page is restored.
    del batch_store.kv[batch_adapter.key_for_part("a", 0, manifest=True)]
    batch_store.kv[batch_adapter.key_for_part("b", 1, manifest=True)] = b"x" * 76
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
    assert [c.group_ids for c in submitted] == [
        ["a", "a", "b"],
        ["b"],
        ["b", "b"],
        ["c", "c"],
        ["c", "c"],
    ]
    assert submitted[0].prefix_positions == [0, 0, 16]
    assert submitted[0].kv_cache_kinds == [1, 1, 2] and submitted[0].replica_num == 2
    assert submitted[2].per_key_preferred_hca_names == [["b"], ["b"]]
    assert cfg.group_ids == keys
    batch_adapter.close()
    assert not batch_store.registered
    narrow = StoreCompressionAdapter(
        batch_store, KVServePagedProvider(batch_rt), slicer=BatchSlicer(1, 76)
    )
    narrow.register_header_buffers()
    statuses, _ = narrow.get_paged_blocks(
        keys[2:], blocks[2:], valid_tokens_by_group=valid[2:]
    )
    assert statuses == [0]
    assert all(len(call) == 1 for call in batch_store.reads[-4:])
    narrow.close()

    bank_pay, bank_aux = bytearray(256), bytearray(64)
    enc = provider.compress(
        provider.plan_chunk(0, [[0, 1]], 0, {0: 16}),
        output_bank=(_Buf(bank_pay), _Buf(bank_aux)),
    )
    assert not provider.requires_in_place_encode(
        provider.plan_chunk(0, [[0, 1]], 0, {0: 16})
    )
    assert rt.used_output_bank and bytes(bank_pay[:6]) == b"BANKED"
    assert enc.buffers[1][1] == 4
    with pytest.raises(FormatMismatchError, match="auxiliary"):
        provider.decompress(
            provider.plan_chunk(0, [[0, 1]], 0, {0: 16}),
            (2, 5, 0),
            StoreManifest(0, 2, 64, 5, 0, bytes.fromhex(profile_hex)).to_bytes(),
        )
    alt_hex = rt.standard_wire_profile
    provider.decompress(
        provider.plan_chunk(0, [[0, 1]], 0, {0: 16}),
        (2, 4, 0),
        StoreManifest(0, 2, 64, 4, 0, bytes.fromhex(alt_hex)).to_bytes(),
    )
    assert rt.restored_wire_profile == alt_hex


def test_raw_tail_requires_retained_codec_slot() -> None:
    """Output-bank callers must explicitly choose the slot for a terminal tail."""

    def buf(ptr, nbytes):
        return types.SimpleNamespace(
            data_ptr=lambda: ptr, numel=lambda: nbytes, element_size=lambda: 1
        )

    def encode(*args, **kwargs):
        return types.SimpleNamespace(
            codec_bytes=6, u8_bytes=64, raw_tail_bytes=12, event=None
        )

    runtime = types.SimpleNamespace(
        wire_profile="ab" * 32,
        slots=[
            types.SimpleNamespace(
                arena_a=buf(100, 64), aux=buf(200, 16), raw_tail=buf(300, 16)
            )
        ],
        layout=types.SimpleNamespace(raw_tail_bytes=lambda part, valid: 12),
        aux_bytes=lambda part, valid: 4,
        compress=encode,
    )
    provider = KVServePagedProvider(runtime)
    plan = provider.plan_chunk(0, [[0, 1]], 0, {0: 15})
    bank = (buf(400, 64), buf(500, 16))
    with patch.object(runtime, "compress_into", create=True) as into:
        assert provider.requires_in_place_encode(plan)
        with pytest.raises(UnsupportedCapabilityError, match="retained codec slot"):
            provider.compress(plan, output_bank=bank)
        into.assert_not_called()
        result = provider.compress(plan)
        assert result.buffers == ((100, 6), (200, 4), (300, 12))
        assert StoreManifest.from_bytes(result.descriptor).lengths == (6, 4, 12)

    # Unknown tail geometry is conservative; a backend unexpectedly reporting
    # a tail on the detached path must never expose a nonzero null span.
    del runtime.layout
    assert provider.requires_in_place_encode(plan)
    runtime.layout = types.SimpleNamespace(raw_tail_bytes=lambda part, valid: 0)
    runtime.compress_into = encode
    assert not provider.requires_in_place_encode(plan)
    with pytest.raises(FormatMismatchError, match="raw_tail exceeds"):
        provider.compress(plan, output_bank=bank)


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
    assert StoreManifest(0, 1, 2, 0, 0, b"a" * 32).component_id == 0


def test_store_alternatives_and_async_wave_overlap() -> None:
    import threading
    import time

    primary = hashlib.sha256(b"primary-prof").hexdigest()
    alt = hashlib.sha256(b"alt-prof").hexdigest()

    class _Buf:
        def __init__(self, n: int) -> None:
            self._b = bytearray(n)
            self._a = (ctypes.c_uint8 * n).from_buffer(self._b)

        def data_ptr(self) -> int:
            return ctypes.addressof(self._a)

        def numel(self) -> int:
            return len(self._b)

        def element_size(self) -> int:
            return 1

    class _Event:
        def __init__(self, delay_s: float) -> None:
            self._delay_s = delay_s
            self._done = time.monotonic() + delay_s

        def synchronize(self) -> None:
            rem = self._done - time.monotonic()
            if rem > 0:
                time.sleep(rem)

    class _PipeRuntime:
        wire_profile = primary
        standard_wire_profile = alt

        def __init__(self) -> None:
            self.slots = [
                types.SimpleNamespace(arena_a=_Buf(64), aux=_Buf(16), raw_tail=None)
                for _ in range(4)
            ]
            self.seen_profiles: list[str | None] = []
            self.decomp_started = threading.Event()
            self.fetch_during_decomp = False

        def aux_bytes(self, kv_part, valid_tokens) -> int:
            return 4

        def decompress(
            self,
            slot_id,
            blocks,
            kv_part,
            cbytes,
            dbytes,
            *,
            valid_tokens_by_group,
            wire_profile=None,
        ):
            self.seen_profiles.append(wire_profile)
            self.decomp_started.set()
            return _Event(0.04)

    class _PipeStore:
        def __init__(self, rt: _PipeRuntime) -> None:
            self.rt = rt
            self.kv: dict[str, bytes] = {}
            self.reads: list[list[str]] = []

        def batch_put_from_multi_buffers(self, ks, ptrs_l, sizes_l):
            return [0] * len(ks)

        def batch_get_into_multi_buffers(self, ks, ptrs_l, sizes_l):
            self.reads.append(list(ks))
            if not ks[0].endswith(":manifest") and self.rt.decomp_started.is_set():
                self.rt.fetch_during_decomp = True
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
    adapter = StoreCompressionAdapter(store, KVServePagedProvider(rt))
    adapter.register_header_buffers()
    # Store 5 keys (odd tail < bank_w=2) under alternate profile tag; verify fallback + overlap.
    alt_bytes = bytes.fromhex(alt)
    for i in range(5):
        for p in (0, 1):
            mk = adapter.key_for_part(f"k{i}", p, manifest=True, profile_tag=alt[:16])
            pk = adapter.key_for_part(f"k{i}", p, profile_tag=alt[:16])
            store.kv[mk] = StoreManifest(p, 2, 64, 4, 0, alt_bytes).to_bytes()
            store.kv[pk] = b"ABAUX0"
    statuses, read_b = adapter.get_paged_blocks(
        [f"k{i}" for i in range(5)],
        [[[i]] for i in range(5)],
        valid_tokens_by_group=[{0: 16}] * 5,
    )
    assert statuses == [0, 0, 0, 0, 0] and read_b == 10 * (76 + 6)
    assert rt.fetch_during_decomp is True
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

    mk = adapter.key_for_part("k0", 0, manifest=True)
    store.kv[mk] = StoreManifest(0, 3, 64, 4, 0, bytes.fromhex(primary)).to_bytes()
    assert read(["k0"]) == [0] and rt.seen_profiles[-1] == alt
    store.kv[mk] = StoreManifest(0, 3, 64, 3, 0, bytes.fromhex(primary)).to_bytes()
    store.kv[adapter.key_for_part("k0", 0)] = b"ABC123"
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
    from mooncake.compression import store_adapter

    started, resume, drained = Event(), Event(), Event()
    profile = "ab" * 32

    def fetch(keys, ptrs, sizes):
        for k, ps in zip(keys, ptrs, strict=True):
            if k.endswith(":manifest"):
                desc = StoreManifest(
                    int(k.endswith(":v:manifest")), 2, 64, 0, 0, bytes.fromhex(profile)
                )
                ctypes.memmove(ps[0], desc.to_bytes(), 76)
            elif k.endswith(":v"):
                started.set()
                assert resume.wait(5)
                drained.set()
        return list(map(sum, sizes))

    def fail(*args, **kw):
        assert started.wait(2)
        raise RuntimeError("launch failed")

    buffers = [ctypes.create_string_buffer(2) for _ in range(2)]
    store = types.SimpleNamespace(
        batch_put_from_multi_buffers=lambda: None, batch_get_into_multi_buffers=fetch
    )
    provider = types.SimpleNamespace(
        capabilities=KVServePagedProvider.capabilities,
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
