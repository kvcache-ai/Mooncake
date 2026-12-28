"""Unit and integration tests for Mooncake built-in CPU SIMD INT4 codec."""

from __future__ import annotations

import ctypes
import importlib.util
import os
from pathlib import Path
import random
import struct
import subprocess
import sys

import pytest

from mooncake.compression import (
    CPU_INT4_G64_FORMAT_ID,
    CapacityExceededError,
    FormatMismatchError,
    HostBufferView,
    PartialBatchError,
    StoreCompressionAdapter,
    TensorViewSpec,
    create_codec,
)


def _native_available() -> bool:
    return importlib.util.find_spec("mooncake._cpu_int4") is not None


pytestmark = pytest.mark.skipif(
    not _native_available(),
    reason="mooncake._cpu_int4 extension is not built in this PYTHONPATH",
)


def _pack_fp32(values: list[float]) -> bytes:
    return struct.pack(f"<{len(values)}f", *values)


def _pack_fp16(values: list[float]) -> bytes:
    out = bytearray(2 * len(values))
    for i, val in enumerate(values):
        try:
            struct.pack_into("<e", out, 2 * i, val)
        except OverflowError:
            struct.pack_into("<H", out, 2 * i, 0xFC00 if val < 0 else 0x7C00)
    return bytes(out)


def _pack_bf16(values: list[float]) -> bytes:
    out = bytearray(2 * len(values))
    for i, val in enumerate(values):
        raw_u32 = struct.unpack("<I", struct.pack("<f", val))[0]
        if (raw_u32 & 0x7F800000) == 0x7F800000:
            h = (raw_u32 >> 16) & 0xFFFF
        else:
            h = ((raw_u32 + 0x7FFF + ((raw_u32 >> 16) & 1)) >> 16) & 0xFFFF
        struct.pack_into("<H", out, 2 * i, h)
    return bytes(out)


def _make_sample(dtype: str, count: int, seed: int = 1234) -> bytes:
    rng = random.Random(seed)
    vals = [rng.gauss(0.0, 1.8) for _ in range(count)]
    if count >= 12:
        vals[0] = 0.0
        vals[1] = -0.0
        vals[2] = 7.0
        vals[3] = -7.0
        vals[4] = 3.5
        vals[5] = -3.5
        vals[6] = float("nan")
        vals[7] = float("inf")
        vals[8] = float("-inf")
    if dtype == "fp32":
        return _pack_fp32(vals)
    if dtype == "fp16":
        return _pack_fp16(vals)
    return _pack_bf16(vals)


def test_cpu_int4_stays_lazy_until_resolved() -> None:
    code = (
        "import sys\n"
        "import mooncake.compression as mc\n"
        "assert 'mooncake._cpu_int4' not in sys.modules\n"
        "p = mc.create_codec('cpu-int4-g64-v1')\n"
        "assert 'mooncake._cpu_int4' in sys.modules\n"
        "import mooncake._cpu_int4 as native\n"
        "assert 1 <= p.threads == native.default_threads() <= 4\n"
        "assert native.default_spin_iters() == 0\n"
        "assert p.format_id() == 'cpu-int4-g64-v1'\n"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(Path(__file__).resolve().parents[2]), os.environ.get("PYTHONPATH", "")]
    ).strip(os.pathsep)
    subprocess.run([sys.executable, "-c", code], check=True, env=env)


def test_isa_parity_bit_exact_and_non_multiple_64() -> None:
    import mooncake._cpu_int4 as native

    isas = native.supported_isas()
    assert "scalar" in isas
    for dtype in ("bf16", "fp16", "fp32"):
        for count in (0, 64, 768, 257, 2048):
            raw = _make_sample(dtype, count, seed=count + len(dtype))
            spec = (
                TensorViewSpec(dtype=dtype, element_count=count, shape=(count,))
                if count > 0
                else TensorViewSpec(dtype=dtype, element_count=1, shape=(1,))
            )
            scalar_p = create_codec(CPU_INT4_G64_FORMAT_ID, threads=2, isa="scalar")
            if count == 0:
                ref_frame = native.CpuInt4HostCodec(threads=1, isa="scalar").encode(
                    b"", dtype
                )
            else:
                ref_frame = scalar_p.encode(HostBufferView(raw, tensor_spec=spec))
            ref_decoded = scalar_p.decode(ref_frame)
            assert len(ref_decoded) == len(raw)

            for isa in isas:
                provider = create_codec(CPU_INT4_G64_FORMAT_ID, threads=4, isa=isa)
                assert provider.isa == isa
                if count == 0:
                    frame = native.CpuInt4HostCodec(threads=2, isa=isa).encode(
                        b"", dtype
                    )
                else:
                    frame = provider.encode(HostBufferView(raw, tensor_spec=spec))
                assert frame == ref_frame
                assert provider.decode(frame) == ref_decoded

                dst = bytearray(len(raw) + 16)
                written = provider.decode_into(frame, dst, spec=spec if count else None)
                assert written == len(raw)
                assert bytes(dst[:written]) == ref_decoded


def test_cpu_int4_header_corruption_and_ptr_decode_into() -> None:
    import mooncake._cpu_int4 as native

    raw = _make_sample("fp16", 512, seed=77)
    spec = TensorViewSpec(dtype="fp16", element_count=512, shape=(2, 64))
    provider = create_codec(CPU_INT4_G64_FORMAT_ID, threads=2)
    frame = provider.encode(HostBufferView(raw, tensor_spec=spec))

    hdr = native.parse_header(frame)
    assert hdr["dtype"] == "fp16"
    assert hdr["element_count"] == 512
    assert hdr["payload_offset"] == 64
    assert provider.encoded_bound(len(raw), spec) == len(frame)

    arr = (ctypes.c_ubyte * len(raw))()
    written = provider.decode_into(
        frame, HostBufferView(ctypes.addressof(arr), nbytes=len(raw)), spec=spec
    )
    assert written == len(raw) and bytes(arr) == provider.decode(frame, spec=spec)

    results = provider.decode_into_batch(
        [frame, frame],
        [memoryview(b"ro"), (ctypes.addressof(arr), len(raw))],
        specs=[spec, spec],
    )
    assert not results[0][0] and results[1] == (True, len(raw), None)

    bad = bytearray(frame)
    bad[-1] ^= 0x80
    sentinel = bytearray(b"\x5a" * len(raw))
    with pytest.raises(FormatMismatchError):
        provider.decode_into(bad, sentinel, spec=spec)
    assert sentinel == bytearray(b"\x5a" * len(raw))

    wrong_spec = TensorViewSpec(dtype="bf16", element_count=512, shape=(2, 64))
    with pytest.raises(FormatMismatchError):
        provider.decode_into(frame, sentinel, spec=wrong_spec)
    assert sentinel == bytearray(b"\x5a" * len(raw))

    with pytest.raises(CapacityExceededError):
        provider.decode_into(frame, bytearray(len(raw) - 2), spec=spec)


def test_cpu_int4_accuracy_and_store_adapter_partial_isolation() -> None:
    np = pytest.importorskip("numpy")

    count = 1024
    arr_f32 = (
        np.random.default_rng(2026).normal(0.0, 1.0, size=(16, 64)).astype(np.float32)
    )
    arr_f16 = arr_f32.astype(np.float16)

    class _FakeStore:
        def __init__(self) -> None:
            self.objects: dict[str, bytes] = {}

        def put_batch(self, keys: list[str], values: list[bytes]) -> int:
            for k, v in zip(keys, values, strict=True):
                self.objects[k] = bytes(v)
            return 0

        def batch_get_buffer(self, keys: list[str]):
            return [self.objects.get(k) for k in keys]

    store = _FakeStore()
    provider = create_codec(CPU_INT4_G64_FORMAT_ID, threads=4)
    adapter = StoreCompressionAdapter(store, provider)
    assert adapter.storage_key("blk0") == "__mc_codec__/cpu-int4-g64-v1/blk0"

    for dt_name, arr in (("fp32", arr_f32), ("fp16", arr_f16)):
        spec = TensorViewSpec(dtype=dt_name, element_count=count, shape=arr.shape)
        arr2 = (arr * 0.5).astype(arr.dtype)
        put_res = adapter.put_batch(
            [f"{dt_name}-0", f"{dt_name}-1"], [arr, arr2], tensor_specs=[spec, spec]
        )
        assert all(r.ok for r in put_res)
        frame_bytes = len(store.objects[adapter.storage_key(f"{dt_name}-0")])
        # Group64 stores 32 packed bytes and 13 metadata bytes per subgroup.
        assert frame_bytes == 64 + (count // 64) * 45
        assert frame_bytes == provider.encoded_bound(arr.nbytes, spec)

        store.objects[adapter.storage_key(f"{dt_name}-1")] = (
            store.objects[adapter.storage_key(f"{dt_name}-1")][:-1] + b"\xff"
        )
        dst0 = np.empty_like(arr)
        dst1 = np.full_like(arr2, 99.0)
        get_res = adapter.get_batch(
            [f"{dt_name}-0", f"{dt_name}-1", "missing"],
            dsts=[dst0, dst1, None],
            tensor_specs=[spec, spec, None],
            strict=False,
        )
        assert get_res[0].ok and get_res[0].bytes_read == arr.nbytes
        assert not get_res[1].ok and isinstance(get_res[1].error, FormatMismatchError)
        assert float(np.max(np.abs(dst1.astype(np.float32) - 99.0))) == 0.0
        assert get_res[2].ok and get_res[2].value is None
        mae = float(np.mean(np.abs(dst0.astype(np.float32) - arr.astype(np.float32))))
        assert mae < 0.15

    good = bytearray(arr_f32.nbytes)
    results = adapter.get_batch(["fp32-0"] * 2, dsts=[memoryview(b"ro"), good])
    assert [r.ok for r in results] == [False, True]
    assert bytes(good) == provider.decode(store.objects[adapter.storage_key("fp32-0")])
    specs = [TensorViewSpec("int8", count), TensorViewSpec("fp32", count)]
    good[:] = bytes(len(good))
    results = adapter.get_batch(
        ["fp32-0"] * 2, dsts=[bytearray(count), good], tensor_specs=specs
    )
    assert [r.ok for r in results] == [False, True]
    assert bytes(good) == provider.decode(store.objects[adapter.storage_key("fp32-0")])
    with pytest.raises(PartialBatchError) as exc:
        adapter.get_batch(
            ["fp32-0"] * 2,
            dsts=[bytearray(count), good],
            tensor_specs=specs,
            strict=True,
        )
    assert exc.value.failed_indices == (0,)

    limited = bytearray(len(good))
    assert not adapter.get_batch(["fp32-0"], dsts=[limited], max_output=1)[0].ok
    assert limited == bytes(len(good))

    with pytest.raises(PartialBatchError):
        adapter.get_batch(["fp32-0", "fp32-1"], strict=True)


def test_cpu_int4_real_embedded_store_e2e() -> None:
    try:
        from mooncake.store import MooncakeDistributedStore
    except Exception as exc:
        pytest.skip(f"mooncake.store extension unavailable: {exc}")

    store = MooncakeDistributedStore()
    rc = store.setup(
        "localhost",
        "P2PHANDSHAKE",
        64 * 1024 * 1024,
        16 * 1024 * 1024,
        os.getenv("PROTOCOL", "tcp"),
        os.getenv("DEVICE_NAME", ""),
        "",
        enable_embedded_master=True,
    )
    assert rc == 0
    try:
        provider = create_codec(CPU_INT4_G64_FORMAT_ID, threads=2)
        adapter = StoreCompressionAdapter(store, provider)
        for dtype in ("bf16", "fp16"):
            raw = _make_sample(dtype, 2048, seed=313)
            spec = TensorViewSpec(dtype=dtype, element_count=2048, shape=(8, 64))
            key = f"e2e-{dtype}"
            put_res = adapter.put_batch([key], [raw], tensor_specs=[spec])
            assert len(put_res) == 1 and put_res[0].ok
            dst = bytearray(len(raw))
            read_res = adapter.get_batch(
                [key], dsts=[dst], tensor_specs=[spec], strict=True
            )
            assert read_res[0].ok and read_res[0].bytes_read == len(raw)
            assert bytes(dst) == provider.decode(
                provider.encode(HostBufferView(raw, tensor_spec=spec))
            )
    finally:
        store.close()
