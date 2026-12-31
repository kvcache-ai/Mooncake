"""Unit tests for compression contracts, key namespacing, and inline headers."""

from __future__ import annotations

import ctypes

import pytest

from mooncake.compression import (
    COMPONENT_K,
    COMPONENT_V,
    KV_CODEC_FORMAT_ID,
    MANIFEST_HEADER_BYTES,
    CodecCapabilities,
    FormatMismatchError,
    HostBufferView,
    StoreManifest,
    TensorViewSpec,
    coerce_host_view,
    element_nbytes,
    format_partition_key,
    format_storage_key,
    normalize_component,
    parse_storage_key,
)


def test_capabilities_and_host_views() -> None:
    caps = CodecCapabilities(
        format_id="deflate-raw-v1",
        supported_paths=frozenset({"store"}),
        memory_domain="host",
        layout_mode="raw_bytes",
        wire_framing="self_framed",
    )
    assert caps.supports_path("store") and not caps.supports_path("pd")
    with pytest.raises(ValueError, match="raw_bytes"):
        CodecCapabilities(
            format_id="ok",
            supported_paths=frozenset({"store"}),
            memory_domain="host",
            layout_mode="raw_bytes",
            wire_framing="self_framed",
            requires_layout_metadata=True,
        )

    assert element_nbytes("torch.bfloat16") == 2 and element_nbytes("fp16") == 2
    assert TensorViewSpec(dtype="bf16", element_count=8).nbytes == 16

    raw_arr = (ctypes.c_ubyte * 6)(*range(6))
    ptr = ctypes.addressof(raw_arr)
    assert HostBufferView(ptr, nbytes=6).snapshot_bytes() == bytes(range(6))

    cuda_tensor = type(
        "_Cuda", (), {"device": type("_D", (), {"type": "cuda"})(), "is_cuda": True}
    )()
    with pytest.raises(TypeError, match="non-CPU"):
        coerce_host_view(cuda_tensor)

    cpu_tensor = type(
        "_Cpu",
        (),
        {
            "device": type("_D", (), {"type": "cpu"})(),
            "is_cuda": False,
            "is_contiguous": lambda self: True,
            "data_ptr": lambda self: ptr,
            "numel": lambda self: 3,
            "element_size": lambda self: 2,
        },
    )()
    assert coerce_host_view(cpu_tensor).snapshot_bytes() == bytes(range(6))


def test_key_namespacing_hybrid_components_and_manifest() -> None:
    key = format_storage_key("deflate-raw-v1", "req/blk-0")
    assert key == "__mc_codec__/deflate-raw-v1/req/blk-0"
    assert parse_storage_key(key) == ("deflate-raw-v1", "req/blk-0")
    assert parse_storage_key("plain/key") is None
    with pytest.raises(FormatMismatchError):
        parse_storage_key("__mc_codec__/only-one")

    assert KV_CODEC_FORMAT_ID == "kv-codec-v2"
    assert (
        format_partition_key(
            KV_CODEC_FORMAT_ID,
            "blk42",
            profile_tag="0123456789abcdef",
            part=COMPONENT_K,
        )
        == "__mc_codec__/kv-codec-v2/0123456789abcdef/blk42:k"
    )
    assert (
        format_partition_key(
            KV_CODEC_FORMAT_ID,
            "blk42",
            profile_tag="0123456789abcdef",
            part="linear",
        )
        == "__mc_codec__/kv-codec-v2/0123456789abcdef/blk42:linear"
    )
    assert (
        format_partition_key(KV_CODEC_FORMAT_ID, "blk42", part="recurrent")
        == "__mc_codec__/kv-codec-v2/blk42:recurrent"
    )
    assert normalize_component("V") == (COMPONENT_V, "v")
    assert normalize_component(3) == (3, "3")
    with pytest.raises(ValueError, match="component"):
        format_partition_key(KV_CODEC_FORMAT_ID, "blk42", part="bad:name")

    digest = bytes(range(32))
    for comp in (COMPONENT_K, COMPONENT_V, 2):
        for lengths in ((1,), (1024, 64), (3, 0, 7), (1, 2, 3, 4)):
            m = StoreManifest(comp, lengths, 4096, digest)
            raw = m.to_bytes()
            assert raw[:4] == b"MCSG" and raw[6] == len(lengths)
            assert len(raw) == MANIFEST_HEADER_BYTES == 64
            assert raw[8:12] == (4096).to_bytes(4, "little") and raw[32:] == digest
            assert (
                StoreManifest.from_bytes(raw)
                == StoreManifest.from_bytes(m.to_bytes(checksum=False))
                == m
            )
            for offset in (0, 8, 12, 28, 32, 63):
                bad = bytearray(raw)
                bad[offset] ^= 1
                with pytest.raises(FormatMismatchError):
                    StoreManifest.from_bytes(bad)
    with pytest.raises(FormatMismatchError):
        StoreManifest(256, (1,), 2, digest)
    for lengths in ((), (0,) * 5, (-1,), (1 << 32,)):
        with pytest.raises(FormatMismatchError):
            StoreManifest(0, lengths, 2, digest)
    with pytest.raises(FormatMismatchError):
        StoreManifest.from_bytes(b"MCKVHDR1" + bytes(68))
