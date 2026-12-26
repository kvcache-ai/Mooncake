"""Native tensor writes must respect the shared eight-dimension wire limit."""

from __future__ import annotations

import pytest

from mooncake._structured_backend import StructuredStoreBackend
from mooncake.structured_object_store import (
    BundleTransferPolicy,
    _BundleManifestStore,
    _MooncakePayloadTransport,
    _TensorPayload,
)

torch = pytest.importorskip("torch")


class _NativeWriteProbe:
    def __init__(self) -> None:
        self.native_writes = 0
        self.chunk_writes = []

    def put(self, key, value, config=None):
        self.chunk_writes.append(key)
        return 0

    def put_tensor(self, key, tensor, config=None):
        self.native_writes += 1
        if tensor.dim() > 8:
            raise AssertionError(
                "native tensor metadata cannot encode more than eight dimensions"
            )
        return 0

    def remove(self, key, force=False):
        return 0


def _payload(store, tensor):
    transport = _MooncakePayloadTransport(store)
    bundle = _BundleManifestStore(store, transport, "test", 64 * 1024**2)
    return bundle._put_tensor_payload(
        "tensor-key", _TensorPayload(tensor=tensor), BundleTransferPolicy()
    )


def test_more_than_eight_dims_falls_back_to_torch_save():
    store = _NativeWriteProbe()
    tensor = torch.zeros((1,) * 9, dtype=torch.float32)

    payload_spec, keys = _payload(store, tensor)

    assert store.native_writes == 0
    assert payload_spec["format"] == "torch_save"
    assert keys == ["tensor-key"]


def test_eight_dims_still_uses_native_write():
    store = _NativeWriteProbe()
    tensor = torch.zeros((1,) * 8, dtype=torch.float32)

    payload_spec, keys = _payload(store, tensor)

    assert store.native_writes == 1
    assert payload_spec["kind"] == "tensor"
    assert payload_spec["shape"] == [1] * 8
    assert keys == ["tensor-key"]


def test_backend_supports_native_tensor_respects_wire_limit():
    backend = StructuredStoreBackend(object())

    assert backend.supports_native_tensor(torch.zeros((1,) * 8))
    assert not backend.supports_native_tensor(torch.zeros((1,) * 9))
