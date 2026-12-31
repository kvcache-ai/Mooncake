from __future__ import annotations

import ctypes
import json
import os
import threading
import time
from types import MappingProxyType
from unittest.mock import Mock

import numpy as np
import pytest

import mooncake.structured_object_store as sos
from mooncake.dataproto_catalog import DataProtoCatalog, DataProtoCatalogTransfer
from mooncake.structured_object_store import (
    BundleTransferPolicy,
    FieldSchema,
    MooncakeBundleTransfer,
    RemoteBundleRef,
    StructuredObjectPayload,
    StructuredObjectReadSpec,
    export_dataproto_ref,
    export_ref,
    import_dataproto_ref,
    import_ref,
    is_dataproto_ref_handle,
    StructuredMemberRange,
    raw_destination,
    tensor_object_buffer,
)


class SimpleDataProto:
    def __init__(self, batch=None, non_tensor_batch=None, meta_info=None) -> None:
        self.batch = {} if batch is None else batch
        self.non_tensor_batch = {} if non_tensor_batch is None else non_tensor_batch
        self.meta_info = {} if meta_info is None else meta_info

    @classmethod
    def from_dict(cls, batch, non_tensor_batch=None, meta_info=None):
        return cls(batch=batch, non_tensor_batch=non_tensor_batch, meta_info=meta_info)


def test_tensor_payload_helpers_snapshot_only_on_the_host_copy_path(monkeypatch):
    torch = pytest.importorskip("torch")
    cpu = torch.arange(16, dtype=torch.int32)

    class DeviceTensor:
        device = type("Device", (), {"type": "cuda"})()

        def __init__(self) -> None:
            self.copies = 0

        def cpu(self):
            self.copies += 1
            return cpu

    source = DeviceTensor()
    seen = []

    def serialize(tensor):
        seen.append(tensor)
        return b"header", cpu.data_ptr(), cpu.nbytes, tensor

    monkeypatch.setattr(sos, "_tensor_codec_helper", lambda name: serialize)
    data, header = sos._tensor_payload_bytes(sos._TensorPayload(source))
    assert header == len(b"header")
    assert data == b"header" + cpu.numpy().tobytes()
    assert sos._tensor_payload_parts(sos._TensorPayload(source)) == (
        b"header",
        cpu.data_ptr(),
        cpu.nbytes,
        source,
    )
    assert seen == [cpu, source]
    assert source.copies == 1


class BadDataProto:
    def __init__(self) -> None:
        pass


class GroupConfig:
    def __init__(self, group_ids, replica_num: int = 1) -> None:
        self.group_ids = group_ids
        self.replica_num = replica_num


class UncopyableGroupConfig(GroupConfig):
    def __copy__(self):
        raise TypeError("not copyable")


class InMemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.tensor_objects: dict[str, object] = {}
        self.lock = threading.Lock()
        self.registered: set[int] = set()
        self.register_buffer_calls = 0
        self.unregister_buffer_calls = 0
        self.max_active_puts = 0
        self.max_active_gets = 0
        self.active_puts = 0
        self.active_gets = 0
        self.get_into_calls = 0
        self.get_into_ranges_calls = 0
        self.get_into_ranges_requests: list[tuple[object, ...]] = []
        self.batch_get_into_calls = 0
        self.batch_put_from_calls = 0
        self.put_tensor_from_calls = 0
        self.batch_remove_calls = 0
        self.put_tensor_calls = 0
        self.pub_tensor_calls = 0
        self.get_tensor_calls = 0
        self.put_configs: list[object] = []
        self.pub_tensor_configs: list[object] = []
        self.batch_put_from_configs: list[object] = []
        self.removed_keys: list[str] = []
        self.events: list[tuple[str, str]] = []

    def _enter_put(self) -> None:
        with self.lock:
            self.active_puts += 1
            self.max_active_puts = max(self.max_active_puts, self.active_puts)

    def _exit_put(self) -> None:
        with self.lock:
            self.active_puts -= 1

    def _enter_get(self, count: int = 1) -> None:
        with self.lock:
            self.active_gets += count
            self.max_active_gets = max(self.max_active_gets, self.active_gets)

    def _exit_get(self, count: int = 1) -> None:
        with self.lock:
            self.active_gets -= count

    def put(self, key: str, value, config=None) -> int:
        self.put_configs.append(config)
        self.events.append(("put", key))
        self._enter_put()
        try:
            time.sleep(0.01)
            with self.lock:
                self.objects[key] = bytes(value)
            return 0
        finally:
            self._exit_put()

    def get(self, key: str) -> bytes:
        self.events.append(("get", key))
        self._enter_get()
        try:
            time.sleep(0.01)
            with self.lock:
                return self.objects[key]
        finally:
            self._exit_get()

    def is_exist(self, key: str) -> int:
        with self.lock:
            return int(key in self.objects or key in self.tensor_objects)

    def remove(self, key: str, force: bool = False) -> int:
        with self.lock:
            self.removed_keys.append(key)
            self.objects.pop(key, None)
            self.tensor_objects.pop(key, None)
        return 0

    def put_tensor(self, key: str, value) -> int:
        self.put_tensor_calls += 1
        with self.lock:
            self.tensor_objects[key] = value.detach().clone()
        return 0

    def pub_tensor(self, key: str, value, config=None) -> int:
        self.pub_tensor_calls += 1
        self.pub_tensor_configs.append(config)
        with self.lock:
            self.tensor_objects[key] = value.detach().clone()
        return 0

    def get_tensor(self, key: str):
        self.get_tensor_calls += 1
        with self.lock:
            return self.tensor_objects[key].clone()

    def batch_remove(self, keys: list[str], force: bool = False) -> list[int]:
        self.batch_remove_calls += 1
        for key in keys:
            self.remove(key, force)
        return [0 for _key in keys]

    def batch_put_from(
        self, keys: list[str], buffer_ptrs: list[int], sizes: list[int], config=None
    ) -> list[int]:
        self.batch_put_from_calls += 1
        self.batch_put_from_configs.append(config)
        results: list[int] = []
        for key, ptr, size in zip(keys, buffer_ptrs, sizes):
            data = ctypes.string_at(ptr, size)
            results.append(self.put(key, data, config=config))
        return results

    def put_tensor_from(self, key: str, buffer_ptr: int, size: int) -> int:
        self.put_tensor_from_calls += 1
        if buffer_ptr not in self.registered:
            return -1
        return self.put(key, ctypes.string_at(buffer_ptr, size))

    def register_buffer(self, buffer_ptr: int, size: int) -> int:
        self.register_buffer_calls += 1
        self.registered.add(buffer_ptr)
        return 0

    def unregister_buffer(self, buffer_ptr: int) -> int:
        self.unregister_buffer_calls += 1
        self.registered.remove(buffer_ptr)
        return 0

    def get_into(self, key: str, ptr: int, size: int) -> int:
        self.get_into_calls += 1
        self._enter_get()
        try:
            time.sleep(0.01)
            with self.lock:
                data = self.objects[key]
            if len(data) > size:
                return -1
            ctypes.memmove(ptr, data, len(data))
            return len(data)
        finally:
            self._exit_get()

    def get_into_ranges(
        self,
        buffer_ptrs: list[int],
        all_keys: list[list[str]],
        all_dst_offsets: list[list[list[int]]],
        all_src_offsets: list[list[list[int]]],
        all_sizes: list[list[list[int]]],
    ) -> list[list[list[int]]]:
        self.get_into_ranges_calls += 1
        self.get_into_ranges_requests.append(
            (buffer_ptrs, all_keys, all_dst_offsets, all_src_offsets, all_sizes)
        )
        total_keys = sum(len(keys) for keys in all_keys)
        self._enter_get(total_keys)
        try:
            time.sleep(0.01)
            results: list[list[list[int]]] = []
            for base_ptr, keys, dst_groups, src_groups, size_groups in zip(
                buffer_ptrs, all_keys, all_dst_offsets, all_src_offsets, all_sizes
            ):
                buffer_results: list[list[int]] = []
                for key, dst_offsets, src_offsets, sizes in zip(
                    keys, dst_groups, src_groups, size_groups
                ):
                    with self.lock:
                        data = self.objects[key]
                    key_results: list[int] = []
                    for dst_offset, src_offset, size in zip(
                        dst_offsets, src_offsets, sizes
                    ):
                        end = src_offset + size
                        if end > len(data):
                            key_results.append(-1)
                            continue
                        ctypes.memmove(
                            base_ptr + dst_offset, data[src_offset:end], size
                        )
                        key_results.append(size)
                    buffer_results.append(key_results)
                results.append(buffer_results)
            return results
        finally:
            self._exit_get(total_keys)

    def batch_get_into(
        self, keys: list[str], ptrs: list[int], sizes: list[int]
    ) -> list[int]:
        self.batch_get_into_calls += 1
        self._enter_get(len(keys))
        try:
            time.sleep(0.01)
            results = []
            for key, ptr, size in zip(keys, ptrs, sizes):
                with self.lock:
                    data = self.objects[key]
                if len(data) > size:
                    results.append(-1)
                    continue
                ctypes.memmove(ptr, data, len(data))
                results.append(len(data))
            return results
        finally:
            self._exit_get(len(keys))


class FakeLease:
    def __init__(self, pool: "FakeBufferPool", size: int) -> None:
        self.pool = pool
        self.size = size
        self._buffer = ctypes.create_string_buffer(size)
        self.ptr = ctypes.addressof(self._buffer)
        self.released = False

    @property
    def buffer(self):
        return memoryview(self._buffer)

    def release(self) -> None:
        with self.pool._lock:
            if not self.released:
                self.pool.release_count += 1
                self.released = True


class FakeBufferPool:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.acquire_count = 0
        self.release_count = 0
        self.acquire_sizes: list[int] = []
        self.acquire_blocks: list[object] = []

    def acquire(self, size: int, block: object = None) -> FakeLease:
        with self._lock:
            self.acquire_count += 1
            self.acquire_sizes.append(size)
            self.acquire_blocks.append(block)
        return FakeLease(self, size)


class NonBlockingOnlyBufferPool:
    def __init__(self) -> None:
        self.acquire_calls = 0
        self.acquire_blocks: list[object] = []

    def acquire(self, _size: int, block: object = None):
        self.acquire_calls += 1
        self.acquire_blocks.append(block)
        if block is not False:
            raise AssertionError("fallback attempted a blocking buffer-pool acquire")
        return None


class FailingRangeStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.fail_ranges = False

    def get_into_ranges(self, *args):
        results = super().get_into_ranges(*args)
        if self.fail_ranges:
            results[0][-1][-1] = -1
        return results


class FailingBatchPutStore(InMemoryStore):
    def __init__(self, *, fail_on_call: int) -> None:
        super().__init__()
        self.fail_on_call = fail_on_call

    def batch_put_from(
        self, keys: list[str], buffer_ptrs: list[int], sizes: list[int]
    ) -> list[int]:
        self.batch_put_from_calls += 1
        if self.batch_put_from_calls == self.fail_on_call:
            return [-1 for _key in keys]
        results: list[int] = []
        for key, ptr, size in zip(keys, buffer_ptrs, sizes):
            results.append(self.put(key, ctypes.string_at(ptr, size)))
        return results


class GetOnlyStore(InMemoryStore):
    batch_get_into = None


class MinimalStore(GetOnlyStore):
    batch_put_from = None
    register_buffer = None
    unregister_buffer = None


class ReadFastPathWithoutRegisterStore(MinimalStore):
    batch_get_into = InMemoryStore.batch_get_into
    get_into = InMemoryStore.get_into
    get_into_ranges = InMemoryStore.get_into_ranges


class PlainStore(MinimalStore):
    get_into = None
    get_into_ranges = None


class PutTensorOnlyStore(InMemoryStore):
    get_tensor = None


class NoTensorFastPathStore(InMemoryStore):
    put_tensor = None
    pub_tensor = None
    get_tensor = None


class FailingPutStore(InMemoryStore):
    def __init__(self, fail_on_put: int) -> None:
        super().__init__()
        self.put_count = 0
        self.fail_on_put = fail_on_put

    def put(self, key: str, value) -> int:
        self.put_count += 1
        if self.put_count == self.fail_on_put:
            raise RuntimeError("injected put failure")
        return super().put(key, value)


class FailingBatchGetStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.fail_key = ""

    def batch_get_into(
        self, keys: list[str], ptrs: list[int], sizes: list[int]
    ) -> list[int]:
        if self.fail_key in keys:
            raise RuntimeError("injected get failure")
        return super().batch_get_into(keys, ptrs, sizes)


class FailingRemoveStore(FailingPutStore):
    def remove(self, key: str, force: bool = False) -> int:
        raise RuntimeError("injected remove failure")

    batch_remove = None


class ForceTrackingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.batch_remove_forces: list[bool] = []

    def batch_remove(self, keys: list[str], force: bool = False) -> list[int]:
        self.batch_remove_forces.append(force)
        return super().batch_remove(keys, force)


class TransientBatchRemoveStore(InMemoryStore):
    """batch_remove reports a transient failure for one key without deleting it.

    The inherited per-key remove() retry then succeeds and deletes the key, so
    cleanup should end with no outstanding error.
    """

    def batch_remove(self, keys: list[str], force: bool = False) -> list[int]:
        self.batch_remove_calls += 1
        results: list[int] = []
        for index, key in enumerate(keys):
            if index == 0:
                results.append(-1)  # transient failure, key left in place
            else:
                self.remove(key, force)
                results.append(0)
        return results


class StrictRegisterStore(InMemoryStore):
    def register_buffer(self, buffer_ptr: int, size: int) -> int:
        if buffer_ptr in self.registered:
            return -600
        return super().register_buffer(buffer_ptr, size)


class FailingRegisterStore(InMemoryStore):
    def __init__(self, fail_on_register: int) -> None:
        super().__init__()
        self.register_count = 0
        self.fail_on_register = fail_on_register

    def register_buffer(self, buffer_ptr: int, size: int) -> int:
        self.register_count += 1
        if self.register_count == self.fail_on_register:
            return -1
        return super().register_buffer(buffer_ptr, size)


def make_transfer(
    store: InMemoryStore | None = None,
    *,
    key_prefix: str = "test",
    default_chunk_bytes: int | None = None,
    buffer_pool=None,
) -> tuple[InMemoryStore, MooncakeBundleTransfer]:
    current_store = store or InMemoryStore()
    kwargs = {"key_prefix": key_prefix, "buffer_pool": buffer_pool}
    if default_chunk_bytes is not None:
        kwargs["default_chunk_bytes"] = default_chunk_bytes
    return current_store, MooncakeBundleTransfer(current_store, **kwargs)


def real_transfer(key_prefix: str) -> tuple[object, MooncakeBundleTransfer]:
    mooncake_store = pytest.importorskip("mooncake.store")
    store = mooncake_store.MooncakeDistributedStore()
    rc = store.setup(
        os.getenv("LOCAL_HOSTNAME", "localhost"),
        os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
        16 * 1024 * 1024,
        4 * 1024 * 1024,
        os.getenv("PROTOCOL", "tcp"),
        os.getenv("DEVICE_NAME", ""),
        os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
    )
    if rc != 0:
        pytest.skip(f"MooncakeDistributedStore setup failed: {rc}")
    return store, MooncakeBundleTransfer(store, key_prefix=key_prefix)


def structured_payload(
    metadata: dict[str, object] | None = None, **buffers: object
) -> StructuredObjectPayload:
    return StructuredObjectPayload(metadata=metadata, buffers=buffers)


def write_manifest(
    store: InMemoryStore, manifest_key: str, manifest: dict[str, object]
) -> None:
    store.objects[manifest_key] = json.dumps(manifest, separators=(",", ":")).encode(
        "utf-8"
    )


def test_default_bundle_chunk_tuning_matches_rollout_transfer_target() -> None:
    assert sos.DEFAULT_BUNDLE_CHUNK_BYTES == 64 * 1024**2
    assert sos.AUTO_PARALLEL_MIN_BYTES == sos.DEFAULT_BUNDLE_CHUNK_BYTES


def test_small_dict_sized_groups_enable_auto_parallel_put() -> None:
    class SizedBuffer:
        def __init__(self, size: int) -> None:
            self._size = size

        def __len__(self) -> int:
            return self._size

    _store, transfer = make_transfer()
    groups = [[SizedBuffer(1024**2)] for _ in range(128)]
    policy = BundleTransferPolicy(max_inflight_put=8)
    assert (
        transfer._transport._resolve_buffer_group_put_mode(groups, policy) == "parallel"
    )


def _seen_group_ids(configs: list[object]) -> list[list[str]]:
    return [
        list(config.group_ids)
        for config in configs
        if config is not None and hasattr(config, "group_ids")
    ]


def _storage_group_id(ref) -> str:
    group_id = ref._storage_group_id
    assert group_id is not None
    return group_id


def _multi_buffer_payload(values: range) -> sos._MultiBufferPayload:
    arrays = tuple(np.asarray([value], dtype=np.int32) for value in values)
    return sos._MultiBufferPayload(
        buffers=tuple(memoryview(array.data).cast("B") for array in arrays),
        owners=arrays,
        dtype=arrays[0].dtype.str,
        shape=(len(arrays),),
    )


def test_structured_object_expands_store_replicate_config() -> None:
    mooncake_store = pytest.importorskip("mooncake.store")
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    config = mooncake_store.ReplicateConfig()
    config.replica_num = 2
    config.group_ids = ["rollout-group"]
    config.kv_cache_kinds = [mooncake_store.KVCacheKind.MAMBA]
    payload = structured_payload(
        {"kind": "replicated"}, values=_multi_buffer_payload(range(8))
    )

    ref = transfer.put_structured_object(
        payload,
        chunk_bytes=8,
        policy=BundleTransferPolicy(put_mode="batch"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["values"].tolist() == list(range(8))
    grouped_configs = [
        seen_config
        for seen_config in store.batch_put_from_configs
        if seen_config is not None and hasattr(seen_config, "group_ids")
    ]
    assert grouped_configs
    assert all(
        list(seen_config.group_ids) == ["rollout-group"]
        for seen_config in grouped_configs
    )
    assert all(seen_config.replica_num == 2 for seen_config in grouped_configs)
    assert config.group_ids == ["rollout-group"]
    expanded = sos._config_for_grouped_keys(config, 2)
    assert expanded is not config
    assert list(expanded.group_ids) == ["rollout-group", "rollout-group"]
    assert list(expanded.kv_cache_kinds) == [mooncake_store.KVCacheKind.MAMBA] * 2
    assert config.kv_cache_kinds == [mooncake_store.KVCacheKind.MAMBA]
    assert expanded.replica_num == 2
    assert config.group_ids == ["rollout-group"]


def test_structured_object_preserves_group_id_for_streamed_batch_put() -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    config = GroupConfig(["rollout-group"])
    payload = structured_payload(
        {"kind": "grouped"}, values=_multi_buffer_payload(range(8))
    )

    ref = transfer.put_structured_object(
        payload,
        chunk_bytes=8,
        policy=BundleTransferPolicy(put_mode="batch"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["values"].tolist() == list(range(8))
    batch_group_ids = _seen_group_ids(store.batch_put_from_configs)
    assert batch_group_ids
    assert all(group_ids == ["rollout-group"] for group_ids in batch_group_ids)
    manifest_group_ids = _seen_group_ids(store.put_configs)[-1]
    assert manifest_group_ids == ["rollout-group"]


def test_structured_object_direct_copy_preserves_group_id(monkeypatch) -> None:
    def copy_arrays(arrays, destination, expected_bytes, start, count):
        payload = b"".join(
            bytes(memoryview(array.data).cast("B"))
            for array in arrays[start : start + count]
        )
        assert len(payload) == expected_bytes
        ctypes.memmove(destination, payload, len(payload))
        return len(payload)

    monkeypatch.setattr(sos, "_concat_arrays_into", copy_arrays)
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    config = GroupConfig(["rollout-group"])
    arrays = [
        np.asarray([1, 2], dtype=np.int32),
        np.asarray([3, 4], dtype=np.int32),
    ]
    values = sos._DirectCopyPayload.from_flat_arrays(
        arrays, np.dtype(np.int32), total_elems=4
    )

    ref = transfer.put_structured_object(
        structured_payload({"kind": "direct"}, values=values),
        chunk_bytes=8,
        config=config,
    )
    assert store.batch_put_from_calls > 0
    assert pool.acquire_count == pool.release_count > 0
    assert store.register_buffer_calls == store.unregister_buffer_calls == 0
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["values"].tolist() == [1, 2, 3, 4]
    group_ids = _seen_group_ids([*store.put_configs, *store.batch_put_from_configs])
    assert group_ids
    assert all(ids == ["rollout-group"] for ids in group_ids)


def test_structured_object_normalizes_string_group_id() -> None:
    store, transfer = make_transfer()
    config = GroupConfig("rollout-group")

    ref = transfer.put_structured_object(
        structured_payload({"kind": "grouped"}, value=b"payload"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["value"] == b"payload"
    assert _seen_group_ids(store.put_configs)[-1] == ["rollout-group"]
    assert config.group_ids == "rollout-group"


def test_structured_object_normalizes_empty_group_ids_as_ungrouped() -> None:
    class StrictGroupStore(InMemoryStore):
        def put(self, key: str, value, config=None) -> int:
            group_ids = getattr(config, "group_ids", None)
            if group_ids is not None and len(group_ids) != 1:
                raise ValueError("group_ids must match the number of keys")
            return super().put(key, value, config=config)

    store, transfer = make_transfer(StrictGroupStore())
    config = GroupConfig([])

    ref = transfer.put_structured_object(
        structured_payload({"kind": "ungrouped"}, value=b"payload"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["value"] == b"payload"
    seen_configs = [seen for seen in store.put_configs if seen is not None]
    assert seen_configs
    assert all(seen.group_ids is None for seen in seen_configs)
    assert config.group_ids == []


def test_structured_object_parallel_put_preserves_group_id() -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    config = GroupConfig(["rollout-group"])
    payload = structured_payload(
        {"kind": "parallel"}, values=_multi_buffer_payload(range(8))
    )

    ref = transfer.put_structured_object(
        payload,
        chunk_bytes=8,
        policy=BundleTransferPolicy(max_inflight_put=4, put_mode="parallel"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["values"].tolist() == list(range(8))
    assert store.max_active_puts > 1
    batch_group_ids = _seen_group_ids(store.batch_put_from_configs)
    assert batch_group_ids
    assert all(set(group_ids) == {"rollout-group"} for group_ids in batch_group_ids)
    assert config.group_ids == ["rollout-group"]


def test_structured_object_multi_buffer_put_preserves_group_id() -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    config = GroupConfig(["rollout-group"])
    multi = _multi_buffer_payload(range(8))

    ref = transfer.put_structured_object(
        structured_payload({"kind": "multi"}, values=multi),
        chunk_bytes=64,
        policy=BundleTransferPolicy(put_mode="batch"),
        config=config,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["values"].tolist() == list(range(8))
    batch_group_ids = _seen_group_ids(store.batch_put_from_configs)
    assert batch_group_ids
    assert all(group_ids == ["rollout-group"] for group_ids in batch_group_ids)


def test_bundle_manifest_update_allows_meta_only_cleanup_keys() -> None:
    store, transfer = make_transfer()
    old_ref = transfer.put_structured_object(structured_payload({"kind": "old"}))
    cleanup_keys = [
        old_ref.manifest_key,
        *transfer._bundle_store.payload_keys(old_ref.manifest["meta"]),
    ]

    merged_ref = transfer._bundle_store.put_bundle_manifest(
        json.dumps({"kind": "merged"}, separators=(",", ":")).encode("utf-8"),
        {},
        partition="default",
        chunk_bytes=None,
        policy=None,
        cleanup_keys=cleanup_keys,
    )
    result = transfer.materialize(transfer.read_spec(merged_ref))
    manifest = sos._decode_manifest(store.objects[merged_ref.manifest_key])

    assert result.metadata == {"kind": "merged"}
    assert result.objects == {}
    assert set(cleanup_keys).issubset(set(manifest["cleanup_keys"]))
    assert old_ref.manifest["object_id"] in manifest["buffer_object_ids"]

    transfer.remove_bundle(merged_ref)

    assert old_ref.manifest_key not in store.objects
    assert merged_ref.manifest_key not in store.objects
    assert all(key not in store.objects for key in cleanup_keys)


def test_dataproto_append_updates_manifest_with_grouped_config() -> None:
    store, transfer = make_transfer()
    config = GroupConfig(["rollout-group"])
    ref = transfer.put(
        {"input_ids": np.arange(6, dtype=np.int64).reshape(3, 2)},
        type="dict",
        stage="rollout",
        chunk_bytes=16,
        policy=BundleTransferPolicy(put_mode="batch"),
        config=config,
    )
    old_manifest_key = ref.stage_refs["rollout"].manifest_key

    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"rewards": np.arange(3, dtype=np.float32)}),
        stage="rollout",
        chunk_bytes=16,
        policy=BundleTransferPolicy(put_mode="batch"),
        config=config,
    )
    result = transfer.get(ref, type="dict")
    view = transfer.dataproto_manifest_view(ref)

    assert ref.stage_refs["rollout"].manifest_key != old_manifest_key
    assert np.array_equal(
        result["input_ids"], np.arange(6, dtype=np.int64).reshape(3, 2)
    )
    assert np.array_equal(result["rewards"], np.arange(3, dtype=np.float32))
    assert set(view["batch_fields"]) == {"input_ids", "rewards"}
    stage_manifest = store.objects[ref.stage_refs["rollout"].manifest_key]
    manifest = sos._decode_manifest(stage_manifest)
    assert set(manifest["buffers"]) == {"batch.input_ids", "batch.rewards"}
    assert old_manifest_key in manifest["cleanup_keys"]
    write_group_ids = _seen_group_ids(
        [*store.put_configs, *store.batch_put_from_configs]
    )
    assert write_group_ids
    assert all(group_ids == ["rollout-group"] for group_ids in write_group_ids)


def test_dataproto_repeated_same_stage_append_preserves_cleanup_lineage() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4, dtype=np.int64)}),
        stage="rollout",
    )
    initial_manifest_key = ref.stage_refs["rollout"].manifest_key
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"values": np.arange(4, dtype=np.float32)}),
        stage="rollout",
    )
    first_merged_manifest_key = ref.stage_refs["rollout"].manifest_key
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"rewards": np.arange(4, dtype=np.float32)}),
        stage="rollout",
    )
    final_manifest = sos._decode_manifest(
        store.objects[ref.stage_refs["rollout"].manifest_key]
    )

    assert initial_manifest_key in final_manifest["cleanup_keys"]
    assert first_merged_manifest_key in final_manifest["cleanup_keys"]
    transfer.cleanup_dataproto(ref)
    assert store.objects == {}


def test_structured_object_rejects_ambiguous_group_ids() -> None:
    bad_config = GroupConfig(["group-a", "group-b"])
    store, transfer = make_transfer()

    with pytest.raises(ValueError, match="config.group_ids"):
        transfer.put_structured_object(
            structured_payload({"kind": "bad"}, value=b"payload"),
            config=bad_config,
        )
    assert store.removed_keys == []

    chunk_groups = [[memoryview(b"payload")]]

    # Pooled path
    pool = FakeBufferPool()
    pooled_store, pooled_transfer = make_transfer(buffer_pool=pool)
    with pytest.raises(ValueError, match="config.group_ids"):
        pooled_transfer._transport.batch_put_buffer_groups_from(
            ["c0"], chunk_groups, config=bad_config
        )
    assert pooled_store.removed_keys == []
    assert pool.acquire_count == pool.release_count == 1

    # Direct-fallback path
    direct_store, direct_transfer = make_transfer()
    with pytest.raises(ValueError, match="config.group_ids"):
        direct_transfer._transport.batch_put_buffer_groups_from(
            ["c0"], chunk_groups, config=bad_config
        )
    assert direct_store.removed_keys == []

    # Pre-registered path
    reg_store, reg_transfer = make_transfer()
    source = np.arange(8, dtype=np.uint8)
    ptr = int(source.ctypes.data)
    assert reg_store.register_buffer(ptr, source.nbytes) == 0
    try:
        with pytest.raises(ValueError, match="config.group_ids"):
            reg_transfer._transport.batch_put_buffer_groups_from(
                ["c0"],
                [[memoryview(source).cast("B")]],
                config=bad_config,
                pre_registered=True,
            )
        assert reg_store.removed_keys == []
    finally:
        assert reg_store.unregister_buffer(ptr) == 0


@pytest.mark.parametrize("payload_type", ["dict", "dataproto"])
def test_high_level_put_auto_creates_opaque_storage_group(payload_type) -> None:
    store, transfer = make_transfer()
    config = GroupConfig(None, replica_num=2)
    data = (
        {"input_ids": np.arange(4)}
        if payload_type == "dict"
        else SimpleDataProto(batch={"input_ids": np.arange(4)})
    )

    ref = transfer.put(data, type=payload_type, stage="rollout", config=config)

    group_id = _storage_group_id(ref)
    handle = export_dataproto_ref(ref)
    assert group_id.startswith("structured-")
    assert handle["version"] == 1
    assert handle["storage_group_id"] == group_id
    assert all(
        list(write_config.group_ids) == [group_id] for write_config in store.put_configs
    )
    assert all(write_config.replica_num == 2 for write_config in store.put_configs)
    assert config.group_ids is None
    assert config.replica_num == 2


def test_high_level_put_preserves_explicit_ungrouped_config() -> None:
    store, transfer = make_transfer()
    config = GroupConfig([""], replica_num=2)

    ref = transfer.put(
        {"input_ids": np.arange(4)},
        type="dict",
        config=config,
    )
    handle = export_dataproto_ref(ref)
    first_put_count = len(store.put_configs)
    appended = MooncakeBundleTransfer(
        store, key_prefix=transfer.key_prefix
    ).append_dataproto_fields(
        handle,
        SimpleDataProto(batch={"values": np.arange(4) + 10}),
        stage="value",
    )
    result = transfer.get_dataproto(appended)

    assert ref._storage_group_id is None
    assert handle["version"] == 1
    assert "storage_group_id" not in handle
    assert all(
        list(write_config.group_ids) == [""]
        for write_config in store.put_configs
        if write_config is not None
    )
    assert all(
        seen_config is None for seen_config in store.put_configs[first_put_count:]
    )
    assert appended._storage_group_id is None
    assert np.array_equal(result["batch"]["input_ids"], np.arange(4))
    assert np.array_equal(result["batch"]["values"], np.arange(4) + 10)
    assert config.group_ids == [""]
    assert config.replica_num == 2


@pytest.mark.parametrize("object_type", ["dict", "dataproto"])
def test_high_level_put_preserves_grouped_tensor_fast_path(object_type) -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    tensor = torch.arange(12, dtype=torch.int64).reshape(4, 3)

    if object_type == "dict":
        ref = transfer.put({"input_ids": tensor}, type="dict", stage="rollout")
        result = transfer.get(ref, type="dict")
        actual = result["input_ids"]
    else:
        ref = transfer.put_dataproto(
            SimpleDataProto(batch={"input_ids": tensor}),
            stage="rollout",
        )
        result = transfer.get_dataproto(ref)
        actual = result["batch"]["input_ids"]

    group_id = _storage_group_id(ref)
    payload = ref.stage_refs["rollout"].manifest["buffers"]["batch.input_ids"]
    assert payload["kind"] == "tensor"
    assert store.pub_tensor_calls == 1
    assert store.put_tensor_calls == 0
    assert store.batch_put_from_calls == 0
    assert store.get_tensor_calls == 1
    assert _seen_group_ids(store.pub_tensor_configs) == [[group_id]]
    assert torch.equal(actual, tensor)


def test_high_level_append_preserves_grouped_tensor_fast_path() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    input_ids = torch.arange(12, dtype=torch.int64).reshape(4, 3)
    rewards = torch.arange(4, dtype=torch.float32)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": input_ids}),
        stage="rollout",
    )
    group_id = _storage_group_id(ref)
    old_payload_key = ref.stage_refs["rollout"].manifest["buffers"]["batch.input_ids"][
        "key"
    ]

    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"rewards": rewards}),
        stage="rollout",
    )
    result = transfer.get_dataproto(ref)
    buffers = ref.stage_refs["rollout"].manifest["buffers"]

    assert ref._storage_group_id == group_id
    assert buffers["batch.input_ids"]["key"] == old_payload_key
    assert buffers["batch.input_ids"]["kind"] == "tensor"
    assert buffers["batch.rewards"]["kind"] == "tensor"
    assert store.pub_tensor_calls == 2
    assert store.put_tensor_calls == 0
    assert store.batch_put_from_calls == 0
    assert store.get_tensor_calls == 2
    assert _seen_group_ids(store.pub_tensor_configs) == [[group_id], [group_id]]
    assert torch.equal(result["batch"]["input_ids"], input_ids)
    assert torch.equal(result["batch"]["rewards"], rewards)

    transfer.cleanup_dataproto(ref)
    assert store.objects == {}
    assert store.tensor_objects == {}


def test_grouped_tensor_falls_back_when_pub_tensor_is_unavailable() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer(NoTensorFastPathStore())
    tensor = torch.arange(12, dtype=torch.int64).reshape(4, 3)

    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": tensor}),
        stage="rollout",
    )
    result = transfer.get_dataproto(ref)

    group_id = _storage_group_id(ref)
    payload = ref.stage_refs["rollout"].manifest["buffers"]["batch.input_ids"]
    assert payload.get("kind") != "tensor"
    assert store.put_tensor_calls == 0
    assert store.pub_tensor_calls == 0
    assert store.get_tensor_calls == 0
    assert _seen_group_ids(store.put_configs) == [
        [group_id],
        [group_id],
        [group_id],
    ]
    assert torch.equal(result["batch"]["input_ids"], tensor)


@pytest.mark.parametrize(
    ("group_ids", "expected_group_id"),
    [("metadata-group", "metadata-group"), ([], None)],
)
def test_metadata_only_initial_put_does_not_copy_config(
    group_ids, expected_group_id
) -> None:
    store, transfer = make_transfer()
    config = UncopyableGroupConfig(group_ids)

    ref = transfer.put_dataproto(
        SimpleDataProto(meta_info={"step": 1}),
        config=config,
    )

    group_id = _storage_group_id(ref)
    if expected_group_id is None:
        assert group_id.startswith("structured-")
    else:
        assert group_id == expected_group_id
    assert store.events == []
    assert config.group_ids == group_ids


def test_high_level_put_rejects_non_string_group_before_write() -> None:
    store, transfer = make_transfer()

    with pytest.raises(ValueError, match="must contain strings"):
        transfer.put_dataproto(
            SimpleDataProto(batch={"input_ids": np.arange(4)}),
            config=GroupConfig([123]),
        )

    assert store.put_configs == []


def test_imported_handle_append_recovers_group_without_scanning_old_stage() -> None:
    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="cross-instance")
    reader = MooncakeBundleTransfer(store, key_prefix="cross-instance")
    ref = writer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4)}),
        stage="rollout",
    )
    group_id = _storage_group_id(ref)
    first_append_record = len(store.put_configs)
    store.events.clear()

    appended = reader.append_dataproto_fields(
        export_dataproto_ref(ref),
        SimpleDataProto(batch={"values": np.arange(4)}),
        stage="value",
    )

    assert not any(event == "get" for event, _key in store.events)
    assert appended._storage_group_id == group_id
    assert all(
        list(config.group_ids) == [group_id]
        for config in store.put_configs[first_append_record:]
    )
    third = MooncakeBundleTransfer(store, key_prefix="cross-instance")
    final = third.append_dataproto_fields(
        export_dataproto_ref(appended),
        SimpleDataProto(batch={"rewards": np.arange(4) + 10}),
        stage="rollout",
    )
    result = third.get_dataproto(final)

    assert final._storage_group_id == group_id
    assert np.array_equal(result["batch"]["values"], np.arange(4))
    assert np.array_equal(result["batch"]["rewards"], np.arange(4) + 10)
    assert all(
        list(config.group_ids) == [group_id]
        for config in store.put_configs[first_append_record:]
    )


@pytest.mark.parametrize("append_stage", ["rollout", "value"])
@pytest.mark.parametrize("ungrouped", [False, True])
@pytest.mark.parametrize("response_error", [None, RuntimeError, ValueError])
def test_catalog_manages_appended_handle_lifetime(
    append_stage, ungrouped, response_error
) -> None:
    class SizedDataProto(SimpleDataProto):
        def __len__(self) -> int:
            return len(next(iter(self.batch.values())))

    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="catalog-append")
    appender = MooncakeBundleTransfer(store, key_prefix="catalog-append")
    catalog = DataProtoCatalog()
    lost_responses = 2 if response_error is not None else 0

    def call(method, *args, **kwargs):
        nonlocal lost_responses
        result = getattr(catalog, method)(*args, **kwargs)
        if method == "publish_append" and lost_responses:
            lost_responses -= 1
            raise response_error("response lost after commit")
        return result

    writer_client = DataProtoCatalogTransfer(writer, call)
    appender_client = DataProtoCatalogTransfer(appender, call)
    writer_client.put(
        SizedDataProto(batch={"input_ids": np.arange(2)}),
        partition="train",
        keys=["a", "b"],
        stage="rollout",
        config=GroupConfig([""]) if ungrouped else None,
    )
    base_plan = writer_client.resolve("train", ["a", "b"])
    fragment_id, base_handle = next(iter(base_plan["handles"].items()))
    writer_client.put(
        SizedDataProto(batch={"partial_score": np.arange(1)}),
        partition="train",
        keys=["a"],
        stage="score",
    )

    with pytest.raises(ValueError, match="overwrite"):
        appender_client.append(
            fragment_id,
            base_handle,
            SizedDataProto(batch={"input_ids": np.arange(2) + 10}),
            partition="train",
            keys=["a", "b"],
            stage="rollout",
            overwrite=True,
        )
    stored_keys = (set(store.objects), set(store.tensor_objects))
    with pytest.raises(ValueError, match="keys were not found"):
        appender_client.append(
            fragment_id,
            base_handle,
            SizedDataProto(batch={"values": np.arange(2) + 10}),
            partition="train",
            keys=["a", "missing"],
            stage=append_stage,
        )
    assert (set(store.objects), set(store.tensor_objects)) == stored_keys
    append_args = (
        fragment_id,
        base_handle,
        SizedDataProto(batch={"values": np.arange(2) + 10}),
    )
    append_kwargs = {
        "partition": "train",
        "keys": ["a", "b"],
        "stage": append_stage,
    }
    if response_error is not None:
        with pytest.raises(response_error, match="response lost"):
            appender_client.append(*append_args, **append_kwargs)
    else:
        appender_client.append(*append_args, **append_kwargs)
    latest_plan = appender_client.resolve(
        "train", ["a", "b"], fields=["input_ids", "values"]
    )
    appended = import_dataproto_ref(latest_plan["handles"][fragment_id])
    assert appended._storage_group_id == base_handle.get("storage_group_id")
    assert np.array_equal(
        appender.get_dataproto(appended)["batch"]["values"], np.arange(2) + 10
    )
    old_reader = writer.get_dataproto(import_dataproto_ref(base_handle))
    assert np.array_equal(old_reader["batch"]["input_ids"], np.arange(2))
    stored_keys = (set(store.objects), set(store.tensor_objects))
    with pytest.raises(ValueError, match="stale"):
        appender_client.append(
            fragment_id,
            base_handle,
            SizedDataProto(batch={"rewards": np.arange(2) + 20}),
            partition="train",
            keys=["a", "b"],
            stage="reward",
        )
    assert (set(store.objects), set(store.tensor_objects)) == stored_keys
    appender_client.close()

    appender_client.remove("train", ["a", "b"])
    assert store.objects or store.tensor_objects
    appender_client.release_read(latest_plan["read_token"])
    assert store.objects or store.tensor_objects
    writer_client.release_read(base_plan["read_token"])
    assert store.objects == {}
    assert store.tensor_objects == {}


def test_legacy_v1_handle_append_get_and_cleanup_uses_caller_group() -> None:
    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="legacy-v1")
    reader = MooncakeBundleTransfer(store, key_prefix="legacy-v1")
    ref = writer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4)}),
        stage="rollout",
    )
    legacy_handle = export_dataproto_ref(ref)
    legacy_handle["version"] = 1
    legacy_handle.pop("storage_group_id")
    store.put_configs.clear()
    store.batch_put_from_configs.clear()
    config = GroupConfig(["legacy-group"], replica_num=2)

    appended = reader.append_dataproto_fields(
        legacy_handle,
        SimpleDataProto(batch={"values": np.arange(4) + 10}),
        stage="value",
        config=config,
    )
    result = reader.get_dataproto(appended)
    reader.cleanup_dataproto(appended)

    assert np.array_equal(result["batch"]["input_ids"], np.arange(4))
    assert np.array_equal(result["batch"]["values"], np.arange(4) + 10)
    assert appended._storage_group_id is None
    group_ids = _seen_group_ids([*store.put_configs, *store.batch_put_from_configs])
    assert group_ids
    assert all(write_group_ids == ["legacy-group"] for write_group_ids in group_ids)
    assert config.group_ids == ["legacy-group"]
    assert config.replica_num == 2
    assert store.objects == {}


def test_metadata_only_append_preserves_group_without_store_io() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_dataproto(SimpleDataProto(meta_info={"step": 1}))
    group_id = _storage_group_id(ref)
    store.events.clear()

    appended = transfer.append_dataproto_fields(
        export_dataproto_ref(ref),
        SimpleDataProto(meta_info={"stage": "metadata"}),
        stage="metadata",
    )

    assert appended._storage_group_id == group_id
    assert store.events == []


def test_concurrent_append_branches_inherit_group_without_merging_refs() -> None:
    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="concurrent-append")
    ref = writer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4)}),
        stage="rollout",
    )
    handle = export_dataproto_ref(ref)
    group_id = _storage_group_id(ref)
    barrier = threading.Barrier(3)
    branches = {}
    failures = []

    def append(name: str) -> None:
        try:
            transfer = MooncakeBundleTransfer(store, key_prefix="concurrent-append")
            barrier.wait()
            branches[name] = transfer.append_dataproto_fields(
                handle,
                SimpleDataProto(batch={name: np.arange(4)}),
                stage="rollout",
            )
        except BaseException as error:
            failures.append(error)

    value_thread = threading.Thread(target=append, args=("values",))
    reward_thread = threading.Thread(target=append, args=("rewards",))
    store.put_configs.clear()
    value_thread.start()
    reward_thread.start()
    barrier.wait()
    value_thread.join(timeout=5)
    reward_thread.join(timeout=5)

    assert not value_thread.is_alive()
    assert not reward_thread.is_alive()
    assert failures == []
    assert branches["values"]._storage_group_id == group_id
    assert branches["rewards"]._storage_group_id == group_id
    assert set(branches["values"].field_index) == {"input_ids", "values"}
    assert set(branches["rewards"].field_index) == {"input_ids", "rewards"}
    value_result = writer.get_dataproto(branches["values"])
    reward_result = writer.get_dataproto(branches["rewards"])
    assert set(value_result["batch"]) == {"input_ids", "values"}
    assert set(reward_result["batch"]) == {"input_ids", "rewards"}
    assert all(list(config.group_ids) == [group_id] for config in store.put_configs)


@pytest.mark.parametrize("append_stage", ["rollout", "value"])
@pytest.mark.parametrize("cleanup_failures", [0, 2])
def test_catalog_concurrent_append_cleans_stale_loser(
    append_stage, cleanup_failures, monkeypatch
) -> None:
    class SizedDataProto(SimpleDataProto):
        def __len__(self) -> int:
            return len(next(iter(self.batch.values())))

    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="catalog-concurrent-append")
    first = MooncakeBundleTransfer(store, key_prefix="catalog-concurrent-append")
    second = MooncakeBundleTransfer(store, key_prefix="catalog-concurrent-append")
    catalog = DataProtoCatalog()
    publish_barrier = threading.Barrier(3)
    catalog_lock = threading.Lock()
    publication_lock = threading.Lock()
    seen_publications = set()

    def call(method, *args, **kwargs):
        if method == "publish_append":
            with publication_lock:
                first_attempt = args[0] not in seen_publications
                seen_publications.add(args[0])
            if first_attempt:
                publish_barrier.wait(timeout=5)
        with catalog_lock:
            return getattr(catalog, method)(*args, **kwargs)

    writer_client = DataProtoCatalogTransfer(writer, call)
    first_client = DataProtoCatalogTransfer(first, call)
    second_client = DataProtoCatalogTransfer(second, call)
    remaining_cleanup_failures = cleanup_failures

    def fail_cleanup(transfer):
        original = transfer.cleanup_dataproto_append

        def cleanup(*args):
            nonlocal remaining_cleanup_failures
            if remaining_cleanup_failures:
                remaining_cleanup_failures -= 1
                raise RuntimeError("injected append cleanup failure")
            original(*args)

        monkeypatch.setattr(transfer, "cleanup_dataproto_append", cleanup)

    fail_cleanup(first)
    fail_cleanup(second)
    writer_client.put(
        SizedDataProto(batch={"input_ids": np.arange(2)}),
        partition="train",
        keys=["a", "b"],
        stage="rollout",
    )
    base_plan = writer_client.resolve("train", ["a", "b"])
    fragment_id, base_handle = next(iter(base_plan["handles"].items()))

    results = {}
    failures = []
    clients = {"first": first_client, "second": second_client}

    def append(name: str) -> None:
        try:
            results[name] = clients[name].append(
                fragment_id,
                base_handle,
                SizedDataProto(batch={name: np.arange(2) + 10}),
                partition="train",
                keys=["a", "b"],
                stage=append_stage,
            )
        except BaseException as error:
            failures.append(error)

    first_thread = threading.Thread(target=append, args=("first",))
    second_thread = threading.Thread(target=append, args=("second",))
    first_thread.start()
    second_thread.start()
    publish_barrier.wait(timeout=5)
    first_thread.join(timeout=5)
    second_thread.join(timeout=5)

    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert len(results) == 1
    assert len(failures) == 1
    if cleanup_failures:
        assert isinstance(failures[0], RuntimeError)
        assert "cleanup failure" in str(failures[0])
        pending_client = next(
            client for client in clients.values() if client._pending_publications
        )
        pending_client.close()
    else:
        assert isinstance(failures[0], ValueError)
        assert "stale" in str(failures[0])
    assert first_client._pending_publications == []
    assert second_client._pending_publications == []

    winner_name = next(iter(results))
    winner_client = clients[winner_name]
    winner_plan = winner_client.resolve("train", ["a", "b"])
    winner = import_dataproto_ref(winner_plan["handles"][fragment_id])
    winner_data = winner_client.transfer.get_dataproto(winner)
    assert set(winner_data["batch"]) == {"input_ids", winner_name}
    assert np.array_equal(winner_data["batch"][winner_name], np.arange(2) + 10)
    old_data = writer.get_dataproto(import_dataproto_ref(base_handle))
    assert np.array_equal(old_data["batch"]["input_ids"], np.arange(2))

    winner_client.remove("train", ["a", "b"])
    winner_client.release_read(winner_plan["read_token"])
    old_data = writer.get_dataproto(import_dataproto_ref(base_handle))
    assert np.array_equal(old_data["batch"]["input_ids"], np.arange(2))
    writer_client.release_read(base_plan["read_token"])
    writer_client.close()
    first_client.close()
    second_client.close()
    assert store.objects == {}
    assert store.tensor_objects == {}


@pytest.mark.parametrize("append_stage", ["rollout", "value"])
@pytest.mark.parametrize("race", ["remove", "drain"])
def test_catalog_cleans_append_rejected_after_remove_or_drain(
    append_stage, race
) -> None:
    class SizedDataProto(SimpleDataProto):
        def __len__(self) -> int:
            return len(next(iter(self.batch.values())))

    store = InMemoryStore()
    writer = MooncakeBundleTransfer(store, key_prefix="catalog-append-race")
    appender = MooncakeBundleTransfer(store, key_prefix="catalog-append-race")
    catalog = DataProtoCatalog()
    raced = False

    def direct_call(method, *args, **kwargs):
        return getattr(catalog, method)(*args, **kwargs)

    writer_client = DataProtoCatalogTransfer(writer, direct_call)
    drainer_client = DataProtoCatalogTransfer(writer, direct_call)

    def call(method, *args, **kwargs):
        nonlocal raced
        if method == "publish_append" and not raced:
            raced = True
            if race == "remove":
                writer_client.remove("train", ["a"])
            else:
                drainer_client.drain()
        return direct_call(method, *args, **kwargs)

    appender_client = DataProtoCatalogTransfer(appender, call)
    writer_client.put(
        SizedDataProto(batch={"input_ids": np.arange(2)}),
        partition="train",
        keys=["a", "b"],
        stage="rollout",
    )
    plan = catalog.resolve("train", ["a", "b"])
    fragment_id, base_handle = next(iter(plan["handles"].items()))

    match = "keys not found" if race == "remove" else "catalog is drained"
    with pytest.raises(ValueError, match=match):
        appender_client.append(
            fragment_id,
            base_handle,
            SizedDataProto(batch={"values": np.arange(2) + 10}),
            partition="train",
            keys=["a", "b"],
            stage=append_stage,
        )

    appender_client.close()
    if race == "remove":
        writer_client.remove("train", ["b"])
    assert store.objects == {}
    assert store.tensor_objects == {}


def test_same_stage_append_cleanup_tolerates_lost_manifest_remove_response(
    monkeypatch,
) -> None:
    store, transfer = make_transfer(key_prefix="append-cleanup-response-loss")
    base = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(2)}), stage="rollout"
    )
    appended = transfer.append_dataproto_fields(
        base,
        SimpleDataProto(batch={"values": np.arange(2) + 10}),
        stage="rollout",
    )
    appended_manifest = appended.stage_refs["rollout"].manifest_key
    batch_remove = store.batch_remove
    lose_response = True

    def remove_then_lose_response(keys, force=False):
        nonlocal lose_response
        results = batch_remove(keys, force)
        if lose_response and keys == [appended_manifest]:
            lose_response = False
            raise RuntimeError("manifest remove response lost")
        return results

    monkeypatch.setattr(store, "batch_remove", remove_then_lose_response)
    with pytest.raises(RuntimeError, match="response lost"):
        transfer.cleanup_dataproto_append(base, appended)
    transfer.cleanup_dataproto_append(base, appended)

    result = transfer.get_dataproto(base)
    assert np.array_equal(result["batch"]["input_ids"], np.arange(2))
    transfer.cleanup_dataproto(base)
    assert store.objects == {}
    assert store.tensor_objects == {}


def test_append_rejects_conflicting_group_before_write() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_dataproto(SimpleDataProto(batch={"input_ids": np.arange(4)}))
    before_puts = len(store.put_configs)

    with pytest.raises(ValueError, match="conflicts"):
        transfer.append_dataproto_fields(
            export_dataproto_ref(ref),
            SimpleDataProto(batch={"values": np.arange(4)}),
            stage="value",
            config=GroupConfig(["other-group"]),
        )

    assert len(store.put_configs) == before_puts


@pytest.mark.parametrize("direct_value", [False, True])
def test_put_object_preserves_zero_dimensional_ndarray(direct_value) -> None:
    _store, transfer = make_transfer()
    array = np.array(1.5, dtype=np.float32)
    value = array if direct_value else {"value": array}

    result = transfer.get_object(transfer.put_object(value))
    result = result if direct_value else result["value"]

    assert result.shape == ()
    assert result.dtype == array.dtype
    np.testing.assert_array_equal(result, array)


@pytest.mark.parametrize("use_pool", [False, True])
@pytest.mark.parametrize(
    "array",
    [
        pytest.param(np.array(1.5, dtype=np.float32), id="scalar-float"),
        pytest.param(np.array(7, dtype=np.int64), id="scalar-int"),
        pytest.param(np.array(True), id="scalar-bool"),
    ],
)
def test_structured_object_preserves_zero_dimensional_ndarray(array, use_pool) -> None:
    _store, transfer = make_transfer(buffer_pool=FakeBufferPool() if use_pool else None)
    ref = transfer.put_structured_object(structured_payload(value=array), chunk_bytes=3)
    spec = transfer.read_spec(ref)

    result = transfer.materialize(spec).objects["value"]
    assert result.shape == array.shape
    assert result.dtype == array.dtype
    np.testing.assert_array_equal(result, array)

    destination = np.empty_like(array, order="C")
    result = transfer.materialize_into(spec, {"value": destination}).objects["value"]
    assert result is destination
    np.testing.assert_array_equal(destination, array)


def test_put_object_roundtrips_numpy_and_torch_tensor_fields() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    array = np.arange(6, dtype=np.float32).reshape(2, 3)
    tensor = torch.arange(6, dtype=torch.float32).reshape(2, 3)
    scalar_tensor = torch.tensor(1.5, dtype=torch.float32)
    bool_tensor = torch.tensor([True, False], dtype=torch.bool)

    result = transfer.get_object(
        transfer.put_object(
            {
                "array": array,
                "tensor": tensor,
                "scalar": scalar_tensor,
                "bool_tensor": bool_tensor,
            }
        )
    )

    assert np.array_equal(result["array"], array)
    assert torch.equal(result["tensor"], tensor)
    assert torch.equal(result["scalar"], scalar_tensor)
    assert torch.equal(result["bool_tensor"], bool_tensor)
    assert store.put_tensor_calls == 3
    assert store.get_tensor_calls == 3


def test_put_object_roundtrips_wrapped_numpy_and_torch_values() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    array = np.arange(6, dtype=np.float32).reshape(2, 3)
    tensor = torch.arange(6, dtype=torch.float32).reshape(2, 3)

    assert np.array_equal(transfer.get_object(transfer.put_object(array)), array)
    assert torch.equal(transfer.get_object(transfer.put_object(tensor)), tensor)
    assert store.put_tensor_calls == 1
    assert store.get_tensor_calls == 1


def test_get_object_requires_get_tensor_for_tensor_payload() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer(PutTensorOnlyStore())
    tensor = torch.arange(6, dtype=torch.float32).reshape(2, 3)

    ref = transfer.put_object({"tensor": tensor})

    with pytest.raises(RuntimeError, match="does not support get_tensor"):
        transfer.get_object(ref)


def test_put_object_torch_tensor_raw_fallback_roundtrip() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer(NoTensorFastPathStore())
    tensor = torch.arange(6, dtype=torch.float32).reshape(2, 3)
    scalar_tensor = torch.tensor(1.5, dtype=torch.float32)
    bool_tensor = torch.tensor([True, False], dtype=torch.bool)

    result = transfer.get_object(
        transfer.put_object(
            {
                "tensor": tensor,
                "scalar": scalar_tensor,
                "bool_tensor": bool_tensor,
            }
        )
    )

    assert torch.equal(result["tensor"], tensor)
    assert torch.equal(result["scalar"], scalar_tensor)
    assert torch.equal(result["bool_tensor"], bool_tensor)
    assert store.batch_get_into_calls > 0


def test_dataproto_torch_save_fallback_supports_row_selection(monkeypatch) -> None:
    torch = pytest.importorskip("torch")
    monkeypatch.setattr(sos, "_has_tensor_codec_helpers", lambda: False)
    _store, transfer = make_transfer(NoTensorFastPathStore())
    tensor = torch.arange(24, dtype=torch.float32).reshape(6, 4)

    ref = transfer.put_dataproto(SimpleDataProto(batch={"tensor": tensor}))
    payload = ref.stage_refs["default"].manifest["buffers"]["batch.tensor"]

    assert payload["format"] == "torch_save"
    for rows in (slice(1, 6, 2), [4, 1, 4], [], [-1, 0]):
        assert torch.equal(
            transfer.get_dataproto(ref, rows=rows)["batch"]["tensor"],
            tensor[rows],
        )
    with pytest.raises(ValueError, match="does not support destinations"):
        transfer.get_dataproto(ref, rows=[1], destinations={"tensor": object()})


def test_bundle_read_spec_full_read_is_partial_special_case() -> None:
    store, transfer = make_transfer()
    array = np.arange(16, dtype=np.int32).reshape(4, 4)
    payload = structured_payload({"type": "example"}, array=array, raw=b"abc")

    ref = transfer.put_structured_object(payload)
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["array"], array)
    assert result.objects["raw"] == b"abc"
    assert store.batch_get_into_calls > 0
    assert store.registered == set()


def test_structured_object_payload_metadata_defaults_empty() -> None:
    store, transfer = make_transfer()
    array = np.arange(8, dtype=np.int32).reshape(2, 4)

    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"array": array})
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["array"], array)


def test_bundle_chunked_full_read_via_read_spec() -> None:
    store, transfer = make_transfer()
    payload = bytes(range(128))

    ref = transfer.put_structured_object(
        structured_payload(payload=payload),
        chunk_bytes=17,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["payload"] == payload
    assert len(ref.manifest["buffers"]["payload"]["chunks"]) > 1


def test_bundle_put_falls_back_to_store_put_without_batch_put_support() -> None:
    store, transfer = make_transfer(MinimalStore())
    payload = bytes(range(128))

    ref = transfer.put_structured_object(
        structured_payload(payload=payload), chunk_bytes=17
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["payload"] == payload
    assert len(ref.manifest["buffers"]["payload"]["chunks"]) > 1
    assert store.registered == set()


def test_bundle_uses_configurable_default_chunk_size() -> None:
    store, transfer = make_transfer(default_chunk_bytes=17)
    payload = bytes(range(128))

    ref = transfer.put_bundle(b"meta", {"payload": payload})

    assert len(ref.manifest["buffers"]["payload"]["chunks"]) > 1
    assert ref.manifest["buffers"]["payload"]["chunks"][0]["bytes"] == 17


def test_bundle_copy_mode_forces_store_put() -> None:
    store, transfer = make_transfer()
    payload = bytes(range(128))

    ref = transfer.put_structured_object(
        structured_payload(payload=payload),
        chunk_bytes=17,
        policy=BundleTransferPolicy(copy_mode="copy"),
    )

    assert store.batch_put_from_calls == 0
    assert store.register_buffer_calls == 0
    assert store.unregister_buffer_calls == 0

    result = transfer.materialize(transfer.read_spec(ref))
    assert result.objects["payload"] == payload


def test_bundle_zero_copy_mode_requires_batch_put_support() -> None:
    _store, transfer = make_transfer(MinimalStore())

    with pytest.raises(RuntimeError, match="zero-copy put"):
        transfer.put_structured_object(
            structured_payload(payload=b"data"),
            policy=BundleTransferPolicy(copy_mode="zero_copy"),
        )


def test_structured_object_roundtrip() -> None:
    store, transfer = make_transfer()
    array = np.arange(12, dtype=np.int16).reshape(3, 4)
    payload = structured_payload(
        {"type": "example", "fields": ["weights", "tokens"]},
        weights=array,
        tokens=b"abc",
    )

    ref = transfer.put_structured_object(payload)
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.metadata == {
        "layout": "structured",
        "type": "example",
        "fields": ["weights", "tokens"],
        "__mooncake_structured_fields__": {
            "weights": {
                "encoding": "ndarray",
                "dtype": array.dtype.str,
                "shape": [3, 4],
            },
            "tokens": {"encoding": "bytes"},
        },
    }
    assert np.array_equal(result.objects["weights"], array)
    assert result.objects["weights"].flags["C_CONTIGUOUS"]
    assert result.objects["tokens"] == b"abc"


def test_structured_object_read_spec_select_members() -> None:
    store, transfer = make_transfer()
    array = np.arange(10, dtype=np.float32).reshape(2, 5)
    payload = structured_payload(weights=array, raw=b"payload")

    ref = transfer.put_structured_object(payload)
    spec = transfer.read_spec(ref).select_members(["weights"])
    assert isinstance(spec, StructuredObjectReadSpec)
    batch_get_into_calls = store.batch_get_into_calls
    result = transfer.materialize(spec)

    assert list(result.objects) == ["weights"]
    assert np.array_equal(result.objects["weights"], array)
    assert store.get_into_calls > 0
    assert store.get_into_ranges_calls == 0
    assert store.batch_get_into_calls == batch_get_into_calls + 1


def test_structured_object_multichunk_ndarray_uses_range_gather() -> None:
    store, transfer = make_transfer()
    array = np.arange(64, dtype=np.int16).reshape(8, 8)
    payload = structured_payload(weights=array)

    ref = transfer.put_structured_object(payload, chunk_bytes=32)
    batch_get_into_calls = store.batch_get_into_calls
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["weights"], array)
    assert store.get_into_ranges_calls > 0
    assert store.batch_get_into_calls == batch_get_into_calls + 1


def test_structured_object_ndarray_read_can_use_buffer_pool() -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    array = np.arange(64, dtype=np.int16).reshape(8, 8)
    payload = structured_payload(weights=array)

    ref = transfer.put_structured_object(payload, chunk_bytes=32)
    pool.acquire_sizes.clear()
    before_release_count = pool.release_count
    before_range_reads = store.get_into_ranges_calls
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["weights"], array)
    assert hasattr(result.objects["weights"], "_mooncake_pool_owner")
    assert store.get_into_ranges_calls == before_range_reads + 1
    assert pool.acquire_sizes == [array.nbytes]

    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.release_count == before_release_count + 1
    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.release_count == before_release_count + 1


def test_structured_object_multi_buffer_payload_uses_pool_batch_put() -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    parts = [bytearray(b"ab"), bytearray(b"cd"), bytearray(b"ef")]
    payload = StructuredObjectPayload(
        metadata={},
        buffers={
            "raw": sos._MultiBufferPayload(
                buffers=tuple(memoryview(part) for part in parts),
                owners=tuple(parts),
            )
        },
    )

    ref = transfer.put_structured_object(payload, chunk_bytes=4)
    result = transfer.materialize(transfer.read_spec(ref))

    raw = result.objects["raw"]
    raw_bytes = raw if isinstance(raw, bytes) else raw.tobytes()
    assert raw_bytes == b"abcdef"
    assert pool.acquire_sizes == [4, 2, 6]
    assert pool.release_count == 2
    assert store.batch_put_from_calls == 2

    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.release_count == 3


def test_structured_object_multi_buffer_put_cleans_all_chunk_keys_on_failure() -> None:
    pool = FakeBufferPool()
    store = FailingBatchPutStore(fail_on_call=2)
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    parts = [bytearray(b"ab"), bytearray(b"cd"), bytearray(b"ef")]
    payload = StructuredObjectPayload(
        metadata={},
        buffers={
            "raw": sos._MultiBufferPayload(
                buffers=tuple(memoryview(part) for part in parts),
                owners=tuple(parts),
            )
        },
    )

    with pytest.raises(RuntimeError):
        transfer.put_structured_object(payload, chunk_bytes=2)

    assert store.objects == {}
    assert pool.release_count == 2


def test_structured_object_single_buffer_falls_back_to_direct_put_without_batch_put_from() -> (
    None
):
    pool = FakeBufferPool()
    store = MinimalStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    values = np.arange(16, dtype=np.int32)

    ref = transfer.put_structured_object(
        structured_payload({"kind": "fallback"}, values=values),
        chunk_bytes=16,
    )
    assert pool.acquire_count == 0
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["values"], values)
    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.acquire_count == pool.release_count


class _RendezvousBatchPutStore(InMemoryStore):
    """Deterministically verifies two concurrent batch_put_from workers overlap."""

    def __init__(self, *, timeout: float = 2.0) -> None:
        super().__init__()
        self._timeout = timeout
        self._cond = threading.Condition()
        self._in_flight_rendezvous = 0
        self._rendezvous_closed = False
        self.concurrent_puts_observed = False

    def batch_put_from(
        self,
        keys: list[str],
        buffer_ptrs: list[int],
        sizes: list[int],
        config=None,
    ) -> list[int]:
        with self._cond:
            if not self._rendezvous_closed:
                self._in_flight_rendezvous += 1
                if self._in_flight_rendezvous >= 2:
                    self.concurrent_puts_observed = True
                    self._rendezvous_closed = True
                    self._cond.notify_all()
                else:
                    self._cond.wait_for(
                        lambda: self._rendezvous_closed,
                        timeout=self._timeout,
                    )
                    self._rendezvous_closed = True
                self._in_flight_rendezvous -= 1
        return super().batch_put_from(keys, buffer_ptrs, sizes, config=config)


def test_structured_object_single_buffer_honors_parallel_put_policy() -> None:
    pool = FakeBufferPool()
    store = _RendezvousBatchPutStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    config = GroupConfig(["rollout-group"])
    values = np.arange(32, dtype=np.int32)

    ref = transfer.put_structured_object(
        structured_payload({"kind": "parallel-single"}, values=values),
        chunk_bytes=16,
        policy=BundleTransferPolicy(max_inflight_put=4, put_mode="parallel"),
        config=config,
    )
    assert pool.acquire_count == pool.release_count == 8
    assert store.concurrent_puts_observed
    assert len(store.batch_put_from_configs) == 8
    assert all(
        seen_config is not None and list(seen_config.group_ids) == ["rollout-group"]
        for seen_config in store.batch_put_from_configs
    )
    assert config.group_ids == ["rollout-group"]
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["values"], values)
    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.acquire_count == pool.release_count


def test_structured_object_single_buffer_auto_parallel_put(monkeypatch) -> None:
    monkeypatch.setattr(sos, "AUTO_PARALLEL_MIN_BYTES", 64)
    pool = FakeBufferPool()
    store = _RendezvousBatchPutStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    values = np.arange(32, dtype=np.int32)

    ref = transfer.put_structured_object(
        structured_payload({"kind": "auto-parallel-single"}, values=values),
        chunk_bytes=16,
        policy=BundleTransferPolicy(max_inflight_put=4, put_mode="auto"),
    )
    assert pool.acquire_count == pool.release_count == 8
    assert store.concurrent_puts_observed
    result = transfer.materialize(transfer.read_spec(ref))

    assert np.array_equal(result.objects["values"], values)
    MooncakeBundleTransfer.release_result(result.objects)
    assert pool.acquire_count == pool.release_count


def test_structured_object_chunked_put_cleans_written_chunks_on_pool_acquire_failure() -> (
    None
):
    class FailingAcquireBufferPool(FakeBufferPool):
        def __init__(self, *, fail_on_call: int) -> None:
            super().__init__()
            self.fail_on_call = fail_on_call

        def acquire(self, size: int, block: object = None) -> FakeLease:
            if self.acquire_count + 1 == self.fail_on_call:
                raise OSError("buffer pool acquire failed")
            return super().acquire(size, block=block)

    pool = FailingAcquireBufferPool(fail_on_call=4)
    store, transfer = make_transfer(buffer_pool=pool)
    payload = structured_payload(
        {"kind": "acquire-failure"},
        prefix=b"ok",
        values=np.arange(16, dtype=np.int32),
    )

    with pytest.raises(OSError, match="buffer pool acquire failed"):
        transfer.put_structured_object(
            payload,
            chunk_bytes=16,
            policy=BundleTransferPolicy(put_mode="batch"),
        )

    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 3
    removed_value_keys = [key for key in store.removed_keys if "/values/" in key]
    assert len(removed_value_keys) == 2
    assert [key.rsplit("/", 2)[-2:] for key in removed_value_keys] == [
        ["chunk", "0"],
        ["chunk", "1"],
    ]


def test_structured_object_chunked_put_cleans_pooled_and_fallback_chunks_on_failure() -> (
    None
):
    class ExhaustedSecondChunkPool(FakeBufferPool):
        def __init__(self) -> None:
            super().__init__()
            self.attempts = 0

        def acquire(self, size: int, block: object = None) -> FakeLease:
            self.attempts += 1
            if self.attempts == 2:
                raise RuntimeError("buffer pool exhausted")
            return super().acquire(size, block=block)

    class FailChunk2Store(InMemoryStore):
        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            if any(key.endswith("/values/chunk/2") for key in keys):
                return [-1 for _key in keys]
            return super().batch_put_from(keys, buffer_ptrs, sizes, config=config)

    pool = ExhaustedSecondChunkPool()
    store = FailChunk2Store()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    payload = structured_payload(
        {"kind": "fallback-then-failure"},
        values=np.arange(16, dtype=np.int32),
    )

    with pytest.raises(RuntimeError, match="batch_put_from failed"):
        transfer.put_structured_object(
            payload,
            chunk_bytes=16,
            policy=BundleTransferPolicy(put_mode="batch"),
        )

    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 2
    removed_value_keys = [key for key in store.removed_keys if "/values/" in key]
    assert [key.rsplit("/", 2)[-2:] for key in removed_value_keys] == [
        ["chunk", "0"],
        ["chunk", "1"],
        ["chunk", "2"],
    ]


def test_structured_object_parallel_put_cleans_only_attempted_chunks_on_pool_acquire_failure() -> (
    None
):
    first_values_put_done = threading.Event()

    class _TrackingStore(InMemoryStore):
        def __init__(self) -> None:
            super().__init__()
            self.attempted_batch_put_keys: list[str] = []

        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            with self.lock:
                self.attempted_batch_put_keys.extend(keys)
            results = super().batch_put_from(keys, buffer_ptrs, sizes, config=config)
            if any("/values/" in key for key in keys):
                first_values_put_done.set()
            return results

    class _ParallelFailingAcquireBufferPool(FakeBufferPool):
        def __init__(self) -> None:
            super().__init__()
            self._values_acquire_attempts = 0

        def acquire(self, size: int, block: object = None) -> FakeLease:
            if size == 16:
                with self._lock:
                    self._values_acquire_attempts += 1
                    attempt = self._values_acquire_attempts
                if attempt >= 2:
                    first_values_put_done.wait(timeout=2.0)
                    raise OSError("buffer pool acquire failed")
            return super().acquire(size, block=block)

    pool = _ParallelFailingAcquireBufferPool()
    store = _TrackingStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    payload = structured_payload(
        {"kind": "parallel-acquire-failure"},
        prefix=b"ok",
        values=np.arange(32, dtype=np.int32),
    )

    with pytest.raises(OSError, match="buffer pool acquire failed"):
        transfer.put_structured_object(
            payload,
            chunk_bytes=16,
            policy=BundleTransferPolicy(max_inflight_put=2, put_mode="parallel"),
        )

    assert first_values_put_done.is_set()
    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 2
    attempted_value_keys = [
        key for key in store.attempted_batch_put_keys if "/values/" in key
    ]
    removed_value_keys = [key for key in store.removed_keys if "/values/" in key]
    assert len(attempted_value_keys) == 1
    assert removed_value_keys == attempted_value_keys
    attempted_put_keys = {key for event, key in store.events if event == "put"} | set(
        store.attempted_batch_put_keys
    )
    assert len(store.removed_keys) == len(set(store.removed_keys))
    assert set(store.removed_keys) == attempted_put_keys


def test_structured_object_parallel_put_cleans_only_attempted_chunks_on_batch_put_failure() -> (
    None
):
    group0_done = threading.Event()

    class _FailChunk2Store(InMemoryStore):
        def __init__(self) -> None:
            super().__init__()
            self.attempted_batch_put_keys: list[str] = []

        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            with self.lock:
                self.attempted_batch_put_keys.extend(keys)
            if any(key.endswith("/values/chunk/2") for key in keys):
                group0_done.wait(timeout=2.0)
                return [-1 for _key in keys]
            results = super().batch_put_from(keys, buffer_ptrs, sizes, config=config)
            if any(key.endswith("/values/chunk/1") for key in keys):
                group0_done.set()
            return results

    pool = FakeBufferPool()
    store = _FailChunk2Store()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    payload = structured_payload(
        {"kind": "parallel-put-failure"},
        values=np.arange(16, dtype=np.int32),
    )

    with pytest.raises(RuntimeError, match="batch_put_from failed"):
        transfer.put_structured_object(
            payload,
            chunk_bytes=16,
            policy=BundleTransferPolicy(max_inflight_put=2, put_mode="parallel"),
        )

    assert group0_done.is_set()
    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 3
    removed_value_keys = [key for key in store.removed_keys if "/values/" in key]
    assert [key.rsplit("/", 2)[-2:] for key in removed_value_keys] == [
        ["chunk", "0"],
        ["chunk", "1"],
        ["chunk", "2"],
    ]
    attempted_put_keys = {key for event, key in store.events if event == "put"} | set(
        store.attempted_batch_put_keys
    )
    assert len(store.removed_keys) == len(set(store.removed_keys))
    assert set(store.removed_keys) == attempted_put_keys
    assert any("/meta" in key for key in store.removed_keys)
    assert not any(key.endswith("/values/chunk/3") for key in store.removed_keys)


def test_structured_object_parallel_put_cleans_attempted_chunks_on_mixed_worker_interrupt() -> (
    None
):
    c0_written = threading.Event()
    c2_entered = threading.Event()
    c1_failed = threading.Event()

    class _MixedInterruptStore(InMemoryStore):
        def __init__(self) -> None:
            super().__init__()
            self.attempted_batch_put_keys: list[str] = []

        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            with self.lock:
                self.attempted_batch_put_keys.extend(keys)
            if keys == ["c1"]:
                c2_entered.wait(timeout=2.0)
                c1_failed.set()
                return [-1]
            if keys == ["c2"]:
                c2_entered.set()
                c1_failed.wait(timeout=2.0)
                raise KeyboardInterrupt("worker interrupted")
            results = super().batch_put_from(keys, buffer_ptrs, sizes, config=config)
            if keys == ["c0"]:
                c0_written.set()
            return results

    pool = FakeBufferPool()
    store = _MixedInterruptStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    chunk_keys = ["c0", "c1", "c2", "c3"]
    raw_chunks = [bytes([i]) * 16 for i in range(4)]
    chunk_groups = [[memoryview(chunk)] for chunk in raw_chunks]

    with pytest.raises((RuntimeError, KeyboardInterrupt)):
        transfer._transport.put_multi_buffer_payload_chunks(
            chunk_keys,
            chunk_groups,
            BundleTransferPolicy(max_inflight_put=2, put_mode="parallel"),
        )

    assert c0_written.is_set()
    assert c2_entered.is_set()
    assert c1_failed.is_set()
    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 3
    assert store.removed_keys == ["c0", "c1", "c2"]
    assert "c3" not in store.removed_keys


def test_structured_object_parallel_put_cleans_attempted_chunks_on_coordinator_interrupt(
    monkeypatch,
) -> None:
    group0_done = threading.Event()
    c2_entered = threading.Event()
    release_c2 = threading.Event()

    class _CoordinatorInterruptStore(InMemoryStore):
        def __init__(self) -> None:
            super().__init__()
            self.attempted_batch_put_keys: list[str] = []

        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            with self.lock:
                self.attempted_batch_put_keys.extend(keys)
            if keys == ["c2"]:
                c2_entered.set()
                release_c2.wait(timeout=2.0)
            results = super().batch_put_from(keys, buffer_ptrs, sizes, config=config)
            if keys == ["c1"]:
                group0_done.set()
            return results

    def _interrupting_as_completed(_futures):
        group0_done.wait(timeout=2.0)
        c2_entered.wait(timeout=2.0)
        release_c2.set()
        raise KeyboardInterrupt("coordinator interrupted")

    monkeypatch.setattr(sos, "as_completed", _interrupting_as_completed)

    pool = FakeBufferPool()
    store = _CoordinatorInterruptStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    chunk_keys = ["c0", "c1", "c2", "c3"]
    raw_chunks = [bytes([i]) * 16 for i in range(4)]
    chunk_groups = [[memoryview(chunk)] for chunk in raw_chunks]

    with pytest.raises(KeyboardInterrupt, match="coordinator interrupted"):
        transfer._transport.put_multi_buffer_payload_chunks(
            chunk_keys,
            chunk_groups,
            BundleTransferPolicy(max_inflight_put=2, put_mode="parallel"),
        )

    assert group0_done.is_set()
    assert c2_entered.is_set()
    assert release_c2.is_set()
    assert store.objects == {}
    assert pool.acquire_count == pool.release_count
    assert len(store.removed_keys) == len(set(store.removed_keys))
    assert store.removed_keys == sorted(store.attempted_batch_put_keys)
    assert {"c0", "c1", "c2"}.issubset(store.removed_keys)


def test_batch_put_buffer_groups_from_cleans_attempted_chunks_on_keyboard_interrupt() -> (
    None
):
    class _InterruptAcquireBufferPool(FakeBufferPool):
        def acquire(self, size: int, block: object = None) -> FakeLease:
            if self.acquire_count == 1:
                raise KeyboardInterrupt("acquire interrupted")
            return super().acquire(size, block=block)

    pool = _InterruptAcquireBufferPool()
    store = InMemoryStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    chunk_keys = ["c0", "c1", "c2"]
    raw_chunks = [bytes([i]) * 16 for i in range(3)]
    chunk_groups = [[memoryview(chunk)] for chunk in raw_chunks]

    with pytest.raises(KeyboardInterrupt, match="acquire interrupted"):
        transfer._transport.batch_put_buffer_groups_from(chunk_keys, chunk_groups)

    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 1
    assert store.removed_keys == ["c0"]


def test_structured_object_parallel_put_waits_for_workers_when_shutdown_interrupted(
    monkeypatch,
) -> None:
    from concurrent.futures import ThreadPoolExecutor as RealThreadPoolExecutor

    b0_entered = threading.Event()
    release_b0 = threading.Event()
    b0_written = threading.Event()
    created_executors: list[RealThreadPoolExecutor] = []

    class _ShutdownInterruptStore(InMemoryStore):
        def __init__(self) -> None:
            super().__init__()
            self.remove_observed_b0_written: list[bool] = []

        def batch_put_from(
            self,
            keys: list[str],
            buffer_ptrs: list[int],
            sizes: list[int],
            config=None,
        ) -> list[int]:
            if keys == ["a0"]:
                b0_entered.wait(timeout=2.0)
                return [-1]
            if keys == ["b0"]:
                b0_entered.set()
                release_b0.wait(timeout=2.0)
                results = super().batch_put_from(
                    keys, buffer_ptrs, sizes, config=config
                )
                b0_written.set()
                return results
            return super().batch_put_from(keys, buffer_ptrs, sizes, config=config)

        def remove(self, key: str, force: bool = False) -> int:
            if key == "b0":
                self.remove_observed_b0_written.append(b0_written.is_set())
            return super().remove(key, force=force)

    class _InterruptingShutdownExecutor(RealThreadPoolExecutor):
        def __init__(self, *args, **kwargs) -> None:
            super().__init__(*args, **kwargs)
            self._interrupted_once = False
            created_executors.append(self)

        def submit(self, fn, *args, **kwargs):
            future = super().submit(fn, *args, **kwargs)
            orig_exception = future.exception

            def _releasing_exception(timeout=None):
                release_b0.set()
                return orig_exception(timeout=timeout)

            future.exception = _releasing_exception  # type: ignore[method-assign]
            return future

        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            if wait and not self._interrupted_once:
                self._interrupted_once = True
                raise KeyboardInterrupt("shutdown interrupted")
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    monkeypatch.setattr(sos, "ThreadPoolExecutor", _InterruptingShutdownExecutor)

    pool = FakeBufferPool()
    store = _ShutdownInterruptStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    chunk_keys = ["a0", "a1", "b0", "b1"]
    raw_chunks = [bytes([i]) * 16 for i in range(4)]
    chunk_groups = [[memoryview(chunk)] for chunk in raw_chunks]

    try:
        with pytest.raises(KeyboardInterrupt, match="shutdown interrupted"):
            transfer._transport.put_multi_buffer_payload_chunks(
                chunk_keys,
                chunk_groups,
                BundleTransferPolicy(max_inflight_put=2, put_mode="parallel"),
            )
    finally:
        release_b0.set()
        for executor in created_executors:
            executor.shutdown(wait=True)

    assert b0_entered.is_set()
    assert b0_written.is_set()
    assert store.remove_observed_b0_written == [True]
    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 2
    assert store.removed_keys == ["a0", "b0"]


def test_structured_object_multi_buffer_zero_copy_requires_batch_put_support() -> None:
    _store, transfer = make_transfer(MinimalStore())
    parts = [bytearray(b"ab"), bytearray(b"cd")]
    payload = StructuredObjectPayload(
        metadata={},
        buffers={
            "raw": sos._MultiBufferPayload(
                buffers=tuple(memoryview(part) for part in parts),
                owners=tuple(parts),
            )
        },
    )

    with pytest.raises(RuntimeError, match="zero-copy put"):
        transfer.put_structured_object(
            payload, policy=BundleTransferPolicy(copy_mode="zero_copy")
        )


def test_structured_object_slice_member_uses_partial_range_reads() -> None:
    store, transfer = make_transfer()
    array = np.arange(96, dtype=np.int16).reshape(12, 8)
    payload = structured_payload(weights=array, raw=b"payload")

    ref = transfer.put_structured_object(payload, chunk_bytes=20)
    spec = (
        transfer.read_spec(ref)
        .select_members(["weights"])
        .slice_member("weights", axis=0, start=3, end=9)
    )
    before_range_reads = store.get_into_ranges_calls
    result = transfer.materialize(spec)

    assert np.array_equal(result.objects["weights"], array[3:9])
    assert result.objects["weights"].shape == (6, 8)
    assert store.get_into_ranges_calls == before_range_reads + 1


def test_structured_object_slice_member_falls_back_to_plain_get_reads() -> None:
    store, transfer = make_transfer(PlainStore())
    array = np.arange(96, dtype=np.int16).reshape(12, 8)
    payload = structured_payload(weights=array, raw=b"payload")

    ref = transfer.put_structured_object(payload, chunk_bytes=20)
    spec = (
        transfer.read_spec(ref)
        .select_members(["weights"])
        .slice_member("weights", axis=0, start=3, end=9)
    )
    result = transfer.materialize(spec)

    assert np.array_equal(result.objects["weights"], array[3:9])
    assert result.objects["weights"].shape == (6, 8)
    assert store.get_into_calls == 0
    assert store.get_into_ranges_calls == 0
    assert store.batch_get_into_calls == 0


def test_structured_object_materialize_into_reuses_destination() -> None:
    store, transfer = make_transfer()
    array = np.arange(96, dtype=np.float32).reshape(12, 8)
    payload = structured_payload(weights=array)

    ref = transfer.put_structured_object(payload, chunk_bytes=40)
    spec = transfer.read_spec(ref).slice_member("weights", axis=0, start=2, end=10)
    destination = np.empty((8, 8), dtype=np.float32)
    result = transfer.materialize_into(spec, destinations={"weights": destination})

    assert result.objects["weights"] is destination
    assert np.array_equal(destination, array[2:10])
    assert store.get_into_ranges_calls > 0


def test_structured_object_duplicate_destination_registration_is_tolerated() -> None:
    store, transfer = make_transfer(StrictRegisterStore())
    array = np.arange(96, dtype=np.float32).reshape(12, 8)
    payload = structured_payload(weights=array)

    ref = transfer.put_structured_object(payload, chunk_bytes=40)
    spec = (
        transfer.read_spec(ref)
        .select_members(["weights"])
        .slice_member("weights", axis=0, start=2, end=10)
    )
    destination = np.empty((8, 8), dtype=np.float32)
    destination_ptr = ctypes.addressof(ctypes.c_char.from_buffer(destination))
    assert store.register_buffer(destination_ptr, int(destination.nbytes)) == 0

    result = transfer.materialize_into(spec, destinations={"weights": destination})

    assert result.objects["weights"] is destination
    assert np.array_equal(destination, array[2:10])
    assert store.get_into_ranges_calls > 0
    assert destination_ptr in store.registered
    store.unregister_buffer(destination_ptr)


def test_structured_object_slice_member_step_copy() -> None:
    store, transfer = make_transfer()
    array = np.arange(120, dtype=np.int32).reshape(15, 8)
    payload = structured_payload(weights=array)

    ref = transfer.put_structured_object(payload, chunk_bytes=24)
    spec = transfer.read_spec(ref).slice_member(
        "weights", axis=0, start=1, end=12, step=3
    )
    result = transfer.materialize(spec)

    assert np.array_equal(result.objects["weights"], array[1:12:3])
    assert result.objects["weights"].shape == array[1:12:3].shape
    assert store.get_into_ranges_calls > 0


def test_structured_object_invalid_slice_and_destination_raise() -> None:
    store, transfer = make_transfer()
    array = np.arange(24, dtype=np.int16).reshape(6, 4)
    ref = transfer.put_structured_object(
        structured_payload(weights=array, raw=b"abc"),
        chunk_bytes=8,
    )

    with pytest.raises(ValueError, match="axis=0"):
        transfer.materialize(
            transfer.read_spec(ref).slice_member("weights", axis=1, start=0, end=2)
        )
    with pytest.raises(ValueError, match="step must be positive"):
        transfer.materialize(
            transfer.read_spec(ref).slice_member(
                "weights", axis=0, start=0, end=2, step=0
            )
        )
    with pytest.raises(ValueError, match="does not support slicing"):
        transfer.materialize(
            transfer.read_spec(ref).slice_member("raw", axis=0, start=0, end=1)
        )
    with pytest.raises(ValueError, match="shape mismatch"):
        transfer.materialize_into(
            transfer.read_spec(ref).slice_member("weights", axis=0, start=1, end=3),
            destinations={"weights": np.empty((3, 4), dtype=np.int16)},
        )
    readonly_destination = np.empty((2, 4), dtype=np.int16)
    readonly_destination.flags.writeable = False
    with pytest.raises(ValueError, match="writeable"):
        transfer.materialize_into(
            transfer.read_spec(ref).slice_member("weights", axis=0, start=1, end=3),
            destinations={"weights": readonly_destination},
        )


def test_bundle_remove_deletes_payload_and_manifest() -> None:
    store, transfer = make_transfer()

    ref = transfer.put_bundle(b"meta", {"payload": b"data"})
    assert store.objects
    transfer.remove_bundle(ref)

    assert store.objects == {}
    assert store.batch_remove_calls == 2


def test_bundle_partial_put_failure_cleans_payloads() -> None:
    store, transfer = make_transfer(FailingPutStore(fail_on_put=2))

    with pytest.raises(RuntimeError, match="injected put failure"):
        transfer.put_bundle(b"meta", {"payload": b"data"}, chunk_bytes=2)

    assert store.objects == {}


class PostCommitFailureStore(InMemoryStore):
    """A negative return can arrive after the write became visible."""

    def __init__(self, point):
        super().__init__()
        self.point = point
        self.failed = False

    def _finish(self, key, status):
        matches = (
            (self.point == "meta" and key.endswith("/meta"))
            or (
                self.point == "chunk" and "/buffer/" in key and key.endswith("/chunk/1")
            )
            or (self.point == "small" and key.endswith("/buffer/batch.payload"))
            or (self.point == "manifest" and key.endswith("/manifest"))
        )
        if matches and not self.failed:
            assert status == 0 and self.is_exist(key) == 1
            self.failed = True
            return -9876
        return status

    def put(self, key, value, config=None):
        return self._finish(key, super().put(key, value, config))

    def put_tensor(self, key, value):
        return self._finish(key, super().put_tensor(key, value))

    def pub_tensor(self, key, value, config=None):
        return self._finish(key, super().pub_tensor(key, value, config))


@pytest.mark.parametrize(
    ("mode", "point"),
    [("copy", "meta"), ("copy", "chunk"), ("auto", "small"), ("auto", "manifest")],
)
def test_dataproto_post_commit_failure_removes_attempted_keys(mode, point):
    torch = pytest.importorskip("torch")
    store = PostCommitFailureStore(point)
    _, transfer = make_transfer(
        store=store, default_chunk_bytes=2048, buffer_pool=FakeBufferPool()
    )
    value = torch.arange(16 if point == "small" else 2048, dtype=torch.int32).reshape(
        1, -1
    )

    with pytest.raises(RuntimeError, match="-9876"):
        transfer.put(
            SimpleDataProto(batch={"payload": value}),
            type="dataproto",
            policy=BundleTransferPolicy(copy_mode=mode),
            field_schemas={
                "payload": FieldSchema(codec="torch_tensor", direct_alignment=4096)
            },
        )

    assert store.failed
    assert store.objects == {}
    assert store.tensor_objects == {}


@pytest.mark.parametrize("failure", ["put", "release"])
def test_pooled_tensor_put_failure_does_not_retry_after_submission(
    monkeypatch, failure
):
    torch = pytest.importorskip("torch")

    class Store(NoTensorFastPathStore):
        def put_tensor_from(self, key, ptr, size):
            self.put_tensor_from_calls += 1
            self.objects[key] = ctypes.string_at(ptr, size)
            return -9876 if failure == "put" else 0

    class Lease(FakeLease):
        @property
        def buffer(self):
            return memoryview(self._buffer).cast("B")

        def release(self):
            super().release()
            if failure == "release":
                raise RuntimeError("lease release failed")

    class Pool(FakeBufferPool):
        def acquire(self, size, block=None):
            self.acquire_count += 1
            return Lease(self, size)

    pool = Pool()
    store, transfer = make_transfer(Store(), buffer_pool=pool)
    source = torch.arange(8, dtype=torch.int32)
    monkeypatch.setattr(
        sos,
        "_tensor_payload_parts",
        lambda value: (b"header", source.data_ptr(), source.nbytes, source),
    )
    error = "-9876" if failure == "put" else "lease release failed"
    with pytest.raises(RuntimeError, match=error):
        transfer.put_structured_object(structured_payload(value=source))

    assert store.put_tensor_from_calls == 1
    assert store.batch_put_from_calls == 0
    assert not store.objects
    assert pool.acquire_count == pool.release_count == 1


@pytest.mark.parametrize("failed_chunk", [0, 2])
def test_registered_device_put_cleans_only_attempted_chunks(monkeypatch, failed_chunk):
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    source = torch.arange(6, dtype=torch.int32)
    attempted = []

    class Stream:
        def synchronize(self):
            pass

    def put(key, data, config=None):
        attempted.append(key)
        store.objects[key] = bytes(data)
        return -9876 if key == f"value/chunk/{failed_chunk}" else 0

    def put_from(key, ptr, size, *, require_direct):
        assert require_direct
        return put(key, ctypes.string_at(ptr, size))

    monkeypatch.setattr(torch.cuda, "current_stream", lambda device: Stream())
    monkeypatch.setattr(
        sos,
        "_tensor_payload_parts",
        lambda value: (b"header", source.data_ptr(), source.nbytes, source),
    )
    monkeypatch.setattr(store, "put", put)
    monkeypatch.setattr(store, "put_from", put_from, raising=False)
    with pytest.raises(RuntimeError, match="-9876"):
        transfer._transport.put_registered_device_tensor(
            "value", sos._TensorPayload(source), chunk_bytes=8
        )

    assert attempted == [f"value/chunk/{i}" for i in range(failed_chunk + 1)]
    assert store.removed_keys == attempted
    assert store.objects == {}


def test_new_manifest_post_commit_failure_preserves_borrowed_buffers():
    store = PostCommitFailureStore("disabled")
    _, transfer = make_transfer(store=store)
    original = transfer.put_bundle(b"base", {"data": b"borrowed"})
    before = dict(store.objects)
    store.point = "manifest"

    with pytest.raises(RuntimeError, match="-9876"):
        transfer._bundle_store.put_bundle_manifest(
            b"next",
            original.manifest["buffers"],
            partition="default",
            chunk_bytes=None,
            policy=BundleTransferPolicy(copy_mode="auto"),
        )

    assert store.failed
    assert store.objects == before


def test_bundle_cleanup_failure_preserves_put_error() -> None:
    _store, transfer = make_transfer(FailingRemoveStore(fail_on_put=2))

    with pytest.raises(RuntimeError, match="injected put failure"):
        transfer.put_bundle(b"meta", {"payload": b"data"}, chunk_bytes=2)


def test_bundle_remove_uses_force_batch_remove_when_available() -> None:
    store, transfer = make_transfer(ForceTrackingStore())

    ref = transfer.put_structured_object(
        structured_payload(payload=bytes(range(64))),
        chunk_bytes=8,
    )
    transfer.materialize(transfer.read_spec(ref))
    transfer.remove_bundle(ref)

    assert store.batch_remove_forces == [True, True]
    assert store.objects == {}


def test_bundle_remove_recovers_after_transient_batch_failure() -> None:
    store, transfer = make_transfer(TransientBatchRemoveStore())

    ref = transfer.put_bundle(b"meta", {"a": b"x", "b": b"y", "c": b"z"})
    transfer.remove_bundle(ref)

    assert store.objects == {}
    assert store.batch_remove_calls == 2


def test_bundle_remove_keeps_manifest_until_payload_cleanup_succeeds(
    monkeypatch,
) -> None:
    store, transfer = make_transfer()
    ref = transfer.put_bundle(b"meta", {"payload": b"abcdef"}, chunk_bytes=2)
    failed_key = ref.manifest["buffers"]["payload"]["chunks"][0]["key"]
    remove = store.remove
    monkeypatch.setattr(
        store,
        "remove",
        lambda key, force=False: -1 if key == failed_key else remove(key, force),
    )
    monkeypatch.setattr(
        store,
        "batch_remove",
        lambda keys, force=False: [store.remove(key, force) for key in keys],
    )

    with pytest.raises(RuntimeError, match="failed to remove"):
        transfer.remove_bundle(ref)

    assert failed_key in store.objects
    assert ref.manifest_key in store.objects
    monkeypatch.setattr(store, "remove", remove)
    transfer.remove_bundle(ref)
    transfer.remove_bundle({"manifest_key": ref.manifest_key})
    assert store.objects == {}


@pytest.fixture(params=["cpp", "rs"])
def cleanup_store(request):
    """Exercise the same cleanup cases through both public store contracts."""
    native = InMemoryStore()
    native.batch_is_exist = lambda keys, **kwargs: [
        native.is_exist(key) for key in keys
    ]
    forces = []
    native_remove = native.remove

    def remove(key, *, force=False, **kwargs):
        forces.append(force)
        return native_remove(key, force)

    native.remove = remove
    native.batch_remove = lambda keys, **kwargs: [
        native.remove(key, **kwargs) for key in keys
    ]
    if request.param == "cpp":
        store = native
    else:
        pytest.importorskip("mooncake._store_rs")
        from mooncake.store.rs.store import MooncakeDistributedStore

        store = MooncakeDistributedStore()

        class NativeContract:
            def __getattr__(self, name):
                operation = getattr(
                    native, "batch_put_from" if name == "batch_put_from_raw" else name
                )

                def invoke(*args, **kwargs):
                    kwargs.pop("tenant", None)
                    if name == "unregister_buffer":
                        args = args[:1]
                    return operation(*args, **kwargs)

                return invoke

        store._native = NativeContract()
    return store, native, forces


def test_shared_bundle_cleanup_preserves_manifest_on_partial_failure(
    cleanup_store, monkeypatch
) -> None:
    store, native, forces = cleanup_store
    transfer = MooncakeBundleTransfer(store, key_prefix="cleanup-contract")
    ref = transfer.put_bundle(b"meta", {"payload": b"abcdef"}, chunk_bytes=2)
    handle = {"manifest_key": ref.manifest_key}
    failed_key = ref.manifest["buffers"]["payload"]["chunks"][0]["key"]
    remove = native.remove
    with monkeypatch.context() as patch:
        patch.setattr(
            native,
            "remove",
            lambda key, **kwargs: -1 if key == failed_key else remove(key, **kwargs),
        )
        with pytest.raises(RuntimeError, match="failed to remove"):
            transfer.remove_bundle(handle)
        assert failed_key in native.objects
        assert ref.manifest_key in native.objects
    # Retry through a fresh helper: no in-process cached manifest is required.
    MooncakeBundleTransfer(store, key_prefix="cleanup-contract").remove_bundle(handle)
    assert native.objects == {}
    assert forces and all(forces)


def test_shared_bundle_cleanup_clears_superseded_batch_error(
    cleanup_store, monkeypatch
) -> None:
    store, native, forces = cleanup_store
    transfer = MooncakeBundleTransfer(store)
    ref = transfer.put_bundle(b"meta", {"payload": b"data"})
    batch_remove = native.batch_remove
    calls = 0

    def transient_batch(keys, **kwargs):
        nonlocal calls
        calls += 1
        return [-1] * len(keys) if calls == 1 else batch_remove(keys, **kwargs)

    monkeypatch.setattr(native, "batch_remove", transient_batch)
    transfer.remove_bundle({"manifest_key": ref.manifest_key})
    assert native.objects == {}
    assert forces and all(forces)


def test_shared_bundle_cleanup_retries_lost_manifest_delete_response(
    cleanup_store, monkeypatch
) -> None:
    store, native, _forces = cleanup_store
    transfer = MooncakeBundleTransfer(store)
    ref = transfer.put_bundle(b"meta", {"payload": b"data"})
    batch_remove = native.batch_remove
    remove = native.remove
    lost_response = False

    def lose_response(keys, **kwargs):
        nonlocal lost_response
        result = batch_remove(keys, **kwargs)
        if ref.manifest_key in keys:
            lost_response = True
            raise RuntimeError("lost delete response")
        return result

    def fail_manifest_retry(key, **kwargs):
        if lost_response and key == ref.manifest_key:
            return -1
        return remove(key, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(native, "batch_remove", lose_response)
        patch.setattr(native, "remove", fail_manifest_retry)
        with pytest.raises(RuntimeError, match="lost delete response|failed to remove"):
            transfer.remove_bundle({"manifest_key": ref.manifest_key})
    assert native.objects == {}
    MooncakeBundleTransfer(store).remove_bundle({"manifest_key": ref.manifest_key})


@pytest.mark.parametrize("statuses", [[-1], [], [0, 0]])
def test_rs_bundle_cleanup_propagates_existence_errors(monkeypatch, statuses) -> None:
    pytest.importorskip("mooncake._store_rs")
    from mooncake.store.rs.store import MooncakeDistributedStore

    store = MooncakeDistributedStore()
    monkeypatch.setattr(store, "batch_is_exist", lambda keys: statuses)
    monkeypatch.setattr(store, "is_exist", lambda key: False)
    with pytest.raises(RuntimeError, match="batch_is_exist failed"):
        MooncakeBundleTransfer(store).remove_bundle(
            {"manifest_key": "bundle/x/manifest"}
        )


def test_bundle_batch_get_failure_unregisters_buffer() -> None:
    store, transfer = make_transfer(FailingBatchGetStore())
    ref = transfer.put_structured_object(
        structured_payload(payload=bytes(range(64))),
        chunk_bytes=8,
    )
    store.fail_key = ref.manifest["buffers"]["payload"]["chunks"][2]["key"]

    with pytest.raises(RuntimeError, match="injected get failure"):
        transfer.materialize(transfer.read_spec(ref))

    assert store.registered == set()


def test_bundle_falls_back_to_get_without_batch_get_into() -> None:
    store, transfer = make_transfer(GetOnlyStore())

    ref = transfer.put_structured_object(
        structured_payload(payload=b"abcdef"),
        chunk_bytes=2,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["payload"] == b"abcdef"
    assert store.max_active_gets >= 1


def test_bundle_read_fast_paths_require_registration_support() -> None:
    store, transfer = make_transfer(ReadFastPathWithoutRegisterStore())

    ref = transfer.put_structured_object(
        structured_payload(payload=bytes(range(64))),
        chunk_bytes=8,
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["payload"] == bytes(range(64))
    assert store.batch_get_into_calls == 0
    assert store.get_into_calls == 0
    assert store.get_into_ranges_calls == 0


def test_bundle_invalid_policy_and_chunk_size_raise() -> None:
    store, transfer = make_transfer()

    with pytest.raises(ValueError, match="max_inflight_put"):
        transfer.put_bundle(b"meta", {"payload": b"data"}, max_inflight_put=0)
    with pytest.raises(ValueError, match="selected no members"):
        transfer.materialize(
            transfer.read_spec(
                {"manifest_key": "test/default/example/manifest"}
            ).select_members([])
        )
    with pytest.raises(ValueError, match="chunk_bytes"):
        transfer.put_bundle(b"meta", {"payload": b"data"}, chunk_bytes=0)
    with pytest.raises(ValueError, match="copy_mode"):
        transfer.put_bundle(
            b"meta",
            {"payload": b"data"},
            policy=BundleTransferPolicy(copy_mode="invalid"),
        )


def test_bundle_invalid_name_and_prefix_raise() -> None:
    store, transfer = make_transfer()

    with pytest.raises(ValueError, match="buffer name"):
        transfer.put_bundle(b"meta", {"bad/name": b"data"})
    with pytest.raises(ValueError, match="partition"):
        transfer.put_bundle(b"meta", {"payload": b"data"}, partition="bad/name")
    with pytest.raises(ValueError, match="key_prefix"):
        MooncakeBundleTransfer(store, key_prefix="")
    with pytest.raises(ValueError, match="chunk_bytes"):
        MooncakeBundleTransfer(store, default_chunk_bytes=0)


def test_structured_object_invalid_metadata_raises() -> None:
    store, transfer = make_transfer()

    with pytest.raises(TypeError, match="mapping"):
        transfer.put_structured_object(
            StructuredObjectPayload(metadata=["not", "a", "mapping"], buffers={})
        )
    with pytest.raises(TypeError, match="JSON-serializable"):
        transfer.put_structured_object(
            StructuredObjectPayload(metadata={"bad": object()}, buffers={})
        )
    with pytest.raises(ValueError, match="reserved"):
        transfer.put_structured_object(
            StructuredObjectPayload(
                metadata={"__mooncake_structured_fields__": {}},
                buffers={"payload": b"abc"},
            )
        )


def test_structured_object_rejects_invalid_field_spec() -> None:
    store, transfer = make_transfer()
    manifest_key = "test/default/example/manifest"
    meta_key = "test/default/example/meta"
    payload_key = "test/default/example/buffer/payload"
    metadata_blob = (
        b'{"layout":"structured","__mooncake_structured_fields__":'
        b'{"payload":{"encoding":"unknown"}}}'
    )
    store.objects[meta_key] = metadata_blob
    store.objects[payload_key] = b"abc"
    write_manifest(
        store,
        manifest_key,
        {
            "version": 1,
            "layout": "bundle",
            "object_id": "default/example",
            "meta": {
                "key": meta_key,
                "bytes": len(metadata_blob),
                "chunks": [{"key": meta_key, "bytes": len(metadata_blob)}],
            },
            "buffers": {
                "payload": {
                    "key": payload_key,
                    "bytes": 3,
                    "chunks": [{"key": payload_key, "bytes": 3}],
                }
            },
        },
    )

    with pytest.raises(ValueError, match="unsupported structured field encoding"):
        transfer.materialize(transfer.read_spec({"manifest_key": manifest_key}))


def test_bundle_rejects_tampered_manifest() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_bundle(b"meta", {"payload": b"abcdef"}, chunk_bytes=2)
    tampered = dict(ref.manifest)
    tampered["buffers"] = dict(ref.manifest["buffers"])
    tampered["buffers"]["payload"] = dict(ref.manifest["buffers"]["payload"])
    tampered["buffers"]["payload"]["chunks"] = [
        {"key": "other/object", "bytes": 6},
    ]
    write_manifest(store, ref.manifest_key, tampered)

    with pytest.raises(ValueError, match="namespace"):
        transfer.materialize(transfer.read_spec({"manifest_key": ref.manifest_key}))

    with pytest.raises(ValueError, match="manifest_key"):
        transfer.remove_bundle(
            RemoteBundleRef(manifest_key="test/other/manifest", manifest=ref.manifest)
        )


def test_structured_object_torch_tensor_falls_back_without_buffer_pool() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "_serialize_tensor") or not hasattr(
        mooncake_store, "_deserialize_tensor"
    ):
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    store, transfer = make_transfer()
    tensor = torch.arange(12, dtype=torch.int64).reshape(3, 4)

    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"tensor": tensor})
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert store.put_tensor_from_calls == 0
    assert store.batch_put_from_calls == 0
    assert torch.equal(result.objects["tensor"], tensor)


def test_structured_object_direct_torch_tensor_materialize_into_uses_real_store() -> (
    None
):
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "get_tensor_into") and not hasattr(
        mooncake_store.MooncakeDistributedStore, "get_tensor_into"
    ):
        pytest.skip("built mooncake.store lacks get_tensor_into")
    store = mooncake_store.MooncakeDistributedStore()
    rc = store.setup(
        os.getenv("LOCAL_HOSTNAME", "localhost"),
        os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
        16 * 1024 * 1024,
        4 * 1024 * 1024,
        os.getenv("PROTOCOL", "tcp"),
        os.getenv("DEVICE_NAME", ""),
        os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
    )
    if rc != 0:
        pytest.skip(f"MooncakeDistributedStore setup failed: {rc}")
    transfer = MooncakeBundleTransfer(store, key_prefix="structured-test-direct")
    tensor = torch.arange(12, dtype=torch.int64).reshape(3, 4)
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"tensor": tensor})
    )
    total_bytes = int(ref.manifest["buffers"]["tensor"]["bytes"])
    destination = ctypes.create_string_buffer(total_bytes)

    try:
        destination_ptr = ctypes.addressof(destination)
        assert store.register_buffer(destination_ptr, total_bytes) == 0
        try:
            result = transfer.materialize_into(
                transfer.read_spec(ref),
                {
                    "tensor": tensor_object_buffer(
                        destination_ptr,
                        total_bytes,
                        destination,
                        batch_size=3,
                    )
                },
            )
            assert torch.equal(result.objects["tensor"], tensor)
        finally:
            assert store.unregister_buffer(destination_ptr) == 0
    finally:
        transfer.remove_bundle(ref)


def test_structured_object_torch_tensor_zero_copy_rejects_plain_tensor() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "_serialize_tensor"):
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    _store, transfer = make_transfer()
    tensor = torch.arange(12, dtype=torch.int64).reshape(3, 4)

    with pytest.raises(ValueError, match="BufferPool tensor-object buffer"):
        transfer.put_structured_object(
            StructuredObjectPayload(buffers={"tensor": tensor}),
            policy=BundleTransferPolicy(copy_mode="zero_copy"),
        )


def test_structured_object_torch_tensor_slice_uses_range_reads() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "_serialize_tensor") or not hasattr(
        mooncake_store, "_deserialize_tensor"
    ):
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    store, transfer = make_transfer(NoTensorFastPathStore())
    tensor = torch.arange(48, dtype=torch.int64).reshape(12, 4)
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"tensor": tensor}), chunk_bytes=40
    )

    result = transfer.materialize(
        transfer.read_spec(ref)
        .select_members(["tensor"])
        .slice_member("tensor", axis=0, start=3, end=9)
    )

    assert torch.equal(result.objects["tensor"], tensor[3:9])
    assert store.get_into_ranges_calls >= 2


def test_structured_object_direct_torch_tensor_slice_uses_real_store_ranges() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "_serialize_tensor") or not hasattr(
        mooncake_store, "_deserialize_tensor"
    ):
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    _store, transfer = real_transfer("structured-test-slice")
    tensor = torch.arange(48, dtype=torch.int64).reshape(12, 4)
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"tensor": tensor})
    )

    try:
        result = transfer.materialize(
            transfer.read_spec(ref)
            .select_members(["tensor"])
            .slice_member("tensor", axis=0, start=3, end=9)
        )
        assert torch.equal(result.objects["tensor"], tensor[3:9])
    finally:
        transfer.remove_bundle(ref)


def test_structured_object_tensor_object_buffer_uses_put_tensor_from() -> None:
    store, transfer = make_transfer()
    source = ctypes.create_string_buffer(b"tensor-payload")
    store.register_buffer(ctypes.addressof(source), len(source.raw))

    ref = transfer.put_structured_object(
        StructuredObjectPayload(
            buffers={
                "tensor": tensor_object_buffer(
                    ctypes.addressof(source), len(source.raw), source, batch_size=1
                )
            }
        ),
        policy=BundleTransferPolicy(copy_mode="zero_copy"),
    )

    payload = ref.manifest["buffers"]["tensor"]
    assert store.put_tensor_from_calls == 1
    assert store.batch_put_from_calls == 0
    assert payload["bytes"] == len(source.raw)
    assert payload["chunks"] == [{"key": payload["key"], "bytes": len(source.raw)}]


def test_structured_object_tensor_object_buffer_materialize_into_uses_ranges() -> None:
    store, transfer = make_transfer()
    source = ctypes.create_string_buffer(b"tensor-payload")
    store.register_buffer(ctypes.addressof(source), len(source.raw))
    ref = transfer.put_structured_object(
        StructuredObjectPayload(
            buffers={
                "tensor": tensor_object_buffer(
                    ctypes.addressof(source), len(source.raw), source, batch_size=1
                )
            }
        ),
        policy=BundleTransferPolicy(copy_mode="zero_copy"),
    )
    destination = ctypes.create_string_buffer(len(source.raw))

    result = transfer.materialize_into(
        transfer.read_spec(ref),
        {
            "tensor": tensor_object_buffer(
                ctypes.addressof(destination),
                len(destination.raw),
                destination,
                batch_size=1,
            )
        },
    )

    assert result.objects["tensor"].ptr == ctypes.addressof(destination)
    assert destination.raw == source.raw
    assert store.get_into_ranges_calls == 1


def test_structured_object_torch_tensor_zero_copy_uses_real_buffer_pool() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if (
        not hasattr(mooncake_store, "BufferPool")
        or not hasattr(mooncake_store, "_serialize_tensor")
        or not hasattr(mooncake_store, "_deserialize_tensor")
    ):
        pytest.skip("built mooncake.store lacks BufferPool tensor helpers")
    store = mooncake_store.MooncakeDistributedStore()
    rc = store.setup(
        os.getenv("LOCAL_HOSTNAME", "localhost"),
        os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
        16 * 1024 * 1024,
        4 * 1024 * 1024,
        os.getenv("PROTOCOL", "tcp"),
        os.getenv("DEVICE_NAME", ""),
        os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
    )
    if rc != 0:
        pytest.skip(f"MooncakeDistributedStore setup failed: {rc}")
    pool = mooncake_store.BufferPool(store, min_size_class=4096, alignment=4096)
    transfer = MooncakeBundleTransfer(
        store, key_prefix="structured-test", buffer_pool=pool
    )
    tensor = torch.arange(12, dtype=torch.int64).reshape(3, 4)
    metadata, data_ptr, tensor_nbytes, owner = mooncake_store._serialize_tensor(tensor)
    total_bytes = len(metadata) + int(tensor_nbytes)
    lease = pool.acquire(total_bytes)
    view = lease.buffer
    view[: len(metadata)] = metadata
    ctypes.memmove(lease.ptr + len(metadata), int(data_ptr), int(tensor_nbytes))
    view.release()

    try:
        ref = transfer.put_structured_object(
            StructuredObjectPayload(
                buffers={
                    "tensor": tensor_object_buffer(
                        lease.ptr, total_bytes, lease, batch_size=3
                    )
                }
            ),
            policy=BundleTransferPolicy(copy_mode="zero_copy"),
        )
        result = transfer.materialize(transfer.read_spec(ref))
        assert torch.equal(result.objects["tensor"], tensor)
        _ = owner
    finally:
        lease.release()
        pool.close()


def test_dataproto_helper_requires_batch_size_for_tensor_object_buffer() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(batch={"tensor": tensor_object_buffer(1, 128, object())})

    with pytest.raises(TypeError, match="batch_size"):
        transfer.put_dataproto(data, policy=BundleTransferPolicy(copy_mode="zero_copy"))


def test_dataproto_helper_roundtrip_uses_structured_object() -> None:
    store, transfer = make_transfer()
    data = SimpleDataProto(
        batch={"input_ids": np.arange(12, dtype=np.int64).reshape(4, 3)},
        non_tensor_batch={
            "reward": np.asarray([1.0, 0.0, 0.5, -1.0], dtype=np.float32)
        },
        meta_info={"step": 7, "source": "unit"},
    )

    ref = transfer.put_dataproto(
        data, namespace="roll", partition="train", stage="rollout"
    )
    result = transfer.get_dataproto(ref, data_cls=SimpleDataProto)

    assert ref.batch_size == 4
    assert set(ref.stage_refs) == {"rollout"}
    assert set(ref.field_index) == {"input_ids", "reward"}
    assert np.array_equal(result.batch["input_ids"], data.batch["input_ids"])
    assert np.array_equal(
        result.non_tensor_batch["reward"], data.non_tensor_batch["reward"]
    )
    assert result.meta_info == data.meta_info
    stage_metadata = transfer.materialize(
        transfer.read_spec(ref.stage_refs["rollout"]).select_members(
            ["batch.input_ids"]
        )
    ).metadata
    assert stage_metadata["dataproto"]["stage"] == "rollout"


def test_dataproto_manifest_view_reuses_structured_manifest_specs() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(
        batch={"input_ids": np.arange(12, dtype=np.int64).reshape(4, 3)},
        non_tensor_batch={
            "reward": np.asarray([1.0, 0.0, 0.5, -1.0], dtype=np.float32)
        },
        meta_info={"step": 7},
    )

    ref = transfer.put_dataproto(
        data, namespace="roll", partition="train", stage="rollout"
    )
    view = transfer.dataproto_manifest_view(ref)

    assert view["namespace"] == "roll"
    assert view["partition"] == "train"
    assert view["batch_size"] == 4
    assert view["stages"]["rollout"]["dataproto"]["stage"] == "rollout"
    assert view["batch_fields"]["input_ids"]["member"] == "batch.input_ids"
    assert view["batch_fields"]["input_ids"]["spec"]["encoding"] == "ndarray"
    assert view["batch_fields"]["input_ids"]["spec"]["shape"] == [4, 3]
    assert view["non_tensor_fields"]["reward"]["spec"]["dtype"] == "<f4"
    assert view["meta_info_keys"] == ["step"]


def test_dataproto_helper_selects_fields_and_meta() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(
        batch={
            "input_ids": np.arange(8, dtype=np.int64).reshape(4, 2),
            "attention_mask": np.ones((4, 2), dtype=np.int32),
        },
        non_tensor_batch={
            "reward": np.asarray([1.0, 0.0, 0.5, -1.0], dtype=np.float32),
            "uid": np.arange(4, dtype=np.int64),
        },
        meta_info={"step": 7, "source": "unit"},
    )
    ref = transfer.put_dataproto(data)

    result = transfer.get_dataproto(
        ref,
        fields=["input_ids", "reward"],
        meta_info_keys=["step"],
    )
    batch_only = transfer.get_dataproto(ref, batch_fields=["input_ids"])
    non_tensor_only = transfer.get_dataproto(ref, non_tensor_fields=["reward"])

    assert set(result["batch"]) == {"input_ids"}
    assert set(result["non_tensor_batch"]) == {"reward"}
    assert result["meta_info"] == {"step": 7}
    assert np.array_equal(result["batch"]["input_ids"], data.batch["input_ids"])
    assert np.array_equal(
        result["non_tensor_batch"]["reward"], data.non_tensor_batch["reward"]
    )
    assert set(batch_only["batch"]) == {"input_ids"}
    assert batch_only["non_tensor_batch"] == {}
    assert np.array_equal(batch_only["batch"]["input_ids"], data.batch["input_ids"])
    assert non_tensor_only["batch"] == {}
    assert set(non_tensor_only["non_tensor_batch"]) == {"reward"}
    assert np.array_equal(
        non_tensor_only["non_tensor_batch"]["reward"], data.non_tensor_batch["reward"]
    )


def test_dataproto_matrix_partial_read_batches_fields_stages_and_chunks() -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    tokens = np.arange(6 * 8, dtype=np.int32).reshape(6, 8)
    scores = np.arange(6 * 5, dtype=np.float32).reshape(6, 5)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"tokens": tokens}),
        stage="rollout",
        chunk_bytes=13,
    )
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"scores": scores}),
        stage="scores",
        chunk_bytes=11,
    )
    rows = [4, 1, 4]
    destination = np.full((3, 4), -1, dtype=np.int32)
    before_calls = store.get_into_ranges_calls
    before_acquires = pool.acquire_count

    result = transfer.get_dataproto(
        ref,
        batch_fields=["tokens", "scores"],
        rows=rows,
        batch_slices={
            "scores": slice(3, 4),
            "tokens": slice(2, 6),
        },
        destinations={"tokens": destination},
    )

    assert list(result["batch"]) == ["tokens", "scores"]
    assert result["batch"]["tokens"] is destination
    assert np.array_equal(destination, tokens[rows, 2:6])
    assert np.array_equal(result["batch"]["scores"], scores[rows, 3:4])
    assert result["batch"]["scores"].shape == (3, 1)
    assert result["batch"]["scores"].flags["WRITEABLE"]
    assert not hasattr(result["batch"]["scores"], "_mooncake_pool_owner")
    assert store.get_into_ranges_calls == before_calls + 1
    request = store.get_into_ranges_requests[-1]
    assert len(request[1]) == 1
    assert request[1][0]
    assert pool.acquire_count == before_acquires + 1
    assert pool.acquire_blocks[-1] is False


def test_dataproto_matrix_row_only_uses_one_ranged_call() -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    left = np.arange(30, dtype=np.int32).reshape(5, 6)
    right = np.arange(20, dtype=np.float32).reshape(5, 4)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"left": left, "right": right}), chunk_bytes=11
    )
    before_calls = store.get_into_ranges_calls

    result = transfer.get(ref, type="dict", rows=[4])

    assert result["left"].shape == (1, 6)
    assert np.array_equal(result["left"], left[[4]])
    assert np.array_equal(result["right"], right[[4]])
    assert store.get_into_ranges_calls == before_calls + 1


def test_batched_ranges_handle_empty_chunks_and_preserve_fragment_cap() -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    parts = [b"", b"ab", b"", b"cde", b""]
    chunks = []
    for index, data in enumerate(parts):
        key = f"part-{index}"
        store.objects[key] = data
        chunks.append({"key": key, "bytes": len(data)})
    requests = [({"chunks": chunks}, [(2, 0, 3), (1, 3, 2), (2, 5, 1)])]

    assert transfer._transport.read_payload_ranges_batch(requests, 3) is None
    assert store.get_into_ranges_calls == 0
    assert transfer._transport.read_payload_ranges_batch(requests, 4) == [b"cdebcc"]
    assert store.get_into_ranges_calls == 1


def test_dataproto_matrix_range_cap_falls_back(monkeypatch) -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    matrix = np.arange(48, dtype=np.int16).reshape(6, 8)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"matrix": matrix}), chunk_bytes=2
    )
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 1)
    before_calls = store.get_into_ranges_calls
    payload_spec = ref.stage_refs["default"].manifest["buffers"]["batch.matrix"]
    assert (
        transfer._transport.read_payload_ranges_batch(
            [(payload_spec, ((0, 0, int(payload_spec["bytes"])),))], 1
        )
        is None
    )
    assert store.get_into_ranges_calls == before_calls

    result = transfer.get_dataproto(
        ref,
        rows=[4, 0, 2],
        batch_slices={"matrix": slice(3, 7)},
    )

    assert np.array_equal(result["batch"]["matrix"], matrix[[4, 0, 2], 3:7])
    assert store.get_into_ranges_calls == before_calls + 1
    assert len(store.get_into_ranges_requests[-1][1][0]) > 1

    plain_store, plain_transfer = make_transfer(PlainStore())
    plain_ref = plain_transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    plain_result = plain_transfer.get_dataproto(
        plain_ref, rows=[4, 0, 2], batch_slices={"matrix": slice(1, 4)}
    )
    assert np.array_equal(plain_result["batch"]["matrix"], matrix[[4, 0, 2], 1:4])
    assert plain_store.get_into_ranges_calls == 0


def test_dataproto_matrix_fallback_does_not_block_on_buffer_pool(monkeypatch) -> None:
    pool = NonBlockingOnlyBufferPool()
    store, transfer = make_transfer()
    matrix = np.arange(48, dtype=np.int16).reshape(6, 8)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"matrix": matrix}), chunk_bytes=2
    )
    transfer._transport._buffer_pool = pool
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 1)
    destination = np.full((3, 4), -1, dtype=np.int16)

    result = transfer.get_dataproto(
        ref,
        batch_fields=["matrix"],
        rows=[4, 0, 2],
        batch_slices={"matrix": slice(3, 7)},
        destinations={"matrix": destination},
    )

    assert np.array_equal(destination, matrix[[4, 0, 2], 3:7])
    assert result["batch"]["matrix"] is destination
    assert pool.acquire_calls == 0
    assert store.get_into_ranges_calls == 1


def test_dataproto_matrix_range_failure_does_not_modify_destination() -> None:
    store = FailingRangeStore()
    _store, transfer = make_transfer(store=store, buffer_pool=FakeBufferPool())
    matrix = np.arange(36, dtype=np.int32).reshape(6, 6)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"matrix": matrix}), chunk_bytes=10
    )
    destination = np.full((3, 3), -1, dtype=np.int32)
    store.fail_ranges = True
    before_calls = store.get_into_ranges_calls

    with pytest.raises(RuntimeError, match="get_into_ranges failed"):
        transfer.get_dataproto(
            ref,
            batch_fields=["matrix"],
            rows=[5, 1, 3],
            batch_slices={"matrix": slice(2, 5)},
            destinations={"matrix": destination},
        )

    assert np.all(destination == -1)
    assert store.get_into_ranges_calls == before_calls + 1


def test_dataproto_later_field_failure_does_not_commit_matrix_destination() -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    matrix = np.arange(30, dtype=np.int32).reshape(5, 6)
    reward = np.arange(5, dtype=np.float32)
    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"matrix": matrix},
            non_tensor_batch={"reward": reward},
        )
    )
    reward_key = ref.stage_refs["default"].manifest["buffers"][
        "non_tensor_batch.reward"
    ]["chunks"][0]["key"]
    del store.objects[reward_key]
    destination = np.full((2, 3), -1, dtype=np.int32)

    with pytest.raises(KeyError):
        transfer.get_dataproto(
            ref,
            fields=["matrix", "reward"],
            rows=[3, 1],
            batch_slices={"matrix": slice(2, 5)},
            destinations={"matrix": destination},
        )

    assert np.all(destination == -1)


def test_dataproto_result_failure_does_not_commit_matrix_destination() -> None:
    _store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    matrix = np.arange(30, dtype=np.int32).reshape(5, 6)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    destination = np.full((2, 3), -1, dtype=np.int32)

    with pytest.raises(TypeError, match="cannot be constructed"):
        transfer.get_dataproto(
            ref,
            batch_fields=["matrix"],
            rows=[3, 1],
            batch_slices={"matrix": slice(2, 5)},
            destinations={"matrix": destination},
            data_cls=BadDataProto,
        )

    assert np.all(destination == -1)


def test_dataproto_immutable_result_does_not_commit_matrix_destination() -> None:
    class ImmutableDataProto(SimpleDataProto):
        @classmethod
        def from_dict(cls, batch, non_tensor_batch=None, meta_info=None):
            return cls(
                batch=MappingProxyType(dict(batch)),
                non_tensor_batch=dict(non_tensor_batch or {}),
                meta_info=dict(meta_info or {}),
            )

    _store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    matrix = np.arange(30, dtype=np.int32).reshape(5, 6)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    destination = np.full((2, 3), -1, dtype=np.int32)

    with pytest.raises(TypeError, match="DataProto result batch must be mutable"):
        transfer.get_dataproto(
            ref,
            batch_fields=["matrix"],
            rows=[3, 1],
            batch_slices={"matrix": slice(2, 5)},
            destinations={"matrix": destination},
            data_cls=ImmutableDataProto,
        )

    assert np.all(destination == -1)


def test_dataproto_destination_rebind_failure_does_not_commit_destination() -> None:
    matrix = np.arange(30, dtype=np.int32).reshape(5, 6)
    destination = np.full((2, 3), -1, dtype=np.int32)

    class RejectingBatch(dict):
        def __setitem__(self, name, value):
            if value is destination:
                raise TypeError("destination binding rejected")
            super().__setitem__(name, value)

    class RejectingDataProto(SimpleDataProto):
        @classmethod
        def from_dict(cls, batch, non_tensor_batch=None, meta_info=None):
            copied_batch = RejectingBatch()
            for name, value in batch.items():
                copied_batch[name] = value
            return cls(
                batch=copied_batch,
                non_tensor_batch=dict(non_tensor_batch or {}),
                meta_info=dict(meta_info or {}),
            )

    _store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))

    with pytest.raises(TypeError, match="destination binding rejected"):
        transfer.get_dataproto(
            ref,
            batch_fields=["matrix"],
            rows=[3, 1],
            batch_slices={"matrix": slice(2, 5)},
            destinations={"matrix": destination},
            data_cls=RejectingDataProto,
        )

    assert np.all(destination == -1)


def test_dataproto_copied_result_keeps_matrix_destination() -> None:
    class CopyingDataProto(SimpleDataProto):
        @classmethod
        def from_dict(cls, batch, non_tensor_batch=None, meta_info=None):
            return cls(
                batch={
                    name: value.copy() if isinstance(value, np.ndarray) else value
                    for name, value in batch.items()
                },
                non_tensor_batch=dict(non_tensor_batch or {}),
                meta_info=dict(meta_info or {}),
            )

    _store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    matrix = np.arange(30, dtype=np.int32).reshape(5, 6)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    destination = np.full((2, 3), -1, dtype=np.int32)

    result = transfer.get_dataproto(
        ref,
        batch_fields=["matrix"],
        rows=[3, 1],
        batch_slices={"matrix": slice(2, 5)},
        destinations={"matrix": destination},
        data_cls=CopyingDataProto,
    )

    assert result.batch["matrix"] is destination
    assert np.array_equal(destination, matrix[[3, 1], 2:5])


@pytest.mark.parametrize(
    ("rows", "columns", "shape"),
    [([], slice(2, 5), (0, 3)), ([3, 1], slice(2, 2), (2, 0))],
)
def test_dataproto_empty_matrix_read_does_not_submit(rows, columns, shape) -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    matrix = np.arange(24, dtype=np.float32).reshape(4, 6)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    before_calls = store.get_into_ranges_calls
    before_acquires = pool.acquire_count

    result = transfer.get_dataproto(
        ref,
        batch_fields=["matrix"],
        rows=rows,
        batch_slices={"matrix": columns},
    )

    assert result["batch"]["matrix"].shape == shape
    assert store.get_into_ranges_calls == before_calls
    assert pool.acquire_count == before_acquires


def test_dataproto_matrix_partial_read_validates_matrix_contract() -> None:
    store, transfer = make_transfer()
    matrix = np.arange(24, dtype=np.int32).reshape(2, 3, 4)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    before_calls = store.get_into_ranges_calls

    with pytest.raises(TypeError, match="not a dense matrix"):
        transfer.get_dataproto(
            ref,
            batch_fields=["matrix"],
            batch_slices={"matrix": slice(1, 2)},
        )
    matrix_2d = np.arange(12, dtype=np.int32).reshape(3, 4)
    ref_2d = transfer.put_dataproto(
        SimpleDataProto(batch={"matrix": matrix_2d}), stage="matrix-2d"
    )
    with pytest.raises(ValueError, match="column slice step"):
        transfer.get_dataproto(
            ref_2d,
            batch_fields=["matrix"],
            batch_slices={"matrix": slice(None, None, 2)},
        )

    assert store.get_into_ranges_calls == before_calls


def test_dataproto_torch_matrix_partial_read_and_raw_destination() -> None:
    torch = pytest.importorskip("torch")
    if not sos._has_tensor_codec_helpers():
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    store, transfer = make_transfer(NoTensorFastPathStore())
    matrix = torch.arange(30, dtype=torch.int64).reshape(5, 6)
    ref = transfer.put_dataproto(SimpleDataProto(batch={"matrix": matrix}))
    transfer._transport._buffer_pool = FakeBufferPool()

    result = transfer.get_dataproto(
        ref,
        batch_fields=["matrix"],
        rows=[4, 1],
        batch_slices={"matrix": slice(2, 5)},
    )
    expected = matrix[[4, 1], 2:5]
    assert torch.equal(result["batch"]["matrix"], expected)

    payload_spec = ref.stage_refs["default"].manifest["buffers"]["batch.matrix"]
    payload_bytes = int(payload_spec["metadata_bytes"]) + expected.numel() * 8
    destination = ctypes.create_string_buffer(payload_bytes)
    raw_result = transfer.get_dataproto(
        ref,
        batch_fields=["matrix"],
        rows=[4, 1],
        batch_slices={"matrix": slice(2, 5)},
        destinations={
            "matrix": raw_destination(
                ctypes.addressof(destination), payload_bytes, destination
            )
        },
    )
    decoded = sos._deserialize_tensor_payload(destination.raw)

    assert raw_result["batch"]["matrix"].ptr == ctypes.addressof(destination)
    assert torch.equal(decoded, expected)


def test_dataproto_helper_reads_rows_with_real_store_ranges() -> None:
    torch = pytest.importorskip("torch")
    mooncake_store = pytest.importorskip("mooncake.store")
    if not hasattr(mooncake_store, "_serialize_tensor") or not hasattr(
        mooncake_store, "_deserialize_tensor"
    ):
        pytest.skip("built mooncake.store lacks tensor serialization helpers")
    _store, transfer = real_transfer("structured-test-dataproto-rows")
    tensor = torch.arange(24, dtype=torch.int64).reshape(6, 4)
    data = SimpleDataProto(
        batch={
            "tensor": tensor,
            "array": np.arange(18, dtype=np.int64).reshape(6, 3),
        },
        non_tensor_batch={
            "text": np.asarray(
                ["a", "bb", "ccc", "dddd", "eeeee", "ffffff"], dtype=object
            ),
            "json": np.asarray(
                [{"i": 0}, {"i": 1}, {"i": 2}, {"i": 3}, {"i": 4}, {"i": 5}],
                dtype=object,
            ),
            "ragged": np.asarray(
                [
                    torch.arange(1, dtype=torch.float32),
                    torch.arange(2, dtype=torch.float32),
                    torch.arange(3, dtype=torch.float32),
                    torch.arange(4, dtype=torch.float32),
                    torch.arange(5, dtype=torch.float32),
                    torch.arange(6, dtype=torch.float32),
                ],
                dtype=object,
            ),
        },
    )
    ref = transfer.put_dataproto(data)

    try:
        sliced = transfer.get_dataproto(ref, rows=slice(2, 5))
        gathered = transfer.get_dataproto(ref, rows=[4, 1, 3])
        array_dst = np.empty((3, 3), dtype=np.int64)
        into = transfer.get_dataproto(
            ref,
            batch_fields=["array"],
            rows=[4, 1, 3],
            destinations={"array": array_dst},
        )
        pool = mooncake_store.BufferPool(_store, 1024 * 1024)
        raw_array = pool.acquire(array_dst.nbytes)
        raw_array_result = transfer.get_dataproto(
            ref,
            batch_fields=["array"],
            rows=[4, 1, 3],
            destinations={
                "array": raw_destination(
                    raw_array.ptr,
                    raw_array.size,
                    raw_array,
                    pre_registered=True,
                )
            },
        )
        tensor_payload_bytes = (
            int(
                ref.stage_refs["default"].manifest["buffers"]["batch.tensor"][
                    "metadata_bytes"
                ]
            )
            + tensor[[4, 1, 3]].numel() * tensor.element_size()
        )
        raw_tensor = pool.acquire(tensor_payload_bytes)
        raw_tensor_result = transfer.get_dataproto(
            ref,
            batch_fields=["tensor"],
            rows=[4, 1, 3],
            destinations={
                "tensor": raw_destination(
                    raw_tensor.ptr,
                    raw_tensor.size,
                    raw_tensor,
                    pre_registered=True,
                )
            },
        )

        assert torch.equal(sliced["batch"]["tensor"], tensor[2:5])
        assert np.array_equal(sliced["batch"]["array"], data.batch["array"][2:5])
        assert sliced["non_tensor_batch"]["text"].tolist() == [
            "ccc",
            "dddd",
            "eeeee",
        ]
        assert sliced["non_tensor_batch"]["json"].tolist() == [
            {"i": 2},
            {"i": 3},
            {"i": 4},
        ]
        actual_ragged = sliced["non_tensor_batch"]["ragged"]
        assert torch.equal(actual_ragged[0], data.non_tensor_batch["ragged"][2])
        assert torch.equal(actual_ragged[1], data.non_tensor_batch["ragged"][3])
        assert torch.equal(actual_ragged[2], data.non_tensor_batch["ragged"][4])
        assert torch.equal(gathered["batch"]["tensor"], tensor[[4, 1, 3]])
        assert np.array_equal(
            gathered["batch"]["array"], data.batch["array"][[4, 1, 3]]
        )
        assert gathered["non_tensor_batch"]["text"].tolist() == ["eeeee", "bb", "dddd"]
        assert into["batch"]["array"] is array_dst
        assert np.array_equal(array_dst, data.batch["array"][[4, 1, 3]])
        assert np.array_equal(
            raw_array_result["batch"]["array"], data.batch["array"][[4, 1, 3]]
        )
        assert raw_tensor_result["batch"]["tensor"].ptr == raw_tensor.ptr
        decoded_tensor = mooncake_store._deserialize_tensor(
            bytes(raw_tensor.buffer[:tensor_payload_bytes])
        )
        assert torch.equal(decoded_tensor, tensor[[4, 1, 3]])
        raw_array.release()
        raw_tensor.release()
        pool.close()
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_supports_dict_cls_and_reports_bad_cls() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4)}, meta_info={"step": 1})
    )

    result = transfer.get_dataproto(ref, data_cls=dict)

    assert result["meta_info"] == {"step": 1}
    assert np.array_equal(result["batch"]["input_ids"], np.arange(4))
    with pytest.raises(TypeError, match="cannot be constructed"):
        transfer.get_dataproto(ref, data_cls=BadDataProto)


def test_dataproto_helper_accepts_legacy_dict_inputs() -> None:
    _store, transfer = make_transfer()
    plain_ref = transfer.put_dataproto({"input_ids": np.arange(4)})
    envelope_ref = transfer.put_dataproto(
        {
            "batch": {"tokens": np.arange(6).reshape(3, 2)},
            "non_tensor_batch": {"uid": np.asarray(["a", "b", "c"], dtype=object)},
            "meta_info": {"step": 3},
        }
    )

    plain = transfer.get_dataproto(plain_ref)
    envelope = transfer.get_dataproto(envelope_ref)

    assert np.array_equal(plain["batch"]["input_ids"], np.arange(4))
    assert np.array_equal(envelope["batch"]["tokens"], np.arange(6).reshape(3, 2))
    assert envelope["non_tensor_batch"]["uid"].tolist() == ["a", "b", "c"]
    assert envelope["meta_info"] == {"step": 3}


def _schema_test_data(field: str, values: np.ndarray) -> dict[str, object]:
    return {
        "batch": {"input_ids": np.arange(len(values))},
        "non_tensor_batch": {field: values},
    }


def test_dataproto_field_schema_encodes_typed_ragged_non_tensor_field() -> None:
    _store, transfer = make_transfer()
    values = np.empty(3, dtype=object)
    values[:] = [
        np.asarray([1, 2], dtype=np.int32),
        None,
        np.asarray([3], dtype=np.int32),
    ]

    ref = transfer.put_dataproto(
        _schema_test_data("tokens", values),
        field_schemas={
            "tokens": FieldSchema(
                codec="typed_ragged",
                metadata={"section": "non_tensor_batch", "dtype": "int32"},
            )
        },
    )
    result = transfer.get_dataproto(ref)["non_tensor_batch"]["tokens"]

    assert result[0].tolist() == [1, 2]
    assert result[1] is None
    assert result[2].tolist() == [3]

    bad_text = np.asarray([object()], dtype=object)
    with pytest.raises(AttributeError, match="failed to encode.*'text'.*utf8_ragged"):
        transfer.put_dataproto(
            _schema_test_data("text", bad_text),
            field_schemas={"text": FieldSchema(codec="utf8_ragged")},
        )


def test_dataproto_field_schema_validates_schema_errors() -> None:
    _store, transfer = make_transfer()

    with pytest.raises(ValueError, match="declares section"):
        transfer.put_dataproto(
            {"batch": {"input_ids": np.arange(3)}},
            field_schemas={
                "input_ids": FieldSchema(
                    codec="ndarray", metadata={"section": "non_tensor_batch"}
                )
            },
        )

    rows = np.empty(1, dtype=object)
    rows[:] = [{"image.data": object()}]
    with pytest.raises(ValueError, match="must not contain"):
        transfer.put_dataproto(
            _schema_test_data("mm", rows),
            field_schemas={
                "mm": FieldSchema(
                    codec="ragged_tensor_dict",
                    metadata={"section": "non_tensor_batch"},
                )
            },
        )
    for bad_key in ["", "image/data", "image\\data"]:
        rows[:] = [{bad_key: object()}]
        with pytest.raises(ValueError, match="must not"):
            transfer.put_dataproto(
                _schema_test_data("mm", rows),
                field_schemas={
                    "mm": FieldSchema(
                        codec="ragged_tensor_dict",
                        metadata={"section": "non_tensor_batch"},
                    )
                },
            )

    values = np.empty(2, dtype=object)
    values[:] = ["ok", None]
    with pytest.raises(ValueError, match="not nullable"):
        transfer.put_dataproto(
            _schema_test_data("text", values),
            field_schemas={
                "text": FieldSchema(
                    codec="auto",
                    nullable=False,
                    metadata={"section": "non_tensor_batch"},
                )
            },
        )
    schema = {
        "mm": FieldSchema(
            codec="ragged_tensor_dict",
            metadata={"section": "non_tensor_batch", "keys": ["image"]},
        )
    }
    for row_value, error_type, message in [
        ({"image": object(), "audio": object()}, ValueError, "keys not declared"),
        ({"image": None}, TypeError, "explicit None"),
    ]:
        rows[:] = [row_value]
        with pytest.raises(error_type, match=message):
            transfer.put_dataproto(_schema_test_data("mm", rows), field_schemas=schema)


def test_dataproto_field_schema_allows_same_named_meta_info() -> None:
    _store, transfer = make_transfer()
    values = np.asarray(["a", "b"], dtype=object)

    ref = transfer.put_dataproto(
        {
            "batch": {"input_ids": np.arange(2)},
            "non_tensor_batch": {"label": values},
            "meta_info": {"label": "metadata-label"},
        },
        field_schemas={
            "label": FieldSchema(
                codec="utf8_ragged", metadata={"section": "non_tensor_batch"}
            )
        },
    )

    result = transfer.get_dataproto(ref)

    assert result["non_tensor_batch"]["label"].tolist() == ["a", "b"]
    assert result["meta_info"]["label"] == "metadata-label"


def test_dataproto_field_schema_does_not_apply_meta_info_schema_to_non_tensor() -> None:
    _store, transfer = make_transfer()
    values = np.asarray([{"k": 1}, {"k": 2}], dtype=object)

    ref = transfer.put_dataproto(
        {
            "batch": {"input_ids": np.arange(2)},
            "non_tensor_batch": {"label": values},
            "meta_info": {"label": "metadata-label"},
        },
        field_schemas={
            "label": FieldSchema(codec="utf8_ragged", metadata={"section": "meta_info"})
        },
    )

    result = transfer.get_dataproto(ref)
    assert result["non_tensor_batch"]["label"].tolist() == [{"k": 1}, {"k": 2}]
    assert result["meta_info"]["label"] == "metadata-label"


def test_dataproto_field_schema_encodes_ragged_tensor_dict() -> None:
    torch = pytest.importorskip("torch", exc_type=ImportError)
    _store, transfer = make_transfer()
    rows = np.empty(4, dtype=object)
    rows[:] = [
        {"image": torch.arange(4, dtype=torch.float32).reshape(2, 2)},
        None,
        {},
        {"image": torch.arange(2, dtype=torch.float32)},
    ]

    ref = transfer.put_dataproto(
        _schema_test_data("multi_modal_inputs", rows),
        field_schemas={
            "multi_modal_inputs": FieldSchema(
                codec="ragged_tensor_dict",
                metadata={"section": "non_tensor_batch", "keys": {"image": None}},
            )
        },
    )

    actual = transfer.get_dataproto(ref)["non_tensor_batch"]["multi_modal_inputs"]
    assert ref.encoded_non_tensor["multi_modal_inputs"]["codec"] == "ragged_tensor_dict"
    assert torch.equal(actual[0]["image"], rows[0]["image"])
    assert actual[1] is None
    assert actual[2] == {}
    assert torch.equal(actual[3]["image"], rows[3]["image"])

    sliced = transfer.get_dataproto(ref, rows=slice(1, 4))["non_tensor_batch"][
        "multi_modal_inputs"
    ]
    indexed = transfer.get_dataproto(ref, rows=[3, 0])["non_tensor_batch"][
        "multi_modal_inputs"
    ]
    assert sliced[0] is None
    assert sliced[1] == {}
    assert torch.equal(sliced[2]["image"], rows[3]["image"])
    assert torch.equal(indexed[0]["image"], rows[3]["image"])
    assert torch.equal(indexed[1]["image"], rows[0]["image"])
    all_null = np.empty(3, dtype=object)
    all_null[:] = [None, None, None]
    all_null_ref = transfer.put_dataproto(
        _schema_test_data("multi_modal_inputs", all_null),
        field_schemas={
            "multi_modal_inputs": FieldSchema(
                codec="ragged_tensor_dict",
                metadata={"section": "non_tensor_batch", "keys": ["image"]},
            )
        },
    )
    encoded = all_null_ref.encoded_non_tensor["multi_modal_inputs"]
    assert encoded["metadata"]["keys"] == ["image"]
    assert "image.data" in encoded["payload_members"]
    assert transfer.get_dataproto(all_null_ref)["non_tensor_batch"][
        "multi_modal_inputs"
    ].tolist() == [None, None, None]
    assert transfer.get_dataproto(all_null_ref, rows=slice(1, 3))["non_tensor_batch"][
        "multi_modal_inputs"
    ].tolist() == [None, None]
    assert transfer.get_dataproto(all_null_ref, rows=[2, 0])["non_tensor_batch"][
        "multi_modal_inputs"
    ].tolist() == [None, None]


def test_unified_put_get_roundtrips_flat_dict() -> None:
    _store, transfer = make_transfer()
    data = {
        "input_ids": np.arange(6, dtype=np.int64).reshape(3, 2),
        "tokens": [np.asarray([1, 2]), None, np.asarray([3])],
        "uid": ["a", "b", "c"],
        "tags": ["science", "math"],
        "step": 7,
    }

    ref = transfer.put(data, type="dict")
    result = transfer.get(ref, type="dict")

    assert np.array_equal(result["input_ids"], data["input_ids"])
    assert result["tokens"][1] is None
    assert np.array_equal(result["tokens"][0], np.asarray([1, 2]))
    assert np.array_equal(result["tokens"][2], np.asarray([3]))
    assert result["uid"] == ["a", "b", "c"]
    assert result["tags"] == ["science", "math"]
    assert result["step"] == 7


def test_unified_dict_get_returns_flat_lists_without_changing_dataproto_shape() -> None:
    _store, transfer = make_transfer()
    data = {
        "tokens": [
            np.asarray([1, 2], dtype=np.int32),
            np.asarray([3], dtype=np.int32),
            np.asarray([4, 5, 6], dtype=np.int32),
        ],
        "json": [{"rank": 0}, {"rank": 1}, {"rank": 2}],
    }
    schemas = {
        "tokens": FieldSchema(
            codec="typed_ragged",
            metadata={"section": "non_tensor_batch", "dtype": "int32"},
        ),
        "json": FieldSchema(
            codec="msgpack_ragged",
            metadata={"section": "non_tensor_batch"},
        ),
    }

    ref = transfer.put(data, type="dict", field_schemas=schemas)

    flat = transfer.get(ref, type="dict")
    assert isinstance(flat["tokens"], list)
    assert isinstance(flat["json"], list)
    assert [row.tolist() for row in flat["tokens"]] == [[1, 2], [3], [4, 5, 6]]
    assert flat["json"] == [{"rank": 0}, {"rank": 1}, {"rank": 2}]

    sliced = transfer.get(ref, type="dict", rows=slice(1, 3))
    assert isinstance(sliced["tokens"], list)
    assert isinstance(sliced["json"], list)
    assert [row.tolist() for row in sliced["tokens"]] == [[3], [4, 5, 6]]
    assert sliced["json"] == [{"rank": 1}, {"rank": 2}]

    envelope = transfer.get_dataproto(ref, data_cls=dict)
    non_tensor_batch = envelope["non_tensor_batch"]
    assert isinstance(non_tensor_batch["tokens"], np.ndarray)
    assert non_tensor_batch["tokens"].dtype == object
    assert isinstance(non_tensor_batch["json"], np.ndarray)
    assert non_tensor_batch["json"].dtype == object
    assert [row.tolist() for row in non_tensor_batch["tokens"]] == [
        [1, 2],
        [3],
        [4, 5, 6],
    ]
    assert non_tensor_batch["json"].tolist() == [
        {"rank": 0},
        {"rank": 1},
        {"rank": 2},
    ]


def test_unified_put_rejects_unknown_type() -> None:
    _store, transfer = make_transfer()

    with pytest.raises(ValueError, match="unsupported Mooncake payload type"):
        transfer.put({}, type="unknown")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("policy", "config_attr", "use_pool"),
    [
        (BundleTransferPolicy(copy_mode="copy"), "put_configs", False),
        (None, "batch_put_from_configs", True),
    ],
)
def test_unified_dict_put_passes_store_config_to_writes(
    policy, config_attr, use_pool
) -> None:
    store, transfer = make_transfer(buffer_pool=FakeBufferPool() if use_pool else None)
    config = GroupConfig(None)
    data = {"input_ids": np.arange(12, dtype=np.int64).reshape(4, 3)}
    kwargs = {"config": config}
    if policy is not None:
        kwargs["policy"] = policy

    ref = transfer.put(data, type="dict", **kwargs)
    result = transfer.get(ref, type="dict")

    assert np.array_equal(result["input_ids"], data["input_ids"])
    configs = getattr(store, config_attr)
    assert configs
    group_ids = _seen_group_ids(configs)
    assert group_ids
    assert all(ids == group_ids[0] for ids in group_ids)
    assert config.group_ids is None


def test_unified_dict_put_accepts_field_schemas() -> None:
    def schema(codec: str, section: str, dtype: str | None = None) -> FieldSchema:
        metadata = {"section": section}
        if dtype is not None:
            metadata["dtype"] = dtype
        return FieldSchema(codec=codec, metadata=metadata)

    _store, transfer = make_transfer()
    values = np.empty(2, dtype=object)
    values[:] = [np.asarray([1, 2], dtype=np.int32), None]

    ref = transfer.put(
        {
            "input_ids": np.arange(2),
            "tokens": values,
            "partition": [0, 1],
            "response_lengths": [2, 0],
            "global_batch_sizes": [2],
            "num_microbatches": 1,
            "step": 7,
        },
        field_schemas={
            "tokens": schema("typed_ragged", "non_tensor_batch", "int32"),
            "partition": schema("ndarray", "non_tensor_batch", "int64"),
            "response_lengths": schema("ndarray", "non_tensor_batch", "int64"),
            "global_batch_sizes": schema("auto", "meta_info"),
            "num_microbatches": schema("auto", "meta_info"),
        },
        type="dict",
    )

    result = transfer.get(ref, type="dict")

    assert np.array_equal(result["input_ids"], np.arange(2))
    assert result["tokens"][0].tolist() == [1, 2]
    assert result["tokens"][1] is None
    assert result["partition"] == [0, 1]
    assert result["response_lengths"] == [2, 0]
    assert result["global_batch_sizes"] == [2]
    assert result["num_microbatches"] == 1
    assert result["step"] == 7


def test_release_result_recurses_into_ragged_row_views() -> None:
    class FakeOwner:
        def __init__(self) -> None:
            self.release_count = 0

        def release(self) -> None:
            self.release_count += 1

    class OwnedArray(np.ndarray):
        def __new__(cls, data, owner):
            array = np.asarray(data).view(cls)
            array._mooncake_pool_owner = owner
            return array

        def __array_finalize__(self, obj) -> None:
            if obj is not None:
                self._mooncake_pool_owner = getattr(obj, "_mooncake_pool_owner", None)

    owner = FakeOwner()
    other_owner = FakeOwner()
    base = OwnedArray(np.arange(6, dtype=np.int64), owner)
    other = OwnedArray(np.arange(2, dtype=np.int64), other_owner)
    object_items = np.empty(1, dtype=object)
    object_items[0] = base[4:5]

    MooncakeBundleTransfer.release_result(
        {
            "values": [
                None,
                0,
                base[:2],
                {"nested": (base[2:4], object_items)},
                other[:1],
            ]
        }
    )

    assert owner.release_count == 1
    assert other_owner.release_count == 1


def test_ref_aliases_match_dataproto_ref_helpers() -> None:
    assert export_ref is export_dataproto_ref
    assert import_ref is import_dataproto_ref


def test_release_result_is_available_for_split_api_compatibility() -> None:
    result = {"tokens": [np.asarray([1, 2]), None]}

    assert MooncakeBundleTransfer.release_result(result) is None
    assert result["tokens"][0].tolist() == [1, 2]


def test_unified_dict_get_rejects_flattened_key_collision() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        {
            "batch": {"uid": np.arange(3)},
            "meta_info": {"uid": "meta-value"},
        }
    )

    with pytest.raises(ValueError, match="Duplicate keys"):
        transfer.get(ref, type="dict")


def test_dataproto_helper_treats_reserved_plain_dict_keys_as_batch_fields() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto({"batch": np.arange(4), "meta_info": np.arange(4)})

    result = transfer.get_dataproto(ref)

    assert np.array_equal(result["batch"]["batch"], np.arange(4))
    assert np.array_equal(result["batch"]["meta_info"], np.arange(4))
    assert result["meta_info"] == {}


def test_dataproto_helper_rejects_cross_section_field_name_collision() -> None:
    _store, transfer = make_transfer()

    with pytest.raises(ValueError, match="overlap"):
        transfer.put_dataproto(
            {
                "batch": {"uid": np.arange(4)},
                "non_tensor_batch": {"uid": np.asarray(["a", "b", "c", "d"])},
            }
        )


def test_dataproto_ref_handle_roundtrip_materializes_and_cleans_up() -> None:
    store, transfer = make_transfer()
    input_ids = np.arange(6, dtype=np.int64).reshape(3, 2)
    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"input_ids": input_ids},
            non_tensor_batch={"uid": np.asarray(["a", "b", "c"], dtype=object)},
            meta_info={"step": 3, "tags": ["rollout"]},
        ),
        namespace="roll",
        partition="train",
        stage="rollout",
    )
    handle = export_dataproto_ref(ref)

    assert is_dataproto_ref_handle(handle)
    assert handle["stage_refs"] == {
        "rollout": {"manifest_key": ref.stage_refs["rollout"].manifest_key}
    }
    assert handle["storage_group_id"] == ref._storage_group_id
    imported = import_dataproto_ref(handle)
    assert imported.stage_refs["rollout"].manifest == {}
    assert imported._storage_group_id == ref._storage_group_id
    legacy_handle = dict(handle)
    legacy_handle["version"] = 1
    legacy_handle.pop("storage_group_id")
    assert import_dataproto_ref(legacy_handle)._storage_group_id is None
    invalid_handle = dict(handle)
    invalid_handle["storage_group_id"] = ""
    with pytest.raises(ValueError, match="storage_group_id"):
        import_dataproto_ref(invalid_handle)
    transitional_v2_handle = dict(handle)
    transitional_v2_handle["version"] = 2
    assert (
        import_dataproto_ref(transitional_v2_handle)._storage_group_id
        == ref._storage_group_id
    )

    result = transfer.get_dataproto(handle)
    assert np.array_equal(result["batch"]["input_ids"], input_ids)
    assert result["non_tensor_batch"]["uid"].tolist() == ["a", "b", "c"]
    assert result["meta_info"] == {"step": 3, "tags": ["rollout"]}
    assert transfer.dataproto_manifest_view(handle)["meta_info_keys"] == [
        "step",
        "tags",
    ]

    transfer.cleanup_dataproto(handle)
    assert store.objects == {}


def test_dataproto_ref_handle_exports_numpy_meta_and_validates_indexes() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"input_ids": np.arange(4)},
            meta_info={"scores": np.asarray([1, 2], dtype=np.int64)},
        )
    )
    ref.global_indexes = [0, 2]

    handle = export_dataproto_ref(ref)
    imported = import_dataproto_ref(handle)

    assert handle["meta_info"] == {"scores": [1, 2]}
    assert imported.global_indexes == [0, 2]
    bad_indexes = dict(handle)
    bad_indexes["global_indexes"] = "0,2"
    with pytest.raises(ValueError, match="global_indexes"):
        import_dataproto_ref(bad_indexes)


def test_dataproto_ref_handle_rejects_unknown_field_stage() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(SimpleDataProto(batch={"input_ids": np.arange(4)}))
    handle = export_dataproto_ref(ref)
    handle["field_index"]["input_ids"] = dict(handle["field_index"]["input_ids"])
    handle["field_index"]["input_ids"]["stage"] = "missing"

    with pytest.raises(ValueError, match="unknown stage"):
        import_dataproto_ref(handle)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("stage_refs", "default", "manifest_key"), ""),
        (("field_index", "input_ids", "member"), ""),
    ],
)
def test_dataproto_ref_handle_rejects_empty_locations(path, value) -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(SimpleDataProto(batch={"input_ids": np.arange(4)}))
    handle = export_dataproto_ref(ref)
    target = handle
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value

    with pytest.raises(ValueError, match="non-empty"):
        import_dataproto_ref(handle)


def test_dataproto_helper_appends_stage_fields_without_rewriting_existing() -> None:
    store, transfer = make_transfer()
    rollout = SimpleDataProto(
        batch={"input_ids": np.arange(8, dtype=np.int64).reshape(4, 2)},
        meta_info={"step": 1},
    )
    ref = transfer.put_dataproto(rollout, stage="rollout")
    initial_object_count = len(store.objects)

    old_log_prob = SimpleDataProto(
        batch={"old_log_probs": np.arange(4, dtype=np.float32)},
        meta_info={"stage": "old_log_prob"},
    )
    ref = transfer.append_dataproto_fields(ref, old_log_prob, stage="old_log_prob")
    result = transfer.get_dataproto(ref)

    assert set(ref.stage_refs) == {"rollout", "old_log_prob"}
    assert len(store.objects) > initial_object_count
    assert np.array_equal(result["batch"]["input_ids"], rollout.batch["input_ids"])
    assert np.array_equal(
        result["batch"]["old_log_probs"], old_log_prob.batch["old_log_probs"]
    )
    assert result["meta_info"] == {"step": 1, "stage": "old_log_prob"}

    with pytest.raises(ValueError, match="already exist"):
        transfer.append_dataproto_fields(ref, rollout, stage="duplicate")


def test_dataproto_helper_same_stage_append_reads_rows_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-dataproto-same-stage")
    input_ids = np.arange(24, dtype=np.int64).reshape(6, 4)
    old_log_probs = np.linspace(0.0, 1.0, 6, dtype=np.float32)
    text = np.asarray(["", "bb", "ccc", "dddd", "eeeee", "ffffff"], dtype=object)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": input_ids}, meta_info={"step": 1}),
        stage="rollout",
    )
    old_ref = ref
    old_manifest_key = ref.stage_refs["rollout"].manifest_key
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(
            batch={"old_log_probs": old_log_probs},
            non_tensor_batch={"text": text},
            meta_info={"stage": "rollout-extra"},
        ),
        stage="rollout",
    )

    try:
        old_result = transfer.get_dataproto(old_ref)
        result = transfer.get_dataproto(ref)
        sliced = transfer.get_dataproto(ref, rows=slice(2, 5))
        gathered = transfer.get_dataproto(
            ref, fields=["input_ids", "text"], rows=[4, 1, 3]
        )
        view = transfer.dataproto_manifest_view(ref)

        assert set(ref.stage_refs) == {"rollout"}
        assert ref.stage_refs["rollout"].manifest_key != old_manifest_key
        assert np.array_equal(old_result["batch"]["input_ids"], input_ids)
        assert np.array_equal(result["batch"]["input_ids"], input_ids)
        assert np.array_equal(result["batch"]["old_log_probs"], old_log_probs)
        assert result["non_tensor_batch"]["text"].tolist() == text.tolist()
        assert result["meta_info"] == {"step": 1, "stage": "rollout-extra"}
        assert np.array_equal(sliced["batch"]["input_ids"], input_ids[2:5])
        assert np.array_equal(sliced["batch"]["old_log_probs"], old_log_probs[2:5])
        assert sliced["non_tensor_batch"]["text"].tolist() == text[2:5].tolist()
        assert np.array_equal(gathered["batch"]["input_ids"], input_ids[[4, 1, 3]])
        assert gathered["non_tensor_batch"]["text"].tolist() == text[[4, 1, 3]].tolist()
        assert view["batch_fields"]["input_ids"]["stage"] == "rollout"
        assert view["batch_fields"]["old_log_probs"]["stage"] == "rollout"
        assert view["non_tensor_fields"]["text"]["stage"] == "rollout"
        assert set(ref.encoded_non_tensor) == {"text"}
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_reads_rollout_transfer_data_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-rollout-transfer")
    row_ids = [f"rollout-row-{index}" for index in range(6)]
    input_ids = np.arange(48, dtype=np.int64).reshape(6, 8)
    attention_mask = (input_ids % 3 != 0).astype(np.int32)
    position_ids = np.tile(np.arange(8, dtype=np.int64), (6, 1))
    responses = (input_ids[:, -3:] + 100).astype(np.int64)
    response_mask = np.ones((6, 3), dtype=np.int32)
    prompts = np.asarray(
        ["", "prompt-b", "prompt-c", "prompt-d", "prompt-e", "prompt-f"],
        dtype=object,
    )
    sample_meta = np.asarray(
        [{"row": index, "tag": row_id} for index, row_id in enumerate(row_ids)],
        dtype=object,
    )
    old_log_probs = np.linspace(-0.5, 0.5, 18, dtype=np.float32).reshape(6, 3)
    ref_log_probs = old_log_probs + np.float32(0.25)
    rewards = np.linspace(0.0, 1.0, 6, dtype=np.float32)
    advantages = rewards + np.float32(10.0)
    returns = rewards + np.float32(20.0)
    values = rewards + np.float32(30.0)
    rollout_data = {
        "batch": {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
            "position_ids": position_ids,
            "responses": responses,
            "response_mask": response_mask,
        },
        "non_tensor_batch": {
            "prompts": prompts,
            "sample_meta": sample_meta,
        },
        "meta_info": {"roll_row_ids": row_ids, "global_step": 7},
    }
    logprob_data = {
        "batch": {
            "old_log_probs": old_log_probs,
            "ref_log_probs": ref_log_probs,
        },
        "non_tensor_batch": {},
        "meta_info": {"logprob_stage": "complete"},
    }
    value_data = {
        "batch": {
            "rewards": rewards,
            "advantages": advantages,
            "returns": returns,
            "values": values,
        },
        "non_tensor_batch": {},
        "meta_info": {"critic_stage": "complete"},
    }
    ref = transfer.put_dataproto(
        rollout_data,
        namespace="roll",
        partition="remote-batch",
        stage="rollout",
    )
    ref = transfer.append_dataproto_fields(ref, logprob_data, stage="logprob")
    ref = transfer.append_dataproto_fields(ref, value_data, stage="rollout")
    handle = export_dataproto_ref(ref)

    try:
        full = transfer.get_dataproto(handle)
        selected = transfer.get_dataproto(
            handle,
            fields=["input_ids", "old_log_probs", "advantages", "prompts"],
            meta_info_keys=["roll_row_ids"],
        )
        sliced = transfer.get_dataproto(
            handle,
            fields=["responses", "ref_log_probs", "returns", "sample_meta"],
            rows=slice(1, 5),
        )
        gathered = transfer.get_dataproto(
            handle,
            fields=["attention_mask", "values", "prompts", "sample_meta"],
            rows=[5, 0, 3],
        )
        imported = import_dataproto_ref(handle)
        imported_selected = transfer.get_dataproto(
            imported,
            batch_fields=["position_ids", "rewards"],
            rows=[2, 4],
        )
        view = transfer.dataproto_manifest_view(handle)

        assert full["meta_info"] == {
            "roll_row_ids": row_ids,
            "global_step": 7,
            "logprob_stage": "complete",
            "critic_stage": "complete",
        }
        assert np.array_equal(full["batch"]["input_ids"], input_ids)
        assert np.array_equal(full["batch"]["attention_mask"], attention_mask)
        assert np.array_equal(full["batch"]["position_ids"], position_ids)
        assert np.array_equal(full["batch"]["responses"], responses)
        assert np.array_equal(full["batch"]["response_mask"], response_mask)
        assert np.array_equal(full["batch"]["old_log_probs"], old_log_probs)
        assert np.array_equal(full["batch"]["ref_log_probs"], ref_log_probs)
        assert np.array_equal(full["batch"]["rewards"], rewards)
        assert np.array_equal(full["batch"]["advantages"], advantages)
        assert np.array_equal(full["batch"]["returns"], returns)
        assert np.array_equal(full["batch"]["values"], values)
        assert full["non_tensor_batch"]["prompts"].tolist() == prompts.tolist()
        assert full["non_tensor_batch"]["sample_meta"].tolist() == sample_meta.tolist()

        assert set(selected["batch"]) == {"input_ids", "old_log_probs", "advantages"}
        assert set(selected["non_tensor_batch"]) == {"prompts"}
        assert selected["meta_info"] == {"roll_row_ids": row_ids}
        assert np.array_equal(selected["batch"]["input_ids"], input_ids)
        assert np.array_equal(selected["batch"]["old_log_probs"], old_log_probs)
        assert np.array_equal(selected["batch"]["advantages"], advantages)
        assert selected["non_tensor_batch"]["prompts"].tolist() == prompts.tolist()

        assert np.array_equal(sliced["batch"]["responses"], responses[1:5])
        assert np.array_equal(sliced["batch"]["ref_log_probs"], ref_log_probs[1:5])
        assert np.array_equal(sliced["batch"]["returns"], returns[1:5])
        assert (
            sliced["non_tensor_batch"]["sample_meta"].tolist()
            == sample_meta[1:5].tolist()
        )

        assert np.array_equal(
            gathered["batch"]["attention_mask"], attention_mask[[5, 0, 3]]
        )
        assert np.array_equal(gathered["batch"]["values"], values[[5, 0, 3]])
        assert (
            gathered["non_tensor_batch"]["prompts"].tolist()
            == prompts[[5, 0, 3]].tolist()
        )
        assert (
            gathered["non_tensor_batch"]["sample_meta"].tolist()
            == sample_meta[[5, 0, 3]].tolist()
        )

        assert np.array_equal(
            imported_selected["batch"]["position_ids"], position_ids[[2, 4]]
        )
        assert np.array_equal(imported_selected["batch"]["rewards"], rewards[[2, 4]])
        assert view["batch_fields"]["input_ids"]["stage"] == "rollout"
        assert view["batch_fields"]["old_log_probs"]["stage"] == "logprob"
        assert view["batch_fields"]["advantages"]["stage"] == "rollout"
        assert view["non_tensor_fields"]["prompts"]["stage"] == "rollout"
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_reads_large_rollout_transfer_data_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-large-rollout-transfer")
    batch_size = 96
    prompt_len = 128
    response_len = 64
    total_len = prompt_len + response_len
    row_ids = [f"large-rollout-row-{index}" for index in range(batch_size)]
    token_grid = np.arange(batch_size * total_len, dtype=np.int64).reshape(
        batch_size, total_len
    )
    input_ids = token_grid + 1000
    attention_mask = (token_grid % 7 != 0).astype(np.int32)
    position_ids = np.tile(np.arange(total_len, dtype=np.int64), (batch_size, 1))
    responses = input_ids[:, prompt_len:]
    response_mask = np.ones((batch_size, response_len), dtype=np.int32)
    action_log_probs = np.linspace(
        -3.0, 3.0, batch_size * response_len, dtype=np.float32
    ).reshape(batch_size, response_len)
    ref_log_probs = action_log_probs + np.float32(0.125)
    values = np.linspace(0.0, 1.0, batch_size, dtype=np.float32)
    rewards = values + np.float32(1.0)
    advantages = values + np.float32(2.0)
    returns = values + np.float32(3.0)
    prompts = np.asarray(
        [
            "" if index % 17 == 0 else f"prompt-{index}-" + "x" * (index % 23)
            for index in range(batch_size)
        ],
        dtype=object,
    )
    sample_meta = np.asarray(
        [
            {
                "row": index,
                "row_id": row_id,
                "prompt_len": prompt_len,
                "response_len": response_len,
            }
            for index, row_id in enumerate(row_ids)
        ],
        dtype=object,
    )
    ref = transfer.put_dataproto(
        {
            "batch": {
                "input_ids": input_ids,
                "attention_mask": attention_mask,
                "position_ids": position_ids,
                "responses": responses,
                "response_mask": response_mask,
            },
            "non_tensor_batch": {
                "prompts": prompts,
                "sample_meta": sample_meta,
            },
            "meta_info": {"roll_row_ids": row_ids, "global_step": 11},
        },
        namespace="roll",
        partition="large-remote-batch",
        stage="rollout",
    )
    ref = transfer.append_dataproto_fields(
        ref,
        {
            "batch": {
                "action_log_probs": action_log_probs,
                "ref_log_probs": ref_log_probs,
            },
            "non_tensor_batch": {},
            "meta_info": {"logprob_stage": "complete"},
        },
        stage="logprob",
    )
    ref = transfer.append_dataproto_fields(
        ref,
        {
            "batch": {
                "values": values,
                "rewards": rewards,
                "advantages": advantages,
                "returns": returns,
            },
            "non_tensor_batch": {},
            "meta_info": {"critic_stage": "complete"},
        },
        stage="rollout",
    )
    handle = export_dataproto_ref(ref)
    gathered_rows = [95, 0, 63, 17, 42]

    try:
        selected = transfer.get_dataproto(
            handle,
            fields=["input_ids", "action_log_probs", "values", "prompts"],
            rows=slice(12, 76),
        )
        gathered = transfer.get_dataproto(
            handle,
            fields=["responses", "ref_log_probs", "returns", "sample_meta"],
            rows=gathered_rows,
        )
        destination = np.empty((len(gathered_rows), total_len), dtype=np.int64)
        into = transfer.get_dataproto(
            handle,
            batch_fields=["position_ids"],
            rows=gathered_rows,
            destinations={"position_ids": destination},
        )
        meta_only = transfer.get_dataproto(
            handle, fields=[], meta_info_keys=["roll_row_ids"]
        )
        full_tail = transfer.get_dataproto(
            handle,
            fields=["attention_mask", "advantages"],
            rows=slice(batch_size - 8, batch_size),
        )

        assert np.array_equal(selected["batch"]["input_ids"], input_ids[12:76])
        assert np.array_equal(
            selected["batch"]["action_log_probs"], action_log_probs[12:76]
        )
        assert np.array_equal(selected["batch"]["values"], values[12:76])
        assert (
            selected["non_tensor_batch"]["prompts"].tolist() == prompts[12:76].tolist()
        )
        assert np.array_equal(gathered["batch"]["responses"], responses[gathered_rows])
        assert np.array_equal(
            gathered["batch"]["ref_log_probs"], ref_log_probs[gathered_rows]
        )
        assert np.array_equal(gathered["batch"]["returns"], returns[gathered_rows])
        assert (
            gathered["non_tensor_batch"]["sample_meta"].tolist()
            == sample_meta[gathered_rows].tolist()
        )
        assert into["batch"]["position_ids"] is destination
        assert np.array_equal(destination, position_ids[gathered_rows])
        assert meta_only["batch"] == {}
        assert meta_only["non_tensor_batch"] == {}
        assert meta_only["meta_info"] == {"roll_row_ids": row_ids}
        assert np.array_equal(
            full_tail["batch"]["attention_mask"], attention_mask[batch_size - 8 :]
        )
        assert np.array_equal(
            full_tail["batch"]["advantages"], advantages[batch_size - 8 :]
        )
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_selection_errors_and_destinations_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-selection-destinations")
    batch_size = 12
    input_ids = np.arange(batch_size * 12, dtype=np.int64).reshape(batch_size, 12)
    scores = np.linspace(0.0, 1.0, batch_size, dtype=np.float32)
    prompts = np.asarray(
        [f"prompt-{index}" for index in range(batch_size)], dtype=object
    )
    ref = transfer.put_dataproto(
        {
            "batch": {"input_ids": input_ids, "scores": scores},
            "non_tensor_batch": {"prompts": prompts},
            "meta_info": {"step": 1},
        },
        namespace="roll",
        partition="selection-destinations",
        stage="rollout",
    )

    try:
        with pytest.raises(ValueError, match="fields cannot be combined"):
            transfer.get_dataproto(ref, fields=["input_ids"], batch_fields=["scores"])
        with pytest.raises(KeyError, match="unknown DataProto fields"):
            transfer.get_dataproto(ref, fields=["missing"])
        with pytest.raises(IndexError, match="out of range"):
            transfer.get_dataproto(ref, fields=["input_ids"], rows=[batch_size])
        with pytest.raises(TypeError, match="row indices"):
            transfer.get_dataproto(ref, fields=["input_ids"], rows=["0"])
        with pytest.raises(ValueError, match="step must be positive"):
            transfer.get_dataproto(
                ref, fields=["input_ids"], rows=slice(None, None, -1)
            )
        with pytest.raises(ValueError, match="destination shape mismatch"):
            transfer.get_dataproto(
                ref,
                batch_fields=["input_ids"],
                rows=[0, 1, 2],
                destinations={"input_ids": np.empty((2, 12), dtype=np.int64)},
            )

        scores_destination = np.empty((4,), dtype=np.float32)
        result = transfer.get_dataproto(
            ref,
            batch_fields=["scores"],
            rows=[11, 3, 3, 0],
            destinations={"scores": scores_destination},
        )
        non_tensor_only = transfer.get_dataproto(
            ref,
            non_tensor_fields=["prompts"],
            rows=[2, 4, 6],
        )

        assert result["batch"]["scores"] is scores_destination
        assert np.array_equal(scores_destination, scores[[11, 3, 3, 0]])
        assert result["non_tensor_batch"] == {}
        assert non_tensor_only["batch"] == {}
        assert (
            non_tensor_only["non_tensor_batch"]["prompts"].tolist()
            == prompts[[2, 4, 6]].tolist()
        )
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_imported_handle_same_stage_append_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-imported-handle-append")
    batch_size = 8
    input_ids = np.arange(batch_size * 6, dtype=np.int64).reshape(batch_size, 6)
    masks = np.ones((batch_size, 6), dtype=np.int32)
    values = np.linspace(1.0, 2.0, batch_size, dtype=np.float32)
    rewards = values + np.float32(5.0)
    ref = transfer.put_dataproto(
        {
            "batch": {"input_ids": input_ids, "masks": masks},
            "non_tensor_batch": {},
            "meta_info": {"step": 2},
        },
        namespace="roll",
        partition="imported-handle-append",
        stage="rollout",
    )
    imported = import_dataproto_ref(export_dataproto_ref(ref))
    appended = transfer.append_dataproto_fields(
        imported,
        {
            "batch": {"values": values, "rewards": rewards},
            "non_tensor_batch": {},
            "meta_info": {"critic": True},
        },
        stage="rollout",
    )
    handle = export_dataproto_ref(appended)

    try:
        result = transfer.get_dataproto(
            handle, fields=["input_ids", "values", "rewards"], rows=[7, 1, 4]
        )
        assert np.array_equal(result["batch"]["input_ids"], input_ids[[7, 1, 4]])
        assert np.array_equal(result["batch"]["values"], values[[7, 1, 4]])
        assert np.array_equal(result["batch"]["rewards"], rewards[[7, 1, 4]])
        assert result["meta_info"] == {"step": 2, "critic": True}
    finally:
        transfer.cleanup_dataproto(appended)


def test_bundle_manifest_rejects_tampered_cleanup_keys() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_bundle(b"meta", {"payload": b"abcdef"})
    tampered = dict(ref.manifest)
    tampered["cleanup_keys"] = ["other/object"]
    write_manifest(store, ref.manifest_key, tampered)

    with pytest.raises(ValueError, match="cleanup_keys"):
        transfer.remove_bundle({"manifest_key": ref.manifest_key})


def test_dataproto_helper_rollout_edge_cases_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-rollout-edge-cases")
    batch_size = 10
    row_ids = [f"edge-row-{index}" for index in range(batch_size)]
    input_ids = np.arange(batch_size * 16, dtype=np.int64).reshape(batch_size, 16)
    attention_mask = (input_ids % 2 == 0).astype(np.int32)
    prompts = np.asarray(
        ["", "short", None, "三", "bytes", "long-" + "x" * 64, "7", "8", "9", "tail"],
        dtype=object,
    )
    scores = np.linspace(-1.0, 1.0, batch_size, dtype=np.float32)
    values = scores + np.float32(2.0)
    replacement_scores = scores + np.float32(10.0)
    ref = transfer.put_dataproto(
        {
            "batch": {"input_ids": input_ids, "attention_mask": attention_mask},
            "non_tensor_batch": {"prompts": prompts},
            "meta_info": {"roll_row_ids": row_ids},
        },
        namespace="roll",
        partition="edge-remote-batch",
        stage="rollout",
    )
    ref = transfer.append_dataproto_fields(
        ref,
        {"batch": {"scores": scores}, "non_tensor_batch": {}, "meta_info": {}},
        stage="scores",
    )

    try:
        with pytest.raises(ValueError, match="already exist"):
            transfer.append_dataproto_fields(
                ref,
                {"batch": {"scores": scores}, "non_tensor_batch": {}, "meta_info": {}},
                stage="other_scores",
            )
        with pytest.raises(ValueError, match="batch size"):
            transfer.append_dataproto_fields(
                ref,
                {
                    "batch": {"bad": np.arange(batch_size - 1, dtype=np.int64)},
                    "non_tensor_batch": {},
                    "meta_info": {},
                },
                stage="bad_size",
            )

        empty = transfer.get_dataproto(
            ref,
            fields=["input_ids", "scores", "prompts"],
            rows=[],
        )
        tail_and_repeat = transfer.get_dataproto(
            ref,
            fields=["input_ids", "attention_mask", "scores", "prompts"],
            rows=[-1, 0, -1, 3],
        )
        step_slice = transfer.get_dataproto(
            ref,
            batch_fields=["input_ids", "scores"],
            rows=slice(1, 9, 2),
        )
        ref = transfer.append_dataproto_fields(
            ref,
            {
                "batch": {"values": values},
                "non_tensor_batch": {},
                "meta_info": {"same_stage": True},
            },
            stage="rollout",
        )
        same_stage = transfer.get_dataproto(
            ref,
            fields=["input_ids", "values", "prompts"],
            rows=[2, 5, 9],
        )
        ref = transfer.append_dataproto_fields(
            ref,
            {
                "batch": {"scores": replacement_scores},
                "non_tensor_batch": {},
                "meta_info": {"scores_overwritten": True},
            },
            stage="scores",
            overwrite=True,
        )
        overwritten = transfer.get_dataproto(
            ref,
            fields=["scores", "values"],
            rows=[0, 4, 9],
        )

        assert empty["batch"]["input_ids"].shape == (0, 16)
        assert empty["batch"]["scores"].shape == (0,)
        assert empty["non_tensor_batch"]["prompts"].tolist() == []
        assert np.array_equal(
            tail_and_repeat["batch"]["input_ids"], input_ids[[9, 0, 9, 3]]
        )
        assert np.array_equal(
            tail_and_repeat["batch"]["attention_mask"], attention_mask[[9, 0, 9, 3]]
        )
        assert np.array_equal(tail_and_repeat["batch"]["scores"], scores[[9, 0, 9, 3]])
        assert (
            tail_and_repeat["non_tensor_batch"]["prompts"].tolist()
            == prompts[[9, 0, 9, 3]].tolist()
        )
        assert np.array_equal(step_slice["batch"]["input_ids"], input_ids[1:9:2])
        assert np.array_equal(step_slice["batch"]["scores"], scores[1:9:2])
        assert np.array_equal(same_stage["batch"]["input_ids"], input_ids[[2, 5, 9]])
        assert np.array_equal(same_stage["batch"]["values"], values[[2, 5, 9]])
        assert (
            same_stage["non_tensor_batch"]["prompts"].tolist()
            == prompts[[2, 5, 9]].tolist()
        )
        assert np.array_equal(
            overwritten["batch"]["scores"], replacement_scores[[0, 4, 9]]
        )
        assert np.array_equal(overwritten["batch"]["values"], values[[0, 4, 9]])
        assert overwritten["meta_info"]["same_stage"] is True
        assert overwritten["meta_info"]["scores_overwritten"] is True
    finally:
        transfer.cleanup_dataproto(ref)

    with pytest.raises(Exception):
        transfer.get_dataproto(ref, fields=["input_ids"])


def test_structured_object_zero_byte_payload_skips_store_put() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"empty": np.empty((4, 0), dtype=np.float32)})
    )
    result = transfer.materialize(transfer.read_spec(ref))

    assert result.objects["empty"].shape == (4, 0)
    assert ref.manifest["buffers"]["empty"]["bytes"] == 0
    assert ref.manifest["buffers"]["empty"]["chunks"] == []
    assert store.objects == {
        ref.manifest_key: store.objects[ref.manifest_key],
        ref.manifest["meta"]["key"]: store.objects[ref.manifest["meta"]["key"]],
    }


def test_dataproto_helper_multidim_boundary_reads_with_real_store() -> None:
    pytest.importorskip("mooncake.store")
    _store, transfer = real_transfer("structured-test-multidim-boundaries")
    batch_size = 18
    image_features = np.arange(batch_size * 3 * 16 * 16, dtype=np.float32).reshape(
        batch_size, 3, 16, 16
    )
    logits = np.linspace(-2.0, 2.0, batch_size * 4 * 5 * 6, dtype=np.float32).reshape(
        batch_size, 4, 5, 6
    )
    token_matrix = np.arange(batch_size * 7 * 9, dtype=np.int64).reshape(
        batch_size, 7, 9
    )
    zero_width = np.empty((batch_size, 0), dtype=np.float32)
    row_scores = np.linspace(10.0, 20.0, batch_size, dtype=np.float32)
    byte_blobs = np.asarray(
        [
            b"",
            b"alpha",
            bytearray(b"beta"),
            memoryview(b"gamma"),
            *[f"blob-{index}".encode() for index in range(4, batch_size)],
        ],
        dtype=object,
    )
    json_meta = np.asarray(
        [
            None if index % 5 == 0 else {"row": index, "shape": [3, 16, 16]}
            for index in range(batch_size)
        ],
        dtype=object,
    )
    ref = transfer.put_dataproto(
        {
            "batch": {
                "image_features": image_features,
                "logits": logits,
                "token_matrix": token_matrix,
                "zero_width": zero_width,
            },
            "non_tensor_batch": {
                "byte_blobs": byte_blobs,
                "json_meta": json_meta,
            },
            "meta_info": {"batch_size": batch_size, "layout": "multidim"},
        },
        namespace="roll",
        partition="multidim-boundaries",
        stage="rollout",
    )
    ref = transfer.append_dataproto_fields(
        ref,
        {
            "batch": {"row_scores": row_scores},
            "non_tensor_batch": {},
            "meta_info": {"score_stage": "same-stage"},
        },
        stage="rollout",
    )
    handle = export_dataproto_ref(ref)
    rows = [17, 0, 5, 17, 9]

    try:
        full = transfer.get_dataproto(
            handle,
            fields=["image_features", "zero_width", "byte_blobs", "json_meta"],
        )
        empty_slice = transfer.get_dataproto(
            handle,
            batch_fields=["image_features", "zero_width", "row_scores"],
            rows=slice(4, 4),
        )
        duplicate_gather = transfer.get_dataproto(
            handle,
            fields=["logits", "token_matrix", "row_scores", "byte_blobs", "json_meta"],
            rows=rows,
        )
        image_destination = np.empty((len(rows), 3, 16, 16), dtype=np.float32)
        into = transfer.get_dataproto(
            handle,
            batch_fields=["image_features"],
            rows=rows,
            destinations={"image_features": image_destination},
        )
        step_batch = transfer.get_dataproto(
            handle,
            batch_fields=["logits", "token_matrix"],
            rows=slice(2, 17, 3),
        )
        tail_non_tensor = transfer.get_dataproto(
            handle,
            non_tensor_fields=["byte_blobs", "json_meta"],
            rows=slice(batch_size - 3, batch_size),
        )
        meta_selected = transfer.get_dataproto(
            handle,
            fields=[],
            meta_info_keys=["layout", "score_stage"],
        )

        assert np.array_equal(full["batch"]["image_features"], image_features)
        assert full["batch"]["zero_width"].shape == (batch_size, 0)
        assert full["non_tensor_batch"]["byte_blobs"].tolist() == [
            bytes(value) for value in byte_blobs.tolist()
        ]
        assert full["non_tensor_batch"]["json_meta"].tolist() == json_meta.tolist()
        assert empty_slice["batch"]["image_features"].shape == (0, 3, 16, 16)
        assert empty_slice["batch"]["zero_width"].shape == (0, 0)
        assert empty_slice["batch"]["row_scores"].shape == (0,)
        assert np.array_equal(duplicate_gather["batch"]["logits"], logits[rows])
        assert np.array_equal(
            duplicate_gather["batch"]["token_matrix"], token_matrix[rows]
        )
        assert np.array_equal(duplicate_gather["batch"]["row_scores"], row_scores[rows])
        assert duplicate_gather["non_tensor_batch"]["byte_blobs"].tolist() == [
            bytes(value) for value in byte_blobs[rows].tolist()
        ]
        assert (
            duplicate_gather["non_tensor_batch"]["json_meta"].tolist()
            == json_meta[rows].tolist()
        )
        assert into["batch"]["image_features"] is image_destination
        assert np.array_equal(image_destination, image_features[rows])
        assert np.array_equal(step_batch["batch"]["logits"], logits[2:17:3])
        assert np.array_equal(step_batch["batch"]["token_matrix"], token_matrix[2:17:3])
        assert tail_non_tensor["batch"] == {}
        assert tail_non_tensor["non_tensor_batch"]["byte_blobs"].tolist() == [
            bytes(value) for value in byte_blobs[batch_size - 3 :].tolist()
        ]
        assert (
            tail_non_tensor["non_tensor_batch"]["json_meta"].tolist()
            == json_meta[batch_size - 3 :].tolist()
        )
        assert meta_selected["batch"] == {}
        assert meta_selected["non_tensor_batch"] == {}
        assert meta_selected["meta_info"] == {
            "layout": "multidim",
            "score_stage": "same-stage",
        }
    finally:
        transfer.cleanup_dataproto(ref)


def test_dataproto_helper_rejects_inconsistent_batch_sizes() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(
        batch={
            "input_ids": np.arange(4, dtype=np.int64),
            "attention_mask": np.arange(3, dtype=np.int64),
        }
    )

    with pytest.raises(ValueError, match="inconsistent batch sizes"):
        transfer.put_dataproto(data)


def test_dataproto_helper_overwrite_rejects_partial_stage_replacement() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"input_ids": np.arange(4), "attention_mask": np.arange(4)}
        ),
        stage="rollout",
    )

    with pytest.raises(ValueError, match="must include existing fields"):
        transfer.append_dataproto_fields(
            ref,
            SimpleDataProto(batch={"input_ids": np.arange(4)}),
            stage="rollout",
            overwrite=True,
        )


def test_dataproto_helper_overwrite_replaces_encoded_metadata() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(
            non_tensor_batch={"text": np.asarray(["a", None], dtype=object)}
        ),
        stage="meta",
    )
    old_manifest_key = ref.stage_refs["meta"].manifest_key
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(non_tensor_batch={"text": np.asarray([1, 2], dtype=np.int64)}),
        stage="meta",
        overwrite=True,
    )
    result = transfer.get_dataproto(ref)

    assert "text" not in ref.encoded_non_tensor
    assert old_manifest_key not in store.objects
    assert ref.stage_refs["meta"].manifest_key in store.objects
    assert np.array_equal(result["non_tensor_batch"]["text"], np.asarray([1, 2]))


def test_dataproto_helper_cleanup_removes_all_stage_objects() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": np.arange(4, dtype=np.int64)}),
        stage="rollout",
    )
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(batch={"values": np.arange(4, dtype=np.float32)}),
        stage="critic",
    )

    assert store.objects
    transfer.cleanup_dataproto(ref)

    assert store.objects == {}


def test_dataproto_helper_object_non_tensor_codecs_roundtrip() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(
        batch={"input_ids": np.arange(4, dtype=np.int64)},
        non_tensor_batch={
            "text": np.asarray(["hello", None, "world", "moon"], dtype=object),
            "json": np.asarray(
                [{"a": 1}, None, {"b": [2, 3]}, {"c": "x"}], dtype=object
            ),
            "blob": np.asarray(
                [b"a", None, bytearray(b"bc"), memoryview(b"def")], dtype=object
            ),
            "nullable_int": np.asarray([1, None, 3, 4], dtype=object),
        },
    )

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    assert set(ref.encoded_non_tensor) == {"text", "json", "blob", "nullable_int"}
    assert ref.encoded_non_tensor["json"]["codec"] == "msgpack_ragged"
    assert result["non_tensor_batch"]["text"].tolist() == [
        "hello",
        None,
        "world",
        "moon",
    ]
    assert result["non_tensor_batch"]["json"].tolist() == [
        {"a": 1},
        None,
        {"b": [2, 3]},
        {"c": "x"},
    ]
    assert result["non_tensor_batch"]["blob"].tolist() == [b"a", None, b"bc", b"def"]
    assert result["non_tensor_batch"]["nullable_int"].tolist() == [1, None, 3, 4]


def test_dataproto_helper_int_list_rows_with_empty_row_keep_int_dtype() -> None:
    _store, transfer = make_transfer()
    big = 2**53 + 1
    rows = np.empty(3, dtype=object)
    rows[:] = [[1, 2], [], [big]]
    data = SimpleDataProto(non_tensor_batch={"token_ids": rows})

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    # An empty Python list has no element dtype; it must not promote the
    # integer rows to float64 (which changes the row type and loses precision).
    values = result["non_tensor_batch"]["token_ids"].tolist()
    assert values == [[1, 2], [], [big]]
    assert all(isinstance(item, int) for row in values for item in row)
    assert ref.encoded_non_tensor["token_ids"]["metadata"]["dtype"] == "int64"


def test_choose_leaf_codec_ignores_empty_list_rows_for_dtype() -> None:
    decision = sos._choose_leaf_codec([[1, 2], [], [2**53 + 1]])
    assert decision.codec == "typed_ragged"
    assert decision.metadata["dtype"] == "int64"

    decision = sos._choose_leaf_codec([(1, 2), ()])
    assert decision.codec == "typed_ragged"
    assert decision.metadata["dtype"] == "int64"

    # Bool rows are not numeric, so the empty row must not turn them into
    # float64 typed_ragged rows; they take the same codec as without it.
    assert sos._choose_leaf_codec([[True, False], []]).codec == "msgpack_ragged"
    assert sos._choose_leaf_codec([[True, False]]).codec == "msgpack_ragged"


def test_dataproto_helper_bool_list_rows_with_empty_row_keep_bool_values() -> None:
    _store, transfer = make_transfer()
    rows = np.empty(2, dtype=object)
    rows[:] = [[True, False], []]
    data = SimpleDataProto(non_tensor_batch={"flags": rows})

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    assert ref.encoded_non_tensor["flags"]["codec"] == "msgpack_ragged"
    values = result["non_tensor_batch"]["flags"].tolist()
    assert values == [[True, False], []]
    assert all(isinstance(item, bool) for row in values for item in row)


@pytest.mark.parametrize("explicit_schema", [False, True])
@pytest.mark.parametrize(
    "values",
    [
        [{1: "one", -2: {3: "nested"}}, {4: "four"}],
        [{1: "one", -2: {3: "nested"}}, None],
        [{"outer": {1: "one"}}, {"outer": {2: "two"}}],
    ],
)
def test_dataproto_msgpack_preserves_integer_map_keys(values, explicit_schema) -> None:
    _store, transfer = make_transfer()
    rows = np.empty(len(values), dtype=object)
    rows[:] = values
    schemas = (
        {"mapping": FieldSchema(codec="msgpack_ragged")} if explicit_schema else None
    )
    ref = transfer.put_dataproto(
        SimpleDataProto(non_tensor_batch={"mapping": rows}),
        field_schemas=schemas,
    )

    assert ref.encoded_non_tensor["mapping"]["codec"] == "msgpack_ragged"
    result = transfer.get_dataproto(ref)
    assert result["non_tensor_batch"]["mapping"].tolist() == values


def test_msgpack_ragged_decode_validates_row_count() -> None:
    payload, _metadata = sos._encode_msgpack_ragged_values("json", [{"a": 1}, {"b": 2}])

    with pytest.raises(ValueError, match="offsets length"):
        sos._decode_msgpack_ragged_values(payload, 1)


def test_dataproto_helper_typed_ragged_uses_multi_buffer_put() -> None:
    pool = FakeBufferPool()
    _store, transfer = make_transfer(buffer_pool=pool)
    rows = np.empty(3, dtype=object)
    rows[:] = [
        np.asarray([1, 2], dtype=np.int32),
        None,
        np.asarray([3, 4, 5], dtype=np.int32),
    ]
    data = SimpleDataProto(non_tensor_batch={"tokens": rows})

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    assert ref.encoded_non_tensor["tokens"]["codec"] == "typed_ragged"
    tokens = result["non_tensor_batch"]["tokens"].tolist()
    assert [None if row is None else row.tolist() for row in tokens] == [
        [1, 2],
        None,
        [3, 4, 5],
    ]
    assert rows[0].nbytes + rows[2].nbytes in pool.acquire_sizes


def test_typed_ragged_uses_direct_copy_payload_when_fast_copy_available() -> None:
    if sos._concat_arrays_into is None:
        pytest.skip("native fast-copy extension is unavailable")
    rows = [
        np.arange(2, dtype=np.int32),
        np.arange(3, dtype=np.int32),
    ]

    payload, metadata = sos._encode_typed_ragged_values(rows, dtype_hint=np.int32)

    assert metadata["shape_policy"] == "ragged"
    assert isinstance(payload["data"], sos._DirectCopyPayload)
    assert payload["data"].shape == (5,)


def test_dataproto_helper_typed_ragged_fast_copy_put() -> None:
    pool = FakeBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    rows = np.empty(3, dtype=object)
    rows[:] = [
        np.asarray([1, 2], dtype=np.int32),
        None,
        np.asarray([3, 4, 5], dtype=np.int32),
    ]
    data = SimpleDataProto(non_tensor_batch={"tokens": rows})

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    tokens = result["non_tensor_batch"]["tokens"].tolist()
    assert [None if row is None else row.tolist() for row in tokens] == [
        [1, 2],
        None,
        [3, 4, 5],
    ]
    assert store.batch_put_from_calls > 0
    assert rows[0].nbytes + rows[2].nbytes in pool.acquire_sizes


def test_direct_copy_put_rolls_back_all_chunks_on_late_failure() -> None:
    if sos._concat_arrays_into is None:
        pytest.skip("native fast-copy extension is unavailable")
    store = FailingBatchPutStore(fail_on_call=2)
    pool = FakeBufferPool()
    _, transfer = make_transfer(store=store, buffer_pool=pool)
    arrays = [
        np.asarray([1, 2], dtype=np.int32),
        np.asarray([3, 4], dtype=np.int32),
        np.asarray([5, 6], dtype=np.int32),
    ]
    payload = sos._DirectCopyPayload.from_flat_arrays(
        arrays, np.dtype(np.int32), total_elems=6
    )

    with pytest.raises(RuntimeError, match="batch_put_from"):
        transfer._bundle_store._put_direct_copy_payload(
            "payload",
            payload,
            chunk_bytes=8,
            transfer_policy=BundleTransferPolicy(),
        )

    assert store.objects == {}
    assert pool.acquire_count == pool.release_count == 2


def test_dataproto_helper_typed_ragged_rejects_short_fast_copy(monkeypatch) -> None:
    pool = FakeBufferPool()
    _store, transfer = make_transfer(buffer_pool=pool)
    rows = np.empty(2, dtype=object)
    rows[:] = [np.asarray([1, 2], dtype=np.int32), np.asarray([3], dtype=np.int32)]

    monkeypatch.setattr(sos, "_concat_arrays_into", lambda *args: args[2] - 1)

    with pytest.raises(RuntimeError, match="native fast-copy wrote"):
        transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"tokens": rows}))


def test_dataproto_helper_typed_ragged_zero_copy_rejects_source_buffers() -> None:
    _store, transfer = make_transfer(buffer_pool=FakeBufferPool())
    rows = np.empty(2, dtype=object)
    rows[:] = [
        np.asarray([1, 2], dtype=np.int32),
        np.asarray([3], dtype=np.int32),
    ]

    with pytest.raises(RuntimeError, match="zero-copy put"):
        transfer.put_dataproto(
            SimpleDataProto(non_tensor_batch={"tokens": rows}),
            policy=BundleTransferPolicy(copy_mode="zero_copy"),
        )


def test_typed_ragged_packs_ndarray_rows_contiguously() -> None:
    _store, transfer = make_transfer()
    rows = [
        np.asarray(7, dtype=np.int32),
        np.arange(3, dtype=np.int32),
        None,
        np.arange(4, dtype=np.int32).reshape(2, 2),
        np.arange(6, dtype=np.int32).reshape(2, 3),
    ]

    ref = transfer.put(
        {"values": rows},
        field_schemas={
            "values": FieldSchema(
                codec="typed_ragged",
                metadata={"section": "non_tensor_batch"},
            )
        },
        type="dict",
    )
    result = transfer.get(ref, type="dict")
    view = transfer.dataproto_manifest_view(ref)

    encoded = ref.encoded_non_tensor["values"]
    assert encoded["codec"] == "typed_ragged"
    assert encoded["metadata"]["physical_layout"] == "contiguous_flat"
    assert view["non_tensor_fields"]["values"]["spec"]["payload_specs"]["data"][
        "shape"
    ] == [14]
    assert [None if row is None else row.tolist() for row in result["values"]] == [
        None if row is None else row.tolist() for row in rows
    ]
    assert all(row is None or isinstance(row, np.ndarray) for row in result["values"])
    assert result["values"][0].shape == ()
    assert [row.dtype for row in result["values"] if row is not None] == [
        np.dtype(np.int32)
    ] * 4
    gathered = transfer.get_dataproto(ref, non_tensor_fields=["values"], rows=[4, 2, 0])
    assert [
        None if row is None else row.tolist()
        for row in gathered["non_tensor_batch"]["values"]
    ] == [
        rows[4].tolist(),
        None,
        rows[0].tolist(),
    ]
    assert gathered["non_tensor_batch"]["values"][2].shape == ()


def _typed_ragged_payload_array(
    payload: dict[str, object], dtype: np.dtype
) -> np.ndarray:
    data = payload["data"]
    arrays = getattr(data, "arrays", None)
    if arrays is not None:
        flat_arrays = [np.asarray(array, dtype=dtype).reshape(-1) for array in arrays]
        if not flat_arrays:
            return np.asarray([], dtype=dtype)
        return np.concatenate(flat_arrays)
    return np.concatenate([np.frombuffer(buf, dtype=dtype) for buf in data.buffers])


def test_typed_ragged_fast_decodes_equal_shape_ndarray_views() -> None:
    rows = [np.arange(6, dtype=np.int32).reshape(2, 3) + i * 10 for i in range(3)]
    payload, metadata = sos._encode_typed_ragged_values(rows, np.dtype(np.int32))
    data = _typed_ragged_payload_array(payload, np.dtype(np.int32))

    decoded = sos._decode_typed_ragged_values({**payload, "data": data}, 3, metadata)

    assert metadata["physical_layout"] == "contiguous_flat"
    assert all(isinstance(row, np.ndarray) for row in decoded)
    assert all(np.shares_memory(row, data) for row in decoded)
    assert [row.tolist() for row in decoded] == [row.tolist() for row in rows]


def test_typed_ragged_single_ndarray_row_uses_general_layout() -> None:
    rows = [np.arange(6, dtype=np.int32).reshape(2, 3)]

    assert (
        sos._encode_typed_ragged_regular_ndarray_rows(rows, np.dtype(np.int32)) is None
    )
    payload, metadata = sos._encode_typed_ragged_values(rows, np.dtype(np.int32))
    data = _typed_ragged_payload_array(payload, np.dtype(np.int32))

    decoded = sos._decode_typed_ragged_values({**payload, "data": data}, 1, metadata)

    assert metadata["physical_layout"] == "contiguous_flat"
    assert isinstance(decoded[0], np.ndarray)
    assert np.shares_memory(decoded[0], data)
    assert decoded[0].tolist() == rows[0].tolist()


def test_typed_ragged_equal_shape_rows_with_nulls_use_general_layout() -> None:
    rows = [
        np.arange(6, dtype=np.int32).reshape(2, 3),
        None,
        np.arange(6, 12, dtype=np.int32).reshape(2, 3),
    ]

    assert (
        sos._encode_typed_ragged_regular_ndarray_rows(rows, np.dtype(np.int32)) is None
    )
    payload, metadata = sos._encode_typed_ragged_values(rows, np.dtype(np.int32))
    data = _typed_ragged_payload_array(payload, np.dtype(np.int32))

    decoded = sos._decode_typed_ragged_values({**payload, "data": data}, 3, metadata)

    assert metadata["physical_layout"] == "contiguous_flat"
    assert decoded[1] is None
    assert all(row is None or isinstance(row, np.ndarray) for row in decoded)
    assert all(row is None or np.shares_memory(row, data) for row in decoded)
    assert [None if row is None else row.tolist() for row in decoded] == [
        rows[0].tolist(),
        None,
        rows[2].tolist(),
    ]


def test_dataproto_helper_rejects_unsupported_object_non_tensor() -> None:
    _store, transfer = make_transfer()
    data = SimpleDataProto(
        non_tensor_batch={"fallback": np.asarray([object(), None], dtype=object)}
    )

    with pytest.raises(ValueError, match="unsupported structured non-tensor field"):
        transfer.put_dataproto(data)
    with pytest.raises(ValueError, match="unable to infer a safe codec"):
        sos._encode_with_schema(
            "non_tensor_batch.fallback",
            data.non_tensor_batch["fallback"],
            FieldSchema(codec="auto"),
        )


def test_dataproto_helper_ragged_tensor_non_tensor_roundtrip() -> None:
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    ragged = np.asarray(
        [
            torch.arange(1, dtype=torch.float32),
            None,
            torch.arange(3, dtype=torch.float32),
            torch.arange(2, dtype=torch.float32),
        ],
        dtype=object,
    )
    data = SimpleDataProto(non_tensor_batch={"ragged": ragged})

    ref = transfer.put_dataproto(data)
    result = transfer.get_dataproto(ref)

    assert ref.encoded_non_tensor["ragged"]["codec"] == "ragged_tensor"
    assert ref.encoded_non_tensor["ragged"]["metadata"]["dtype"] == "torch.float32"
    actual = result["non_tensor_batch"]["ragged"]
    assert torch.equal(actual[0], ragged[0])
    assert actual[1] is None
    assert torch.equal(actual[2], ragged[2])
    assert torch.equal(actual[3], ragged[3])

    mixed = np.empty(2, dtype=object)
    mixed[:] = [
        torch.arange(1, dtype=torch.float32),
        torch.arange(1, dtype=torch.int64),
    ]
    with pytest.raises(ValueError, match="mixed tensor dtype"):
        transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"ragged": mixed}))

    bfloat = np.empty(1, dtype=object)
    bfloat[0] = torch.zeros(1, dtype=torch.bfloat16)
    with pytest.raises(ValueError, match="bfloat16"):
        transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"ragged": bfloat}))


def test_dataproto_helper_jagged_nested_batch_tensor_roundtrip() -> None:
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    rows = [
        torch.arange(2, dtype=torch.int64),
        torch.arange(10, 14, dtype=torch.int64),
        torch.arange(20, 21, dtype=torch.int64),
    ]
    nested = torch.nested.as_nested_tensor(rows, layout=torch.jagged)

    ref = transfer.put_dataproto(SimpleDataProto(batch={"tokens": nested}))
    view = transfer.dataproto_manifest_view(ref)

    field_spec = view["batch_fields"]["tokens"]["spec"]
    assert field_spec["encoding"] == "torch_tensor"
    assert field_spec["dtype"] == "torch.int64"
    assert field_spec["nested"] is True
    assert field_spec["format"] in {"tensor_parts", "torch_save"}
    if field_spec["format"] == "tensor_parts":
        assert len(field_spec["part_bytes"]) == 2

    for selection, expected_rows in (
        (None, rows),
        (slice(1, 3), rows[1:3]),
        ([2, 0], [rows[2], rows[0]]),
        ([], []),
    ):
        result = transfer.get_dataproto(ref, rows=selection)["batch"]["tokens"]
        assert result.is_nested
        assert result.layout == torch.jagged
        assert len(result) == len(expected_rows)
        for actual, expected in zip(result.unbind(), expected_rows):
            assert torch.equal(actual, expected)

    matrix_rows = [
        torch.arange(6, dtype=torch.int64).reshape(2, 3),
        torch.arange(10, dtype=torch.int64).reshape(2, 5),
    ]
    matrix = torch.nested.as_nested_tensor(matrix_rows, layout=torch.jagged)
    matrix_ref = transfer.put_dataproto(SimpleDataProto(batch={"position_ids": matrix}))
    matrix_result = transfer.get_dataproto(matrix_ref)["batch"]["position_ids"]

    assert matrix_result.is_nested
    assert matrix_result.layout == torch.jagged
    assert matrix_result._ragged_idx == 2
    for actual, expected in zip(matrix_result.unbind(), matrix_rows):
        assert torch.equal(actual, expected)


def test_dataproto_helper_refreshes_stale_jagged_sequence_cache(monkeypatch) -> None:
    torch = pytest.importorskip("torch")
    monkeypatch.setattr(sos, "_has_tensor_codec_helpers", lambda: False)
    _store, transfer = make_transfer()
    offsets = torch.arange(0, 513, 64)
    nested = torch.nested.nested_tensor_from_jagged(
        torch.arange(512, dtype=torch.float32),
        offsets=offsets,
        min_seqlen=512,
        max_seqlen=512,
    )

    ref = transfer.put_dataproto(SimpleDataProto(batch={"log_probs": nested}))
    result = transfer.get_dataproto(ref)["batch"]["log_probs"]

    assert result.offsets().tolist() == offsets.tolist()
    assert result._min_seqlen == result._max_seqlen == 64
    assert torch.nested.to_padded_tensor(result, 0).shape == (8, 64)


def _assert_tensor_object_equal(actual, expected) -> None:
    torch = pytest.importorskip("torch")
    if expected is None:
        assert actual is None
        return
    if isinstance(expected, dict):
        assert isinstance(actual, dict)
        assert set(actual) == set(expected)
        for key, value in expected.items():
            _assert_tensor_object_equal(actual[key], value)
        return
    if isinstance(expected, list):
        assert isinstance(actual, list)
        assert len(actual) == len(expected)
        for actual_item, expected_item in zip(actual, expected):
            _assert_tensor_object_equal(actual_item, expected_item)
        return
    if isinstance(expected, torch.Tensor):
        assert torch.equal(actual, expected)
        return
    assert actual == expected


def test_dataproto_helper_dict_of_tensors_object_array_roundtrip() -> None:
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    samples = np.asarray(
        [
            {"tokens": torch.arange(2, dtype=torch.int64), "reward": 1.0},
            {"tokens": torch.arange(3, dtype=torch.int64), "reward": 2.0},
            {"tokens": torch.arange(1, dtype=torch.int64), "reward": None},
            {"tokens": None, "reward": 4.0},
        ],
        dtype=object,
    )

    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"input_ids": np.arange(8, dtype=np.int64).reshape(4, 2)},
            non_tensor_batch={"samples": samples},
            meta_info={"source": "dict-of-tensors"},
        )
    )
    result = transfer.get_dataproto(ref)
    view = transfer.dataproto_manifest_view(ref)

    assert ref.encoded_non_tensor["samples"]["codec"] == "structured_recursive"
    assert (
        view["non_tensor_fields"]["samples"]["spec"]["codec"] == "structured_recursive"
    )
    assert result["meta_info"] == {"source": "dict-of-tensors"}
    actual = result["non_tensor_batch"]["samples"]
    for row, expected in enumerate(samples):
        _assert_tensor_object_equal(actual[row], expected)


def test_dataproto_helper_dict_of_tensors_distinguishes_missing_keys_and_nulls() -> (
    None
):
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    samples = np.asarray(
        [
            {"tokens": torch.arange(2), "label": None},
            {"label": 1},
            None,
            {"tokens": None, "label": 3},
        ],
        dtype=object,
    )

    ref = transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"samples": samples}))
    actual = transfer.get_dataproto(ref)["non_tensor_batch"]["samples"]

    assert "tokens" in actual[0]
    assert actual[0]["label"] is None
    assert "tokens" not in actual[1]
    assert actual[1]["label"] == 1
    assert actual[2] is None
    assert "tokens" in actual[3]
    assert actual[3]["tokens"] is None
    assert actual[3]["label"] == 3


def test_dataproto_helper_nested_tensor_object_array_rows() -> None:
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    samples = np.asarray(
        [
            {"images": [{"pixels": torch.arange(2)}], "meta": {"rank": 0}},
            {"images": [{"pixels": torch.arange(3)}, {"pixels": None}], "meta": {}},
            {"images": [], "meta": {"rank": None}},
            {"images": [], "meta": None},
        ],
        dtype=object,
    )

    ref = transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"samples": samples}))
    actual = transfer.get_dataproto(ref)["non_tensor_batch"]["samples"]

    for row, expected in enumerate(samples):
        _assert_tensor_object_equal(actual[row], expected)


def test_dataproto_helper_dict_of_native_object_leaves_uses_recursive_codec() -> None:
    _store, transfer = make_transfer()
    samples = np.asarray(
        [
            {
                "media": [b"a", b"bc"],
                "blob": b"payload-0",
                "scores": np.asarray([1, 2], dtype=np.int64),
                "label": "x",
            },
            {
                "media": [],
                "blob": b"payload-1",
                "scores": np.asarray([3], dtype=np.int64),
                "label": "y",
            },
            {"label": "missing-native"},
            None,
        ],
        dtype=object,
    )

    ref = transfer.put_dataproto(SimpleDataProto(non_tensor_batch={"samples": samples}))
    result = transfer.get_dataproto(ref)
    actual = result["non_tensor_batch"]["samples"]

    assert ref.encoded_non_tensor["samples"]["codec"] == "structured_recursive"
    assert actual[0]["media"] == [b"a", b"bc"]
    assert actual[0]["blob"] == b"payload-0"
    assert isinstance(actual[0]["scores"], np.ndarray)
    assert actual[0]["scores"].tolist() == [1, 2]
    assert actual[0]["label"] == "x"
    assert actual[1]["media"] == []
    assert actual[1]["blob"] == b"payload-1"
    assert isinstance(actual[1]["scores"], np.ndarray)
    assert actual[1]["scores"].tolist() == [3]
    assert actual[1]["label"] == "y"
    assert actual[2] == {"label": "missing-native"}
    assert actual[3] is None


def test_dataproto_helper_reads_dict_of_tensors_rows_and_selected_field() -> None:
    torch = pytest.importorskip("torch")
    _store, transfer = make_transfer()
    samples = np.asarray(
        [
            {"tokens": torch.arange(i + 1, dtype=torch.int64), "row": i}
            for i in range(6)
        ],
        dtype=object,
    )
    samples[2] = {"tokens": None, "row": 2}
    samples[4] = None
    input_ids = np.arange(12, dtype=np.int64).reshape(6, 2)
    ref = transfer.put_dataproto(
        SimpleDataProto(
            batch={"input_ids": input_ids},
            non_tensor_batch={"samples": samples},
            meta_info={"kind": "dict-tensor"},
        )
    )

    sliced = transfer.get_dataproto(ref, fields=["samples"], rows=slice(1, 5))
    gathered = transfer.get_dataproto(
        ref, fields=["input_ids", "samples"], rows=[5, 0, 2, 4]
    )

    assert sliced["batch"] == {}
    assert sliced["meta_info"] == {"kind": "dict-tensor"}
    for row, expected in enumerate(samples[1:5]):
        _assert_tensor_object_equal(
            sliced["non_tensor_batch"]["samples"][row], expected
        )
    assert np.array_equal(gathered["batch"]["input_ids"], input_ids[[5, 0, 2, 4]])
    for row, expected_index in enumerate([5, 0, 2, 4]):
        _assert_tensor_object_equal(
            gathered["non_tensor_batch"]["samples"][row], samples[expected_index]
        )


def test_dataproto_helper_recursive_manifest_export_append_and_overwrite() -> None:
    torch = pytest.importorskip("torch")
    store, transfer = make_transfer()
    input_ids = np.arange(4, dtype=np.int64)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"input_ids": input_ids}), stage="rollout"
    )
    samples = np.asarray(
        [
            {"tokens": torch.arange(1, dtype=torch.float32), "score": 0.0},
            {"tokens": torch.arange(2, dtype=torch.float32), "score": 1.0},
            {"tokens": torch.arange(3, dtype=torch.float32), "score": None},
            {"tokens": None, "score": 3.0},
        ],
        dtype=object,
    )

    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(
            non_tensor_batch={"samples": samples}, meta_info={"stage": "samples"}
        ),
        stage="rollout",
    )
    handle = export_dataproto_ref(ref)
    json.dumps(handle)
    imported = import_dataproto_ref(handle)
    result = transfer.get_dataproto(imported)
    view = transfer.dataproto_manifest_view(imported)

    assert np.array_equal(result["batch"]["input_ids"], input_ids)
    _assert_tensor_object_equal(result["non_tensor_batch"]["samples"][1], samples[1])
    spec = view["non_tensor_fields"]["samples"]["spec"]
    assert spec["codec"] == "structured_recursive"
    assert spec["metadata"]["nodes"]
    assert spec["metadata"]["leaves"]
    assert any(name.endswith(".missing") for name in spec["payload_members"])

    old_manifest_key = ref.stage_refs["rollout"].manifest_key
    ref = transfer.append_dataproto_fields(
        ref,
        SimpleDataProto(
            batch={"input_ids": input_ids},
            non_tensor_batch={
                "samples": np.asarray(["a", "b", "c", "d"], dtype=object)
            },
        ),
        stage="rollout",
        overwrite=True,
    )
    overwritten = transfer.get_dataproto(ref)
    assert ref.encoded_non_tensor["samples"]["codec"] == "utf8_ragged"
    assert overwritten["non_tensor_batch"]["samples"].tolist() == ["a", "b", "c", "d"]
    assert old_manifest_key not in store.objects


def test_session_config_expands_with_physical_keys_without_mutating_input():
    from types import SimpleNamespace
    from mooncake.structured_object_store import _config_for_grouped_keys

    config = SimpleNamespace(
        group_ids=["group"],
        session_ids=["session"],
        preferred_hca_names=["mlx5_0"],
        per_key_preferred_hca_names=[["mlx5_1"]],
    )
    expanded = _config_for_grouped_keys(config, 3)
    assert expanded.group_ids == ["group"] * 3
    assert expanded.session_ids == ["session"] * 3
    assert expanded.preferred_hca_names == ["mlx5_0"]
    assert expanded.per_key_preferred_hca_names == [["mlx5_1"]] * 3
    expanded.per_key_preferred_hca_names[0].append("mlx5_2")
    assert expanded.per_key_preferred_hca_names[1:] == [["mlx5_1"]] * 2
    assert config.group_ids == ["group"]
    assert config.session_ids == ["session"]
    assert config.per_key_preferred_hca_names == [["mlx5_1"]]
    session_only = SimpleNamespace(session_ids=["session"])
    assert _config_for_grouped_keys(session_only, 2).session_ids == ["session"] * 2
    with pytest.raises(ValueError, match="session_ids"):
        _config_for_grouped_keys(SimpleNamespace(session_ids=["a", "b"]), 2)
    hca_only = SimpleNamespace(per_key_preferred_hca_names=[[]])
    assert _config_for_grouped_keys(hca_only, 2).per_key_preferred_hca_names == [[], []]
    with pytest.raises(ValueError, match="per_key_preferred_hca_names"):
        _config_for_grouped_keys(
            SimpleNamespace(per_key_preferred_hca_names=[["mlx5_0"], []]), 2
        )


@pytest.mark.parametrize("group_ids", [None, ["group"]])
def test_kv_kind_survives_structured_physical_key_expansion(group_ids):
    class Config:
        def __copy__(self):
            raise TypeError("native config requires field-by-field copy")

    config = Config()
    config.group_ids = group_ids
    config.kv_cache_kinds = ["MAMBA"]
    config.shared_nvme_kv_replica_num = 1
    config.residency_affinity_ids = ["pool"]
    config.requester_self_id = "host#g3"
    config.fabric_domain = "fabric"
    config.requester_placement = object()
    expanded = sos._config_for_grouped_keys(config, 3)
    assert expanded.shared_nvme_kv_replica_num == 1
    assert expanded.residency_affinity_ids == ["pool"] * 3
    assert expanded.requester_self_id == config.requester_self_id
    assert expanded.fabric_domain == config.fabric_domain
    assert expanded.requester_placement is config.requester_placement
    assert expanded.kv_cache_kinds == ["MAMBA"] * 3
    assert expanded.group_ids == (group_ids * 3 if group_ids else None)
    assert config.kv_cache_kinds == ["MAMBA"]
    assert config.group_ids == group_ids
    for kinds in ([], ["FULL", "MAMBA"]):
        config.kv_cache_kinds = kinds
        with pytest.raises(ValueError, match="kv_cache_kinds"):
            sos._config_for_grouped_keys(config, 2)


@pytest.mark.parametrize(
    "chunk_bytes, rows, chunk_ids, builds",
    [
        (13, [4, 2, 4, 3], [2, 3, 1, 2, 3, 1, 2], 1),
        (13, [4], [2, 3], 0),
        (40, [4, 2, 4, 3], [0, 0, 0, 0], 0),
        (13, [1, 0], [0, 1, 0], 0),
        (20, [4, 0], [1, 0], 0),
    ],
    ids=[
        "multiple-ranges",
        "single-range",
        "single-chunk",
        "first-chunk-starts",
        "two-chunks",
    ],
)
def test_dataproto_registered_rows_reuse_chunk_offsets(
    monkeypatch, chunk_bytes, rows, chunk_ids, builds
) -> None:
    store, transfer = make_transfer()
    # Rank three bypasses the matrix reader. Odd chunk sizes split uint16 values.
    values = np.arange(128, 168, dtype=np.uint8).view(np.uint16).reshape(5, 2, 2)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"field": values}),
        chunk_bytes=chunk_bytes,
        config=GroupConfig([""]),
    )
    chunks = ref.stage_refs["default"].manifest["buffers"]["batch.field"]["chunks"]
    expected = values[rows]
    output = np.zeros_like(expected)
    ptr = output.ctypes.data
    destination = raw_destination(ptr, output.nbytes, output, pre_registered=True)
    indexes = []
    chunk_offsets = sos._chunk_offsets

    def record_offsets(parts, **kwargs):
        offsets = chunk_offsets(parts, **kwargs)
        if parts == chunks:  # Exclude the independent metadata reads.
            indexes.append(offsets)
        return offsets

    monkeypatch.setattr(sos, "_chunk_offsets", record_offsets)
    search = Mock(wraps=sos.bisect_right)
    monkeypatch.setattr(sos, "bisect_right", search)
    assert store.register_buffer(ptr, output.nbytes) == 0
    try:
        result = transfer.get_dataproto(
            ref, rows=rows, destinations={"field": destination}
        )
    finally:
        assert store.unregister_buffer(ptr) == 0

    assert result["batch"]["field"].ctypes.data == ptr
    assert np.array_equal(result["batch"]["field"], expected)
    assert output.tobytes() == expected.tobytes()
    assert store.get_into_ranges_calls == 1
    pointers, keys, *_ = store.get_into_ranges_requests[0]
    assert pointers == [ptr]
    assert keys == [[chunks[i]["key"] for i in chunk_ids]]
    assert len(indexes) == builds
    if builds:
        assert indexes[0] == [0, 13, 26]  # Last row spans into chunk 3.
    assert search.call_count == builds * len(rows)
    assert all(call.args[0] is indexes[0] for call in search.call_args_list)


def test_dataproto_indexed_copy_fallback_preserves_bytes_and_reuses_chunk() -> None:
    store, transfer = make_transfer(PlainStore())
    values = np.arange(49, 58, dtype=np.uint8)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"field": values}), chunk_bytes=4
    )
    chunks = ref.stage_refs["default"].manifest["buffers"]["batch.field"]["chunks"]
    chunk_index_by_key = {chunk["key"]: idx for idx, chunk in enumerate(chunks)}

    rows = [0, 2, 2, 5, 0]
    destination = np.empty_like(values[rows])
    store.events.clear()

    result = transfer.get_dataproto(ref, rows=rows, destinations={"field": destination})

    assert result["batch"]["field"] is destination
    assert np.array_equal(destination, values[rows])
    payload_chunk_gets = [
        chunk_index_by_key[key]
        for op, key in store.events
        if op == "get" and key in chunk_index_by_key
    ]
    assert payload_chunk_gets == [0, 1, 0]

    # Empty selection performs zero payload chunk fetches.
    empty_dst = np.empty((0,), dtype=np.uint8)
    store.events.clear()
    empty_result = transfer.get_dataproto(
        ref, rows=[], destinations={"field": empty_dst}
    )
    assert empty_result["batch"]["field"] is empty_dst
    assert empty_dst.shape == (0,)
    assert not [
        key for op, key in store.events if op == "get" and key in chunk_index_by_key
    ]


def test_dataproto_indexed_copy_fallback_handles_binary_int16_bytearray_and_short_read() -> (
    None
):
    store, transfer = make_transfer(PlainStore())
    binary = np.array([-32768, -1, 0x01FF, 0x7F00, 12345, -256], dtype=np.int16)
    ref = transfer.put_dataproto(
        SimpleDataProto(batch={"field": binary}), chunk_bytes=4
    )
    payload_spec = ref.stage_refs["default"].manifest["buffers"]["batch.field"]
    chunks = payload_spec["chunks"]
    chunk_index_by_key = {chunk["key"]: idx for idx, chunk in enumerate(chunks)}

    rows = [5, 0, 0, 3, 2, 2, 5]
    expected = binary[rows]

    # Explicit NumPy destination with non-ASCII binary bytes, reverse & duplicate rows.
    destination = np.empty_like(expected)
    store.events.clear()
    transfer.get_dataproto(ref, rows=rows, destinations={"field": destination})
    assert np.array_equal(destination, expected)
    payload_chunk_gets = [
        chunk_index_by_key[key]
        for op, key in store.events
        if op == "get" and key in chunk_index_by_key
    ]
    assert payload_chunk_gets == [2, 0, 1, 2]

    # Implicit allocation path matches as well.
    inferred = transfer.get_dataproto(ref, rows=rows)
    assert np.array_equal(inferred["batch"]["field"], expected)

    # Direct bytearray destination path preserves exact bytes, reuses consecutive chunks,
    # and releases exported memoryviews cleanly so the bytearray remains resizable.
    raw_dst = bytearray(expected.nbytes)
    ranges = [(row * 2, idx * 2, 2) for idx, row in enumerate(rows)]
    store.events.clear()
    transfer._bundle_store.read_payload_ranges_into_bytearray(
        payload_spec, raw_dst, ranges
    )
    assert bytes(raw_dst) == expected.tobytes()
    assert [
        chunk_index_by_key[key]
        for op, key in store.events
        if op == "get" and key in chunk_index_by_key
    ] == [2, 0, 1, 2]
    raw_dst.append(0)
    assert len(raw_dst) == expected.nbytes + 1

    # Truncated chunk still raises RuntimeError instead of silently writing short data.
    truncated_key = chunks[0]["key"]
    store.objects[truncated_key] = store.objects[truncated_key][:-1]
    with pytest.raises(RuntimeError, match="expected 4 bytes, got 3"):
        transfer.get_dataproto(ref, rows=[0, 0])


@pytest.mark.parametrize("positional", [False, True])
def test_bundle_borrows_pre_registered_source(positional) -> None:
    store, transfer = make_transfer()
    source = np.arange(32, dtype=np.uint8)
    ptr = int(source.ctypes.data)
    assert store.register_buffer(ptr, source.nbytes) == 0
    registration_count = store.register_buffer_calls
    if positional:
        ref = transfer.put_bundle(
            b"m", {"source": source}, "default", None, None, None, {"source": True}
        )
    else:
        ref = transfer.put_bundle(
            b"m", {"source": source}, pre_registered_buffers={"source": True}
        )
    assert store.batch_put_from_calls > 0
    assert store.register_buffer_calls == registration_count
    assert ptr in store.registered
    transfer.remove_bundle(ref)
    assert ptr in store.registered
    assert store.unregister_buffer(ptr) == 0


def test_bundle_explicit_parallel_policy_without_pool() -> None:
    store, transfer = make_transfer()
    ref = transfer.put_bundle(
        b"m",
        {"source": bytes(range(128))},
        chunk_bytes=8,
        policy=BundleTransferPolicy(put_mode="parallel", max_inflight_put=4),
    )
    assert store.max_active_puts > 1
    transfer.remove_bundle(ref)


def test_structured_pool_exhaustion_falls_back_without_waiting() -> None:
    pool = NonBlockingOnlyBufferPool()
    store, transfer = make_transfer(buffer_pool=pool)
    values = np.arange(24, dtype=np.int32).reshape(6, 4)
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"a": values, "b": values})
    )
    result = transfer.materialize(transfer.read_spec(ref))
    assert np.array_equal(result.objects["a"], values)
    assert np.array_equal(result.objects["b"], values)
    assert pool.acquire_blocks and all(value is False for value in pool.acquire_blocks)
    transfer.remove_bundle(ref)


def test_direct_copy_payload_pool_exhaustion_uses_shared_fallback(monkeypatch) -> None:
    pool = NonBlockingOnlyBufferPool()
    _store, transfer = make_transfer(buffer_pool=pool)
    arrays = [np.arange(5, dtype=np.int32), np.arange(5, 12, dtype=np.int32)]
    value = sos._DirectCopyPayload.from_flat_arrays(arrays, np.dtype("int32"), 12)
    monkeypatch.setattr(
        sos,
        "_concat_arrays_into",
        lambda *args: pytest.fail("unavailable pool reached native concat"),
    )
    ref = transfer.put_structured_object(
        StructuredObjectPayload(buffers={"value": value})
    )
    try:
        assert np.array_equal(
            transfer.materialize(transfer.read_spec(ref)).objects["value"],
            np.arange(12),
        )
        assert pool.acquire_blocks and all(
            value is False for value in pool.acquire_blocks
        )
    finally:
        transfer.remove_bundle(ref)


def test_direct_copy_payload_pool_exhaustion_fallback_cleans_attempted_chunk_once(
    monkeypatch,
) -> None:
    class _FailFirstValueChunkStore(InMemoryStore):
        def put(self, key: str, value, config=None) -> int:
            if key.endswith("/value/chunk/0"):
                return -1
            return super().put(key, value, config=config)

    pool = NonBlockingOnlyBufferPool()
    store = _FailFirstValueChunkStore()
    transfer = MooncakeBundleTransfer(store, key_prefix="test", buffer_pool=pool)
    arrays = [np.arange(5, dtype=np.int32), np.arange(5, 12, dtype=np.int32)]
    value = sos._DirectCopyPayload.from_flat_arrays(arrays, np.dtype("int32"), 12)
    monkeypatch.setattr(
        sos,
        "_concat_arrays_into",
        lambda *args: pytest.fail("unavailable pool reached native concat"),
    )

    with pytest.raises(RuntimeError, match="put failed"):
        transfer.put_structured_object(
            StructuredObjectPayload(buffers={"value": value}),
            chunk_bytes=28,
        )

    assert store.objects == {}
    assert len(store.removed_keys) == len(set(store.removed_keys))
    removed_value_keys = [key for key in store.removed_keys if "/value/" in key]
    assert [key.rsplit("/", 2)[-2:] for key in removed_value_keys] == [["chunk", "0"]]
    assert any("/meta" in key for key in store.removed_keys)


def test_shared_cleanup_does_not_suppress_corrupt_present_manifest(
    cleanup_store,
) -> None:
    store, native, _forces = cleanup_store
    key = "bundle/default/present/manifest"
    native.objects[key] = b"not-json"
    with pytest.raises(json.JSONDecodeError):
        MooncakeBundleTransfer(store).remove_bundle({"manifest_key": key})
    assert native.objects[key] == b"not-json"


def test_bundle_buffer_pool_exposes_existing_transport_pool_readonly():
    sentinel = object()
    transfer = MooncakeBundleTransfer(object(), buffer_pool=sentinel)
    assert transfer.buffer_pool is sentinel
    with pytest.raises(AttributeError):
        transfer.buffer_pool = None


def test_materialize_ranges_batch_shares_one_transfer(monkeypatch) -> None:
    prepare = Mock(wraps=sos._prepare_member_ranges)
    monkeypatch.setattr(sos, "_prepare_member_ranges", prepare)
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 2)
    store, transfer = make_transfer()
    left = bytes(range(64))
    right = bytes(range(64, 128))
    left_ref = transfer.put_structured_object(structured_payload(payload=left))
    right_ref = transfer.put_structured_object(structured_payload(payload=right))
    left_buf = ctypes.create_string_buffer(16)
    right_buf = ctypes.create_string_buffer(16)
    before = store.get_into_ranges_calls

    assert transfer.materialize_ranges_batch([]) == []
    assert store.get_into_ranges_calls == before

    results = transfer.materialize_ranges_batch(
        [
            (
                transfer.read_spec(left_ref),
                [StructuredMemberRange("payload", 8, 16, 0)],
                {
                    "payload": raw_destination(
                        ctypes.addressof(left_buf),
                        16,
                        left_buf,
                        pre_registered=True,
                    )
                },
            ),
            (
                transfer.read_spec(right_ref),
                [StructuredMemberRange("payload", 4, 16, 0)],
                {
                    "payload": raw_destination(
                        ctypes.addressof(right_buf),
                        16,
                        right_buf,
                        pre_registered=True,
                    )
                },
            ),
        ]
    )

    assert store.get_into_ranges_calls == before + 1
    assert prepare.call_count == 2  # One plan per object, including at the budget.
    assert bytes(left_buf.raw) == left[8:24]
    assert bytes(right_buf.raw) == right[4:20]
    assert len(results) == 2
    assert results[0].objects["payload"].ptr == ctypes.addressof(left_buf)


@pytest.mark.parametrize("payloads", [(b"abcdef",), (b"ab", b"cdef")])
def test_materialize_ranges_batch_splits_at_range_budget(monkeypatch, payloads) -> None:
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 2)
    store, transfer = make_transfer()
    requests = []
    buffers = []
    for payload in payloads:
        ref = transfer.put_structured_object(structured_payload(payload=payload))
        ranges = [
            StructuredMemberRange("payload", i, 1, i // 2)
            for i in range(0, len(payload), 2)
        ]
        buf = ctypes.create_string_buffer(len(ranges))
        buffers.append(buf)
        dest = raw_destination(
            ctypes.addressof(buf), len(ranges), buf, pre_registered=True
        )
        requests.append((transfer.read_spec(ref), ranges, {"payload": dest}))

    transfer.materialize_ranges_batch(requests)

    # The second object straddles the budget when the first uses one slot.
    assert [
        sum(size for columns in sizes for column in columns for size in column)
        for *_, sizes in store.get_into_ranges_requests
    ] == [2, 1]
    assert b"".join(buf.raw for buf in buffers) == b"ace"


def test_materialize_ranges_into_still_rejects_empty_ranges() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_structured_object(structured_payload(payload=b"abcd"))
    buf = ctypes.create_string_buffer(4)
    with pytest.raises(ValueError, match="requires ranges"):
        transfer.materialize_ranges_into(
            transfer.read_spec(ref),
            [],
            {
                "payload": raw_destination(
                    ctypes.addressof(buf), 4, buf, pre_registered=True
                )
            },
        )


def test_materialize_ranges_into_rejects_overlap_across_the_range_budget(
    monkeypatch,
) -> None:
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 2)
    store, transfer = make_transfer()
    payload = bytes(range(8))
    ref = transfer.put_structured_object(structured_payload(payload=payload))
    buf = ctypes.create_string_buffer(4)
    before = store.get_into_ranges_calls
    destination = raw_destination(ctypes.addressof(buf), 4, buf, pre_registered=True)

    with pytest.raises(ValueError, match="destinations overlap"):
        transfer.materialize_ranges_into(
            transfer.read_spec(ref),
            [
                StructuredMemberRange("payload", 0, 1, 0),
                StructuredMemberRange("payload", 1, 1, 1),
                StructuredMemberRange("payload", 2, 1, 0),
            ],
            {"payload": destination},
        )

    assert store.get_into_ranges_calls == before
    assert bytes(buf.raw) == bytes(4)


def test_materialize_ranges_into_rejects_bounds_before_any_transfer(
    monkeypatch,
) -> None:
    monkeypatch.setattr(sos, "MAX_MATRIX_RANGES", 2)
    store, transfer = make_transfer()
    payload = bytes(range(8))
    ref = transfer.put_structured_object(structured_payload(payload=payload))
    buf = ctypes.create_string_buffer(2)
    before = store.get_into_ranges_calls

    with pytest.raises(ValueError, match="exceeds source or destination bounds"):
        transfer.materialize_ranges_into(
            transfer.read_spec(ref),
            [
                StructuredMemberRange("payload", 0, 1, 0),
                StructuredMemberRange("payload", 1, 1, 1),
                StructuredMemberRange("payload", 2, 1, 2),
            ],
            {
                "payload": raw_destination(
                    ctypes.addressof(buf), 2, buf, pre_registered=True
                )
            },
        )

    assert store.get_into_ranges_calls == before
    assert bytes(buf.raw) == bytes(2)


def test_materialize_ranges_into_rejects_an_unrequested_destination() -> None:
    _store, transfer = make_transfer()
    ref = transfer.put_structured_object(structured_payload(payload=b"abcd"))
    requested = ctypes.create_string_buffer(1)
    extra = ctypes.create_string_buffer(1)

    with pytest.raises(ValueError, match="destinations must match range members"):
        transfer.materialize_ranges_into(
            transfer.read_spec(ref),
            [StructuredMemberRange("payload", 0, 1, 0)],
            {
                "payload": raw_destination(
                    ctypes.addressof(requested), 1, requested, pre_registered=True
                ),
                "unused": raw_destination(
                    ctypes.addressof(extra), 1, extra, pre_registered=True
                ),
            },
        )


def test_materialize_ranges_batch_rejects_overlap_across_objects() -> None:
    store, transfer = make_transfer()
    left = transfer.put_structured_object(structured_payload(payload=bytes(range(8))))
    right = transfer.put_structured_object(
        structured_payload(payload=bytes(range(8, 16)))
    )
    buf = ctypes.create_string_buffer(4)
    destination = raw_destination(ctypes.addressof(buf), 4, buf, pre_registered=True)
    before = store.get_into_ranges_calls

    with pytest.raises(ValueError, match="destinations overlap"):
        transfer.materialize_ranges_batch(
            [
                (
                    transfer.read_spec(left),
                    [StructuredMemberRange("payload", 0, 2, 0)],
                    {"payload": destination},
                ),
                (
                    transfer.read_spec(right),
                    [StructuredMemberRange("payload", 0, 2, 1)],
                    {"payload": destination},
                ),
            ]
        )

    assert store.get_into_ranges_calls == before
    assert bytes(buf.raw) == bytes(4)
