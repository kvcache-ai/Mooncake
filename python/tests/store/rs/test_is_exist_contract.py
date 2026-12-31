from __future__ import annotations

import ctypes
import importlib
from pathlib import Path
import sys
import types

import pytest

import mooncake

_RESHARD_PACKAGE = str(
    Path(__file__).resolve().parents[4] / "mooncake-reshard" / "python" / "mooncake"
)
if _RESHARD_PACKAGE not in mooncake.__path__:
    mooncake.__path__.append(_RESHARD_PACKAGE)

from mooncake.reshard.weight._store.backend import StoreBackend  # noqa: E402
from mooncake.reshard.weight._store.contracts import UploadReceipt  # noqa: E402
from mooncake.reshard.weight._store.transaction import _decision_payload  # noqa: E402
from mooncake.reshard.weight.manifest import (  # noqa: E402
    ParallelRank,
    ParallelTopology,
    PlacementFragment,
    RuntimeBindingFragment,
    TensorDescriptor,
    TopologyParticipant,
    WeightPlacementManifest,
    WeightPlacementPart,
    WeightRuntimeBindingManifest,
)
from mooncake.reshard.weight.store import WeightStore, WeightStoreError  # noqa: E402


class _FakeNativeStore:
    """In-memory stub behind ``mooncake._store_rs.MooncakeDistributedStore``."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.registered: dict[int, int] = {}
        self.is_exist_override = None
        self.batch_is_exist_override = None

    def register_buffer(self, address: int, nbytes: int) -> int:
        self.registered[address] = nbytes
        return 0

    def unregister_buffer(self, address: int, size: int | None = None) -> int:
        self.registered.pop(address, None)
        return 0

    def put(self, key: str, value: bytes, **kwargs) -> int:
        self.objects[key] = bytes(value)
        return 0

    def get(self, key: str, **kwargs) -> bytes:
        if key not in self.objects:
            raise KeyError(key)
        return self.objects[key]

    def remove(self, key: str, **kwargs) -> int:
        if key not in self.objects:
            return -704
        del self.objects[key]
        return 0

    def batch_put_from_raw(
        self,
        keys: list[str],
        buffer_ptrs: list[int],
        sizes: list[int],
        **kwargs,
    ) -> list[int]:
        statuses: list[int] = []
        for key, ptr, size in zip(keys, buffer_ptrs, sizes):
            self.objects[key] = ctypes.string_at(ptr, size)
            statuses.append(0)
        return statuses

    def is_exist(self, key: str, *, tenant: str | None = None):
        if self.is_exist_override is not None:
            return self.is_exist_override(key, tenant=tenant)
        return 1 if key in self.objects else 0

    def batch_is_exist(self, keys: list[str], *, tenant: str | None = None):
        if self.batch_is_exist_override is not None:
            return self.batch_is_exist_override(keys, tenant=tenant)
        return [1 if key in self.objects else 0 for key in keys]

    def close(self) -> None:
        return None


@pytest.fixture
def rs_store_module(monkeypatch: pytest.MonkeyPatch):
    import mooncake

    monkeypatch.setenv("MOONCAKE_STORE_BACKEND", "rs")
    saved_modules = {
        name: sys.modules[name]
        for name in list(sys.modules)
        if name == "mooncake.store"
        or name.startswith("mooncake.store.")
        or name == "mooncake._store_rs"
    }
    had_store_attr = hasattr(mooncake, "store")
    saved_store_attr = getattr(mooncake, "store", None)

    for name in list(saved_modules):
        sys.modules.pop(name, None)
    if had_store_attr:
        delattr(mooncake, "store")

    native = types.ModuleType("mooncake._store_rs")
    native.MooncakeDistributedStore = _FakeNativeStore
    native.MooncakeHostMemAllocator = type("NativeAllocator", (), {})
    native.BufferPool = type("NativeBufferPool", (), {})
    native.ParallelAxis = type("ParallelAxis", (), {})
    native.TensorParallelism = type("TensorParallelism", (), {})
    native.ReadTarget = type("ReadTarget", (), {})
    native.ReplicateConfig = type("NativeReplicateConfig", (), {})
    native.init_tracing = lambda trace_filter=None: None
    native.metrics_text = lambda: ""
    native.start_metrics_server = lambda bind_addr="127.0.0.1:0": bind_addr
    native.stop_metrics_server = lambda: None
    native.metrics_server_address = lambda: None
    for name, value in {
        "AXIS_DP": 1,
        "AXIS_TP": 2,
        "AXIS_EP": 3,
        "AXIS_PP": 4,
        "READ_MODE_AS_STORED": 1,
        "READ_MODE_SHARD": 2,
        "READ_MODE_FULL": 3,
    }.items():
        setattr(native, name, lambda value=value: value)

    sys.modules[native.__name__] = native
    try:
        yield importlib.import_module("mooncake.store.rs.store")
    finally:
        for name in list(sys.modules):
            if (
                name == "mooncake.store"
                or name.startswith("mooncake.store.")
                or name == "mooncake._store_rs"
            ):
                sys.modules.pop(name, None)
        sys.modules.update(saved_modules)
        if had_store_attr:
            mooncake.store = saved_store_attr
        elif hasattr(mooncake, "store"):
            delattr(mooncake, "store")


def _make_single_tensor_inputs():
    owner = (ctypes.c_ubyte * 8)(*range(8))
    address = ctypes.addressof(owner)
    tensor = TensorDescriptor(
        tensor_id="layers.0.weight",
        global_shape=(8,),
        dtype="uint8",
        itemsize=1,
        shard_dims=(),
        layout_fingerprint="test:contiguous:v1",
        parallel_axes=(),
    )
    topology = ParallelTopology(
        tp_size=1,
        pp_size=1,
        ep_size=1,
        dp_size=1,
        participants=(
            TopologyParticipant(participant_id="src-0", rank=ParallelRank()),
        ),
    )
    fragment = PlacementFragment(
        placement_fragment_id="pf-0",
        tensor_id=tensor.tensor_id,
        global_offset=(0,),
        local_shape=(8,),
        nbytes=8,
        rank=ParallelRank(),
    )
    part = WeightPlacementPart(
        resource_id="qwen-test",
        revision="rev-1",
        weight_generation=1,
        placement_set_id="ps-1",
        topology_id=topology.topology_id,
        participant_id="src-0",
        rank=ParallelRank(),
        tensors=(tensor,),
        fragments=(fragment,),
    )
    placement = WeightPlacementManifest(
        resource_id="qwen-test",
        revision="rev-1",
        weight_generation=1,
        placement_set_id="ps-1",
        topology=topology,
        parts=(part,),
    )
    binding = WeightRuntimeBindingManifest(
        resource_id=placement.resource_id,
        revision=placement.revision,
        lease_id="lease-0",
        instance_id="inst-0",
        participant_id="src-0",
        placement_id=placement.placement_id,
        placement_digest=placement.digest,
        generation=1,
        fragments=(
            RuntimeBindingFragment(
                placement_fragment_id=fragment.placement_fragment_id,
                fragment_id="rf-0",
                address=address,
                nbytes=8,
                worker_id="worker-0",
                endpoint="127.0.0.1:12345",
                device="cpu",
                itemsize=1,
                local_shape=(8,),
                strides_bytes=(1,),
                storage_address=address,
                storage_nbytes=8,
                storage_offset_bytes=0,
                owner=owner,
            ),
        ),
    )
    return placement, binding


def _make_rs_weight_store(rs_store_module):
    rs_store = rs_store_module.MooncakeDistributedStore()
    weight_store = WeightStore(
        rs_store,
        config_factory=lambda group_ids, record_type: rs_store_module.ReplicateConfig(),
    )
    return rs_store, weight_store


def _seed_committed_plan(rs_store, plan):
    """Populate payloads, commit decision, and manifest via Store-RS put()."""
    receipts: list[UploadReceipt] = []
    for operation in plan.operations:
        assert rs_store.put(operation.target.object_key, b"01234567") == 0
        receipts.append(
            UploadReceipt(
                fragment_id=operation.target.fragment_id,
                object_key=operation.target.object_key,
                worker_id=operation.source_snapshot.worker_id,
            )
        )
    decision_bytes = _decision_payload(plan, "commit")
    assert rs_store.put(plan.control_key, decision_bytes) == 0
    assert (
        rs_store.put(plan.manifest.manifest_key, plan.manifest.to_json().encode()) == 0
    )
    return tuple(receipts)


def test_store_rs_is_exist_returns_exact_int_for_present_missing_and_failures(
    rs_store_module,
) -> None:
    rs_store = rs_store_module.MooncakeDistributedStore()
    backend = StoreBackend(rs_store)

    missing = rs_store.is_exist("absent")
    assert type(missing) is int
    assert missing == 0
    assert backend.is_exist("absent") == 0

    assert rs_store.put("present", b"value") == 0
    present = rs_store.is_exist("present")
    assert type(present) is int
    assert present == 1
    assert backend.is_exist("present") == 1

    # Soft backend failure from native layer (e.g. -3 metadata / -4 transport timeout)
    rs_store._native.is_exist_override = lambda key, *, tenant=None: -4
    timeout_status = rs_store.is_exist("present")
    assert type(timeout_status) is int
    assert timeout_status == -4
    assert backend.is_exist("present") == -4

    # Raised backend exception preserves cache soft-fail contract without looking like missing (0)
    def raise_timeout(key: str, *, tenant: str | None = None):
        raise TimeoutError("metadata backend timed out")

    rs_store._native.is_exist_override = raise_timeout
    exc_status = rs_store.is_exist("present")
    assert type(exc_status) is int
    assert exc_status == -1
    assert backend.is_exist("present") == -1

    # Legacy bool-returning native implementation: True -> 1; False rechecks via
    # batch_is_exist with the same tenant so legacy dummy errors/empty replies
    # are never misclassified as missing (0).
    seen_batch_calls: list[tuple[list[str], str | None]] = []

    def tracking_batch(keys: list[str], *, tenant: str | None = None):
        seen_batch_calls.append((list(keys), tenant))
        return [1 if key in rs_store._native.objects else 0 for key in keys]

    rs_store._native.is_exist_override = lambda key, *, tenant=None: key == "present"
    rs_store._native.batch_is_exist_override = tracking_batch
    bool_hit = rs_store.is_exist("present", tenant="tenant-a")
    bool_miss = rs_store.is_exist("absent", tenant="tenant-a")
    assert type(bool_hit) is int and bool_hit == 1
    assert type(bool_miss) is int and bool_miss == 0
    assert seen_batch_calls == [(["absent"], "tenant-a")]

    # Legacy False backed by daemon [-1] or empty [] must surface negative status, not 0.
    rs_store._native.is_exist_override = lambda key, *, tenant=None: False
    rs_store._native.batch_is_exist_override = lambda keys, *, tenant=None: [-1]
    legacy_err = rs_store.is_exist("present", tenant="tenant-a")
    assert type(legacy_err) is int and legacy_err == -1
    assert backend.is_exist("present") == -1

    rs_store._native.batch_is_exist_override = lambda keys, *, tenant=None: []
    legacy_empty = rs_store.is_exist("present")
    assert type(legacy_empty) is int and legacy_empty == -1
    assert backend.is_exist("present") == -1

    # Invalid native responses (out-of-range int 2 or non-int None) degrade to -1
    # for cache callers and fail closed in Reshard WeightStore.
    rs_store._native.batch_is_exist_override = None
    for invalid_value in (2, None, "yes"):
        rs_store._native.is_exist_override = (
            lambda key, *, tenant=None, v=invalid_value: v
        )
        invalid_status = rs_store.is_exist("present")
        assert type(invalid_status) is int and invalid_status == -1
        assert backend.is_exist("present") == -1


def test_store_rs_batch_is_exist_validates_empty_and_malformed_replies(
    rs_store_module,
) -> None:
    rs_store = rs_store_module.MooncakeDistributedStore()
    backend = StoreBackend(rs_store)

    # Zero keys returns empty list cleanly.
    assert rs_store.batch_is_exist([]) == []
    assert backend.batch_is_exist([]) == ()

    # Malformed native batch replies for 2 keys fall back to [-1, -1].
    for malformed in ([], [1], [2, 0], [True, False], None):
        rs_store._native.batch_is_exist_override = (
            lambda keys, *, tenant=None, reply=malformed: reply
        )
        statuses = rs_store.batch_is_exist(["k1", "k2"])
        assert statuses == [-1, -1]
        assert all(type(item) is int for item in statuses)
        assert backend.batch_is_exist(["k1", "k2"]) == (-1, -1)


def test_weight_store_real_entrypoints_succeed_with_store_rs_facade(
    rs_store_module,
) -> None:
    rs_store, weight_store = _make_rs_weight_store(rs_store_module)
    placement, binding = _make_single_tensor_inputs()
    plan = weight_store.plan_upload(placement, (binding,))

    # Absent payloads/control/manifest: commit_upload fails with missing payload,
    # not an invalid-status error from bool return.
    receipts = tuple(
        UploadReceipt(
            fragment_id=op.target.fragment_id,
            object_key=op.target.object_key,
            worker_id=op.source_snapshot.worker_id,
        )
        for op in plan.operations
    )
    with pytest.raises(WeightStoreError, match="payload is not complete"):
        weight_store.commit_upload(plan, receipts)

    # Seed committed plan via Store-RS put() and verify real WeightStore entrypoints
    # accept Store-RS is_exist/batch_is_exist exact int statuses.
    receipts = _seed_committed_plan(rs_store, plan)
    manifest = weight_store.commit_upload(plan, receipts)
    weight_store.finalize_upload_transaction(plan)

    assert manifest == plan.manifest
    assert type(rs_store.is_exist(manifest.manifest_key)) is int
    assert rs_store.is_exist(manifest.manifest_key) == 1
    assert type(rs_store.is_exist(plan.control_key)) is int
    assert rs_store.is_exist(plan.control_key) == 1


@pytest.mark.parametrize(
    "failure_mode",
    ["negative_soft_miss", "timeout_exception"],
)
def test_weight_store_distinguishes_store_rs_is_exist_failure_from_missing(
    rs_store_module,
    failure_mode: str,
) -> None:
    rs_store, weight_store = _make_rs_weight_store(rs_store_module)
    placement, binding = _make_single_tensor_inputs()
    plan = weight_store.plan_upload(placement, (binding,))
    receipts = _seed_committed_plan(rs_store, plan)

    def fail_control_or_manifest(key: str, *, tenant: str | None = None):
        if key in (plan.control_key, plan.manifest.manifest_key):
            if failure_mode == "negative_soft_miss":
                return -3
            raise RuntimeError("metadata backend timeout")
        return 1 if key in rs_store._native.objects else 0

    rs_store._native.is_exist_override = fail_control_or_manifest

    # Failure on control_key during abort must fail closed rather than treating the
    # commit decision as missing and deleting committed payloads.
    with pytest.raises(WeightStoreError, match="existence check failed"):
        weight_store.abort_upload(plan, receipts)

    with pytest.raises(WeightStoreError, match="existence check failed"):
        weight_store.finalize_upload_transaction(plan)

    assert all(
        operation.target.object_key in rs_store._native.objects
        for operation in plan.operations
    )
    assert plan.manifest.manifest_key in rs_store._native.objects

    # Failure on batch_is_exist during commit_upload also fails closed and is
    # distinguishable from missing.
    def fail_batch(keys: list[str], *, tenant: str | None = None):
        if failure_mode == "negative_soft_miss":
            return [-4 for _ in keys]
        raise TimeoutError("batch_is_exist timed out")

    rs_store._native.is_exist_override = None
    rs_store._native.batch_is_exist_override = fail_batch
    with pytest.raises(WeightStoreError, match="payload existence check failed"):
        weight_store.commit_upload(plan, receipts)


def test_weight_store_fallback_to_single_is_exist_distinguishes_missing_and_failure(
    rs_store_module,
) -> None:
    rs_store, weight_store = _make_rs_weight_store(rs_store_module)
    # Force PayloadStoreOperations.require_complete_payloads to fall back to is_exist.
    rs_store.batch_is_exist = None  # type: ignore[assignment]

    with pytest.raises(WeightStoreError, match="payload is not complete: missing-key"):
        weight_store._payloads.require_complete_payloads(["missing-key"])

    assert rs_store.put("present-key", b"data") == 0
    weight_store._payloads.require_complete_payloads(["present-key"])

    def fail_exist(key: str, *, tenant: str | None = None):
        raise RuntimeError("route authority unavailable")

    rs_store._native.is_exist_override = fail_exist
    with pytest.raises(
        WeightStoreError, match="payload existence check failed for present-key: -1"
    ):
        weight_store._payloads.require_complete_payloads(["present-key"])


def test_store_rs_facade_after_close_returns_negative_status_not_missing(
    rs_store_module,
) -> None:
    rs_store = rs_store_module.MooncakeDistributedStore()

    class _ClosedWorker:
        def call(self, name: str, *args, **kwargs):
            raise RuntimeError("store is closed")

    rs_store._worker = _ClosedWorker()  # type: ignore[assignment]

    status = rs_store.is_exist("alpha")
    assert type(status) is int
    assert status == -1
    assert rs_store.batch_is_exist(["alpha", "beta"]) == [-1, -1]
