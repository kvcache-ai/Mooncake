from __future__ import annotations

import importlib
import sys
import threading
import types

import pytest


@pytest.mark.parametrize("statuses, code", [([0, 0], 0), ([0, -1], -1)])
def test_batch_put_from_status_comparisons(store_module, statuses, code):
    store = object.__new__(store_module.MooncakeDistributedStore)
    store._invoke = lambda *args, **kwargs: statuses

    result = store.batch_put_from([("a", 10, 3), ("b", 20, 4)])

    assert result == statuses
    assert result != [1, 1]
    assert result == code
    assert not (result != code)
    assert not (code != result)
    assert (result != 0) == (code != 0)


def test_snapshot_backend_keeps_strict_io_and_per_key_groups(store_module):
    from mooncake.store.rs.weight.backend import StoreBackend, _SnapshotWriteConfig
    from mooncake.reshard.weight.store import WeightStoreError

    calls = []

    class Raw:
        def _invoke(self, name, *args, **kwargs):
            calls.append((name, args, kwargs))
            if name == "get":
                raise RuntimeError("transport failed")
            if name == "is_exist":
                return True
            return [0, 0]

        def get(self, key):
            pytest.fail("snapshot reads must not use the cache soft-failure wrapper")

    backend = StoreBackend(Raw())
    config = _SnapshotWriteConfig(
        group_ids=["group-a", "group-b"],
        with_hard_pin=True,
        data_type="weight",
        replica_num=2,
    )
    assert backend.batch_put_from(["a", "b"], [10, 20], [3, 4], config) == (0, 0)
    name, args, kwargs = calls[-1]
    assert name == "_snapshot_batch_put_from"
    assert args == ([("a", 10, 3), ("b", 20, 4)],)
    assert kwargs["group_ids"] == ["group-a", "group-b"]
    assert kwargs["replica_count"] == 2
    assert kwargs["data_type"] == "weight"
    assert backend.is_exist("a") == 1
    with pytest.raises(WeightStoreError, match="transport failed"):
        backend.get("a")


def test_snapshot_backend_requires_hard_pin(store_module):
    from mooncake.store.rs.weight.backend import StoreBackend
    from mooncake.reshard.weight.store import WeightStoreError

    class Raw:
        def _invoke(self, *args, **kwargs):
            pytest.fail("unprotected snapshot writes must not reach native I/O")

    with pytest.raises(WeightStoreError, match="hard-pinned"):
        StoreBackend(Raw()).put("manifest", b"payload", store_module.ReplicateConfig())


def test_rs_client_snapshot_entry_uses_rs_executor(store_module, monkeypatch):
    from mooncake.store.rs.weight import WeightStore

    seen = []
    expected = object()

    def begin(self, snapshot, adapter):
        seen.append((self.store._raw, snapshot, adapter))
        return expected

    monkeypatch.setattr(WeightStore, "begin_weight_snapshot", begin)
    raw = store_module.MooncakeDistributedStore()
    snapshot, adapter = object(), object()
    assert raw.begin_weight_snapshot(snapshot, adapter) is expected
    assert seen == [(raw, snapshot, adapter)]


@pytest.fixture
def store_module(monkeypatch: pytest.MonkeyPatch):
    import mooncake

    monkeypatch.setenv("MOONCAKE_STORE_BACKEND", "rs")
    for name in list(sys.modules):
        if name == "mooncake.store" or name.startswith("mooncake.store."):
            monkeypatch.delitem(sys.modules, name)
    monkeypatch.delitem(sys.modules, "mooncake._store_rs", raising=False)
    monkeypatch.delattr(mooncake, "store", raising=False)

    native = types.ModuleType("mooncake._store_rs")
    native.MooncakeDistributedStore = type("NativeStore", (), {})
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

    monkeypatch.setitem(sys.modules, native.__name__, native)
    return importlib.import_module("mooncake.store.rs.store")


@pytest.mark.parametrize("madv_hugepage", [None, False, True])
def test_host_allocator_passes_thp_option(
    store_module, monkeypatch: pytest.MonkeyPatch, madv_hugepage
) -> None:
    calls = []
    monkeypatch.setattr(
        store_module._native,
        "MooncakeHostMemAllocator",
        lambda **kwargs: calls.append(kwargs),
    )

    store_module.MooncakeHostMemAllocator(False, "2MB", madv_hugepage=madv_hugepage)

    assert calls == [
        {
            "use_hugepage": False,
            "hugepage_size": 2 * 1024 * 1024,
            "madv_hugepage": madv_hugepage,
        }
    ]


@pytest.mark.parametrize("hugepage_size", ["512MB", " 512m ", "536870912", 536870912])
def test_host_allocator_passes_512_mib_hugetlb_size(
    store_module, monkeypatch: pytest.MonkeyPatch, hugepage_size
) -> None:
    calls = []
    monkeypatch.setattr(
        store_module._native,
        "MooncakeHostMemAllocator",
        lambda **kwargs: calls.append(kwargs),
    )

    store_module.MooncakeHostMemAllocator(True, hugepage_size)

    assert calls[0]["hugepage_size"] == 512 * 1024 * 1024


def test_setup_preserves_explicit_thp_disable(store_module, monkeypatch) -> None:
    monkeypatch.setenv("MC_STORE_MADV_HUGEPAGE", "1")
    store = store_module.MooncakeDistributedStore()
    calls = []
    store._invoke = lambda name, *args, **kwargs: calls.append((name, kwargs))

    store.setup("127.0.0.1", "http://metadata", 4096, 4096, madv_hugepage=False)
    store.setup(
        {
            "local_hostname": "127.0.0.1",
            "metadata_url": "redis://localhost:6379/0",
            "madv_hugepage": "off",
        }
    )

    assert len(calls) == 2
    for name, kwargs in calls:
        assert name == "setup"
        assert kwargs["madv_hugepage"] is False


def test_rs_source_module_exports_native_buffer_pool(store_module) -> None:
    assert store_module.BufferPool is not None
    assert store_module.RegisteredBufferPool is store_module.BufferPool


def test_removed_parallelism_helpers_are_not_exported(store_module):
    public = importlib.import_module("mooncake.store")
    for name in (
        "ParallelAxis",
        "TensorParallelism",
        "ReadTarget",
        "AXIS_DP",
        "AXIS_TP",
        "AXIS_EP",
        "AXIS_PP",
        "READ_MODE_AS_STORED",
        "READ_MODE_SHARD",
        "READ_MODE_FULL",
    ):
        assert not hasattr(public, name), name
        assert not hasattr(store_module, name), name


@pytest.mark.parametrize(
    "name",
    [
        "put_tensor_with_parallelism",
        "upsert_tensor_with_parallelism",
        "get_tensor_with_parallelism",
        "get_tensor_with_parallelism_into",
        "put_tensor_with_parallelism_from",
        "upsert_tensor_with_parallelism_from",
        "batch_put_tensor_with_parallelism",
        "batch_upsert_tensor_with_parallelism",
        "batch_put_tensor_with_parallelism_from",
        "batch_upsert_tensor_with_parallelism_from",
        "batch_get_tensor_with_parallelism",
        "batch_get_tensor_with_parallelism_into",
    ],
)
def test_removed_parallelism_methods_do_not_dispatch_to_stale_native(
    store_module, monkeypatch, name
):
    def stale_method(*args, **kwargs):
        pytest.fail("removed parallelism methods must not reach a stale native wheel")

    monkeypatch.setattr(
        store_module._native.MooncakeDistributedStore, name, stale_method, raising=False
    )
    store = store_module.MooncakeDistributedStore()
    assert not hasattr(store, name)
    with pytest.raises(AttributeError):
        getattr(store, name)


@pytest.mark.parametrize("use_worker", [False, True])
def test_getattr_forwards_only_native_methods(store_module, monkeypatch, use_worker):
    native = store_module._native.MooncakeDistributedStore

    def native_only(self, value, *, scale):
        return value * scale, threading.get_ident()

    monkeypatch.setattr(native, "native_only", native_only, raising=False)
    monkeypatch.setattr(native, "close", lambda self: None, raising=False)
    store = store_module.MooncakeDistributedStore()
    worker = store_module._NativeStoreWorker() if use_worker else None
    store._worker = worker
    try:
        assert not hasattr(store, "missing_native_method")
        with pytest.raises(AttributeError, match="missing_native_method"):
            store.missing_native_method
        assert hasattr(store, "native_only")
        result, thread_id = store.native_only(7, scale=3)
        assert result == 21
        assert thread_id == (worker._thread.ident if worker else threading.get_ident())
    finally:
        if worker:
            worker.close()


def test_put_batch_delegates_to_batch_put(store_module) -> None:
    store = object.__new__(store_module.MooncakeDistributedStore)
    calls: list[tuple[str, tuple, dict]] = []

    def fake_invoke(name, *args, **kwargs):
        calls.append((name, args, kwargs))
        return [0]

    store._invoke = fake_invoke  # type: ignore[attr-defined]
    store._track_keys = lambda keys, tenant=None: None  # type: ignore[attr-defined]

    result = store.put_batch(["alpha"], [b"one"], tenant="tenant-a")

    assert result == [0]
    assert len(calls) == 1
    assert calls[0][0] == "batch_put"


def test_get_batch_delegates_to_batch_get(store_module) -> None:
    store = object.__new__(store_module.MooncakeDistributedStore)
    calls: list[tuple[str, tuple, dict]] = []

    def fake_invoke(name, *args, **kwargs):
        calls.append((name, args, kwargs))
        return [b"one", b"two"]

    store._invoke = fake_invoke  # type: ignore[attr-defined]

    result = store.get_batch(["alpha", "beta"], tenant="tenant-a")

    assert result == [b"one", b"two"]
    assert len(calls) == 1
    assert calls[0][0] == "batch_get"


@pytest.mark.parametrize(
    ("method", "pointers", "sizes"),
    [
        ("batch_put_from", [64], [12]),
        ("batch_put_from_multi_buffers", [[64, 96]], [[4, 8]]),
    ],
)
def test_raw_batch_put_accepts_positional_config(store_module, method, pointers, sizes):
    store = object.__new__(store_module.MooncakeDistributedStore)
    calls = []

    def record(name, *args, **kwargs):
        calls.append((name, args, kwargs))
        return [0]

    store._invoke = record
    put = getattr(store, method)
    config = store_module.ReplicateConfig(replica_num=2, preferred_segment="rack-a")
    assert put(["key"], pointers, sizes, config, tenant="a") == [0]
    assert put(["key"], pointers, sizes, config=config, tenant="a") == [0]
    assert calls[0] == calls[1]
    assert calls[0][2]["tenant"] == "a"
    assert calls[0][2]["replica_count"] == 2
    assert calls[0][2]["preferred_segments"] == ["rack-a"]
    with pytest.raises(TypeError, match="multiple values"):
        put(["key"], pointers, sizes, config, config=None)


def _record_setup(store_module):
    store = object.__new__(store_module.MooncakeDistributedStore)
    calls = []

    def record(name, *args, **kwargs):
        calls.append((name, args, kwargs))
        return 0

    store._invoke = record
    return store, calls


_UPSTREAM_SETUP_CONFIG = {
    "local_hostname": "node-a",
    "metadata_server": "P2PHANDSHAKE",
    "master_server_addr": "redis://127.0.0.1:6379/0",
}


def test_setup_config_accepts_upstream_tenant_id(store_module, monkeypatch) -> None:
    monkeypatch.delenv("MC_STORE_RS_TENANT", raising=False)
    store, calls = _record_setup(store_module)

    assert store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant_id": "tenant-a"}) == 0

    assert calls[0][0] == "setup"
    assert calls[0][2]["tenant"] == "tenant-a"


def test_setup_config_tenant_id_overrides_env_default(
    store_module, monkeypatch
) -> None:
    monkeypatch.setenv("MC_STORE_RS_TENANT", "tenant-from-env")
    store, calls = _record_setup(store_module)

    store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant_id": "tenant-a"})

    assert calls[0][2]["tenant"] == "tenant-a"


def test_setup_config_default_tenant_id_keeps_env_default(
    store_module, monkeypatch
) -> None:
    # MooncakeConfig reports tenant_id="default" when no tenant is configured,
    # and mc_store_rest_server always passes it on.
    monkeypatch.setenv("MC_STORE_RS_TENANT", "tenant-from-env")
    store, calls = _record_setup(store_module)

    store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant_id": "default"})
    assert calls[-1][2]["tenant"] == "tenant-from-env"

    monkeypatch.delenv("MC_STORE_RS_TENANT")
    store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant_id": "default"})
    assert calls[-1][2]["tenant"] == "default"


def test_setup_config_rejects_conflicting_tenant_and_tenant_id(
    store_module, monkeypatch
) -> None:
    monkeypatch.delenv("MC_STORE_RS_TENANT", raising=False)
    store, calls = _record_setup(store_module)

    store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant": "same", "tenant_id": "same"})
    assert calls[0][2]["tenant"] == "same"

    with pytest.raises(ValueError, match="tenant_id"):
        store.setup({**_UPSTREAM_SETUP_CONFIG, "tenant": "a", "tenant_id": "b"})
    assert len(calls) == 1
