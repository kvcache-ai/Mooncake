from __future__ import annotations

import importlib
import sys
import threading
import types

import pytest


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


def test_rs_source_module_exports_native_buffer_pool(store_module) -> None:
    assert store_module.BufferPool is not None
    assert store_module.RegisteredBufferPool is store_module.BufferPool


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
        return 0

    store._invoke = fake_invoke  # type: ignore[attr-defined]
    store._track_keys = lambda keys, tenant=None: None  # type: ignore[attr-defined]

    result = store.put_batch(["alpha"], [b"one"], tenant="tenant-a")

    assert result == 0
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
