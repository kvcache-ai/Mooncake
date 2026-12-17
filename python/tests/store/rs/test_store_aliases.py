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
