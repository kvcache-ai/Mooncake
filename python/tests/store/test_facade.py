from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest


PYTHON_SOURCE = Path(__file__).resolve().parents[2]


def _run_python(
    tmp_path: Path, source: str, backend: str | None
) -> subprocess.CompletedProcess:
    environment = os.environ.copy()
    environment.pop("MOONCAKE_STORE_BACKEND", None)
    environment.pop("PYTHONPATH", None)
    environment["PYTHONPATH"] = str(PYTHON_SOURCE)
    if backend is not None:
        environment["MOONCAKE_STORE_BACKEND"] = backend
    result = subprocess.run(
        [sys.executable, "-c", source],
        cwd=tmp_path,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result


_CENTRALIZED_PUBLIC_NAMES = {
    "NOF_ENABLED",
    "RangedReadSnapshot",
    "KeyProber",
    "ObjectDataType",
    "KVCacheKind",
    "SoftPinAction",
    "ReplicateConfig",
    "ExistOptions",
    "PieceTarget",
    "PutItem",
    "PhysicalPlacement",
    "ReplicaStatus",
    "MemoryDescriptor",
    "DiskDescriptor",
    "ReplicaDescriptor",
    "Descriptor",
    "TaskType",
    "TaskStatus",
    "QueryTaskResponse",
    "JobType",
    "JobStatus",
    "QueryJobResponse",
    "ListTasksResponse",
    "ListDrainJobsResponse",
    "BufferHandle",
    "BufferLeaseView",
    "BufferLease",
    "BufferPool",
    "RegisteredBufferPool",
    "RegisteredBufferLease",
    "RegisteredBufferLeaseView",
    "MooncakeHostMemAllocator",
    "MooncakeDistributedNoFRegister",
    "MooncakeDistributedStore",
    "EngramStore",
    "bind_to_numa_node",
    "get_alloc_func_addr",
    "get_free_func_addr",
    "UNKNOWN",
    "KVCACHE",
    "TENSOR",
    "WEIGHT",
    "SAMPLE",
    "ACTIVATION",
    "GRADIENT",
    "OPTIMIZER_STATE",
    "METADATA",
    "GENERAL",
    "UNDEFINED",
    "INITIALIZED",
    "PROCESSING",
    "COMPLETE",
    "REMOVED",
    "FAILED",
    "REPLICA_COPY",
    "REPLICA_MOVE",
    "PENDING",
    "SUCCESS",
    "CANCELED",
}


@pytest.mark.parametrize(
    "backend", [None, "centralized"], ids=["default", "explicit-centralized"]
)
def test_centralized_keeps_the_native_public_api(
    tmp_path: Path, backend: str | None
) -> None:
    _run_python(
        tmp_path,
        f"""
import importlib
import sys
import types

native = types.ModuleType("mooncake._store")
expected = {sorted(_CENTRALIZED_PUBLIC_NAMES)!r}
for name in expected:
    setattr(native, name, object())
native.RegisteredBufferPool = native.BufferPool
sys.modules[native.__name__] = native

store = importlib.import_module("mooncake.store")
assert store._BACKEND == "centralized"
assert "mooncake._store_rs" not in sys.modules
assert "mooncake._store_p2p" not in sys.modules
assert set(expected) == set(store.__all__)
assert all(
    getattr(store, name) is getattr(native, name)
    for name in expected
    if name != "EngramStore"
)
from mooncake.engram import EngramStore
assert store.EngramStore is EngramStore
assert not hasattr(store, "EngramStoreConfig")

import mooncake
from mooncake.buffer_pool import BufferPool, RegisteredBufferPool
assert mooncake.BufferPool is store.BufferPool
assert BufferPool is store.BufferPool
assert RegisteredBufferPool is store.RegisteredBufferPool
assert store.RegisteredBufferPool is store.BufferPool
assert "_serialize_tensor" not in store.__all__
""",
        backend=backend,
    )


@pytest.mark.parametrize(
    "backend", [None, "centralized"], ids=["default", "explicit-centralized"]
)
def test_centralized_forwards_internal_helpers_without_public_exports(
    tmp_path: Path, backend: str | None
) -> None:
    _run_python(
        tmp_path,
        """
import importlib
import sys
import types

native = types.ModuleType("mooncake._store")
helpers = {
    "_serialize_tensor": lambda value: ("serialized", value),
    "_tensor_metadata_size": lambda: 304,
    "_deserialize_tensor": lambda value: ("deserialized", value),
}
for name, value in helpers.items():
    setattr(native, name, value)
sys.modules[native.__name__] = native

store = importlib.import_module("mooncake.store")
for name, value in helpers.items():
    assert getattr(store, name) is value
assert not set(helpers) & set(store.__all__)
assert store._serialize_tensor("tensor") == ("serialized", "tensor")
assert store._tensor_metadata_size() == 304
assert store._deserialize_tensor("payload") == ("deserialized", "payload")
""",
        backend=backend,
    )


@pytest.mark.parametrize("backend", ["", "store-rs", "cpp", "CPP"])
def test_invalid_backend_fails_when_facade_is_imported(
    tmp_path: Path, backend: str
) -> None:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(PYTHON_SOURCE)
    environment["MOONCAKE_STORE_BACKEND"] = backend
    result = subprocess.run(
        [sys.executable, "-c", "import mooncake.store"],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "must be exactly 'centralized', 'p2p', or 'rs'" in result.stderr


def test_centralized_selection_requires_the_native_extension(
    tmp_path: Path,
) -> None:
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment["PYTHONPATH"] = str(PYTHON_SOURCE)
    environment["MOONCAKE_STORE_BACKEND"] = "centralized"
    result = subprocess.run(
        [sys.executable, "-c", "import mooncake.store"],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "requires a Mooncake wheel built with WITH_STORE=ON" in result.stderr


def test_p2p_setup_adapts_nested_config_and_keeps_the_native_api(
    tmp_path: Path,
) -> None:
    _run_python(
        tmp_path,
        """
import json
import sys
import types


class NativeStore:
    def setup_p2p_real_client(self, config):
        self.received = config
        return -1


native = types.ModuleType("mooncake._store_p2p")
native.MooncakeDistributedStore = NativeStore
native.P2PRouteDescriptor = object()
sys.modules[native.__name__] = native

import mooncake.store as facade
from mooncake.store import MooncakeDistributedStore
from mooncake.store.p2p.store import MooncakeDistributedStore as P2PStore

assert facade._BACKEND == "p2p"
assert MooncakeDistributedStore is P2PStore
assert not hasattr(MooncakeDistributedStore, "init_all")
assert "Descriptor" not in facade.__all__
assert not hasattr(facade, "Descriptor")
assert facade.P2PRouteDescriptor is native.P2PRouteDescriptor
assert "mooncake._store" not in sys.modules
assert "mooncake._store_rs" not in sys.modules
store = MooncakeDistributedStore()
assert isinstance(store, NativeStore)
tier = {"tiers": [{"type": "DRAM", "capacity": "64MB"}]}
config = {"tiered_backend_config": tier, "local_hostname": "localhost"}
assert store.setup(config) == -1
assert store.received == {
    "tiered_backend_config": json.dumps(tier),
    "local_hostname": "localhost",
}
assert config["tiered_backend_config"] is tier
assert store.setup_p2p_real_client({"local_hostname": "direct"}) == -1
assert store.received == {"local_hostname": "direct"}
""",
        backend="p2p",
    )


def test_p2p_selection_without_private_extension_has_a_feature_error(
    tmp_path: Path,
) -> None:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(PYTHON_SOURCE)
    environment["MOONCAKE_STORE_BACKEND"] = "p2p"
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys

sys.modules["mooncake._store_p2p"] = None
import mooncake.store
""",
        ],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0, result.stdout
    assert (
        "MOONCAKE_STORE_BACKEND='p2p' requires mooncake._store_p2p "
        "from a Mooncake wheel built with WITH_STORE_P2P=ON."
    ) in result.stderr, result.stderr


def test_rs_selection_uses_private_native_and_rejects_centralized_only_apis(
    tmp_path: Path,
) -> None:
    _run_python(
        tmp_path,
        """
import importlib
import sys
import types

native = types.ModuleType("mooncake._store_rs")
native.MooncakeDistributedStore = type("RsStore", (), {})
native.MooncakeHostMemAllocator = type("RsAllocator", (), {})
native.BufferPool = type("RsBufferPool", (), {})
native.ReplicateConfig = type("RsReplicateConfig", (), {})
native.ParallelAxis = type("ParallelAxis", (), {})
native.TensorParallelism = type("TensorParallelism", (), {})
native.ReadTarget = type("ReadTarget", (), {})
native.init_tracing = lambda *args: None
native.metrics_text = lambda: ""
native.start_metrics_server = lambda *args: "127.0.0.1:1"
native.stop_metrics_server = lambda: None
native.metrics_server_address = lambda: None
for name, value in {
    "AXIS_DP": 1, "AXIS_TP": 2, "AXIS_EP": 3, "AXIS_PP": 4,
    "READ_MODE_AS_STORED": 1, "READ_MODE_SHARD": 2, "READ_MODE_FULL": 3,
}.items():
    setattr(native, name, lambda value=value: value)
sys.modules[native.__name__] = native

store = importlib.import_module("mooncake.store")
implementation = importlib.import_module("mooncake.store.rs.store")
assert store._BACKEND == "rs"
assert store.MooncakeDistributedStore is implementation.MooncakeDistributedStore
assert store.ReplicateConfig is implementation.ReplicateConfig
assert store.BufferPool is implementation.BufferPool
assert store.RegisteredBufferPool is store.BufferPool
import mooncake
from mooncake.buffer_pool import BufferPool, RegisteredBufferPool
assert mooncake.BufferPool is store.BufferPool
assert BufferPool is store.BufferPool
assert RegisteredBufferPool is store.BufferPool
try:
    store.EngramStore
except AttributeError as error:
    assert "centralized Store API" in str(error)
else:
    raise AssertionError("Store-RS must mark centralized-only APIs unavailable")
for name in (
    "_serialize_tensor",
    "_tensor_metadata_size",
    "_deserialize_tensor",
    "PieceTarget",
    "PutItem",
    "PhysicalPlacement",
):
    try:
        getattr(store, name)
    except AttributeError as error:
        assert "centralized Store API" in str(error)
    else:
        raise AssertionError(f"Store-RS must reject centralized-only Store API {name}")
""",
        backend="rs",
    )


def test_rs_selection_without_private_extension_has_a_feature_error(
    tmp_path: Path,
) -> None:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(PYTHON_SOURCE)
    environment["MOONCAKE_STORE_BACKEND"] = "rs"
    result = subprocess.run(
        [sys.executable, "-c", "import mooncake.store"],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "requires a Mooncake wheel built with WITH_STORE_RS=ON" in result.stderr


@pytest.mark.parametrize("backend", ["centralized", "rs", "p2p"])
def test_importing_mooncake_does_not_load_a_store_backend(
    tmp_path: Path, backend: str
) -> None:
    _run_python(
        tmp_path,
        """
import sys
import types

sys.modules["mooncake.engine"] = types.ModuleType("mooncake.engine")
import mooncake.engine
assert "mooncake.store" not in sys.modules
assert "mooncake._store" not in sys.modules
assert "mooncake._store_rs" not in sys.modules
assert "mooncake._store_p2p" not in sys.modules
""",
        backend=backend,
    )
