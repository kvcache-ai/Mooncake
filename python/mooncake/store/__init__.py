"""Select one native Mooncake Store implementation for this process."""

from __future__ import annotations

import importlib
import os
from types import ModuleType

_CPP_EXPORTS = frozenset(
    {
        "RangedReadSnapshot",
        "ObjectDataType",
        "SoftPinAction",
        "ReplicateConfig",
        "ExistOptions",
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
)

_CPP_INTERNAL_EXPORTS = frozenset(
    {
        "_serialize_tensor",
        "_tensor_metadata_size",
        "_deserialize_tensor",
    }
)

_P2P_EXPORTS = frozenset(
    {
        "Descriptor",
        "BufferHandle",
        "MooncakeHostMemAllocator",
        "MooncakeDistributedStore",
        "bind_to_numa_node",
        "P2PClientSelectionStrategy",
        "P2PReadRouteConfig",
        "TransferDirectionMode",
        "P2PWriteRouteConfig",
        "P2PRouteDescriptor",
    }
)

_RS_EXPORTS = frozenset(
    {
        "MooncakeDistributedStore",
        "MooncakeHostMemAllocator",
        "BufferPool",
        "RegisteredBufferPool",
        "ReplicateConfig",
        "init_tracing",
        "metrics_server_address",
        "metrics_text",
        "start_metrics_server",
        "stop_metrics_server",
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
    }
)

# TODO(v6 S2-08): Prefer "centralized" for the central C++ Store and keep
# "cpp" as a compatibility alias for existing callers.
_BACKEND = os.environ.get("MOONCAKE_STORE_BACKEND", "cpp")
if _BACKEND == "cpp":
    try:
        _IMPLEMENTATION: ModuleType = importlib.import_module("mooncake._store")
    except ModuleNotFoundError as exc:
        if exc.name != "mooncake._store":
            raise
        raise ImportError(
            "MOONCAKE_STORE_BACKEND='cpp' requires a Mooncake wheel built with "
            "WITH_STORE=ON"
        ) from exc
    _EXPORTS = _CPP_EXPORTS
elif _BACKEND == "p2p":
    try:
        _IMPLEMENTATION = importlib.import_module("mooncake.store.p2p.store")
    except ModuleNotFoundError as exc:
        if exc.name != "mooncake._store_p2p":
            raise
        raise ImportError(
            "MOONCAKE_STORE_BACKEND='p2p' requires mooncake._store_p2p "
            "from a Mooncake wheel built with WITH_STORE_P2P=ON."
        ) from exc
    _EXPORTS = _P2P_EXPORTS
elif _BACKEND == "rs":
    try:
        _IMPLEMENTATION = importlib.import_module("mooncake.store.rs.store")
    except ModuleNotFoundError as exc:
        if exc.name != "mooncake._store_rs":
            raise
        raise ImportError(
            "MOONCAKE_STORE_BACKEND='rs' requires a Mooncake wheel built with "
            "WITH_STORE_RS=ON"
        ) from exc
    _EXPORTS = _RS_EXPORTS
else:
    raise ValueError(
        "MOONCAKE_STORE_BACKEND must be exactly 'cpp', 'p2p', or 'rs'; "
        f"got {_BACKEND!r}"
    )

__all__ = sorted(_EXPORTS)


def __getattr__(name: str):
    if name == "EngramStore" and _BACKEND == "cpp":
        from mooncake.engram import EngramStore

        return EngramStore
    if name in _EXPORTS:
        return getattr(_IMPLEMENTATION, name)
    if _BACKEND == "cpp" and name in _CPP_INTERNAL_EXPORTS:
        return getattr(_IMPLEMENTATION, name)
    if _BACKEND == "rs" and (
        name in (_CPP_EXPORTS - _RS_EXPORTS) or name in _CPP_INTERNAL_EXPORTS
    ):
        raise AttributeError(
            f"{name} is a C++ Store API and is unavailable with "
            "MOONCAKE_STORE_BACKEND='rs'"
        )
    raise AttributeError(name)


def __dir__() -> list[str]:
    return sorted(set(globals()) | _EXPORTS)
