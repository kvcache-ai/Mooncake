"""Select one native Mooncake Store implementation for this process."""

from __future__ import annotations

import importlib
import os
from types import ModuleType

_CENTRALIZED_EXPORTS = frozenset(
    {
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
)

_CENTRALIZED_INTERNAL_EXPORTS = frozenset(
    {
        "_serialize_tensor",
        "_tensor_metadata_size",
        "_deserialize_tensor",
    }
)

_P2P_EXPORTS = frozenset(
    {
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
        "NOF_ENABLED",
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
    }
)

_BACKEND = os.environ.get("MOONCAKE_STORE_BACKEND", "centralized")
if _BACKEND == "centralized":
    try:
        _IMPLEMENTATION: ModuleType = importlib.import_module("mooncake._store")
    except ModuleNotFoundError as exc:
        if exc.name != "mooncake._store":
            raise
        raise ImportError(
            "MOONCAKE_STORE_BACKEND='centralized' requires a Mooncake wheel built with "
            "WITH_STORE=ON"
        ) from exc
    _EXPORTS = _CENTRALIZED_EXPORTS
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
        "MOONCAKE_STORE_BACKEND must be exactly 'centralized', 'p2p', or 'rs'; "
        f"got {_BACKEND!r}"
    )

_WEIGHT_EXPORTS = frozenset(
    {
        "WeightStore",
        "WeightStoreWriter",
        "StoreRegistrationLease",
        "WeightStoreError",
        "WeightSnapshotDescriptor",
        "WeightSnapshotAdapter",
        "WeightUploadPlan",
        "WeightLoadPlan",
        "UploadOperation",
        "UploadReceipt",
        "plan_weight_upload",
        "begin_weight_snapshot",
    }
)

__all__ = sorted(_EXPORTS if _BACKEND == "p2p" else _EXPORTS | _WEIGHT_EXPORTS)


def __getattr__(name: str):
    if name in _WEIGHT_EXPORTS:
        if _BACKEND == "p2p":
            raise AttributeError(
                f"{name} is unavailable with MOONCAKE_STORE_BACKEND='p2p'"
            )
        if _BACKEND == "rs" and name in {
            "WeightStore",
            "WeightStoreWriter",
            "StoreRegistrationLease",
            "begin_weight_snapshot",
        }:
            module = importlib.import_module("mooncake.store.rs.weight")
        else:
            module = importlib.import_module("mooncake.reshard.weight.store")
        return getattr(module, name)
    if name == "EngramStore" and _BACKEND == "centralized":
        from mooncake.engram import EngramStore

        return EngramStore
    if name in _EXPORTS:
        return getattr(_IMPLEMENTATION, name)
    if _BACKEND == "centralized" and name in _CENTRALIZED_INTERNAL_EXPORTS:
        return getattr(_IMPLEMENTATION, name)
    if _BACKEND == "rs" and (
        name in (_CENTRALIZED_EXPORTS - _RS_EXPORTS)
        or name in _CENTRALIZED_INTERNAL_EXPORTS
    ):
        raise AttributeError(
            f"{name} is a centralized Store API and is unavailable with "
            "MOONCAKE_STORE_BACKEND='rs'"
        )
    raise AttributeError(name)


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
