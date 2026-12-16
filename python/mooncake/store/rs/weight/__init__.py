"""Shared weight snapshot execution with an independent Store-RS backend."""

from .store import WeightStore
from mooncake.reshard.weight._store.writer import WeightStoreWriter
from mooncake.reshard.weight._store.registration import StoreRegistrationLease
from mooncake.reshard.weight._store.snapshot import (
    WeightSnapshotAdapter,
    WeightSnapshotDescriptor,
)


def begin_weight_snapshot(
    store: object,
    snapshot: WeightSnapshotDescriptor,
    adapter: WeightSnapshotAdapter,
) -> WeightStoreWriter:
    """Open a snapshot with the shared executor and the caller's RS client."""
    return WeightStore(store).begin_weight_snapshot(snapshot, adapter)


__all__ = [
    "WeightStore",
    "WeightStoreWriter",
    "StoreRegistrationLease",
    "begin_weight_snapshot",
]
