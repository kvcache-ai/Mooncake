"""Independent Store-RS snapshot execution with shared data contracts."""

from .store import WeightStore
from .writer import WeightStoreWriter
from .registration import StoreRegistrationLease
from mooncake.reshard.weight._store.snapshot import (
    WeightSnapshotAdapter,
    WeightSnapshotDescriptor,
)


def begin_weight_snapshot(
    store: object,
    snapshot: WeightSnapshotDescriptor,
    adapter: WeightSnapshotAdapter,
) -> WeightStoreWriter:
    """Open a snapshot with the RS executor and the caller's RS client."""
    return WeightStore(store).begin_weight_snapshot(snapshot, adapter)


__all__ = [
    "WeightStore",
    "WeightStoreWriter",
    "StoreRegistrationLease",
    "begin_weight_snapshot",
]
