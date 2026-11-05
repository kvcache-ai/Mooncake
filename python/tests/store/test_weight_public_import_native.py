"""Verify the public weight API against the built C++ Store extension."""

from importlib.util import find_spec

import pytest


def test_weight_types_are_available_through_public_store_facade() -> None:
    if find_spec("mooncake._store") is None:
        pytest.skip("C++ Store native extension is not built")

    import mooncake.store as store
    from mooncake.store import (
        WeightAffinitySummary,
        WeightAffinityMappingEntry,
        WeightAvailabilityState,
        WeightLineageIdentity,
        WeightLineageMetadata,
        WeightManagementError,
        WeightManifestReference,
        WeightMigrationMode,
        WeightOperationKind,
        WeightResidencyOperation,
        WeightResidencyState,
        WeightRevisionIdentity,
        WeightRevisionLease,
        WeightRevisionMetadata,
        WeightRevisionView,
        WeightRevisionPage,
        WeightStoragePolicy,
        WeightUpsertClaim,
        WeightUpsertImportSummary,
        WeightUpsertMode,
        WeightUpsertPhase,
    )

    public_types = (
        WeightAffinitySummary,
        WeightAffinityMappingEntry,
        WeightAvailabilityState,
        WeightLineageIdentity,
        WeightLineageMetadata,
        WeightManagementError,
        WeightManifestReference,
        WeightMigrationMode,
        WeightOperationKind,
        WeightResidencyOperation,
        WeightResidencyState,
        WeightRevisionIdentity,
        WeightRevisionLease,
        WeightRevisionMetadata,
        WeightRevisionView,
        WeightRevisionPage,
        WeightStoragePolicy,
        WeightUpsertClaim,
        WeightUpsertImportSummary,
        WeightUpsertMode,
        WeightUpsertPhase,
    )
    for public_type in public_types:
        assert public_type.__name__ in store.__all__
        assert getattr(store, public_type.__name__) is public_type

    assert WeightResidencyState.HOT.name == "HOT"
    assert WeightMigrationMode.MANUAL.name == "MANUAL"


def test_native_payload_layout_entry_preserves_physical_fields() -> None:
    if find_spec("mooncake._store") is None:
        pytest.skip("C++ Store native extension is not built")
    from mooncake.store import WeightAffinityMappingEntry

    entry = WeightAffinityMappingEntry("payload-雪", 4096, "tensor-a")
    assert (entry.key, entry.size, entry.affinity_id) == (
        "payload-雪",
        4096,
        "tensor-a",
    )


def test_native_import_bindings_require_physical_layout() -> None:
    if find_spec("mooncake._store") is None:
        pytest.skip("C++ Store native extension is not built")
    from mooncake.store import MooncakeDistributedStore

    for name in ("begin_weight_import", "begin_weight_upsert"):
        signature = getattr(MooncakeDistributedStore, name).__doc__
        assert "payload_layout" in signature
        assert "WeightAffinityMappingEntry" in signature


@pytest.mark.parametrize("residency, mode", [(257, 1), (1, -255)])
def test_weight_policy_values_cannot_wrap_to_valid_enums(residency, mode) -> None:
    if find_spec("mooncake._store") is None:
        pytest.skip("C++ Store native extension is not built")
    from mooncake.store import MooncakeDistributedStore

    store = MooncakeDistributedStore()
    with pytest.raises(TypeError):
        store.update_weight_policy(
            "default", "ns", "model", "rev", 1, 1, residency, 0.5, mode
        )
