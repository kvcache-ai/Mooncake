from __future__ import annotations

import ctypes

import pytest

from mooncake.reshard.lifetime import TerminalTransferState
from mooncake.reshard.weight.manifest import (
    ParallelRank,
    PlacementFragment,
    RuntimeBindingFragment,
    TensorDescriptor,
)
from mooncake.reshard.weight.store import WeightStore, WeightStoreError

from .helpers import (
    FakeReplicateConfig,
    InMemoryStore,
    RuntimeParticipant,
    allocation_guards_for_bindings,
    make_runtime_inputs,
    make_weight_store,
    source_manifests,
    target_manifests,
    upload_all,
)


def _raw_store(store: InMemoryStore) -> WeightStore:
    return WeightStore(
        store,
        config_factory=lambda group_ids, record_type: FakeReplicateConfig(
            list(group_ids),
            data_type=("WEIGHT" if record_type == "payload" else "METADATA"),
            with_hard_pin=True,
        ),
    )


def test_store_rejects_raw_gpu_addresses_without_allocation_guards() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)

    with pytest.raises(WeightStoreError, match="source allocation guard providers"):
        weight_store.upload(plan, sources.placement, sources.binding)

    assert store.register_calls == 0
    assert store.put_batches == []


def test_store_upload_releases_pin_after_sync_completion() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))

    weight_store.upload(
        plan,
        sources.placement,
        sources.binding,
        source_allocation_guards=guards,
    )

    token = next(iter(guards.values())).tokens[0]
    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert store.registered == set()


def test_store_quarantines_pin_until_unregister_cleanup_succeeds() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))
    address = sources.binding.fragments[0].address
    store.unregister_results[address] = -9

    with pytest.raises(WeightStoreError, match="allocation lifetime is quarantined"):
        weight_store.upload(
            plan,
            sources.placement,
            sources.binding,
            source_allocation_guards=guards,
        )

    token = next(iter(guards.values())).tokens[0]
    assert token.released_states == []
    (pending_id,) = weight_store.pending_registration_ids()
    with pytest.raises(WeightStoreError, match="blocked by pending registration"):
        weight_store.upload(
            plan,
            sources.placement,
            sources.binding,
            source_allocation_guards=allocation_guards_for_bindings((sources.binding,)),
        )

    store.unregister_results.pop(address)
    weight_store.drain_pending_registration(pending_id)

    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert weight_store.pending_registration_ids() == ()
    assert store.registered == set()


def test_store_load_holds_target_pin_through_sync_ranged_read() -> None:
    store, staging_store = make_weight_store()
    sources = source_manifests(dp=1, tp=1)
    upload_plan = staging_store.plan_upload(sources.placement, sources.bindings)
    manifest = staging_store.commit_upload(
        upload_plan,
        upload_all(staging_store, upload_plan, sources),
    )
    target = target_manifests(dp=1, tp=1)[0]
    raw_store = _raw_store(store)
    load_plan = raw_store.plan_load(manifest, target.placement, target.bindings)
    guards = allocation_guards_for_bindings((target.binding,))

    raw_store.load(
        load_plan,
        target.placement,
        target.binding,
        target_allocation_guards=guards,
    )

    token = next(iter(guards.values())).tokens[0]
    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert store.registered == set()


def test_typed_pre_registered_lease_retains_pin_until_explicit_close() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))
    lease = weight_store.register_weight_buffers(
        sources.binding,
        fragment_ids=tuple(
            operation.source_snapshot.fragment_id for operation in plan.operations
        ),
        allocation_guards=guards,
        side="source",
    )

    weight_store.upload(
        plan,
        sources.placement,
        sources.binding,
        registration_lease=lease,
    )

    token = next(iter(guards.values())).tokens[0]
    assert token.released_states == []
    assert store.registered == {sources.binding.fragments[0].address}

    lease.close()

    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert store.registered == set()


def test_typed_lease_cleanup_failure_quarantines_and_closes_lease() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    guards = allocation_guards_for_bindings((sources.binding,))
    address = sources.binding.fragments[0].address
    lease = weight_store.register_weight_buffers(
        sources.binding,
        fragment_ids=(sources.binding.fragments[0].fragment_id,),
        allocation_guards=guards,
        side="source",
    )
    token = next(iter(guards.values())).tokens[0]
    store.unregister_results[address] = -9

    with pytest.raises(WeightStoreError, match="allocation lifetime is quarantined"):
        lease.close()

    assert token.released_states == []
    (pending_id,) = weight_store.pending_registration_ids()
    assert lease.closed is True

    store.unregister_results.pop(address)
    weight_store.drain_pending_registration(pending_id)

    assert token.released_states == [TerminalTransferState.COMPLETED]
    lease.close()
    assert store.registered == set()


def test_upload_rejects_foreign_registration_lease_without_consuming_it() -> None:
    owner_store = InMemoryStore()
    owner = _raw_store(owner_store)
    other_store = InMemoryStore()
    other = _raw_store(other_store)
    sources = source_manifests(dp=1, tp=1)
    plan = owner.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))
    fragment = sources.binding.fragments[0]
    lease = owner.register_weight_buffers(
        sources.binding,
        fragment_ids=(fragment.fragment_id,),
        allocation_guards=guards,
        side="source",
    )
    token = next(iter(guards.values())).tokens[0]

    try:
        with pytest.raises(WeightStoreError, match="different Store"):
            other.upload(
                plan,
                sources.placement,
                sources.binding,
                registration_lease=lease,
            )

        assert other_store.register_calls == 0
        assert other_store.put_batches == []
        assert not lease.closed
        assert token.released_states == []
        assert owner_store.registered == {fragment.address}

        receipts = owner.upload(
            plan,
            sources.placement,
            sources.binding,
            registration_lease=lease,
        )
        assert len(receipts) == 1
        assert owner_store.objects[receipts[0].object_key] == bytes(fragment.owner)
        assert owner_store.register_calls == 1
    finally:
        lease.close()

    assert owner_store.registered == set()
    assert token.released_states == [TerminalTransferState.COMPLETED]


def test_load_rejects_foreign_registration_lease_without_consuming_it() -> None:
    owner_store, staging = make_weight_store()
    sources = source_manifests(dp=1, tp=1)
    upload_plan = staging.plan_upload(sources.placement, sources.bindings)
    manifest = staging.commit_upload(
        upload_plan, upload_all(staging, upload_plan, sources)
    )
    owner = _raw_store(owner_store)
    other_store = InMemoryStore()
    other_store.objects.update(owner_store.objects)
    other = _raw_store(other_store)
    target = target_manifests(dp=1, tp=1)[0]
    plan = owner.plan_load(manifest, target.placement, target.bindings)
    guards = allocation_guards_for_bindings((target.binding,))
    fragment = target.binding.fragments[0]
    initial_data = bytes(fragment.owner)
    lease = owner.register_weight_buffers(
        target.binding,
        fragment_ids=(fragment.fragment_id,),
        allocation_guards=guards,
        side="target",
    )
    token = next(iter(guards.values())).tokens[0]

    try:
        with pytest.raises(WeightStoreError, match="different Store"):
            other.load(
                plan,
                target.placement,
                target.binding,
                registration_lease=lease,
            )

        assert other_store.register_calls == 0
        assert other_store.snapshot_prepare_calls == 0
        assert other_store.range_get_calls == 0
        assert bytes(fragment.owner) == initial_data
        assert not lease.closed
        assert token.released_states == []
        assert owner_store.registered == {fragment.address}

        owner.load(
            plan,
            target.placement,
            target.binding,
            registration_lease=lease,
        )
        assert bytes(fragment.owner) == bytes(sources.binding.fragments[0].owner)
        assert owner_store.range_get_calls > 0
    finally:
        lease.close()

    assert owner_store.registered == set()
    assert token.released_states == [TerminalTransferState.COMPLETED]


def test_register_weight_buffers_releases_pin_when_blocked_by_pending_cleanup() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    initial_guards = allocation_guards_for_bindings((sources.binding,))
    fragment = sources.binding.fragments[0]
    store.unregister_results[fragment.address] = -9

    with pytest.raises(WeightStoreError, match="allocation lifetime is quarantined"):
        weight_store.upload(
            plan,
            sources.placement,
            sources.binding,
            source_allocation_guards=initial_guards,
        )

    (pending_id,) = weight_store.pending_registration_ids()
    blocked_guards = allocation_guards_for_bindings((sources.binding,))
    with pytest.raises(WeightStoreError, match="blocked by pending registration"):
        weight_store.register_weight_buffers(
            sources.binding,
            fragment_ids=(fragment.fragment_id,),
            allocation_guards=blocked_guards,
            side="source",
        )

    blocked_token = next(iter(blocked_guards.values())).tokens[0]
    assert blocked_token.released_states == [TerminalTransferState.ABORTED]

    store.unregister_results.pop(fragment.address)
    weight_store.drain_pending_registration(pending_id)
    assert weight_store.pending_registration_ids() == ()
    assert store.registered == set()


def test_register_weight_buffers_releases_pin_on_address_capacity_mismatch() -> None:
    owner = (ctypes.c_ubyte * 8)(*range(8))
    address = ctypes.addressof(owner)
    tensors = (
        TensorDescriptor(
            tensor_id="a.weight",
            global_shape=(4,),
            dtype="uint8",
            itemsize=1,
            shard_dims=(),
            layout_fingerprint="test:contiguous:v1",
            parallel_axes=(),
        ),
        TensorDescriptor(
            tensor_id="b.weight",
            global_shape=(8,),
            dtype="uint8",
            itemsize=1,
            shard_dims=(),
            layout_fingerprint="test:contiguous:v1",
            parallel_axes=(),
        ),
    )
    placement_fragments = (
        PlacementFragment(
            placement_fragment_id="placement-a",
            tensor_id="a.weight",
            global_offset=(0,),
            local_shape=(4,),
            nbytes=4,
            rank=ParallelRank(),
        ),
        PlacementFragment(
            placement_fragment_id="placement-b",
            tensor_id="b.weight",
            global_offset=(0,),
            local_shape=(8,),
            nbytes=8,
            rank=ParallelRank(),
        ),
    )
    binding_fragments = (
        RuntimeBindingFragment(
            placement_fragment_id="placement-a",
            fragment_id="fragment-a",
            address=address,
            nbytes=4,
            worker_id="source",
            endpoint="source:12345",
            device="cuda:0",
            itemsize=1,
            local_shape=(4,),
            strides_bytes=(1,),
            storage_address=address,
            storage_nbytes=8,
            storage_offset_bytes=0,
            owner=owner,
        ),
        RuntimeBindingFragment(
            placement_fragment_id="placement-b",
            fragment_id="fragment-b",
            address=address,
            nbytes=8,
            worker_id="source",
            endpoint="source:12345",
            device="cuda:0",
            itemsize=1,
            local_shape=(8,),
            strides_bytes=(1,),
            storage_address=address,
            storage_nbytes=8,
            storage_offset_bytes=0,
            owner=owner,
        ),
    )
    source = make_runtime_inputs(
        resource_id="qwen",
        revision="rev",
        weight_generation=1,
        placement_set_id="capacity-mismatch",
        tensors=tensors,
        participants=(
            RuntimeParticipant(
                participant_id="source",
                rank=ParallelRank(),
                placement_fragments=placement_fragments,
                binding_fragments=binding_fragments,
                instance_id="source",
            ),
        ),
    )
    store = InMemoryStore()
    weight_store = _raw_store(store)
    guards = allocation_guards_for_bindings((source.binding,))

    with pytest.raises(WeightStoreError, match="address capacity mismatch"):
        weight_store.register_weight_buffers(
            source.binding,
            fragment_ids=("fragment-a", "fragment-b"),
            allocation_guards=guards,
            side="source",
        )

    token = next(iter(guards.values())).tokens[0]
    assert token.released_states == [TerminalTransferState.ABORTED]
    assert store.register_calls == 0
    assert store.registered == set()


def test_drain_pending_registration_retry_after_token_release_failure() -> None:
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))
    address = sources.binding.fragments[0].address
    store.unregister_results[address] = -9

    with pytest.raises(WeightStoreError, match="allocation lifetime is quarantined"):
        weight_store.upload(
            plan,
            sources.placement,
            sources.binding,
            source_allocation_guards=guards,
        )

    (pending_id,) = weight_store.pending_registration_ids()
    token = next(iter(guards.values())).tokens[0]
    original_release = token.release_after_terminal
    fail_once = True

    def flaky_release(terminal_state: TerminalTransferState) -> None:
        nonlocal fail_once
        if fail_once:
            fail_once = False
            raise RuntimeError("transient allocator release error")
        original_release(terminal_state)

    token.release_after_terminal = flaky_release  # type: ignore[method-assign]
    store.unregister_results.pop(address)

    with pytest.raises(
        WeightStoreError, match="pending Store allocation lifetime release failed"
    ):
        weight_store.drain_pending_registration(pending_id)

    assert store.registered == set()
    assert store.unregister_calls == 2
    assert token.released_states == []
    assert weight_store.pending_registration_ids() == (pending_id,)

    weight_store.drain_pending_registration(pending_id)

    assert store.unregister_calls == 2
    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert weight_store.pending_registration_ids() == ()


def test_lease_close_token_release_failure_closes_and_quarantines_without_reunregister() -> (
    None
):
    store = InMemoryStore()
    weight_store = _raw_store(store)
    sources = source_manifests(dp=1, tp=1)
    plan = weight_store.plan_upload(sources.placement, sources.bindings)
    guards = allocation_guards_for_bindings((sources.binding,))
    fragment = sources.binding.fragments[0]
    lease = weight_store.register_weight_buffers(
        sources.binding,
        fragment_ids=(fragment.fragment_id,),
        allocation_guards=guards,
        side="source",
    )
    token = next(iter(guards.values())).tokens[0]
    original_release = token.release_after_terminal
    fail_once = True

    def flaky_release(terminal_state: TerminalTransferState) -> None:
        nonlocal fail_once
        if fail_once:
            fail_once = False
            raise RuntimeError("transient allocator release error")
        original_release(terminal_state)

    token.release_after_terminal = flaky_release  # type: ignore[method-assign]

    with pytest.raises(WeightStoreError, match="allocation lifetime is quarantined"):
        lease.close()

    assert lease.closed is True
    assert store.registered == set()
    assert store.unregister_calls == 1
    assert token.released_states == []
    (pending_id,) = weight_store.pending_registration_ids()

    # Closing an already-closed lease is a no-op and does not double-unregister.
    lease.close()
    assert store.unregister_calls == 1

    weight_store.drain_pending_registration(pending_id)

    assert store.unregister_calls == 1
    assert token.released_states == [TerminalTransferState.COMPLETED]
    assert weight_store.pending_registration_ids() == ()

    with pytest.raises(WeightStoreError, match="Store registration lease is closed"):
        weight_store.upload(
            plan,
            sources.placement,
            sources.binding,
            registration_lease=lease,
        )
