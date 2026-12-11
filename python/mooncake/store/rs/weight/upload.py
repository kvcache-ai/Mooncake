from __future__ import annotations
from typing import TYPE_CHECKING, Optional, Sequence
from uuid import uuid4
from mooncake.reshard.weight.manifest import (
    RuntimeBindingFragment,
    WeightPlacementManifest,
    WeightRuntimeBindingManifest,
)
from mooncake.reshard.lifetime import AllocationTokenSet, TerminalTransferState
from mooncake.reshard.weight.lifetime import (
    WeightAllocationGuardProviders,
    acquire_weight_binding_token,
)
from mooncake.reshard.weight._store.contracts import (
    UploadOperation,
    UploadReceipt,
    WeightUploadPlan,
)
from mooncake.reshard.weight._store.errors import WeightStoreError
from .payload import PayloadStoreOperations
from .transaction import WeightUploadTransaction
from .registration import StoreRegistrationLease
from mooncake.reshard.weight._store.validation import (
    same_runtime_snapshot,
    validate_manifest_pair,
)

from mooncake.reshard.weight._store.upload import plan_weight_upload

if TYPE_CHECKING:
    from .store import WeightStore


class WeightUploadService:
    def __init__(
        self,
        client: WeightStore,
        payloads: PayloadStoreOperations,
        transaction: WeightUploadTransaction,
    ) -> None:
        self.client = client
        self.payloads = payloads
        self.transaction = transaction

    def plan_upload(
        self,
        source_placement: WeightPlacementManifest,
        source_bindings: Sequence[WeightRuntimeBindingManifest],
        *,
        namespace: str = "default",
    ) -> WeightUploadPlan:
        return plan_weight_upload(
            source_placement,
            source_bindings,
            namespace=namespace,
            key_prefix=self.client.key_prefix,
        )

    def upload(
        self,
        plan: WeightUploadPlan,
        source_placement: WeightPlacementManifest,
        source_binding: WeightRuntimeBindingManifest,
        *,
        source_worker_id: Optional[str] = None,
        source_allocation_guards: Optional[WeightAllocationGuardProviders] = None,
        registration_lease: Optional[StoreRegistrationLease] = None,
        transfer_id: Optional[str] = None,
    ) -> tuple[UploadReceipt, ...]:
        validate_manifest_pair(source_placement, source_binding, "source")
        if source_placement.resource_id != plan.manifest.resource_id or (
            source_placement.revision != plan.manifest.revision
        ):
            raise WeightStoreError("source placement revision mismatch")
        if source_placement.weight_generation != plan.manifest.weight_generation:
            raise WeightStoreError("source placement weight generation mismatch")
        if (
            source_placement.placement_id != plan.source_placement_id
            or source_placement.digest != plan.source_placement_digest
        ):
            raise WeightStoreError("source placement identity mismatch")
        local = {
            fragment.fragment_id: fragment for fragment in source_binding.fragments
        }
        source_part = next(
            part
            for part in source_placement.parts
            if part.participant_id == source_binding.participant_id
        )
        local_placements = {
            fragment.placement_fragment_id: fragment
            for fragment in source_part.fragments
        }
        expected_operations = [
            operation
            for operation in plan.operations
            if operation.source_participant_id == source_binding.participant_id
        ]
        if not expected_operations:
            return ()
        available_workers = sorted(
            {operation.source_snapshot.worker_id for operation in expected_operations}
        )
        if source_worker_id is None:
            if len(available_workers) != 1:
                raise WeightStoreError(
                    "source worker selector is required for a multi-worker binding"
                )
            source_worker_id = available_workers[0]
        elif type(source_worker_id) is not str or not source_worker_id:
            raise WeightStoreError("source_worker_id must be a non-empty string")
        elif source_worker_id not in available_workers:
            raise WeightStoreError(f"unknown source worker: {source_worker_id}")
        expected_operations = [
            operation
            for operation in expected_operations
            if operation.source_snapshot.worker_id == source_worker_id
        ]
        if any(
            operation.source_instance_id != source_binding.instance_id
            for operation in expected_operations
        ):
            raise WeightStoreError(
                f"stale source instance: {source_binding.participant_id}"
            )
        missing = {
            operation.source_snapshot.fragment_id
            for operation in expected_operations
            if operation.source_snapshot.fragment_id not in local
        }
        if missing:
            raise WeightStoreError(
                f"missing planned source fragment: {', '.join(sorted(missing))}"
            )
        local_operations: list[tuple[UploadOperation, RuntimeBindingFragment]] = []
        for operation in expected_operations:
            current = local.get(operation.source_snapshot.fragment_id)
            if current is None:
                raise AssertionError("planned source fragment was not resolved")
            current_placement = local_placements.get(
                operation.source_placement.placement_fragment_id
            )
            if current_placement != operation.source_placement:
                raise WeightStoreError(
                    "stale source placement: "
                    f"{operation.source_placement.placement_fragment_id}"
                )
            if (
                source_binding.lease_id != operation.source_lease_id
                or source_binding.generation != operation.source_generation
            ):
                raise WeightStoreError(
                    f"stale source lease: {operation.source_snapshot.fragment_id}"
                )
            if not same_runtime_snapshot(current, operation.source_snapshot):
                raise WeightStoreError(
                    f"stale source fragment: {operation.source_snapshot.fragment_id}"
                )
            local_operations.append((operation, current))
        self.transaction.require_writable(plan)
        required_fragment_ids = tuple(
            sorted(
                {
                    operation.source_snapshot.fragment_id
                    for operation, _ in local_operations
                }
            )
        )
        lifetime_tokens: Optional[AllocationTokenSet] = None
        if registration_lease is None:
            try:
                fresh_binding, lifetime_tokens = acquire_weight_binding_token(
                    transfer_id=transfer_id or uuid4().hex,
                    expected_binding=source_binding,
                    required_fragment_ids=required_fragment_ids,
                    side="source",
                    providers=source_allocation_guards,
                )
            except ValueError as error:
                raise WeightStoreError(str(error)) from error
        else:
            fresh_binding = registration_lease.binding
            registration_lease.validate(
                source_binding,
                tuple(current for _, current in local_operations),
            )

        fresh_local = {
            fragment.fragment_id: fragment for fragment in fresh_binding.fragments
        }
        refreshed_operations: list[tuple[UploadOperation, RuntimeBindingFragment]] = []
        for operation, _ in local_operations:
            current = fresh_local.get(operation.source_snapshot.fragment_id)
            if current is None or not same_runtime_snapshot(
                current,
                operation.source_snapshot,
            ):
                raise WeightStoreError(
                    f"stale source fragment: {operation.source_snapshot.fragment_id}"
                )
            refreshed_operations.append((operation, current))

        sources = [current for _, current in refreshed_operations]
        object_keys = [
            operation.target.object_key for operation, _ in refreshed_operations
        ]
        store_io_started = False
        terminal_state = TerminalTransferState.ABORTED
        try:
            with self.client.registration.registered(
                sources,
                pre_registered_lease=registration_lease,
                lifetime_tokens=lifetime_tokens,
            ):
                for begin in range(
                    0, len(refreshed_operations), self.client.max_ranges_per_request
                ):
                    batch = refreshed_operations[
                        begin : begin + self.client.max_ranges_per_request
                    ]
                    store_io_started = True
                    results = self.client.store.batch_put_from(
                        [operation.target.object_key for operation, _ in batch],
                        [current.address for _, current in batch],
                        [current.nbytes for _, current in batch],
                        self.client.config_factory(
                            [plan.manifest.group_id] * len(batch), "payload"
                        ),
                    )
                    if len(results) != len(batch) or any(
                        result != 0 for result in results
                    ):
                        raise WeightStoreError(f"batch_put_from failed: {results}")
                self.payloads.require_complete_payloads(object_keys)
            terminal_state = TerminalTransferState.COMPLETED
        except BaseException:
            if store_io_started:
                terminal_state = TerminalTransferState.FAILED_DRAINED
            raise
        finally:
            if lifetime_tokens is not None:
                lifetime_tokens.release_after_terminal(terminal_state)
        self.transaction.require_writable(plan, cleanup_keys=object_keys)
        return tuple(
            UploadReceipt(
                fragment_id=operation.target.fragment_id,
                object_key=operation.target.object_key,
                worker_id=current.worker_id,
            )
            for operation, current in refreshed_operations
        )
