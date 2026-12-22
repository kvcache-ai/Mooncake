use super::remote::DeletePendingEntry;
use super::state_core::{LocalAllocatorState, StorageOwnerState};
use super::types::AllocationLifecycleConfig;
use super::{cold_tier, pending_publish_deadline_ms, SharedLifecycleState, SharedRouteWriteGate};
use crate::route_directory::{
    authority_compare_and_swap, authority_compare_and_swap_many, authority_contains_many,
    authority_get, authority_list_routes_by_replica_owner, authority_replace,
    authority_replace_many,
};
use mooncake_store_core::{
    ClientRuntimeId, ClientStableId, ObjectKey, ObjectRoute, Result,
    RouteUpdate as RouteCasRequest, RouteUpdateResult as CasResult, RouteVersion, SegmentName,
    StoreError,
};
use mooncake_store_lifecycle::RouteWritePermit;
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

use crate::control_plane::{
    AllocatorService, EvictionService, ReleaseOp, ReserveSpecificOp, RouteTrafficReport,
};

pub(super) struct LocalAuthorityAdapter {
    pub(super) lifecycle_state: SharedLifecycleState,
    pub(super) route_write_gate: SharedRouteWriteGate,
}

impl LocalAuthorityAdapter {
    fn ensure_accepting_writes(&self) -> Result<()> {
        self.lifecycle_state
            .ensure_accepting_writes("route authority")
    }

    fn write_guard(&self) -> Result<RouteWritePermit<'_>> {
        let guard = self.route_write_gate.lock();
        self.ensure_accepting_writes()?;
        Ok(guard)
    }
}

impl mooncake_store_route::RouteAuthorityService for LocalAuthorityAdapter {
    fn get_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        authority_get(namespace, authority, key)
    }

    fn get_route_record(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<mooncake_store_route::RouteAuthorityRecord> {
        crate::route_directory::authority_get_record(namespace, authority, key)
    }

    fn list_routes_by_replica_owner(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>> {
        authority_list_routes_by_replica_owner(namespace, authority, owner)
    }

    fn get_allocation_route_references(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        identities: &[mooncake_store_core::AllocationRouteIdentity],
    ) -> Result<Vec<mooncake_store_core::AllocationRouteReferenceState>> {
        crate::route_directory::authority_get_allocation_route_references(
            namespace, authority, identities,
        )
    }

    fn get_allocation_route_reference_keys(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        identities: &[mooncake_store_core::AllocationRouteIdentity],
    ) -> Result<Vec<mooncake_store_core::AllocationRouteReference>> {
        crate::route_directory::authority_get_allocation_route_reference_keys(
            namespace, authority, identities,
        )
    }

    fn list_routes_by_replica_owner_page(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        snapshot_epoch: Option<u64>,
        limit: usize,
    ) -> Result<mooncake_store_route::RouteOwnerPage> {
        crate::route_directory::authority_list_routes_by_replica_owner_page(
            namespace,
            authority,
            owner,
            cursor,
            snapshot_epoch,
            limit,
        )
    }

    fn list_routes_by_cold_backing_page(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        cold_tier_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<mooncake_store_route::RouteOwnerPage> {
        crate::route_directory::authority_list_routes_by_cold_backing_page(
            namespace,
            authority,
            cold_tier_id,
            cursor,
            limit,
        )
    }

    fn compare_and_swap_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult> {
        let _guard = self.write_guard()?;
        authority_compare_and_swap(namespace, authority, key, expected, next)
    }

    fn replace_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
        next: Option<&ObjectRoute>,
    ) -> Result<()> {
        let _guard = self.write_guard()?;
        authority_replace(namespace, authority, key, next)
    }

    fn batch_get_route_records(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<mooncake_store_route::RouteAuthorityRecord>> {
        match crate::route_directory::authority_get_records(namespace, authority, keys) {
            Ok(records) => records.into_iter().map(Ok).collect(),
            Err(error) => keys
                .iter()
                .map(|_| Err(StoreError::NotFound(error.to_string())))
                .collect(),
        }
    }

    fn batch_get_route_presence(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<mooncake_store_route::RouteAuthorityPresence>> {
        match crate::route_directory::authority_get_presence_many(namespace, authority, keys) {
            Ok(presence) => presence.into_iter().map(Ok).collect(),
            Err(error) => keys
                .iter()
                .map(|_| Err(StoreError::NotFound(error.to_string())))
                .collect(),
        }
    }

    fn batch_contains_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<bool>> {
        match authority_contains_many(namespace, authority, keys) {
            Ok(results) => results.into_iter().map(Ok).collect(),
            Err(error) => keys
                .iter()
                .map(|_| Err(StoreError::NotFound(error.to_string())))
                .collect(),
        }
    }

    fn batch_compare_and_swap_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Vec<Result<CasResult>> {
        let _guard = match self.write_guard() {
            Ok(guard) => guard,
            Err(error) => return requests.iter().map(|_| Err(error.clone())).collect(),
        };
        match authority_compare_and_swap_many(namespace, authority, requests) {
            Ok(results) => results.into_iter().map(Ok).collect(),
            Err(error) => requests.iter().map(|_| Err(error.clone())).collect(),
        }
    }

    fn batch_replace_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Vec<Result<()>> {
        let _guard = match self.write_guard() {
            Ok(guard) => guard,
            Err(error) => return requests.iter().map(|_| Err(error.clone())).collect(),
        };
        match authority_replace_many(namespace, authority, requests) {
            Ok(()) => requests.iter().map(|_| Ok(())).collect(),
            // Coalesced mirrors may include unrelated deletes and overwrites.
            // Capacity rejection happens before any item has been applied.
            Err(StoreError::Backpressure(_)) if requests.len() > 1 => requests
                .iter()
                .map(|request| {
                    authority_replace_many(namespace, authority, std::slice::from_ref(request))
                })
                .collect(),
            Err(error) => requests.iter().map(|_| Err(error.clone())).collect(),
        }
    }
}

pub(super) struct LocalAllocatorAdapter {
    pub(super) runtime: ClientRuntimeId,
    pub(super) allocator: Arc<Mutex<LocalAllocatorState>>,
    pub(super) storage_owner: Arc<StorageOwnerState>,
    pub(super) lifecycle_state: SharedLifecycleState,
    pub(super) transfer_stall_timeout: Duration,
    pub(super) request_timeout_override: Option<Duration>,
    pub(super) allocation_lifecycle: AllocationLifecycleConfig,
}

impl LocalAllocatorAdapter {
    pub(super) fn ensure_accepting_writes(&self) -> Result<()> {
        self.lifecycle_state
            .ensure_accepting_writes("storage allocator")
    }

    fn pending_publish_deadline_ms(&self, length_bytes: u64) -> u64 {
        pending_publish_deadline_ms(
            length_bytes,
            self.transfer_stall_timeout,
            self.request_timeout_override,
        )
    }

    fn reserve_any_with_eviction(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Result<mooncake_store_core::SegmentReservation> {
        let mut last_error = None;
        for _ in 0..=32usize {
            let deadline_ms = self.pending_publish_deadline_ms(length_bytes);
            let reservation = {
                let mut allocator = self.allocator.lock();
                if pending_publication {
                    allocator.reserve_any_with_pending_publication_limited(
                        owner,
                        length_bytes,
                        deadline_ms,
                        self.allocation_lifecycle,
                    )
                } else {
                    allocator.reserve_any_with_pending(owner, length_bytes, deadline_ms)
                }
            };
            match reservation {
                Ok(reservation) => return Ok(reservation),
                Err(StoreError::Allocator(message)) => {
                    last_error = Some(message);
                }
                Err(error) => return Err(error),
            }
            if !self
                .allocator
                .lock()
                .can_fit_after_eviction(None, length_bytes)
            {
                break;
            }
            if self.storage_owner.has_local_cold_tier_work() {
                cold_tier::ColdTierHandle::kick_offload_for_allocator_eviction(
                    self.storage_owner.as_ref(),
                );
            }
            if !self
                .storage_owner
                .evict_one_for_reservation(None, protected_keys)?
            {
                break;
            }
        }
        Err(StoreError::Allocator(last_error.unwrap_or_else(|| {
            format!("no writable active segment available for {}", owner)
        })))
    }

    fn reserve_specific_with_eviction(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Result<mooncake_store_core::SegmentReservation> {
        let mut last_error = None;
        for _ in 0..=32usize {
            let deadline_ms = self.pending_publish_deadline_ms(length_bytes);
            let reservation = {
                let mut allocator = self.allocator.lock();
                if pending_publication {
                    allocator.reserve_specific_with_pending_publication_limited(
                        owner,
                        segment_name,
                        length_bytes,
                        deadline_ms,
                        self.allocation_lifecycle,
                    )
                } else {
                    allocator.reserve_specific_with_pending(
                        owner,
                        segment_name,
                        length_bytes,
                        deadline_ms,
                    )
                }
            };
            match reservation {
                Ok(reservation) => return Ok(reservation),
                Err(StoreError::Allocator(message)) => {
                    last_error = Some(message);
                }
                Err(error) => return Err(error),
            }
            if !self
                .allocator
                .lock()
                .can_fit_after_eviction(Some(segment_name), length_bytes)
            {
                break;
            }
            if self.storage_owner.has_local_cold_tier_work() {
                cold_tier::ColdTierHandle::kick_offload_for_allocator_eviction(
                    self.storage_owner.as_ref(),
                );
            }
            if !self
                .storage_owner
                .evict_one_for_reservation(Some(segment_name), protected_keys)?
            {
                break;
            }
        }
        Err(StoreError::Allocator(last_error.unwrap_or_else(|| {
            format!(
                "segment capacity exhausted for {}:{} requested={}",
                owner, segment_name.0, length_bytes
            )
        })))
    }
}

impl AllocatorService for LocalAllocatorAdapter {
    fn pin_for_read(&self, slots: &[(SegmentName, u64)]) -> u64 {
        let pending = self.storage_owner.pending_staging_slots.lock();
        let staged = slots.iter().filter(|slot| pending.contains_key(*slot));
        self.storage_owner.read_pin_registry.pin_for_read(staged)
    }

    fn reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        if *owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "allocator rpc targeted runtime {} on {}",
                owner, self.runtime
            )));
        }
        self.ensure_accepting_writes()?;
        self.reserve_any_with_eviction(owner, length_bytes, false, &[])
    }

    fn reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        if *owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "allocator rpc targeted runtime {} on {}",
                owner, self.runtime
            )));
        }
        self.ensure_accepting_writes()?;
        self.reserve_specific_with_eviction(owner, segment_name, length_bytes, false, &[])
    }

    fn release(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> Result<()> {
        if *owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "allocator rpc targeted runtime {} on {}",
                owner, self.runtime
            )));
        }
        self.allocator.lock().release(
            owner,
            segment_name,
            offset_bytes,
            length_bytes,
            allocation_id,
        )
    }

    fn batch_reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        self.batch_reserve_any_for_create(owner, length_bytes, false, &[])
    }

    fn batch_reserve_any_with_pending_publication(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        self.batch_reserve_any_for_create(owner, length_bytes, true, &[])
    }

    fn batch_reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        self.batch_reserve_specific_for_create(owner, requests, false, &[])
    }

    fn batch_reserve_specific_with_pending_publication(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        self.batch_reserve_specific_for_create(owner, requests, true, &[])
    }

    fn batch_reserve_any_for_create(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        if *owner != self.runtime {
            return length_bytes
                .iter()
                .map(|_| {
                    Err(StoreError::InvalidState(format!(
                        "allocator rpc targeted runtime {} on {}",
                        owner, self.runtime
                    )))
                })
                .collect();
        }
        if let Err(error) = self.ensure_accepting_writes() {
            return length_bytes.iter().map(|_| Err(error.clone())).collect();
        }
        length_bytes
            .iter()
            .map(|length_bytes| {
                self.reserve_any_with_eviction(
                    owner,
                    *length_bytes,
                    pending_publication,
                    protected_keys,
                )
            })
            .collect()
    }

    fn batch_reserve_specific_for_create(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<mooncake_store_core::SegmentReservation>> {
        if *owner != self.runtime {
            return requests
                .iter()
                .map(|_| {
                    Err(StoreError::InvalidState(format!(
                        "allocator rpc targeted runtime {} on {}",
                        owner, self.runtime
                    )))
                })
                .collect();
        }
        if let Err(error) = self.ensure_accepting_writes() {
            return requests.iter().map(|_| Err(error.clone())).collect();
        }
        requests
            .iter()
            .map(|request| {
                self.reserve_specific_with_eviction(
                    owner,
                    &request.segment_name,
                    request.length_bytes,
                    pending_publication,
                    protected_keys,
                )
            })
            .collect()
    }

    fn batch_release(&self, owner: &ClientRuntimeId, requests: &[ReleaseOp]) -> Vec<Result<()>> {
        if *owner != self.runtime {
            return requests
                .iter()
                .map(|_| {
                    Err(StoreError::InvalidState(format!(
                        "allocator rpc targeted runtime {} on {}",
                        owner, self.runtime
                    )))
                })
                .collect();
        }
        let mut allocator = self.allocator.lock();
        requests
            .iter()
            .map(|request| {
                allocator.release(
                    owner,
                    &request.segment_name,
                    request.offset_bytes,
                    request.length_bytes,
                    request.allocation_id,
                )
            })
            .collect()
    }
}

impl EvictionService for LocalAllocatorAdapter {
    fn batch_report_route_hits(&self, keys: &[ObjectKey]) -> Result<RouteTrafficReport> {
        Ok(self.storage_owner.report_route_hits(keys))
    }

    fn batch_track_routes(&self, routes: &[ObjectRoute]) -> Result<RouteTrafficReport> {
        Ok(self.storage_owner.track_routes(routes))
    }

    fn batch_notify_delete_pending(&self, entries: &[DeletePendingEntry]) -> Result<usize> {
        self.storage_owner.enqueue_delete_pending(entries)
    }
}
