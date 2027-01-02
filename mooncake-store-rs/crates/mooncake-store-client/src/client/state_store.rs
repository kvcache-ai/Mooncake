use super::helpers::now_ms;
use super::remote::{ColdDeleteTarget, DeletePendingEntry};
use super::state_core::{
    AllocationIdentity, AllocationSpan, ClockEntry, ClockEntryId, EvictionToken, PendingColdDelete,
    PendingDelete, PendingDeleteQueue, PendingEviction, PendingEvictionKind, PendingEvictionPhase,
    PendingPublication, PendingReclaim, SegmentTransportMetadata, StorageClockState,
    StorageOwnerState, StoreState,
};
use super::{
    cold_tier, pending_publish_deadline_ms, ColdTierEvictionPriorityPolicy, HotReplicaTracker,
    ReclaimQueueSnapshot, DEFAULT_OFFLOAD_MATERIALIZE_BATCH, DEFAULT_TRANSFER_STALL_TIMEOUT,
};
use crate::control_plane::RouteTrafficReport;
use crate::memory::LocalMemoryState;
use crate::observability::{registry, OperationTracker};
use crate::transport::StoreTransport;
use mooncake_store_core::{
    AllocationRouteIdentity, ClientRuntimeId, ObjectKey, ObjectRoute, ReplicaRoute, ReplicaTier,
    Result, RouteState, RouteUpdate as RouteCasRequest, RouteVersion, SegmentName,
    SegmentTargetChunk, StoreError,
};
use mooncake_store_rs_transport::SegmentInfo;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::ffi::c_void;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, info, trace, warn};

const BACKGROUND_EVICTION_BATCH_SIZE: usize = 256;

const PENDING_EVICTION_CONFIRMATION_BATCH: usize = 32;
const PENDING_EVICTION_MAX_ENTRIES: usize = 1024;
const PENDING_EVICTION_RETRY_BASE_MS: u64 = 100;
pub(super) const PENDING_EVICTION_RETRY_MAX_MS: u64 = 10_000;
pub(super) const PENDING_DELETE_CONFIRMATION_BATCH: usize = 64;
pub(super) const PENDING_DELETE_MAX_ENTRIES: usize = 4096;
const PENDING_DELETE_RETRY_BASE_MS: u64 = 100;
const PENDING_DELETE_RETRY_MAX_MS: u64 = 60_000;
const PENDING_DELETE_WARN_AFTER_ATTEMPTS: u32 = 10;
const PENDING_DELETE_RECLAIM_PREPARE_TTL_MS: u64 = 60_000;
const STALE_CANDIDATE_RECONCILE_MIN_INTERVAL_MS: u64 = 100;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct EvictionAttempt {
    pub(super) evicted: bool,
    pub(super) dropped_without_cold: bool,
    // A concurrent release may have made space. Retry allocation before
    // picking another victim, without counting the stale candidate again.
    retired_stale: bool,
}

impl EvictionAttempt {
    const EVICTED: Self = Self {
        evicted: true,
        dropped_without_cold: false,
        retired_stale: false,
    };

    const RETIRED_STALE: Self = Self {
        evicted: false,
        dropped_without_cold: false,
        retired_stale: true,
    };

    pub(super) fn made_progress(self) -> bool {
        self.evicted || self.retired_stale
    }
}

#[derive(Default)]
struct EvictionBatch {
    evicted: usize,
    retired_stale: bool,
}

impl EvictionBatch {
    fn made_progress(&self) -> bool {
        self.evicted != 0 || self.retired_stale
    }

    fn record(&mut self, attempt: EvictionAttempt) {
        self.evicted = self.evicted.saturating_add(usize::from(attempt.evicted));
        self.retired_stale |= attempt.retired_stale;
    }

    fn merge(&mut self, other: Self) {
        self.evicted = self.evicted.saturating_add(other.evicted);
        self.retired_stale |= other.retired_stale;
    }

    // The single-victim path reports at most one eviction per attempt.
    fn as_attempt(&self) -> EvictionAttempt {
        EvictionAttempt {
            evicted: self.evicted != 0,
            retired_stale: self.retired_stale,
            ..EvictionAttempt::default()
        }
    }
}

struct StaleCandidateReconcileGuard<'a> {
    storage_owner: &'a StorageOwnerState,
}

impl Drop for StaleCandidateReconcileGuard<'_> {
    fn drop(&mut self) {
        self.storage_owner
            .stale_candidate_reconcile_in_progress
            .store(false, std::sync::atomic::Ordering::Release);
    }
}

impl StoreState {
    pub(super) fn memory_ref(&self) -> Result<&LocalMemoryState> {
        self.memory
            .as_ref()
            .ok_or_else(|| StoreError::InvalidState("local memory is not registered".to_string()))
    }

    pub(super) fn memory_mut(&mut self) -> Result<&mut LocalMemoryState> {
        self.memory
            .as_mut()
            .ok_or_else(|| StoreError::InvalidState("local memory is not registered".to_string()))
    }

    pub(super) fn next_segment_name(&mut self, primary: &SegmentName) -> SegmentName {
        loop {
            let segment_name =
                SegmentName::new(format!("{}-ext-{}", primary.0, self.next_local_segment_id));
            self.next_local_segment_id = self.next_local_segment_id.saturating_add(1);
            if self
                .memory
                .as_ref()
                .is_none_or(|memory| !memory.has_storage_segment(&segment_name))
            {
                return segment_name;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn open_segment(
        &mut self,
        transport: &dyn StoreTransport,
        segment_name: &str,
    ) -> Result<u64> {
        if let Some(handle) = self.remote_segments.get(segment_name) {
            return Ok(*handle);
        }
        if let Some(metadata) = self.segment_open_metadata.get(segment_name) {
            if let Some(descriptor) = metadata.transport_segment_descriptor.as_deref() {
                transport.cache_remote_segment_descriptor(segment_name, descriptor)?;
            }
        }
        let handle = transport.open_segment(segment_name)?;
        self.remote_segments
            .insert(segment_name.to_string(), handle);
        Ok(handle)
    }

    pub(super) fn remote_segment_epoch(&self) -> u64 {
        self.invalidation_epoch
    }

    fn bump_invalidation_epoch(&mut self) {
        self.invalidation_epoch = self.invalidation_epoch.saturating_add(1);
    }

    pub(super) fn close_segment_handles(transport: &dyn StoreTransport, handles: Vec<u64>) {
        for handle in handles {
            let _ = transport.close_segment(handle);
        }
    }

    pub(super) fn invalidate_remote_segment(&mut self, segment_name: &str) -> Vec<u64> {
        let mut open_names = vec![segment_name.to_string()];
        for (cached_segment, metadata) in self
            .segment_target_metadata
            .values()
            .flat_map(|segments| segments.iter())
        {
            if cached_segment.0 == segment_name {
                if let Some(endpoint) = metadata.transport_endpoint.as_deref() {
                    let endpoint = endpoint.trim();
                    if !endpoint.is_empty() {
                        open_names.push(endpoint.to_string());
                    }
                }
            }
        }
        let mut removed_handles = Vec::new();
        for open_name in &open_names {
            if let Some(handle) = self.remote_segments.remove(open_name) {
                removed_handles.push(handle);
            }
            self.remote_segment_infos.remove(open_name);
            self.segment_open_metadata.remove(open_name);
        }
        self.segment_target_metadata.retain(|_, segments| {
            segments.retain(|segment, _| segment.0 != segment_name);
            !segments.is_empty()
        });
        self.bump_invalidation_epoch();
        removed_handles
    }

    pub(super) fn cached_segment_info(&self, segment_name: &str) -> Option<Arc<SegmentInfo>> {
        self.remote_segment_infos.get(segment_name).map(Arc::clone)
    }

    pub(super) fn cached_segment_target_metadata(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
    ) -> Option<Arc<SegmentTransportMetadata>> {
        self.segment_target_metadata
            .get(owner)
            .and_then(|segments| segments.get(segment_name))
            .map(Arc::clone)
    }

    pub(super) fn cache_segment_target_metadata(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        target_chunks: &[SegmentTargetChunk],
        transport_endpoint: Option<String>,
        transport_segment_descriptor: Option<String>,
    ) -> Arc<SegmentTransportMetadata> {
        if let Some(existing) = self
            .segment_target_metadata
            .get(owner)
            .and_then(|segments| segments.get(segment_name))
        {
            if existing.target_chunks.as_slice() == target_chunks
                && existing.transport_endpoint == transport_endpoint
                && existing.transport_segment_descriptor == transport_segment_descriptor
            {
                return Arc::clone(existing);
            }
        }
        let metadata = Arc::new(SegmentTransportMetadata {
            target_chunks: target_chunks.to_vec(),
            transport_endpoint,
            transport_segment_descriptor,
        });
        let new_open_names = Self::segment_open_names(segment_name, &metadata);
        let previous = self
            .segment_target_metadata
            .get_mut(owner)
            .and_then(|segments| segments.remove(segment_name));
        if let Some(previous) = previous {
            let prev_open_names = Self::segment_open_names(segment_name, &previous);
            for open_name in &prev_open_names {
                if !new_open_names.contains(open_name) {
                    self.segment_open_metadata.remove(open_name);
                }
            }
            self.bump_invalidation_epoch();
        }
        for open_name in new_open_names {
            self.segment_open_metadata
                .insert(open_name, Arc::clone(&metadata));
        }
        self.segment_target_metadata
            .entry(owner.clone())
            .or_default()
            .insert(segment_name.clone(), Arc::clone(&metadata));
        metadata
    }

    fn segment_open_names(
        segment_name: &SegmentName,
        metadata: &SegmentTransportMetadata,
    ) -> Vec<String> {
        let mut names = vec![segment_name.0.clone()];
        if let Some(endpoint) = metadata.transport_endpoint.as_deref() {
            let endpoint = endpoint.trim();
            if !endpoint.is_empty() && endpoint != segment_name.0 {
                names.push(endpoint.to_string());
            }
        }
        names
    }

    pub(super) fn open_segment_with_info(
        state: &Mutex<StoreState>,
        transport: &dyn StoreTransport,
        segment_name: &str,
    ) -> Result<(u64, Arc<SegmentInfo>)> {
        let mut refreshed = false;
        loop {
            let (cached_handle, descriptor, epoch) = {
                let guard = state.lock();
                if let (Some(&handle), Some(info)) = (
                    guard.remote_segments.get(segment_name),
                    guard.remote_segment_infos.get(segment_name),
                ) {
                    return Ok((handle, Arc::clone(info)));
                }
                let handle = guard.remote_segments.get(segment_name).copied();
                let descriptor = guard
                    .segment_open_metadata
                    .get(segment_name)
                    .and_then(|metadata| metadata.transport_segment_descriptor.clone());
                let epoch = guard.remote_segment_epoch();
                (handle, descriptor, epoch)
            };

            if let Some(handle) = cached_handle {
                match transport.get_segment_info(handle) {
                    Ok(info) => {
                        let info = Arc::new(info);
                        let mut guard = state.lock();
                        if guard.remote_segments.get(segment_name).copied() == Some(handle)
                            && guard.remote_segment_epoch() == epoch
                        {
                            let shared = guard
                                .remote_segment_infos
                                .entry(segment_name.to_string())
                                .or_insert_with(|| Arc::clone(&info))
                                .clone();
                            return Ok((handle, shared));
                        }
                        if guard.remote_segment_epoch() == epoch {
                            if let (Some(&current_handle), Some(current_info)) = (
                                guard.remote_segments.get(segment_name),
                                guard.remote_segment_infos.get(segment_name),
                            ) {
                                return Ok((current_handle, Arc::clone(current_info)));
                            }
                        }
                        continue;
                    }
                    Err(error) if remote_segment_cache_refreshable(&error) => {
                        let stale_handle = {
                            let mut guard = state.lock();
                            if guard.remote_segments.get(segment_name).copied() == Some(handle) {
                                guard.remote_segments.remove(segment_name);
                                guard.remote_segment_infos.remove(segment_name);
                                guard.bump_invalidation_epoch();
                                Some(handle)
                            } else {
                                None
                            }
                        };
                        if let Some(stale_handle) = stale_handle {
                            let _ = transport.close_segment(stale_handle);
                        }
                        refreshed = true;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }

            if let Some(descriptor) = descriptor.as_deref() {
                transport.cache_remote_segment_descriptor(segment_name, descriptor)?;
            }
            let handle = transport.open_segment(segment_name)?;
            let info = match transport.get_segment_info(handle) {
                Ok(info) => Arc::new(info),
                Err(error) if !refreshed && remote_segment_cache_refreshable(&error) => {
                    let _ = transport.close_segment(handle);
                    refreshed = true;
                    continue;
                }
                Err(error) => {
                    let _ = transport.close_segment(handle);
                    return Err(error);
                }
            };

            let mut handles_to_close = Vec::new();
            let resolved = {
                let mut guard = state.lock();
                if guard.remote_segment_epoch() != epoch {
                    handles_to_close.push(handle);
                    None
                } else if let (Some(&existing_handle), Some(existing_info)) = (
                    guard.remote_segments.get(segment_name),
                    guard.remote_segment_infos.get(segment_name),
                ) {
                    if existing_handle != handle {
                        handles_to_close.push(handle);
                    }
                    Some((existing_handle, Arc::clone(existing_info)))
                } else {
                    if let Some(previous_handle) = guard
                        .remote_segments
                        .insert(segment_name.to_string(), handle)
                    {
                        if previous_handle != handle {
                            handles_to_close.push(previous_handle);
                        }
                    }
                    guard
                        .remote_segment_infos
                        .insert(segment_name.to_string(), Arc::clone(&info));
                    Some((handle, info))
                }
            };
            Self::close_segment_handles(transport, handles_to_close);
            if let Some(resolved) = resolved {
                return Ok(resolved);
            }
        }
    }

    pub(super) fn register_external_buffer(
        &mut self,
        transport: &dyn StoreTransport,
        buffer: *mut c_void,
        size: usize,
    ) -> Result<()> {
        self.ensure_non_overlapping(buffer, size)?;
        transport.register_memory(buffer, size)?;
        self.registered_buffers.insert(buffer as usize, size);
        Ok(())
    }

    pub(super) fn unregister_external_buffer(
        &mut self,
        transport: &dyn StoreTransport,
        buffer: *mut c_void,
        size: usize,
    ) -> Result<()> {
        match self.registered_buffers.get(&(buffer as usize)).copied() {
            Some(registered) if registered == size => {
                transport.unregister_memory(buffer, size)?;
                self.registered_buffers.remove(&(buffer as usize));
                Ok(())
            }
            Some(registered) => Err(StoreError::Allocator(format!(
                "registered buffer size mismatch: requested={size} registered={registered}"
            ))),
            None => Err(StoreError::NotFound(format!(
                "registered buffer {:p} not found",
                buffer
            ))),
        }
    }

    pub(super) fn registered_buffer_size(&self, buffer: *mut c_void) -> Result<usize> {
        self.registered_buffers
            .get(&(buffer as usize))
            .copied()
            .ok_or_else(|| {
                StoreError::NotFound(format!("registered buffer {:p} not found", buffer))
            })
    }

    pub(super) fn buffer_is_registered(&self, buffer: *mut c_void, size: usize) -> bool {
        let start = buffer as usize;
        let Some(end) = start.checked_add(size) else {
            return false;
        };
        self.registered_buffers
            .range(..=start)
            .next_back()
            .is_some_and(|(registered_start, registered_size)| {
                let registered_end = registered_start.saturating_add(*registered_size);
                start >= *registered_start && end <= registered_end
            })
    }

    fn ensure_non_overlapping(&self, buffer: *mut c_void, size: usize) -> Result<()> {
        let start = buffer as usize;
        let end = start
            .checked_add(size)
            .ok_or_else(|| StoreError::Allocator("registered buffer range overflow".to_string()))?;
        if let Some((other_start, other_size)) = self
            .registered_buffers
            .range(..=start)
            .next_back()
            .map(|(key, value)| (*key, *value))
        {
            let other_end = other_start.saturating_add(other_size);
            if start < other_end {
                return Err(StoreError::Allocator(format!(
                    "registered buffer overlaps existing range {:x}..{:x}",
                    other_start, other_end
                )));
            }
        }
        if let Some((other_start, _)) = self
            .registered_buffers
            .range(start..)
            .next()
            .map(|(key, value)| (*key, *value))
        {
            if end > other_start {
                return Err(StoreError::Allocator(format!(
                    "registered buffer overlaps existing range starting at {:x}",
                    other_start
                )));
            }
        }
        Ok(())
    }

    pub(super) fn enqueue_pending_reclaim(&mut self, reclaim: PendingReclaim) {
        let insertion_index = self
            .pending_reclaims
            .iter()
            .position(|pending| pending.due_at_ms > reclaim.due_at_ms)
            .unwrap_or(self.pending_reclaims.len());
        self.pending_reclaims.insert(insertion_index, reclaim);
    }

    pub(super) fn take_due_reclaims(&mut self, now_ms: u64) -> Vec<PendingReclaim> {
        let mut ready = Vec::new();
        while self
            .pending_reclaims
            .front()
            .is_some_and(|entry| entry.due_at_ms <= now_ms)
        {
            if let Some(entry) = self.pending_reclaims.pop_front() {
                ready.push(entry);
            }
        }
        ready.sort_by(|left, right| {
            left.policy_rank
                .cmp(&right.policy_rank)
                .then_with(|| left.due_at_ms.cmp(&right.due_at_ms))
                .then_with(|| left.tenant.cmp(&right.tenant))
                .then_with(|| left.qos_tier.cmp(&right.qos_tier))
        });
        ready
    }
}

impl StorageOwnerState {
    pub(super) fn report_route_hits(&self, keys: &[ObjectKey]) -> RouteTrafficReport {
        let report = self.hot_replicas.clock.lock().mark_hot_keys(keys);
        if !self.nof_backing_tracking_enabled {
            return report;
        }
        self.nof_backings.clock.lock().mark_tracked_hot_keys(keys);
        report
    }

    pub(super) fn track_routes(&self, routes: &[ObjectRoute]) -> RouteTrafficReport {
        let bytes = routes
            .iter()
            .map(|route| route_storage_bytes(route, &self.runtime))
            .sum();
        let mut allocator = self.allocator.lock();
        let mut clock = self.hot_replicas.clock.lock();
        for route in routes {
            allocator.clear_pending_route(route, &self.runtime);
            clock.sync_fresh_route(route, &self.runtime);
        }
        if self.nof_backing_tracking_enabled {
            let mut nof_clock = self.nof_backings.clock.lock();
            for route in routes {
                nof_clock.sync_nof_route(route, &self.runtime, true);
            }
        }
        RouteTrafficReport::new(routes.len(), bytes)
    }

    fn track_routes_with_initial_cold_backing(
        &self,
        routes: &[ObjectRoute],
    ) -> Result<RouteTrafficReport> {
        let mut tracked_routes = Vec::with_capacity(routes.len());
        for route in routes {
            tracked_routes.push(
                cold_tier::publish_initial_write_cold_backing(self, route)?
                    .unwrap_or_else(|| route.clone()),
            );
        }
        Ok(self.track_routes(&tracked_routes))
    }

    pub(super) fn track_route(&self, route: &ObjectRoute) {
        let mut allocator = self.allocator.lock();
        let mut clock = self.hot_replicas.clock.lock();
        allocator.clear_pending_route(route, &self.runtime);
        clock.track_fresh_route(route, &self.runtime);
        if self.nof_backing_tracking_enabled {
            self.nof_backings
                .clock
                .lock()
                .sync_nof_route(route, &self.runtime, true);
        }
    }

    pub(super) fn untrack_route(&self, route: &ObjectRoute) {
        self.hot_replicas
            .clock
            .lock()
            .untrack_route(route, &self.runtime);
        if self.nof_backing_tracking_enabled {
            self.nof_backings.clock.lock().remove_key(&route.key);
        }
    }

    pub(super) fn sync_route(&self, route: &ObjectRoute) {
        let mut allocator = self.allocator.lock();
        let mut clock = self.hot_replicas.clock.lock();
        allocator.clear_pending_route(route, &self.runtime);
        clock.sync_route(route, &self.runtime);
        if self.nof_backing_tracking_enabled {
            self.nof_backings
                .clock
                .lock()
                .sync_nof_route(route, &self.runtime, false);
        }
    }

    pub(super) fn enqueue_delete_pending(&self, entries: &[DeletePendingEntry]) -> Result<usize> {
        let now_ms = now_ms();
        let mut accepted = 0usize;
        for entry in entries {
            if let Some(cold) = entry.cold_backing.as_ref() {
                accepted =
                    accepted.saturating_add(self.enqueue_cold_delete_pending(entry, cold, now_ms)?);
                continue;
            }
            let Some(route_identity) = entry.identity.as_ref() else {
                continue;
            };
            if route_identity.owner != self.runtime {
                return Err(StoreError::InvalidState(format!(
                    "delete pending identity owner {} does not match allocator owner {}",
                    route_identity.owner, self.runtime
                )));
            }
            let identity = AllocationIdentity {
                segment_name: route_identity.segment_name.clone(),
                offset_bytes: route_identity.offset_bytes,
                length_bytes: route_identity.length_bytes,
                allocation_id: route_identity.allocation_id,
            };
            let allocation = AllocationSpan {
                segment_name: identity.segment_name.clone(),
                offset_bytes: identity.offset_bytes,
                length_bytes: identity.length_bytes,
            };
            let is_live = {
                let allocator = self.allocator.lock();
                allocator.allocation_identity(&allocation).as_ref() == Some(&identity)
            };
            if !is_live {
                // A duplicate notification may arrive after the local allocator has
                // already released this generation. Treat it as idempotently accepted.
                accepted = accepted.saturating_add(1);
                continue;
            }

            let accepted_delete_pending = {
                let mut pending = self.pending_deletes.lock();
                if !pending.contains(&identity) && pending.len() >= PENDING_DELETE_MAX_ENTRIES {
                    debug!(
                        runtime = %self.runtime,
                        limit = PENDING_DELETE_MAX_ENTRIES,
                        "dropping best-effort delete pending notification because owner queue is full"
                    );
                    false
                } else {
                    pending.insert(PendingDelete {
                        route_key: entry.route_key.clone(),
                        identity: identity.clone(),
                        grace_ms: entry.reclaim_grace_ms,
                        expected_route_version: entry.expected_route_version,
                        prepare_only: entry.prepare_only,
                        prepared_at_ms: now_ms,
                        confirmed_absent_at_ms: None,
                        confirmation_attempts: 0,
                        next_attempt_at_ms: now_ms.saturating_add(entry.reclaim_grace_ms),
                        confirmation_in_progress: false,
                        deferred: false,
                    });
                    self.refresh_pending_delete_next_due_at_ms(&pending);
                    true
                }
            };
            if !accepted_delete_pending {
                continue;
            }

            // Retain the PendingPublish fence if a best-effort notification is dropped.
            // Clear it only after DeletePending owns the exact generation. Release
            // the queue lock before reacquiring the allocator to preserve lock order.
            let mut allocator = self.allocator.lock();
            if allocator.allocation_identity(&allocation).as_ref() == Some(&identity) {
                allocator.clear_pending_identity(&identity);
            }
            accepted = accepted.saturating_add(1);
        }
        Ok(accepted)
    }

    fn refresh_pending_delete_next_due_at_ms(&self, pending: &PendingDeleteQueue) {
        let next_due_at_ms = pending.next_due_at_ms().unwrap_or(u64::MAX);
        self.pending_delete_next_due_at_ms
            .store(next_due_at_ms, Ordering::Release);
    }

    pub(super) fn process_due_delete_pending_for_reserve(&self) -> Result<usize> {
        let next_due_at_ms = self.pending_delete_next_due_at_ms.load(Ordering::Acquire);
        if next_due_at_ms == u64::MAX || next_due_at_ms > now_ms() {
            return Ok(0);
        }
        self.process_pending_deletes(PENDING_DELETE_CONFIRMATION_BATCH)
    }

    fn delete_pending_contains(&self, identity: &AllocationIdentity) -> bool {
        self.pending_deletes.lock().contains(identity)
    }

    fn claim_due_pending_deletes(&self, now_ms: u64, limit: usize) -> Vec<PendingDelete> {
        let mut pending = self.pending_deletes.lock();
        let claimed = pending.claim_due(now_ms, limit);
        self.refresh_pending_delete_next_due_at_ms(&pending);
        claimed
    }

    fn complete_pending_delete(&self, identity: &AllocationIdentity) {
        let mut pending = self.pending_deletes.lock();
        pending.complete(identity);
        self.refresh_pending_delete_next_due_at_ms(&pending);
    }

    fn defer_pending_delete(&self, identity: &AllocationIdentity, reason: &str) {
        let now_ms = now_ms();
        let (attempts, became_deferred) = {
            let mut pending = self.pending_deletes.lock();
            let Some((_, attempts, became_deferred)) = pending.defer(
                identity,
                now_ms,
                PENDING_DELETE_RETRY_BASE_MS,
                PENDING_DELETE_RETRY_MAX_MS,
                PENDING_DELETE_WARN_AFTER_ATTEMPTS,
            ) else {
                return;
            };
            self.refresh_pending_delete_next_due_at_ms(&pending);
            (attempts, became_deferred)
        };
        if became_deferred {
            warn!(
                runtime = %self.runtime,
                segment = %identity.segment_name.0,
                offset_bytes = identity.offset_bytes,
                length_bytes = identity.length_bytes,
                allocation_id = identity.allocation_id,
                attempts,
                reason,
                "delete pending remains deferred after bounded retries"
            );
        } else {
            debug!(
                runtime = %self.runtime,
                segment = %identity.segment_name.0,
                offset_bytes = identity.offset_bytes,
                allocation_id = identity.allocation_id,
                attempts,
                reason,
                "delete pending retry scheduled"
            );
        }
    }

    fn enqueue_cold_delete_pending(
        &self,
        entry: &DeletePendingEntry,
        cold: &ColdDeleteTarget,
        now_ms: u64,
    ) -> Result<usize> {
        if cold.owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "cold delete pending owner {} does not match storage owner {}",
                cold.owner, self.runtime
            )));
        }
        let identity = cold.clone();
        let mut pending = self.pending_cold_deletes.lock();
        if !pending.contains(&identity) && pending.len() >= PENDING_DELETE_MAX_ENTRIES {
            // Unlike DRAM (which has the allocator PendingPublish fence as a
            // backstop), a dropped cold token under EmbeddedWrh has no fallback
            // index scan, so surface the drop.
            warn!(
                runtime = %self.runtime,
                limit = PENDING_DELETE_MAX_ENTRIES,
                cold_tier_id = %identity.cold_tier_id,
                "dropping best-effort cold delete pending notification because owner queue is full"
            );
            return Ok(0);
        }
        let inserted = pending.insert(PendingColdDelete {
            route_key: entry.route_key.clone(),
            expected_route_version: entry.expected_route_version,
            prepare_only: entry.prepare_only,
            identity: identity.clone(),
            grace_ms: entry.reclaim_grace_ms,
            prepared_at_ms: now_ms,
            confirmed_absent_at_ms: None,
            confirmation_attempts: 0,
            next_attempt_at_ms: now_ms.saturating_add(entry.reclaim_grace_ms),
            confirmation_in_progress: false,
            deferred: false,
        });
        Ok(usize::from(inserted))
    }

    fn claim_due_cold_deletes(&self, now_ms: u64, limit: usize) -> Vec<PendingColdDelete> {
        self.pending_cold_deletes.lock().claim_due(now_ms, limit)
    }

    fn complete_cold_delete(&self, identity: &ColdDeleteTarget) {
        self.pending_cold_deletes.lock().complete(identity);
    }

    fn defer_cold_delete(&self, identity: &ColdDeleteTarget, reason: &str) {
        let now_ms = now_ms();
        let (attempts, became_deferred) = {
            let mut pending = self.pending_cold_deletes.lock();
            let Some((_, attempts, became_deferred)) = pending.defer(
                identity,
                now_ms,
                PENDING_DELETE_RETRY_BASE_MS,
                PENDING_DELETE_RETRY_MAX_MS,
                PENDING_DELETE_WARN_AFTER_ATTEMPTS,
            ) else {
                return;
            };
            (attempts, became_deferred)
        };
        if became_deferred {
            warn!(
                runtime = %self.runtime,
                cold_tier_id = %identity.cold_tier_id,
                object_locator = %identity.object_locator,
                attempts,
                reason,
                "cold delete pending remains deferred after bounded retries"
            );
        } else {
            debug!(
                runtime = %self.runtime,
                cold_tier_id = %identity.cold_tier_id,
                attempts,
                reason,
                "cold delete pending retry scheduled"
            );
        }
    }

    pub(super) fn process_cold_pending_deletes(&self, limit: usize) -> Result<usize> {
        let pending = self.claim_due_cold_deletes(now_ms(), limit);
        if pending.is_empty() {
            return Ok(0);
        }
        let mut reclaimed = 0usize;
        for token in &pending {
            match self.reclaim_queued_cold_delete(&token.route_key, &token.identity) {
                Ok(true) => {
                    self.complete_cold_delete(&token.identity);
                    reclaimed = reclaimed.saturating_add(1);
                }
                Ok(false) => {
                    self.defer_cold_delete(&token.identity, "cold route not deletable yet");
                }
                Err(error) => {
                    self.defer_cold_delete(&token.identity, "cold delete reclaim failed");
                    debug!(
                        runtime = %self.runtime,
                        error = %error,
                        "cold delete pending reclaim is indeterminate"
                    );
                }
            }
        }
        Ok(reclaimed)
    }

    pub(super) fn process_pending_deletes(&self, limit: usize) -> Result<usize> {
        let pending = self.claim_due_pending_deletes(now_ms(), limit);
        if pending.is_empty() {
            return Ok(0);
        }
        let identities = pending
            .iter()
            .map(|entry| mooncake_store_core::AllocationRouteIdentity {
                owner: self.runtime.clone(),
                segment_name: entry.identity.segment_name.clone(),
                offset_bytes: entry.identity.offset_bytes,
                length_bytes: entry.identity.length_bytes,
                allocation_id: entry.identity.allocation_id,
            })
            .collect::<Vec<_>>();
        let references = match self
            .route_ops
            .get_allocation_route_reference_keys_consistent(&identities)
        {
            Ok(references) if references.len() == pending.len() => references,
            Ok(references) => {
                for entry in &pending {
                    self.defer_pending_delete(
                        &entry.identity,
                        "incomplete exact delete reference reply",
                    );
                }
                debug!(
                    runtime = %self.runtime,
                    expected = pending.len(),
                    actual = references.len(),
                    "delete pending exact reference query returned an incomplete result"
                );
                return Ok(0);
            }
            Err(error) => {
                for entry in &pending {
                    self.defer_pending_delete(&entry.identity, "delete reference query failed");
                }
                debug!(
                    runtime = %self.runtime,
                    error = %error,
                    entries = pending.len(),
                    "delete pending exact reference query is indeterminate"
                );
                return Ok(0);
            }
        };

        let mut released = 0usize;
        for (entry, reference) in pending.iter().zip(references) {
            match reference.state {
                mooncake_store_core::AllocationRouteReferenceState::Absent => {
                    let now = now_ms();
                    let grace_until = self
                        .pending_deletes
                        .lock()
                        .mark_absent(&entry.identity, now, 0)
                        .unwrap_or(now);
                    if now < grace_until {
                        let mut pending = self.pending_deletes.lock();
                        pending.reschedule(&entry.identity, grace_until);
                        self.refresh_pending_delete_next_due_at_ms(&pending);
                        continue;
                    }
                    if self
                        .read_pin_registry
                        .is_pinned(&entry.identity.segment_name, entry.identity.offset_bytes)
                    {
                        self.defer_pending_delete(
                            &entry.identity,
                            "allocation still has read pins",
                        );
                        continue;
                    }
                    let allocation = AllocationSpan {
                        segment_name: entry.identity.segment_name.clone(),
                        offset_bytes: entry.identity.offset_bytes,
                        length_bytes: entry.identity.length_bytes,
                    };
                    let release = {
                        let mut allocator = self.allocator.lock();
                        match allocator.allocation_identity(&allocation) {
                            Some(current) if current == entry.identity => allocator.release(
                                &self.runtime,
                                &entry.identity.segment_name,
                                entry.identity.offset_bytes,
                                entry.identity.length_bytes,
                                entry.identity.allocation_id,
                            ),
                            Some(_) | None => Ok(()),
                        }
                    };
                    match release {
                        Ok(()) => {
                            self.hot_replicas.clock.lock().remove_id(&ClockEntryId {
                                route_key: entry.route_key.clone(),
                                segment_name: entry.identity.segment_name.clone(),
                                segment_offset: entry.identity.offset_bytes,
                                allocation_id: Some(entry.identity.allocation_id),
                            });
                            self.complete_pending_delete(&entry.identity);
                            released = released.saturating_add(1);
                            registry::record_eviction_guard_event("delete_pending", "released");
                        }
                        Err(error) => {
                            self.defer_pending_delete(
                                &entry.identity,
                                "local allocator release failed",
                            );
                            debug!(
                                runtime = %self.runtime,
                                allocation_id = entry.identity.allocation_id,
                                error = %error,
                                "delete pending local release failed"
                            );
                        }
                    }
                }
                mooncake_store_core::AllocationRouteReferenceState::Exact => {
                    self.pending_deletes.lock().clear_absent(&entry.identity);
                    let Some(route_key) = reference.route_key else {
                        self.defer_pending_delete(
                            &entry.identity,
                            "exact delete reference omitted route key",
                        );
                        continue;
                    };
                    let replica = ReplicaRoute {
                        owner: self.runtime.clone(),
                        segment_name: entry.identity.segment_name.clone(),
                        allocation_id: Some(entry.identity.allocation_id),
                        offset: None,
                        segment_offset: entry.identity.offset_bytes,
                        length: entry.identity.length_bytes,
                        checksum: None,
                        tier: ReplicaTier::Dram,
                        priority: 0,
                    };
                    match self
                        .route_ops
                        .confirm_replica_reference(&route_key, &replica)
                    {
                        Ok(mooncake_store_route::RouteReplicaReference::Referenced(route)) => {
                            self.track_route(&route);
                            let prepared_expired = entry.prepare_only
                                && now_ms().saturating_sub(entry.prepared_at_ms)
                                    >= PENDING_DELETE_RECLAIM_PREPARE_TTL_MS;
                            if entry.prepare_only && !prepared_expired {
                                self.defer_pending_delete(
                                    &entry.identity,
                                    "prepared delete still references old route",
                                );
                            } else {
                                self.complete_pending_delete(&entry.identity);
                            }
                            registry::record_eviction_guard_event("delete_pending", "retained");
                        }
                        Ok(mooncake_store_route::RouteReplicaReference::Absent) => {
                            self.defer_pending_delete(
                                &entry.identity,
                                "delete reference changed during confirmation",
                            );
                        }
                        Err(error) => {
                            self.defer_pending_delete(
                                &entry.identity,
                                "delete reference confirmation failed",
                            );
                            debug!(
                                runtime = %self.runtime,
                                allocation_id = entry.identity.allocation_id,
                                error = %error,
                                "delete pending exact reference confirmation is indeterminate"
                            );
                        }
                    }
                }
                mooncake_store_core::AllocationRouteReferenceState::Conflict => {
                    self.pending_deletes.lock().clear_absent(&entry.identity);
                    self.defer_pending_delete(
                        &entry.identity,
                        "delete reference authorities disagree",
                    );
                }
            }
        }
        Ok(released)
    }

    pub(super) fn evict_until_low_watermark(
        &self,
        high_percent: u8,
        low_percent: u8,
    ) -> Result<usize> {
        let tracker = OperationTracker::new("storage_owner_background_eviction");
        let started = Instant::now();
        let used_before = self.allocator.lock().usage_bytes().0;
        let result = (|| {
            let mut evicted = self.process_pending_deletes(PENDING_DELETE_CONFIRMATION_BATCH)?;
            let _ = self.recover_due_pending_publications()?;
            evicted = evicted.saturating_add(
                self.process_pending_evictions(PENDING_EVICTION_CONFIRMATION_BATCH)?,
            );
            let (used_bytes, capacity_bytes) = self.allocator.lock().usage_bytes();
            if capacity_bytes == 0 {
                return Ok(evicted);
            }
            let high_watermark = watermark_bytes(capacity_bytes, high_percent);
            if used_bytes < high_watermark {
                return Ok(evicted);
            }
            let low_watermark = watermark_bytes(capacity_bytes, low_percent);
            loop {
                let (used_bytes, _) = self.allocator.lock().usage_bytes();
                if used_bytes <= low_watermark {
                    break;
                }
                let reclaimed = self.evict_background_batch(
                    used_bytes.saturating_sub(low_watermark),
                    BACKGROUND_EVICTION_BATCH_SIZE,
                )?;
                if !reclaimed.made_progress() {
                    break;
                }
                evicted = evicted.saturating_add(reclaimed.evicted);
            }
            if evicted != 0 {
                let (used_bytes, _) = self.allocator.lock().usage_bytes();
                info!(
                    runtime = %self.runtime,
                    evicted,
                    high_percent,
                    low_percent,
                    used_bytes,
                    capacity_bytes,
                    "background storage-owner eviction completed"
                );
            }
            Ok(evicted)
        })();
        let used_after = self.allocator.lock().usage_bytes().0;
        tracker.finish(&result, used_before.saturating_sub(used_after));
        match &result {
            Ok(evicted) if *evicted != 0 => registry::record_eviction("ok", started.elapsed()),
            Err(_) => registry::record_eviction("error", started.elapsed()),
            Ok(_) => {}
        }
        result
    }

    fn evict_background_batch(
        &self,
        bytes_to_reclaim: u64,
        batch_size: usize,
    ) -> Result<EvictionBatch> {
        let mut reclaimed = EvictionBatch::default();
        if batch_size <= 1 {
            reclaimed.record(self.evict_one_blocking_with_outcome(None)?);
            return Ok(reclaimed);
        }
        let has_usable_cold_tier_device = self.has_usable_cold_tier_device()?;

        let budget = self.hot_replicas.candidate_budget();
        let mut victims = Vec::with_capacity(batch_size.min(budget));
        let mut seen = BTreeSet::new();
        for _ in 0..budget.max(1) {
            let victim = self.hot_replicas.pick_victim(
                None,
                self.offload_priority.eviction_policy,
                self.offload_priority.eviction_scan_limit,
            );
            let Some(victim) = victim else {
                break;
            };
            if seen.insert(victim.clone()) {
                victims.push(victim);
                if victims.len() == batch_size {
                    break;
                }
            }
        }
        if victims.is_empty() {
            reclaimed.record(self.evict_one_blocking_with_outcome(None)?);
            return Ok(reclaimed);
        }

        let keys = victims
            .iter()
            .map(|victim| victim.route_key.clone())
            .collect::<Vec<_>>();
        let mut routes = self.route_ops.load_routes_bounded(&keys)?;
        if routes.len() != victims.len() {
            return Err(StoreError::InvalidState(format!(
                "background eviction route lookup returned {} results for {} candidates",
                routes.len(),
                victims.len()
            )));
        }
        if has_usable_cold_tier_device {
            let mut pending_routes = Vec::new();
            for route in routes.iter().filter_map(Option::as_ref) {
                if cold_tier::pending_persistent_backing(route).is_some() {
                    pending_routes.push(route.clone());
                    continue;
                }
                if route.state != RouteState::Active
                    || route.cold_backing.is_some()
                    || route.nof_backing.is_some()
                {
                    continue;
                }
                if let Some(published) =
                    cold_tier::publish_pending_cold_backing_for_eviction(self, route)?
                {
                    if cold_tier::pending_persistent_backing(&published).is_some() {
                        pending_routes.push(published);
                    }
                }
            }
            if !pending_routes.is_empty() {
                cold_tier::materialize_pending_offload_routes_bounded(self, &pending_routes)?;
                routes = self.route_ops.load_routes_bounded(&keys)?;
                if routes.len() != victims.len() {
                    return Err(StoreError::InvalidState(format!(
                        "background eviction route reload returned {} results for {} candidates",
                        routes.len(),
                        victims.len()
                    )));
                }
            }
        }

        let mut planned_bytes = 0u64;
        let mut prepared = Vec::new();
        for (victim, route) in victims.into_iter().zip(routes) {
            let Some(route) = route else {
                reclaimed.record(
                    self.reclaim_stale_local_allocations_for_key(&victim.route_key, None)?
                        .as_attempt(),
                );
                continue;
            };
            let Some(replica_index) = self.replica_index_for_victim(&route, &victim) else {
                reclaimed.record(self.reconcile_mismatched_victim(&victim, &route)?);
                continue;
            };
            let cold_backing_not_on_disk = route.cold_backing.is_none()
                || route.cold_backing.as_ref().is_some_and(|backing| {
                    backing.state == mooncake_store_core::ColdBackingState::PendingOffload
                });
            if route.state != RouteState::Active || route.is_hard_pinned() {
                reclaimed.record(self.evict_candidate_with_outcome(&victim)?);
                continue;
            }
            if cold_backing_not_on_disk && has_usable_cold_tier_device {
                if cold_tier::pending_persistent_backing(&route).is_some() {
                    self.hot_replicas
                        .clock
                        .lock()
                        .mark_hot_keys(std::slice::from_ref(&route.key));
                    continue;
                }
                reclaimed.record(self.evict_candidate_with_outcome(&victim)?);
                continue;
            }

            let next = cold_tier::route_after_replica_eviction(
                &route,
                replica_index,
                cold_backing_not_on_disk,
            );
            let Some(token) = self.begin_eviction(&victim, &route, replica_index, next.clone())?
            else {
                continue;
            };
            planned_bytes = planned_bytes.saturating_add(token.identity.length_bytes);
            prepared.push((route, token, next));
            if planned_bytes >= bytes_to_reclaim {
                break;
            }
        }
        if prepared.is_empty() {
            return Ok(reclaimed);
        }

        let requests = prepared
            .iter()
            .map(|(route, _, next)| RouteCasRequest {
                key: route.key.clone(),
                expected: Some(route.version),
                next: next.clone(),
            })
            .collect::<Vec<_>>();
        let results = match self.route_ops.publish_routes(&requests) {
            Ok(results) => results,
            Err(error) => {
                for (_, token, _) in &prepared {
                    self.defer_pending_eviction(
                        &token.identity,
                        PendingEvictionPhase::PendingConfirmation,
                    );
                    registry::record_eviction_guard_event("route_cas", "outcome_unknown");
                    debug!(
                        runtime = %self.runtime,
                        key = ?token.route_key,
                        segment = %token.identity.segment_name.0,
                        offset_bytes = token.identity.offset_bytes,
                        length_bytes = token.identity.length_bytes,
                        allocation_id = token.identity.allocation_id,
                        error = %error,
                        "batched route eviction CAS outcome is unknown; retaining pending token"
                    );
                }
                return Ok(reclaimed);
            }
        };
        if results.len() != prepared.len() {
            for (_, token, _) in &prepared {
                self.defer_pending_eviction(
                    &token.identity,
                    PendingEvictionPhase::PendingConfirmation,
                );
                registry::record_eviction_guard_event("route_cas", "outcome_unknown");
            }
            return Err(StoreError::InvalidState(format!(
                "background eviction route CAS returned {} results for {} requests",
                results.len(),
                prepared.len()
            )));
        }

        let mut first_error = None;
        let mut evicted_replicas = 0usize;
        let mut evicted_bytes = 0u64;
        for ((_, token, _), result) in prepared.into_iter().zip(results) {
            match result {
                Ok(cas) if cas.applied => match self.commit_eviction(&token) {
                    Ok(outcome) if outcome.evicted => {
                        reclaimed.record(outcome);
                        evicted_replicas = evicted_replicas.saturating_add(1);
                        evicted_bytes = evicted_bytes.saturating_add(token.identity.length_bytes);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        first_error.get_or_insert(error);
                    }
                },
                Ok(cas) => self.abort_eviction(&token, cas.current.as_ref()),
                Err(error) => {
                    self.defer_pending_eviction(
                        &token.identity,
                        PendingEvictionPhase::PendingConfirmation,
                    );
                    registry::record_eviction_guard_event("route_cas", "outcome_unknown");
                    debug!(
                        runtime = %self.runtime,
                        key = ?token.route_key,
                        segment = %token.identity.segment_name.0,
                        offset_bytes = token.identity.offset_bytes,
                        length_bytes = token.identity.length_bytes,
                        allocation_id = token.identity.allocation_id,
                        error = %error,
                        "batched route eviction CAS outcome is unknown; retaining pending token"
                    );
                }
            }
        }
        if evicted_replicas != 0 {
            registry::record_evicted_replicas(evicted_replicas, evicted_bytes);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(reclaimed),
        }
    }

    pub(super) fn evict_one_for_reservation(
        &self,
        preferred_segment: Option<&SegmentName>,
        protected_keys: &[ObjectKey],
    ) -> Result<bool> {
        // Build the lookup only on a reserve miss. The scoped worker joins
        // before the caller can release the batch's keys.
        let protected = protected_keys.iter().collect::<BTreeSet<_>>();
        let evict = || self.evict_one_for_reservation_blocking(preferred_segment, &protected);
        if tokio::runtime::Handle::try_current().is_err() {
            return evict();
        }
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name(format!(
                    "mooncake-storage-owner-reserve-evict-{}",
                    self.runtime.stable_id.0
                ))
                .spawn_scoped(scope, evict)
                .map_err(|error| {
                    StoreError::Transport(format!(
                        "failed to spawn storage-owner eviction worker: {error}"
                    ))
                })?
                .join()
                .map_err(|_| {
                    StoreError::Transport("storage-owner eviction worker panicked".to_string())
                })?
        })
    }

    pub(super) fn evict_one_clean_and_reserve_bounded(
        &self,
        length_bytes: u64,
        preferred_segment: Option<&SegmentName>,
    ) -> Result<Option<mooncake_store_core::SegmentReservation>> {
        if self.process_pending_deletes(PENDING_DELETE_CONFIRMATION_BATCH)? > 0 {
            if let Some(reservation) =
                self.reserve_local_after_stale_reclaim(length_bytes, preferred_segment)?
            {
                return Ok(Some(reservation));
            }
        }
        if self
            .process_pending_eviction_batch(PENDING_EVICTION_CONFIRMATION_BATCH)?
            .made_progress()
        {
            if let Some(reservation) =
                self.reserve_local_after_stale_reclaim(length_bytes, preferred_segment)?
            {
                return Ok(Some(reservation));
            }
        }
        let budget = self.hot_replicas.candidate_budget().max(1);
        for _ in 0..budget {
            let victim = self.hot_replicas.pick_victim(
                preferred_segment,
                self.offload_priority.eviction_policy,
                self.offload_priority.eviction_scan_limit,
            );
            let Some(victim) = victim else {
                break;
            };
            if let Some(reservation) =
                self.evict_candidate_clean_and_reserve(&victim, length_bytes, preferred_segment)?
            {
                return Ok(Some(reservation));
            }
        }
        Ok(None)
    }

    fn reserve_local_after_stale_reclaim(
        &self,
        length_bytes: u64,
        preferred_segment: Option<&SegmentName>,
    ) -> Result<Option<mooncake_store_core::SegmentReservation>> {
        let reservation = {
            let mut allocator = self.allocator.lock();
            let deadline_ms =
                pending_publish_deadline_ms(length_bytes, DEFAULT_TRANSFER_STALL_TIMEOUT, None);
            match preferred_segment {
                Some(segment) => allocator.reserve_specific_with_pending(
                    &self.runtime,
                    segment,
                    length_bytes,
                    deadline_ms,
                ),
                None => {
                    allocator.reserve_any_with_pending(&self.runtime, length_bytes, deadline_ms)
                }
            }
        };
        match reservation {
            Ok(reservation) => Ok(Some(reservation)),
            Err(StoreError::Allocator(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn evict_candidate_clean_and_reserve(
        &self,
        victim: &ClockEntryId,
        length_bytes: u64,
        preferred_segment: Option<&SegmentName>,
    ) -> Result<Option<mooncake_store_core::SegmentReservation>> {
        if self.evict_candidate(victim)? {
            return self.reserve_local_after_stale_reclaim(length_bytes, preferred_segment);
        }
        Ok(None)
    }

    fn evict_one_for_reservation_blocking(
        &self,
        preferred_segment: Option<&SegmentName>,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Result<bool> {
        if self.process_pending_deletes(PENDING_DELETE_CONFIRMATION_BATCH)? > 0 {
            return Ok(true);
        }
        if self.recover_due_pending_publications()? > 0 {
            return Ok(true);
        }
        if self
            .process_pending_eviction_batch(PENDING_EVICTION_CONFIRMATION_BATCH)?
            .made_progress()
        {
            return Ok(true);
        }
        // The background batch selector has no per-request exclusions.
        // Protected reservations use the filtered single-victim path below.
        if protected_keys.is_empty()
            && preferred_segment.is_none()
            && self.has_usable_cold_tier_device()?
            && self
                .evict_background_batch(u64::MAX, DEFAULT_OFFLOAD_MATERIALIZE_BATCH)?
                .made_progress()
        {
            return Ok(true);
        }
        if self
            .evict_one_for(
                preferred_segment,
                ReadCreditPolicy::AllowOneOverride,
                protected_keys,
            )?
            .made_progress()
        {
            return Ok(true);
        }
        // A reserve miss that cannot make progress through normal CLOCK
        // eviction is a real capacity-pressure signal. It may bypass the
        // successful-pass interval, but the candidate reconciler still
        // enforces its 100ms singleflight cadence and all safety fences.
        Ok(self
            .reconcile_stale_clock_batch(preferred_segment, true)?
            .made_progress())
    }

    fn pending_publication_authority_retry_ready(&self, now_ms: u64) -> bool {
        self.pending_publication_authority_retry
            .lock()
            .is_ready(now_ms)
    }

    fn defer_pending_publications_after_authority_failure(
        &self,
        publications: &[PendingPublication],
        now_ms: u64,
    ) {
        if publications.is_empty() {
            return;
        }
        let next_attempt_at_ms = {
            let mut retry = self.pending_publication_authority_retry.lock();
            retry.defer(&self.runtime, now_ms)
        };
        self.retry_pending_publications(publications, next_attempt_at_ms);
    }

    fn reset_pending_publication_authority_retry(&self) {
        let mut retry = self.pending_publication_authority_retry.lock();
        retry.reset();
    }

    pub(super) fn recover_due_pending_publications(&self) -> Result<usize> {
        const PENDING_PUBLICATION_CONFIRMATION_BATCH: usize = 64;
        const PENDING_PUBLICATION_LOCAL_RETRY_DELAY_MS: u64 = 1_000;

        let now_ms = now_ms();
        if !self.pending_publication_authority_retry_ready(now_ms) {
            return Ok(0);
        }

        let publications = self
            .allocator
            .lock()
            .claim_due_pending_publications(now_ms, PENDING_PUBLICATION_CONFIRMATION_BATCH);
        if publications.is_empty() {
            return Ok(0);
        }
        let identities = publications
            .iter()
            .map(|publication| AllocationRouteIdentity {
                owner: self.runtime.clone(),
                segment_name: publication.identity.segment_name.clone(),
                offset_bytes: publication.identity.offset_bytes,
                length_bytes: publication.identity.length_bytes,
                allocation_id: publication.identity.allocation_id,
            })
            .collect::<Vec<_>>();
        let references = match self
            .route_ops
            .get_allocation_route_reference_keys_consistent(&identities)
        {
            Ok(references) if references.len() == publications.len() => references,
            Ok(references) => {
                debug!(
                    runtime = %self.runtime,
                    expected = publications.len(),
                    actual = references.len(),
                    "pending publication confirmation returned an incomplete result"
                );
                self.defer_pending_publications_after_authority_failure(&publications, now_ms);
                return Ok(0);
            }
            Err(error) => {
                debug!(
                    runtime = %self.runtime,
                    pending = publications.len(),
                    error = %error,
                    "pending publication confirmation is indeterminate; retaining reservations"
                );
                self.defer_pending_publications_after_authority_failure(&publications, now_ms);
                return Ok(0);
            }
        };

        self.reset_pending_publication_authority_retry();
        let mut recovered = 0usize;
        let mut authority_retries = Vec::new();
        for (publication, reference) in publications.iter().zip(references) {
            match reference.state {
                mooncake_store_core::AllocationRouteReferenceState::Exact => {
                    let Some(route_key) = reference.route_key else {
                        debug!(
                            runtime = %self.runtime,
                            allocation_id = publication.identity.allocation_id,
                            "exact pending publication reference is missing its route key"
                        );
                        authority_retries.push(publication.clone());
                        continue;
                    };
                    let replica = ReplicaRoute {
                        owner: self.runtime.clone(),
                        segment_name: publication.identity.segment_name.clone(),
                        allocation_id: Some(publication.identity.allocation_id),
                        offset: None,
                        segment_offset: publication.identity.offset_bytes,
                        length: publication.identity.length_bytes,
                        checksum: None,
                        tier: mooncake_store_core::ReplicaTier::Dram,
                        priority: 0,
                    };
                    match self
                        .route_ops
                        .confirm_replica_reference(&route_key, &replica)
                    {
                        Ok(mooncake_store_route::RouteReplicaReference::Referenced(route)) => {
                            match self.track_routes_with_initial_cold_backing(std::slice::from_ref(
                                &route,
                            )) {
                                Ok(_) => registry::record_eviction_guard_event(
                                    "pending_publication",
                                    "finalized",
                                ),
                                Err(error) => {
                                    debug!(
                                        runtime = %self.runtime,
                                        key = %route.key.0,
                                        allocation_id = publication.identity.allocation_id,
                                        error = %error,
                                        "pending publication cold backing preparation failed; retaining reservation"
                                    );
                                    self.retry_pending_publications(
                                        std::slice::from_ref(publication),
                                        now_ms.saturating_add(
                                            PENDING_PUBLICATION_LOCAL_RETRY_DELAY_MS,
                                        ),
                                    );
                                }
                            }
                        }
                        Ok(mooncake_store_route::RouteReplicaReference::Absent) => {
                            self.retry_pending_publications(
                                std::slice::from_ref(publication),
                                now_ms.saturating_add(PENDING_PUBLICATION_LOCAL_RETRY_DELAY_MS),
                            );
                        }
                        Err(error) => {
                            debug!(
                                runtime = %self.runtime,
                                key = %route_key.0,
                                allocation_id = publication.identity.allocation_id,
                                error = %error,
                                "pending publication route confirmation is indeterminate"
                            );
                            authority_retries.push(publication.clone());
                        }
                    }
                }
                mooncake_store_core::AllocationRouteReferenceState::Absent => {
                    let release = self.allocator.lock().release(
                        &self.runtime,
                        &publication.identity.segment_name,
                        publication.identity.offset_bytes,
                        publication.identity.length_bytes,
                        publication.identity.allocation_id,
                    );
                    match release {
                        Ok(()) => {
                            registry::record_eviction_guard_event(
                                "pending_publication",
                                "released",
                            );
                            recovered = recovered.saturating_add(1);
                        }
                        Err(error) => {
                            debug!(
                                runtime = %self.runtime,
                                allocation_id = publication.identity.allocation_id,
                                error = %error,
                                "pending publication release failed; retaining reservation"
                            );
                            self.retry_pending_publications(
                                std::slice::from_ref(publication),
                                now_ms.saturating_add(PENDING_PUBLICATION_LOCAL_RETRY_DELAY_MS),
                            );
                        }
                    }
                }
                mooncake_store_core::AllocationRouteReferenceState::Conflict => {
                    authority_retries.push(publication.clone());
                }
            }
        }
        self.defer_pending_publications_after_authority_failure(&authority_retries, now_ms);
        Ok(recovered)
    }

    fn retry_pending_publications(
        &self,
        publications: &[PendingPublication],
        next_attempt_at_ms: u64,
    ) {
        let mut allocator = self.allocator.lock();
        for publication in publications {
            allocator.retry_pending_publication(publication, next_attempt_at_ms);
        }
    }

    pub(super) fn evict_one_blocking(
        &self,
        preferred_segment: Option<&SegmentName>,
    ) -> Result<bool> {
        Ok(self
            .evict_one_blocking_with_outcome(preferred_segment)?
            .made_progress())
    }

    pub(super) fn evict_one_blocking_with_outcome(
        &self,
        preferred_segment: Option<&SegmentName>,
    ) -> Result<EvictionAttempt> {
        self.evict_one_for(
            preferred_segment,
            ReadCreditPolicy::Respect,
            &BTreeSet::new(),
        )
    }

    fn evict_one_for(
        &self,
        preferred_segment: Option<&SegmentName>,
        read_credits: ReadCreditPolicy,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Result<EvictionAttempt> {
        let tracker = OperationTracker::new("storage_owner_evict_one");
        let result = (|| {
            if self.process_pending_deletes(PENDING_DELETE_CONFIRMATION_BATCH)? > 0 {
                return Ok(EvictionAttempt::EVICTED);
            }
            let pending = self
                .process_pending_eviction_batch(PENDING_EVICTION_CONFIRMATION_BATCH)?
                .as_attempt();
            if pending.made_progress() {
                return Ok(pending);
            }
            let budget = self.hot_replicas.candidate_budget();
            for _ in 0..budget.max(1) {
                let choice = self.hot_replicas.select_victim_with_protected_keys(
                    preferred_segment,
                    self.offload_priority.eviction_policy,
                    self.offload_priority.eviction_scan_limit,
                    read_credits,
                    protected_keys,
                );
                let Some(victim) = choice else {
                    break;
                };
                let outcome = self.evict_candidate_with_outcome(victim.id())?;
                if outcome.made_progress() {
                    return Ok(outcome);
                }
                // A protected candidate gets one attempt, including all normal
                // pin, allocation identity and route checks. Never loop on it.
                if matches!(victim, ClockChoice::Protected(_)) {
                    break;
                }
            }
            // No CLOCK victim made progress. A bounded allocator-candidate pass
            // can recover a historical untracked allocation without listing an
            // owner's full route set.
            Ok(self
                .reconcile_stale_clock_batch(preferred_segment, false)?
                .as_attempt())
        })();
        tracker.finish(&result, 0);
        result
    }

    #[cfg(test)]
    pub(super) fn reconcile_stale_clock_candidates(
        &self,
        preferred_segment: Option<&SegmentName>,
        force_scan: bool,
    ) -> Result<usize> {
        Ok(self
            .reconcile_stale_clock_batch(preferred_segment, force_scan)?
            .evicted)
    }

    fn reconcile_stale_clock_batch(
        &self,
        preferred_segment: Option<&SegmentName>,
        force_scan: bool,
    ) -> Result<EvictionBatch> {
        let requested_at_ms = now_ms();
        let last_completed = self
            .stale_candidate_reconcile_completed_at_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !force_scan
            && last_completed != 0
            && requested_at_ms.saturating_sub(last_completed)
                < self.offload_priority.stale_candidate_reconcile_interval_ms
        {
            return Ok(EvictionBatch::default());
        }

        if self
            .stale_candidate_reconcile_in_progress
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Acquire,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return Ok(EvictionBatch::default());
        }
        let _scan_guard = StaleCandidateReconcileGuard {
            storage_owner: self,
        };

        let scan_started_at_ms = now_ms();
        let last_completed = self
            .stale_candidate_reconcile_completed_at_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !force_scan
            && last_completed != 0
            && scan_started_at_ms.saturating_sub(last_completed)
                < self.offload_priority.stale_candidate_reconcile_interval_ms
        {
            return Ok(EvictionBatch::default());
        }
        // force_scan bypasses the successful-pass interval, not the minimum
        // cadence. This prevents repeated mismatch signals from becoming a
        // tight bounded-query loop while an earlier pass is still settling.
        let last_started = self
            .stale_candidate_reconcile_started_at_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if last_completed != 0
            && scan_started_at_ms.saturating_sub(last_started)
                < STALE_CANDIDATE_RECONCILE_MIN_INTERVAL_MS
        {
            return Ok(EvictionBatch::default());
        }
        self.stale_candidate_reconcile_started_at_ms
            .store(scan_started_at_ms, std::sync::atomic::Ordering::Relaxed);

        let (candidate_keys, tracked_identities, legacy_tracked_spans) = {
            let mut clock = self.hot_replicas.clock.lock();
            (
                clock.reclaim_candidate_keys(
                    preferred_segment,
                    self.offload_priority.eviction_scan_limit,
                ),
                clock.tracked_allocation_identities(),
                clock.tracked_allocation_spans(),
            )
        };
        let mut outcome = EvictionBatch::default();
        if !candidate_keys.is_empty() {
            let current_routes = match self.route_ops.load_routes_bounded(&candidate_keys) {
                Ok(routes) => routes,
                Err(error) => {
                    warn!(
                        runtime = %self.runtime,
                        keys = candidate_keys.len(),
                        error = %error,
                        "stale/orphan reclaim pre-pass skipped after route lookup failure"
                    );
                    return Ok(EvictionBatch::default());
                }
            };
            for (key, current) in candidate_keys.iter().zip(current_routes) {
                outcome.merge(self.reclaim_stale_local_allocations_for_key(key, current.as_ref())?);
            }
        }
        let (pending_before, pending_evictions) = {
            let pending = self.pending_evictions.lock();
            (
                pending.len(),
                pending.keys().cloned().collect::<BTreeSet<_>>(),
            )
        };
        let candidates = self.allocator.lock().untracked_reconcile_candidates(
            &tracked_identities,
            &legacy_tracked_spans,
            &pending_evictions,
            scan_started_at_ms,
            preferred_segment,
            PENDING_EVICTION_CONFIRMATION_BATCH,
        );
        let allocator_candidate_count = candidates.len();
        for identity in candidates {
            self.begin_untracked_candidate_confirmation(&identity);
        }
        outcome.merge(self.process_pending_eviction_batch(PENDING_EVICTION_CONFIRMATION_BATCH)?);
        let pending_after = self.pending_evictions.lock().len();
        if allocator_candidate_count != 0
            || outcome.made_progress()
            || pending_before != pending_after
        {
            debug!(
                runtime = %self.runtime,
                clock_candidate_keys = candidate_keys.len(),
                allocator_candidates = allocator_candidate_count,
                pending_before,
                pending_after,
                released = outcome.evicted,
                force_scan,
                "bounded eviction guard reconciliation completed"
            );
        }
        self.stale_candidate_reconcile_completed_at_ms
            .store(now_ms(), std::sync::atomic::Ordering::Relaxed);
        Ok(outcome)
    }

    fn reclaim_stale_local_allocations_for_key(
        &self,
        key: &ObjectKey,
        current: Option<&ObjectRoute>,
    ) -> Result<EvictionBatch> {
        let candidates = {
            let clock = self.hot_replicas.clock.lock();
            clock.entry_ids_for_key(key)
        };
        if candidates.is_empty() {
            return Ok(EvictionBatch::default());
        }
        for candidate in candidates {
            if current
                .is_some_and(|route| route_references_clock_entry(route, &self.runtime, &candidate))
            {
                continue;
            }
            self.begin_historical_candidate_confirmation(&candidate);
        }
        self.process_pending_eviction_batch(PENDING_EVICTION_CONFIRMATION_BATCH)
    }

    fn reconcile_mismatched_victim(
        &self,
        victim: &ClockEntryId,
        route: &ObjectRoute,
    ) -> Result<EvictionAttempt> {
        let outcome = self
            .reclaim_stale_local_allocations_for_key(&victim.route_key, Some(route))?
            .as_attempt();
        if !outcome.made_progress() {
            self.sync_route(route);
        }
        Ok(outcome)
    }

    pub(super) fn evict_candidate(&self, victim: &ClockEntryId) -> Result<bool> {
        Ok(self.evict_candidate_with_outcome(victim)?.made_progress())
    }

    fn evict_candidate_with_outcome(&self, victim: &ClockEntryId) -> Result<EvictionAttempt> {
        let Some(route) = self.load_victim_route_bounded(&victim.route_key)? else {
            let outcome = self
                .reclaim_stale_local_allocations_for_key(&victim.route_key, None)?
                .as_attempt();
            if outcome.made_progress() {
                return Ok(outcome);
            }
            // A route miss starts exact confirmation, but does not itself prove
            // absence. Keep the CLOCK entry (or its pending token) meanwhile.
            self.hot_replicas
                .clock
                .lock()
                .mark_hot_keys(std::slice::from_ref(&victim.route_key));
            return Ok(EvictionAttempt::default());
        };
        if route.state != RouteState::Active || route.is_hard_pinned() {
            self.hot_replicas
                .clock
                .lock()
                .mark_hot_keys(std::slice::from_ref(&victim.route_key));
            return Ok(EvictionAttempt::default());
        }
        if self.replica_index_for_victim(&route, victim).is_none() {
            return self.reconcile_mismatched_victim(victim, &route);
        }
        let has_usable_cold_tier_device = self.has_usable_cold_tier_device()?;
        let cold_backing_not_on_disk = route.cold_backing.is_none()
            || route.cold_backing.as_ref().is_some_and(|backing| {
                backing.state == mooncake_store_core::ColdBackingState::PendingOffload
            });
        let delete_empty_route = cold_backing_not_on_disk && !has_usable_cold_tier_device;
        let route = if delete_empty_route {
            route
        } else {
            let Some(route) = self.ensure_materialized_cold_backing_for_eviction(&route)? else {
                return Ok(EvictionAttempt::default());
            };
            route
        };
        let Some(replica_index) = self.replica_index_for_victim(&route, victim) else {
            return self.reconcile_mismatched_victim(victim, &route);
        };
        let evicted =
            self.evict_route_replica(victim, &route, replica_index, delete_empty_route)?;
        Ok(EvictionAttempt {
            evicted,
            dropped_without_cold: evicted && delete_empty_route,
            ..EvictionAttempt::default()
        })
    }

    pub(super) fn has_local_cold_tier_work(&self) -> bool {
        cold_tier::cold_tier_enabled() && self.cold_tier_devices.has_any_local_backend()
    }

    fn load_victim_route_bounded(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Ok(self
            .route_ops
            .load_routes_bounded(std::slice::from_ref(key))?
            .into_iter()
            .next()
            .flatten())
    }

    fn has_usable_cold_tier_device(&self) -> Result<bool> {
        if !self.has_local_cold_tier_work() {
            return Ok(!self.cold_tier_devices.nof_targets.is_empty());
        }
        self.cold_tier_devices.has_usable_device()
    }

    fn replica_index_for_victim(
        &self,
        route: &ObjectRoute,
        victim: &ClockEntryId,
    ) -> Option<usize> {
        route.replicas.iter().position(|replica| {
            replica.owner == self.runtime
                && replica.segment_name == victim.segment_name
                && replica.segment_offset == victim.segment_offset
                && replica.length == self.clock_entry_length(victim)
                && replica.allocation_id == victim.allocation_id
        })
    }

    fn clock_entry_length(&self, victim: &ClockEntryId) -> u64 {
        self.hot_replicas
            .clock
            .lock()
            .entry_length(victim)
            .unwrap_or_default()
    }

    pub(super) fn evict_route_replica(
        &self,
        victim: &ClockEntryId,
        route: &ObjectRoute,
        replica_index: usize,
        delete_empty_route: bool,
    ) -> Result<bool> {
        let next =
            cold_tier::route_after_replica_eviction(route, replica_index, delete_empty_route);
        self.evict_route_replica_with_next(victim, route, replica_index, next)
    }

    fn evict_route_replica_with_next(
        &self,
        victim: &ClockEntryId,
        route: &ObjectRoute,
        replica_index: usize,
        next: Option<ObjectRoute>,
    ) -> Result<bool> {
        let Some(token) = self.begin_eviction(victim, route, replica_index, next.clone())? else {
            return Ok(false);
        };
        let cas = match next.as_ref() {
            Some(next_route) => {
                self.route_ops
                    .prune_route(&route.key, Some(route.version), next_route)
            }
            None => self.route_ops.delete_route(&route.key, Some(route.version)),
        };
        match cas {
            Ok(cas) if cas.applied => Ok(self.commit_eviction(&token)?.evicted),
            Ok(cas) => {
                self.abort_eviction(&token, cas.current.as_ref());
                Ok(false)
            }
            Err(error) => {
                self.defer_pending_eviction(
                    &token.identity,
                    PendingEvictionPhase::PendingConfirmation,
                );
                registry::record_eviction_guard_event("route_cas", "outcome_unknown");
                debug!(
                    runtime = %self.runtime,
                    key = %route.key.0,
                    segment = %token.identity.segment_name.0,
                    offset_bytes = token.identity.offset_bytes,
                    length_bytes = token.identity.length_bytes,
                    allocation_id = token.identity.allocation_id,
                    error = %error,
                    "route eviction CAS outcome is unknown; retaining pending token"
                );
                Ok(false)
            }
        }
    }

    fn begin_eviction(
        &self,
        victim: &ClockEntryId,
        route: &ObjectRoute,
        replica_index: usize,
        next_route: Option<ObjectRoute>,
    ) -> Result<Option<EvictionToken>> {
        let evicted_replica = route.replicas[replica_index].clone();
        let Some(allocation_id) = evicted_replica.allocation_id.filter(|id| *id != 0) else {
            return Ok(None);
        };
        if victim.allocation_id != Some(allocation_id)
            || self.read_pin_registry.is_pinned(
                &evicted_replica.segment_name,
                evicted_replica.segment_offset,
            )
        {
            return Ok(None);
        }
        let allocation = AllocationSpan {
            segment_name: evicted_replica.segment_name.clone(),
            offset_bytes: evicted_replica.segment_offset,
            length_bytes: evicted_replica.length,
        };
        let Some(identity) = self.allocator.lock().allocation_identity(&allocation) else {
            self.hot_replicas
                .clock
                .lock()
                .mark_hot_keys(std::slice::from_ref(&route.key));
            return Ok(None);
        };
        if identity.allocation_id != allocation_id {
            self.hot_replicas
                .clock
                .lock()
                .mark_hot_keys(std::slice::from_ref(&route.key));
            return Ok(None);
        }
        if self.delete_pending_contains(&identity) {
            return Ok(None);
        }
        let token = EvictionToken {
            identity: identity.clone(),
            kind: PendingEvictionKind::RouteCas,
            route_key: Some(route.key.clone()),
            expected_version: route.version,
            evicted_replica: Some(evicted_replica),
            clock_id: Some(victim.clone()),
            next_route,
        };
        let mut pending = self.pending_evictions.lock();
        if pending.contains_key(&identity) {
            return Ok(None);
        }
        if pending.len() >= PENDING_EVICTION_MAX_ENTRIES {
            debug!(
                runtime = %self.runtime,
                limit = PENDING_EVICTION_MAX_ENTRIES,
                "eviction prepare deferred because the pending token queue is full"
            );
            return Ok(None);
        }
        pending.insert(
            identity,
            PendingEviction {
                token: token.clone(),
                phase: PendingEvictionPhase::Prepared,
                confirmation_attempts: 0,
                next_attempt_at_ms: now_ms(),
                confirmation_in_progress: false,
                deferred: false,
            },
        );
        drop(pending);
        self.record_pending_eviction_metrics();
        Ok(Some(token))
    }

    fn begin_historical_candidate_confirmation(&self, victim: &ClockEntryId) {
        let Some(allocation_id) = victim.allocation_id.filter(|id| *id != 0) else {
            return;
        };
        let Some(length_bytes) = self.hot_replicas.clock.lock().entry_length(victim) else {
            return;
        };
        let allocation = AllocationSpan {
            segment_name: victim.segment_name.clone(),
            offset_bytes: victim.segment_offset,
            length_bytes,
        };
        let identity = {
            let allocator = self.allocator.lock();
            let Some(identity) = allocator.allocation_identity(&allocation) else {
                return;
            };
            if allocator.is_pending_allocation(&allocation, now_ms()) {
                return;
            }
            identity
        };
        if identity.allocation_id != allocation_id {
            return;
        }
        if self.delete_pending_contains(&identity) {
            return;
        }
        let mut pending = self.pending_evictions.lock();
        if pending.contains_key(&identity) {
            return;
        }
        if pending.len() >= PENDING_EVICTION_MAX_ENTRIES {
            return;
        }
        let token = EvictionToken {
            identity: identity.clone(),
            kind: PendingEvictionKind::ClockCandidate,
            route_key: Some(victim.route_key.clone()),
            expected_version: RouteVersion(0),
            evicted_replica: Some(ReplicaRoute {
                owner: self.runtime.clone(),
                segment_name: victim.segment_name.clone(),
                allocation_id: Some(allocation_id),
                offset: None,
                segment_offset: victim.segment_offset,
                length: length_bytes,
                checksum: None,
                tier: mooncake_store_core::ReplicaTier::Unknown,
                priority: u16::MAX,
            }),
            clock_id: Some(victim.clone()),
            next_route: None,
        };
        pending.insert(
            identity.clone(),
            PendingEviction {
                token,
                phase: PendingEvictionPhase::PendingConfirmation,
                confirmation_attempts: 0,
                next_attempt_at_ms: now_ms(),
                confirmation_in_progress: false,
                deferred: false,
            },
        );
        drop(pending);
        self.record_pending_eviction_metrics();
        registry::record_eviction_guard_event("clock_candidate", "pending_confirmation");
        debug!(
            runtime = %self.runtime,
            key = %victim.route_key.0,
            segment = %identity.segment_name.0,
            offset_bytes = identity.offset_bytes,
            length_bytes = identity.length_bytes,
            allocation_id = identity.allocation_id,
            "historical CLOCK candidate entered exact route confirmation"
        );
    }

    fn begin_untracked_candidate_confirmation(&self, identity: &AllocationIdentity) {
        if identity.allocation_id == 0
            || self
                .read_pin_registry
                .is_pinned(&identity.segment_name, identity.offset_bytes)
        {
            return;
        }
        let allocation = AllocationSpan {
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
        };
        {
            let allocator = self.allocator.lock();
            if allocator.allocation_identity(&allocation).as_ref() != Some(identity)
                || allocator.is_pending_allocation(&allocation, now_ms())
            {
                return;
            }
        }
        if self.delete_pending_contains(identity) {
            return;
        }
        let mut pending = self.pending_evictions.lock();
        if pending.contains_key(identity) {
            return;
        }
        if pending.len() >= PENDING_EVICTION_MAX_ENTRIES {
            return;
        }
        pending.insert(
            identity.clone(),
            PendingEviction {
                token: EvictionToken {
                    identity: identity.clone(),
                    kind: PendingEvictionKind::AllocationCandidate,
                    route_key: None,
                    expected_version: RouteVersion(0),
                    evicted_replica: None,
                    clock_id: None,
                    next_route: None,
                },
                phase: PendingEvictionPhase::PendingAllocationConfirmation,
                confirmation_attempts: 0,
                next_attempt_at_ms: now_ms(),
                confirmation_in_progress: false,
                deferred: false,
            },
        );
        drop(pending);
        self.record_pending_eviction_metrics();
        registry::record_eviction_guard_event("allocator_candidate", "pending_confirmation");
        debug!(
            runtime = %self.runtime,
            segment = %identity.segment_name.0,
            offset_bytes = identity.offset_bytes,
            length_bytes = identity.length_bytes,
            allocation_id = identity.allocation_id,
            "allocator candidate entered exact route confirmation"
        );
    }

    fn abort_eviction(&self, token: &EvictionToken, current: Option<&ObjectRoute>) {
        let was_guarded = self
            .pending_evictions
            .lock()
            .remove(&token.identity)
            .is_some_and(|entry| entry.phase != PendingEvictionPhase::Prepared);
        if was_guarded {
            self.record_pending_eviction_metrics();
            registry::record_eviction_guard_event("pending_token", "aborted");
        }
        if let Some(current) = current {
            self.sync_route(current);
        } else if let Some(route_key) = token.route_key.as_ref() {
            self.hot_replicas
                .clock
                .lock()
                .mark_hot_keys(std::slice::from_ref(route_key));
        }
    }

    fn record_pending_eviction_metrics(&self) {
        let mut prepared = 0usize;
        let mut ready_to_commit = 0usize;
        let mut pending_confirmation = 0usize;
        let mut pending_allocation_confirmation = 0usize;
        {
            let pending = self.pending_evictions.lock();
            for entry in pending.values() {
                match entry.phase {
                    PendingEvictionPhase::Prepared => prepared = prepared.saturating_add(1),
                    PendingEvictionPhase::ReadyToCommit => {
                        ready_to_commit = ready_to_commit.saturating_add(1)
                    }
                    PendingEvictionPhase::PendingConfirmation => {
                        pending_confirmation = pending_confirmation.saturating_add(1)
                    }
                    PendingEvictionPhase::PendingAllocationConfirmation => {
                        pending_allocation_confirmation =
                            pending_allocation_confirmation.saturating_add(1)
                    }
                }
            }
        }
        registry::set_eviction_guard_pending("prepared", prepared);
        registry::set_eviction_guard_pending("ready_to_commit", ready_to_commit);
        registry::set_eviction_guard_pending("pending_confirmation", pending_confirmation);
        registry::set_eviction_guard_pending(
            "pending_allocation_confirmation",
            pending_allocation_confirmation,
        );
    }

    fn commit_eviction(&self, token: &EvictionToken) -> Result<EvictionAttempt> {
        if self
            .read_pin_registry
            .is_pinned(&token.identity.segment_name, token.identity.offset_bytes)
        {
            self.defer_pending_eviction(&token.identity, PendingEvictionPhase::ReadyToCommit);
            return Ok(EvictionAttempt::default());
        }
        let was_guarded = self
            .pending_evictions
            .lock()
            .get(&token.identity)
            .is_some_and(|entry| entry.phase != PendingEvictionPhase::Prepared);
        let release_result = {
            let mut allocator = self.allocator.lock();
            match allocator.allocation_identity(&AllocationSpan {
                segment_name: token.identity.segment_name.clone(),
                offset_bytes: token.identity.offset_bytes,
                length_bytes: token.identity.length_bytes,
            }) {
                // An offload pin can keep an already-released allocation in the
                // allocator, so reconciliation may confirm it a second time.
                Some(current)
                    if current == token.identity
                        && allocator.release_deferred_until_unpin(&self.runtime, &current) =>
                {
                    Ok(("already_deferred", EvictionAttempt::default()))
                }
                Some(current) if current == token.identity => allocator
                    .release(
                        &self.runtime,
                        &token.identity.segment_name,
                        token.identity.offset_bytes,
                        token.identity.length_bytes,
                        token.identity.allocation_id,
                    )
                    .map(|()| ("released", EvictionAttempt::EVICTED)),
                // The last offload pin can drop while we confirm a candidate.
                // Retiring that stale token reclaims nothing. An applied route
                // CAS still counts even if another path freed the span first.
                Some(_) | None => {
                    let outcome = match token.kind {
                        PendingEvictionKind::RouteCas => EvictionAttempt::EVICTED,
                        PendingEvictionKind::ClockCandidate
                        | PendingEvictionKind::AllocationCandidate => {
                            EvictionAttempt::RETIRED_STALE
                        }
                    };
                    Ok(("identity_replaced", outcome))
                }
            }
        };
        let (release_outcome, outcome) = match release_result {
            Ok(outcome) => outcome,
            Err(error) => {
                self.defer_pending_eviction(&token.identity, PendingEvictionPhase::ReadyToCommit);
                registry::record_eviction_guard_event("local_commit", "release_deferred");
                debug!(
                    runtime = %self.runtime,
                    key = ?token.route_key,
                    segment = %token.identity.segment_name.0,
                    offset_bytes = token.identity.offset_bytes,
                    length_bytes = token.identity.length_bytes,
                    allocation_id = token.identity.allocation_id,
                    error = %error,
                    "eviction local commit deferred; retaining pending token"
                );
                return Ok(EvictionAttempt::default());
            }
        };
        if let Some(clock_id) = token.clock_id.as_ref() {
            self.hot_replicas.clock.lock().remove_id(clock_id);
        }
        self.pending_evictions.lock().remove(&token.identity);
        if was_guarded {
            self.record_pending_eviction_metrics();
            registry::record_eviction_guard_event("local_commit", release_outcome);
            debug!(
                runtime = %self.runtime,
                key = ?token.route_key,
                segment = %token.identity.segment_name.0,
                offset_bytes = token.identity.offset_bytes,
                length_bytes = token.identity.length_bytes,
                allocation_id = token.identity.allocation_id,
                outcome = release_outcome,
                "guarded eviction local commit completed"
            );
        }
        trace!(
            runtime = %self.runtime,
            key = ?token.route_key,
            segment = %token.identity.segment_name.0,
            offset_bytes = token.identity.offset_bytes,
            length_bytes = token.identity.length_bytes,
            expected_version = token.expected_version.0,
            route_deleted = token.kind == PendingEvictionKind::RouteCas && token.next_route.is_none(),
            "dram_eviction_complete"
        );
        Ok(outcome)
    }

    pub(super) fn defer_pending_eviction(
        &self,
        identity: &AllocationIdentity,
        phase: PendingEvictionPhase,
    ) {
        let (attempts, retry_limit, became_deferred) = {
            let mut pending = self.pending_evictions.lock();
            let Some(entry) = pending.get_mut(identity) else {
                return;
            };
            entry.phase = phase;
            entry.confirmation_in_progress = false;
            entry.confirmation_attempts = entry.confirmation_attempts.saturating_add(1);
            let retry_limit = self.offload_priority.pending_eviction_retry_limit.max(1);
            let delay_ms = if entry.confirmation_attempts >= retry_limit {
                // Keep the token after transient retries are exhausted, but do not
                // turn a persistent authority disagreement into a hot RPC loop.
                PENDING_EVICTION_RETRY_MAX_MS
            } else {
                let exponent = entry.confirmation_attempts.saturating_sub(1).min(7);
                PENDING_EVICTION_RETRY_BASE_MS
                    .saturating_mul(1u64 << exponent)
                    .min(PENDING_EVICTION_RETRY_MAX_MS)
            };
            entry.next_attempt_at_ms = now_ms().saturating_add(delay_ms);
            let became_deferred = entry.confirmation_attempts >= retry_limit && !entry.deferred;
            if became_deferred {
                entry.deferred = true;
            }
            (entry.confirmation_attempts, retry_limit, became_deferred)
        };
        if became_deferred {
            warn!(
                runtime = %self.runtime,
                segment = %identity.segment_name.0,
                offset_bytes = identity.offset_bytes,
                length_bytes = identity.length_bytes,
                allocation_id = identity.allocation_id,
                attempts,
                retry_limit,
                "reclaim pending remains deferred after bounded retries"
            );
        }
        self.record_pending_eviction_metrics();
    }

    pub(super) fn process_pending_evictions(&self, limit: usize) -> Result<usize> {
        Ok(self.process_pending_eviction_batch(limit)?.evicted)
    }

    fn process_pending_eviction_batch(&self, limit: usize) -> Result<EvictionBatch> {
        let now = now_ms();
        let work = {
            let mut pending = self.pending_evictions.lock();
            pending
                .values_mut()
                .filter(|entry| {
                    entry.phase != PendingEvictionPhase::Prepared
                        && !entry.confirmation_in_progress
                        && entry.next_attempt_at_ms <= now
                })
                .take(limit.max(1))
                .map(|entry| {
                    // Keep the claim through local commit. Only a deferred
                    // commit or confirmation should requeue the token.
                    entry.confirmation_in_progress = true;
                    (entry.token.clone(), entry.phase)
                })
                .collect::<Vec<_>>()
        };
        let mut committed = EvictionBatch::default();
        for (token, phase) in work {
            match phase {
                PendingEvictionPhase::Prepared => {
                    unreachable!("prepared tokens are not worker work")
                }
                PendingEvictionPhase::ReadyToCommit => {
                    committed.record(self.commit_eviction(&token)?);
                }
                PendingEvictionPhase::PendingConfirmation => {
                    let Some(route_key) = token.route_key.as_ref() else {
                        self.defer_pending_eviction(
                            &token.identity,
                            PendingEvictionPhase::PendingConfirmation,
                        );
                        continue;
                    };
                    let Some(evicted_replica) = token.evicted_replica.as_ref() else {
                        self.defer_pending_eviction(
                            &token.identity,
                            PendingEvictionPhase::PendingConfirmation,
                        );
                        continue;
                    };
                    match self
                        .route_ops
                        .confirm_replica_reference(route_key, evicted_replica)
                    {
                        Ok(mooncake_store_route::RouteReplicaReference::Referenced(route)) => {
                            registry::record_eviction_guard_event(
                                "route_confirmation",
                                "referenced",
                            );
                            debug!(
                                runtime = %self.runtime,
                                key = ?token.route_key,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                "exact route confirmation retained the allocation"
                            );
                            self.abort_eviction(&token, Some(&route));
                        }
                        Ok(mooncake_store_route::RouteReplicaReference::Absent) => {
                            registry::record_eviction_guard_event("route_confirmation", "absent");
                            debug!(
                                runtime = %self.runtime,
                                key = ?token.route_key,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                "exact route confirmation permits local commit"
                            );
                            committed.record(self.commit_eviction(&token)?);
                        }
                        Err(error) => {
                            self.defer_pending_eviction(
                                &token.identity,
                                PendingEvictionPhase::PendingConfirmation,
                            );
                            registry::record_eviction_guard_event(
                                "route_confirmation",
                                "indeterminate",
                            );
                            debug!(
                                runtime = %self.runtime,
                                key = ?token.route_key,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                error = %error,
                                "exact eviction confirmation is indeterminate; retaining token"
                            );
                        }
                    }
                }
                PendingEvictionPhase::PendingAllocationConfirmation => {
                    let identity = mooncake_store_core::AllocationRouteIdentity {
                        owner: self.runtime.clone(),
                        segment_name: token.identity.segment_name.clone(),
                        offset_bytes: token.identity.offset_bytes,
                        length_bytes: token.identity.length_bytes,
                        allocation_id: token.identity.allocation_id,
                    };
                    match self
                        .route_ops
                        .get_allocation_route_references_consistent(&[identity])
                    {
                        Ok(references)
                            if matches!(
                                references.as_slice(),
                                [mooncake_store_core::AllocationRouteReferenceState::Absent]
                            ) =>
                        {
                            registry::record_eviction_guard_event(
                                "allocation_confirmation",
                                "absent",
                            );
                            debug!(
                                runtime = %self.runtime,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                "allocator candidate is absent from every authority; committing release"
                            );
                            committed.record(self.commit_eviction(&token)?);
                        }
                        Ok(references)
                            if matches!(
                                references.as_slice(),
                                [mooncake_store_core::AllocationRouteReferenceState::Exact]
                            ) =>
                        {
                            self.defer_pending_eviction(
                                &token.identity,
                                PendingEvictionPhase::PendingAllocationConfirmation,
                            );
                            registry::record_eviction_guard_event(
                                "allocation_confirmation",
                                "referenced",
                            );
                            debug!(
                                runtime = %self.runtime,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                references = ?references,
                                "allocator candidate remains route-referenced; retaining token"
                            );
                        }
                        Ok(references)
                            if matches!(
                                references.as_slice(),
                                [mooncake_store_core::AllocationRouteReferenceState::Conflict]
                            ) =>
                        {
                            self.defer_pending_eviction(
                                &token.identity,
                                PendingEvictionPhase::PendingAllocationConfirmation,
                            );
                            registry::record_eviction_guard_event(
                                "allocation_confirmation",
                                "conflict",
                            );
                            debug!(
                                runtime = %self.runtime,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                references = ?references,
                                "allocator candidate authority results conflict; retaining token"
                            );
                        }
                        Ok(references) => {
                            self.defer_pending_eviction(
                                &token.identity,
                                PendingEvictionPhase::PendingAllocationConfirmation,
                            );
                            registry::record_eviction_guard_event(
                                "allocation_confirmation",
                                "invalid_response",
                            );
                            debug!(
                                runtime = %self.runtime,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                references = ?references,
                                "allocation reference response length was indeterminate; retaining token"
                            );
                        }
                        Err(error) => {
                            self.defer_pending_eviction(
                                &token.identity,
                                PendingEvictionPhase::PendingAllocationConfirmation,
                            );
                            registry::record_eviction_guard_event(
                                "allocation_confirmation",
                                "indeterminate",
                            );
                            debug!(
                                runtime = %self.runtime,
                                segment = %token.identity.segment_name.0,
                                offset_bytes = token.identity.offset_bytes,
                                length_bytes = token.identity.length_bytes,
                                allocation_id = token.identity.allocation_id,
                                error = %error,
                                "allocation reference confirmation is indeterminate; retaining token"
                            );
                        }
                    }
                }
            }
        }
        Ok(committed)
    }

    pub(super) fn current_materialized_route(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        let Some(route) = self
            .route_ops
            .load_routes_bounded(std::slice::from_ref(key))?
            .into_iter()
            .next()
            .flatten()
        else {
            self.hot_replicas.remove_key(key);
            return Ok(None);
        };
        self.sync_route(&route);
        if route.state == RouteState::Active && cold_tier::has_materialized_cold_backing(&route) {
            Ok(Some(route))
        } else {
            Ok(None)
        }
    }

    pub(super) fn rebuild_clock(&self) -> Result<()> {
        let tracker = OperationTracker::new("storage_owner_rebuild_clock");
        let result = (|| {
            let mut clock = StorageClockState::for_runtime(&self.runtime);
            let mut route_count = 0usize;
            self.route_ops.visit_routes_by_replica_owner_consistent(
                &self.runtime,
                &mut |route| {
                    clock.track_route(&route, &self.runtime);
                    route_count = route_count.saturating_add(1);
                    Ok(())
                },
            )?;
            self.hot_replicas.replace_clock(clock);
            debug!(
                runtime = %self.runtime,
                routes = route_count,
                "storage-owner rebuilt eviction clock"
            );
            Ok(())
        })();
        tracker.finish(&result, 0);
        result
    }
}

fn route_storage_bytes(route: &ObjectRoute, runtime: &ClientRuntimeId) -> u64 {
    route
        .replicas
        .iter()
        .filter(|replica| replica.owner == *runtime)
        .map(|replica| replica.length)
        .sum()
}

fn route_references_clock_entry(
    route: &ObjectRoute,
    runtime: &ClientRuntimeId,
    entry: &ClockEntryId,
) -> bool {
    route.replicas.iter().any(|replica| {
        replica.owner == *runtime
            && replica.segment_name == entry.segment_name
            && replica.segment_offset == entry.segment_offset
            && replica.allocation_id == entry.allocation_id
    })
}

pub(in crate::client) fn nof_backing_clock_segment(target_id: &str) -> SegmentName {
    SegmentName::new(format!("__nof_backing__/{target_id}"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadCreditPolicy {
    Respect,
    AllowOneOverride,
}

enum ClockChoice {
    Cold(ClockEntryId),
    Protected(ClockEntryId),
}

impl ClockChoice {
    fn id(&self) -> &ClockEntryId {
        match self {
            Self::Cold(id) | Self::Protected(id) => id,
        }
    }
}

struct ClockScan {
    ring_len: usize,
    saw_protected: bool,
    remember_read: bool,
    first_read: Option<(usize, ClockEntryId)>,
    last_read: Option<(usize, ClockEntryId)>,
}

impl ClockScan {
    fn new(ring_len: usize) -> Self {
        Self {
            ring_len,
            saw_protected: false,
            remember_read: false,
            first_read: None,
            last_read: None,
        }
    }
}

impl StorageClockState {
    const READ_HOT_CLOCK_CREDIT: u8 = 2;
    const BASE_CLOCK_PASSES: usize = Self::READ_HOT_CLOCK_CREDIT as usize + 1;
    // A single selection can extend the base scan when hits restore credits.
    // Its 5N slot limit is independent of the outer candidate budget.
    const MAX_CLOCK_PASSES: usize = 5;
    const REMEMBER_ON_PASS: usize = Self::MAX_CLOCK_PASSES - 1;

    fn for_runtime(runtime: &ClientRuntimeId) -> Self {
        Self {
            hand: runtime_clock_cursor(runtime, 0x6576_6963_7469_6f6e),
            stale_reclaim_hand: runtime_clock_cursor(runtime, 0x7374_616c_655f_6763),
            ..Self::default()
        }
    }

    fn base_scan_steps(&self) -> usize {
        self.entries.len().saturating_mul(Self::BASE_CLOCK_PASSES)
    }

    pub(super) fn tracked_replica_count_excluding(
        &self,
        excluded: &BTreeSet<ClockEntryId>,
    ) -> usize {
        self.by_id
            .keys()
            .filter(|id| !excluded.contains(*id))
            .count()
    }

    fn entry_length(&self, id: &ClockEntryId) -> Option<u64> {
        self.by_id
            .get(id)
            .and_then(|index| self.entries.get(*index))
            .and_then(Option::as_ref)
            .map(|entry| entry.length_bytes)
    }

    fn entry_ids_for_key(&self, key: &ObjectKey) -> Vec<ClockEntryId> {
        self.by_key
            .get(key)
            .into_iter()
            .flat_map(|indices| indices.iter())
            .filter_map(|index| self.entries.get(*index).and_then(Option::as_ref))
            .map(|entry| entry.id.clone())
            .collect()
    }

    fn reclaim_candidate_keys(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        limit: usize,
    ) -> Vec<ObjectKey> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        let mut keys = Vec::new();
        let mut seen = BTreeSet::new();
        let limit = limit.max(1);
        for _ in 0..limit {
            let index = self.stale_reclaim_hand % self.entries.len();
            self.stale_reclaim_hand = (self.stale_reclaim_hand + 1) % self.entries.len();
            let Some(entry) = self.entries[index].as_ref() else {
                continue;
            };
            if preferred_segment.is_some_and(|segment| entry.id.segment_name != *segment) {
                continue;
            }
            if seen.insert(entry.id.route_key.clone()) {
                keys.push(entry.id.route_key.clone());
            }
        }
        keys
    }

    #[cfg(test)]
    pub(super) fn allocation_spans_for_key(&self, key: &ObjectKey) -> BTreeSet<AllocationSpan> {
        self.by_key
            .get(key)
            .into_iter()
            .flat_map(|indices| indices.iter())
            .filter_map(|index| self.entries.get(*index).and_then(Option::as_ref))
            .map(|entry| AllocationSpan {
                segment_name: entry.id.segment_name.clone(),
                offset_bytes: entry.id.segment_offset,
                length_bytes: entry.length_bytes,
            })
            .collect()
    }

    pub(super) fn track_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.track_route_with_fresh_write(route, runtime, false);
    }

    fn track_fresh_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.track_route_with_fresh_write(route, runtime, true);
    }

    fn track_route_with_fresh_write(
        &mut self,
        route: &ObjectRoute,
        runtime: &ClientRuntimeId,
        fresh_write: bool,
    ) {
        let has_local_replica = route
            .replicas
            .iter()
            .any(|replica| replica.owner == *runtime);
        let pending_hot = has_local_replica && self.pending_hot_keys.remove(&route.key);
        for replica in route
            .replicas
            .iter()
            .filter(|replica| replica.owner == *runtime)
        {
            self.upsert_replica(route, replica, fresh_write, pending_hot);
        }
    }

    fn untrack_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        for replica in route
            .replicas
            .iter()
            .filter(|replica| replica.owner == *runtime)
        {
            self.remove_id(&ClockEntryId {
                route_key: route.key.clone(),
                segment_name: replica.segment_name.clone(),
                segment_offset: replica.segment_offset,
                allocation_id: replica.allocation_id,
            });
        }
    }

    fn sync_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.remove_key(&route.key);
        self.track_route(route, runtime);
    }

    fn sync_fresh_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.remove_key(&route.key);
        self.track_fresh_route(route, runtime);
    }

    fn sync_nof_route(
        &mut self,
        route: &ObjectRoute,
        runtime: &ClientRuntimeId,
        fresh_write: bool,
    ) {
        self.remove_key(&route.key);
        let Some(backing) = route
            .nof_backing
            .as_ref()
            .filter(|backing| backing.state == mooncake_store_core::ColdBackingState::Materialized)
        else {
            return;
        };
        let local_targets = backing
            .all_targets()
            .map(|(target_id, owner, locator)| (owner, target_id, locator))
            .filter(|(owner, _, _)| *owner == runtime)
            .collect::<Vec<_>>();
        if local_targets.is_empty() {
            return;
        }
        let pending_hot = self.pending_hot_keys.remove(&route.key);
        for (owner, target_id, _) in local_targets {
            self.upsert_replica(
                route,
                &ReplicaRoute {
                    allocation_id: None,
                    owner: owner.clone(),
                    segment_name: nof_backing_clock_segment(target_id),
                    offset: None,
                    segment_offset: 0,
                    length: backing.length,
                    checksum: backing.checksum,
                    tier: ReplicaTier::File,
                    priority: 0,
                },
                fresh_write,
                pending_hot,
            );
        }
        self.pending_hot_keys.remove(&route.key);
    }

    pub(super) fn mark_hot_keys(&mut self, keys: &[ObjectKey]) -> RouteTrafficReport {
        self.mark_hot_keys_inner(keys, true)
    }

    /// Marks existing entries without retaining misses for a later route synchronization.
    /// NoF traffic uses this to keep unrelated hot keys out of the NoF clock.
    fn mark_tracked_hot_keys(&mut self, keys: &[ObjectKey]) -> RouteTrafficReport {
        if self.by_key.is_empty() {
            return RouteTrafficReport::new(keys.len(), 0);
        }
        self.mark_hot_keys_inner(keys, false)
    }

    fn mark_hot_keys_inner(
        &mut self,
        keys: &[ObjectKey],
        remember_untracked: bool,
    ) -> RouteTrafficReport {
        let mut slots = Vec::new();
        let mut bytes = 0u64;
        for key in keys {
            let mut tracked = false;
            if let Some(indices) = self.by_key.get(key) {
                for index in indices {
                    if let Some(entry) = self.entries.get(*index).and_then(Option::as_ref) {
                        tracked = true;
                        bytes = bytes.saturating_add(entry.length_bytes);
                        slots.push(*index);
                    }
                }
            }
            if tracked {
                self.pending_hot_keys.remove(key);
            } else if remember_untracked {
                self.pending_hot_keys.insert(key.clone());
            }
        }
        for index in slots {
            if let Some(entry) = self.entries.get_mut(index).and_then(Option::as_mut) {
                entry.hot = true;
                entry.hot_credit = Self::READ_HOT_CLOCK_CREDIT;
                entry.fresh_write = false;
            }
        }
        RouteTrafficReport::new(keys.len(), bytes)
    }

    #[cfg(test)]
    fn pick_victim(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        policy: ColdTierEvictionPriorityPolicy,
        scan_limit: usize,
    ) -> Option<ClockEntryId> {
        self.pick_victim_with_protected_keys(
            preferred_segment,
            policy,
            scan_limit,
            &BTreeSet::new(),
        )
    }

    fn pick_victim_with_protected_keys(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        policy: ColdTierEvictionPriorityPolicy,
        scan_limit: usize,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Option<ClockEntryId> {
        match policy {
            ColdTierEvictionPriorityPolicy::Clock => {
                self.pick_victim_clock_with_protected_keys(preferred_segment, protected_keys)
            }
            ColdTierEvictionPriorityPolicy::ColdestLargestFirst => self
                .pick_victim_coldest_largest_first(preferred_segment, scan_limit, protected_keys),
        }
    }

    #[cfg(test)]
    pub(super) fn pick_victim_clock(
        &mut self,
        preferred_segment: Option<&SegmentName>,
    ) -> Option<ClockEntryId> {
        self.pick_victim_clock_with_protected_keys(preferred_segment, &BTreeSet::new())
    }

    fn pick_victim_clock_with_protected_keys(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Option<ClockEntryId> {
        let mut scan = ClockScan::new(self.entries.len());
        self.scan_clock_with_protected_keys(
            preferred_segment,
            self.base_scan_steps(),
            &mut scan,
            protected_keys,
        )
    }

    #[cfg(test)]
    fn scan_clock(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        limit: usize,
        scan: &mut ClockScan,
    ) -> Option<ClockEntryId> {
        self.scan_clock_with_protected_keys(preferred_segment, limit, scan, &BTreeSet::new())
    }

    fn scan_clock_with_protected_keys(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        limit: usize,
        scan: &mut ClockScan,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Option<ClockEntryId> {
        if scan.ring_len == 0 {
            return None;
        }
        // remove_id leaves holes. Slots must not move or disappear during a
        // handoff. Appended slots belong to the next selection.
        debug_assert!(scan.ring_len <= self.entries.len());
        self.hand %= scan.ring_len;
        let mut last_read = None;
        for _ in 0..limit {
            let index = self.hand;
            self.hand += 1;
            if self.hand == scan.ring_len {
                self.hand = 0;
            }
            let Some(entry) = self.entries[index].as_mut() else {
                continue;
            };
            if preferred_segment.is_some_and(|segment| entry.id.segment_name != *segment) {
                continue;
            }
            if protected_keys.contains(&entry.id.route_key) {
                continue;
            }
            if entry.hot_credit > 0 {
                if scan.remember_read {
                    if scan.first_read.is_none() {
                        scan.first_read = Some((index, entry.id.clone()));
                    } else {
                        last_read = Some(index);
                    }
                }
                scan.saw_protected = true;
                entry.hot_credit -= 1;
                entry.hot = entry.hot_credit > 0;
                continue;
            }
            if entry.fresh_write {
                scan.saw_protected = true;
                entry.fresh_write = false;
                continue;
            }
            return Some(entry.id.clone());
        }
        // The last matching replica has the shortest window for another hit
        // after its final visit. Copy its identity only once per locked chunk.
        if let Some(index) = last_read {
            scan.last_read = self.entries[index]
                .as_ref()
                .map(|entry| (index, entry.id.clone()));
        }
        None
    }

    fn upsert_replica(
        &mut self,
        route: &ObjectRoute,
        replica: &ReplicaRoute,
        fresh_write: bool,
        pending_hot: bool,
    ) {
        let id = ClockEntryId {
            route_key: route.key.clone(),
            segment_name: replica.segment_name.clone(),
            segment_offset: replica.segment_offset,
            allocation_id: replica.allocation_id,
        };
        if let Some(index) = self.by_id.get(&id).copied() {
            if let Some(entry) = self.entries.get_mut(index).and_then(Option::as_mut) {
                entry.length_bytes = replica.length;
                if pending_hot {
                    entry.hot = true;
                    entry.hot_credit = Self::READ_HOT_CLOCK_CREDIT;
                    entry.fresh_write = false;
                } else if fresh_write && entry.hot_credit == 0 {
                    entry.fresh_write = true;
                }
            }
            return;
        }
        let hot_credit = if pending_hot {
            Self::READ_HOT_CLOCK_CREDIT
        } else {
            0
        };
        let entry = ClockEntry {
            id: id.clone(),
            length_bytes: replica.length,
            hot: hot_credit > 0,
            hot_credit,
            fresh_write: fresh_write && hot_credit == 0,
        };
        // Vacancies are recorded when an entry is removed. Searching entries
        // here makes a hole-free fill quadratic in the resident replica count.
        let index = self.free_slots.pop().unwrap_or(self.entries.len());
        if index == self.entries.len() {
            self.entries.push(Some(entry));
        } else {
            self.entries[index] = Some(entry);
        }
        self.by_id.insert(id.clone(), index);
        self.by_key.entry(id.route_key).or_default().push(index);
    }

    fn remove_key(&mut self, key: &ObjectKey) {
        let indices = self.by_key.remove(key).unwrap_or_default();
        for index in indices {
            if let Some(entry) = self.entries.get_mut(index).and_then(Option::take) {
                self.by_id.remove(&entry.id);
                self.free_slots.push(index);
            }
        }
    }

    fn remove_id(&mut self, id: &ClockEntryId) {
        let Some(index) = self.by_id.remove(id) else {
            return;
        };
        // Scans retain slot indices across handoffs. Never compact or shrink
        // here. Whole-ring replacement must hold the selection lock.
        self.entries[index] = None;
        self.free_slots.push(index);
        if let Some(indices) = self.by_key.get_mut(&id.route_key) {
            indices.retain(|candidate| *candidate != index);
            if indices.is_empty() {
                self.by_key.remove(&id.route_key);
            }
        }
    }

    pub(super) fn tracked_allocation_spans(&self) -> BTreeSet<AllocationSpan> {
        self.entries
            .iter()
            .filter_map(Option::as_ref)
            .map(|entry| AllocationSpan {
                segment_name: entry.id.segment_name.clone(),
                offset_bytes: entry.id.segment_offset,
                length_bytes: entry.length_bytes,
            })
            .collect()
    }

    fn tracked_allocation_identities(&self) -> BTreeSet<AllocationIdentity> {
        self.entries
            .iter()
            .filter_map(Option::as_ref)
            .filter_map(|entry| {
                entry
                    .id
                    .allocation_id
                    .filter(|allocation_id| *allocation_id != 0)
                    .map(|allocation_id| AllocationIdentity {
                        segment_name: entry.id.segment_name.clone(),
                        offset_bytes: entry.id.segment_offset,
                        length_bytes: entry.length_bytes,
                        allocation_id,
                    })
            })
            .collect()
    }

    fn pick_victim_coldest_largest_first(
        &mut self,
        preferred_segment: Option<&SegmentName>,
        scan_limit: usize,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Option<ClockEntryId> {
        if self.entries.is_empty() {
            return None;
        }
        let limit = scan_limit.max(1).min(self.base_scan_steps().max(1));
        let mut selected: Option<(ClockEntryId, u64)> = None;
        for _ in 0..limit {
            let index = self.hand % self.entries.len();
            self.hand = (self.hand + 1) % self.entries.len();
            let Some(entry) = self.entries[index].as_mut() else {
                continue;
            };
            if preferred_segment.is_some_and(|segment| entry.id.segment_name != *segment) {
                continue;
            }
            if protected_keys.contains(&entry.id.route_key) {
                continue;
            }
            if entry.hot {
                entry.hot = false;
                continue;
            }
            match selected.as_ref() {
                Some((_, length)) if *length >= entry.length_bytes => {}
                _ => selected = Some((entry.id.clone(), entry.length_bytes)),
            }
        }
        selected.map(|(id, _)| id)
    }
}

#[allow(dead_code)]
impl HotReplicaTracker {
    pub(super) const CLOCK_SCAN_CHUNK: usize = 4096;

    pub(super) fn for_runtime(runtime: &ClientRuntimeId) -> Self {
        Self {
            selection: Mutex::new(()),
            clock: Mutex::new(StorageClockState::for_runtime(runtime)),
            #[cfg(test)]
            before_handoff: Mutex::new(None),
        }
    }

    // Preserve the existing outer retry limit. Each attempt can run a full
    // selection, so this counts candidates, not slots inspected.
    pub(super) fn candidate_budget(&self) -> usize {
        const ATTEMPTS_PER_SLOT: usize = 3;
        self.clock
            .lock()
            .entries
            .len()
            .saturating_mul(ATTEMPTS_PER_SLOT)
    }

    fn track_route(&self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.clock.lock().track_route(route, runtime);
    }

    fn untrack_route(&self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.clock.lock().untrack_route(route, runtime);
    }

    fn sync_route(&self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        self.clock.lock().sync_route(route, runtime);
    }

    fn sync_routes(&self, routes: &[ObjectRoute], runtime: &ClientRuntimeId) {
        let mut clock = self.clock.lock();
        for route in routes {
            clock.sync_route(route, runtime);
        }
    }

    pub(super) fn sync_nof_routes(&self, routes: &[ObjectRoute], runtime: &ClientRuntimeId) {
        let mut clock = self.clock.lock();
        for route in routes {
            clock.sync_nof_route(route, runtime, false);
        }
    }

    fn mark_hot_keys(&self, keys: &[ObjectKey]) {
        self.clock.lock().mark_hot_keys(keys);
    }

    pub(super) fn pick_victim(
        &self,
        preferred_segment: Option<&SegmentName>,
        policy: ColdTierEvictionPriorityPolicy,
        scan_limit: usize,
    ) -> Option<ClockEntryId> {
        match self.select_victim_with_protected_keys(
            preferred_segment,
            policy,
            scan_limit,
            ReadCreditPolicy::Respect,
            &BTreeSet::new(),
        ) {
            Some(ClockChoice::Cold(id)) => Some(id),
            _ => None,
        }
    }

    #[cfg(test)]
    fn select_victim(
        &self,
        preferred_segment: Option<&SegmentName>,
        policy: ColdTierEvictionPriorityPolicy,
        scan_limit: usize,
        read_credits: ReadCreditPolicy,
    ) -> Option<ClockChoice> {
        self.select_victim_with_protected_keys(
            preferred_segment,
            policy,
            scan_limit,
            read_credits,
            &BTreeSet::new(),
        )
    }

    fn select_victim_with_protected_keys(
        &self,
        preferred_segment: Option<&SegmentName>,
        policy: ColdTierEvictionPriorityPolicy,
        scan_limit: usize,
        read_credits: ReadCreditPolicy,
        protected_keys: &BTreeSet<&ObjectKey>,
    ) -> Option<ClockChoice> {
        let _selection = self.selection.lock();
        let mut clock = self.clock.lock();
        if policy != ColdTierEvictionPriorityPolicy::Clock
            || clock.base_scan_steps() <= Self::CLOCK_SCAN_CHUNK
        {
            return clock
                .pick_victim_with_protected_keys(
                    preferred_segment,
                    policy,
                    scan_limit,
                    protected_keys,
                )
                .map(ClockChoice::Cold);
        }

        let mut scan = ClockScan::new(clock.entries.len());
        for pass in 1..=StorageClockState::MAX_CLOCK_PASSES {
            // A hit between chunks can restore both credits. Only extend the
            // scan if a matching entry was still protected on the last pass.
            if pass > StorageClockState::BASE_CLOCK_PASSES && !scan.saw_protected {
                break;
            }
            scan.saw_protected = false;
            // Remember both ends of the matching set before the final pass.
            // A cold alternative still takes priority.
            scan.remember_read = read_credits == ReadCreditPolicy::AllowOneOverride
                && pass == StorageClockState::REMEMBER_ON_PASS;
            let mut remaining = scan.ring_len;
            while remaining > 0 {
                if pass != 1 || remaining != scan.ring_len {
                    #[cfg(test)]
                    if let Some(hook) = self.before_handoff.lock().as_mut() {
                        hook(&mut clock);
                    }
                    parking_lot::MutexGuard::bump(&mut clock);
                    // A shorter ring invalidates both the cursor and any saved victim.
                    if clock.entries.len() < scan.ring_len {
                        return None;
                    }
                }
                let steps = remaining.min(Self::CLOCK_SCAN_CHUNK);
                if let Some(victim) = clock.scan_clock_with_protected_keys(
                    preferred_segment,
                    steps,
                    &mut scan,
                    protected_keys,
                ) {
                    return Some(ClockChoice::Cold(victim));
                }
                remaining -= steps;
            }
        }
        // On a sparse ring even the last match can be hit again before the
        // scan ends. Keep the first as a backup, but return at most one victim.
        for (index, id) in [scan.last_read, scan.first_read].into_iter().flatten() {
            let Some(entry) = clock.entries.get(index).and_then(Option::as_ref) else {
                continue;
            };
            // Full credit means a newer hit since the final visit.
            if entry.id == id
                && !entry.fresh_write
                && entry.hot_credit != StorageClockState::READ_HOT_CLOCK_CREDIT
            {
                clock.hand = (index + 1) % scan.ring_len;
                return Some(ClockChoice::Protected(id));
            }
        }
        None
    }

    pub(super) fn replace_clock(&self, clock: StorageClockState) {
        let _selection = self.selection.lock();
        *self.clock.lock() = clock;
    }

    pub(super) fn remove_id(&self, id: &ClockEntryId) {
        self.clock.lock().remove_id(id);
    }

    pub(super) fn remove_key(&self, key: &ObjectKey) {
        self.clock.lock().remove_key(key);
    }

    fn rebuild(&self, routes: &[ObjectRoute], runtime: &ClientRuntimeId) {
        let mut clock = StorageClockState::for_runtime(runtime);
        for route in routes {
            clock.track_route(route, runtime);
        }
        self.replace_clock(clock);
    }
}

fn runtime_clock_cursor(runtime: &ClientRuntimeId, salt: u64) -> usize {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

    let mut hash = FNV_OFFSET_BASIS;
    for byte in salt
        .to_le_bytes()
        .into_iter()
        .chain(runtime.storage_key().bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^= hash >> 31;
    (hash as usize) & (usize::MAX >> 1)
}

#[allow(dead_code)]
impl StoreState {
    pub(super) fn reclaim_queue_snapshot(&self, now_ms: u64) -> ReclaimQueueSnapshot {
        let mut snapshot = ReclaimQueueSnapshot {
            total_pending: self.pending_reclaims.len(),
            ..ReclaimQueueSnapshot::default()
        };
        for reclaim in &self.pending_reclaims {
            if reclaim.due_at_ms <= now_ms {
                snapshot.due = snapshot.due.saturating_add(1);
            }
            if reclaim.cold_backing.is_some() {
                snapshot.cold_backing_reclaims = snapshot.cold_backing_reclaims.saturating_add(1);
            } else {
                snapshot.hot_segment_reclaims = snapshot.hot_segment_reclaims.saturating_add(1);
            }
            *snapshot
                .by_qos_tier
                .entry(reclaim.qos_tier.clone())
                .or_default() += 1;
            *snapshot
                .by_policy_rank
                .entry(reclaim.policy_rank)
                .or_default() += 1;
        }
        snapshot
    }
}

fn watermark_bytes(capacity_bytes: u64, percent: u8) -> u64 {
    if percent == 0 || capacity_bytes == 0 {
        return 0;
    }
    capacity_bytes.saturating_mul(percent as u64).div_ceil(100)
}

fn remote_segment_cache_refreshable(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::Transport(_) | StoreError::NotFound(_) | StoreError::InvalidState(_)
    )
}

pub(super) fn remote_segment_cache_stale(error: &StoreError) -> bool {
    match error {
        StoreError::Transport(message)
        | StoreError::NotFound(message)
        | StoreError::InvalidState(message) => {
            message.contains("segment handle")
                || message.contains("is outside segment")
                || message.contains("has no published storage target chunks")
                || message.contains("crosses an unpublished target chunk")
                || message.contains("target chunks are not contiguous")
                || message.contains("target chunk has zero length")
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
