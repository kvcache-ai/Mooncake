use super::cold_tier::payload_checksum;
use super::StoreClient;
use crate::memory::{RegionAllocation, ScratchReservation};
use crate::observability::{registry, OperationTracker};
use mooncake_store_core::{
    ClientLease, ObjectKey, ObjectRoute, ReplicaRoute, Result, RouteVersion, StoreError,
};
use mooncake_store_route::{RouteHitReporter, RouteOperations};
use std::collections::VecDeque;
use std::ffi::c_void;
use std::ptr;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub(super) struct ResolvedObject {
    pub(super) tenant: String,
    pub(super) key: String,
    pub(super) route: ObjectRoute,
    pub(super) replica: ReplicaRoute,
    pub(super) fallback_replicas: VecDeque<ReplicaRoute>,
    /// Request-local NoF read descriptor. It must never be published through RouteOperations.
    pub(super) transient_nof_read: Option<mooncake_store_core::ColdBackingRoute>,
}

pub(super) fn copy_into_region(allocation: RegionAllocation, value: &[u8]) {
    unsafe {
        ptr::copy_nonoverlapping(value.as_ptr(), allocation.addr.cast::<u8>(), value.len());
    }
}

pub(super) fn record_success_metric(operation: &'static str, bytes_in: u64, bytes_out: u64) {
    let result: Result<()> = Ok(());
    OperationTracker::new(operation)
        .input_bytes(bytes_in)
        .finish(&result, bytes_out);
}

pub(super) fn next_route_version(
    current: Option<&ObjectRoute>,
    route_ops: &RouteOperations,
    key: &ObjectKey,
) -> RouteVersion {
    route_ops.next_route_version(current, key)
}

pub(super) fn next_route_versions(
    current: &[Option<ObjectRoute>],
    route_ops: &RouteOperations,
    keys: &[ObjectKey],
) -> Vec<RouteVersion> {
    route_ops.next_route_versions(current, keys)
}

pub(super) fn validate_replica_checksum(replica: &ReplicaRoute, payload: &[u8]) -> Result<()> {
    let Some(expected) = replica.checksum else {
        registry::record_checksum_validation("missing");
        return Ok(());
    };
    let actual = payload_checksum(payload);
    if actual == expected {
        registry::record_checksum_validation("ok");
        return Ok(());
    }
    registry::record_checksum_validation("mismatch");
    Err(StoreError::InvalidState(format!(
        "checksum mismatch for {}:{} expected={} actual={}",
        replica.owner, replica.segment_name.0, expected, actual
    )))
}

#[allow(dead_code)]
pub(super) fn flatten_slices(buffers: &[&[u8]]) -> Vec<u8> {
    let total = buffers.iter().map(|buffer| buffer.len()).sum();
    let mut payload = Vec::with_capacity(total);
    for buffer in buffers {
        payload.extend_from_slice(buffer);
    }
    payload
}

pub(super) fn scatter_into_buffers(payload: &[u8], buffers: &mut [&mut [u8]]) {
    let mut cursor = 0usize;
    for buffer in buffers {
        if cursor >= payload.len() {
            buffer.fill(0);
            continue;
        }
        let remaining = payload.len() - cursor;
        let to_copy = remaining.min(buffer.len());
        buffer[..to_copy].copy_from_slice(&payload[cursor..cursor + to_copy]);
        if to_copy < buffer.len() {
            buffer[to_copy..].fill(0);
        }
        cursor += to_copy;
    }
}

pub(super) fn compatibility_matches(left: &ClientLease, right: &ClientLease) -> bool {
    left.compatibility.is_compatible_with(&right.compatibility)
}

pub(super) fn should_mark_runtime_suspect_after_allocator_error(error: &StoreError) -> bool {
    matches!(error, StoreError::Transport(_) | StoreError::Unsupported(_))
}

pub(super) fn control_bind_host(rpc_address: &str) -> String {
    if rpc_address.is_empty() {
        return "127.0.0.1".to_string();
    }
    rpc_address
        .rsplit_once(':')
        .map(|(host, _)| host)
        .filter(|host| !host.is_empty() && *host != "0.0.0.0" && *host != "::")
        .unwrap_or("127.0.0.1")
        .to_string()
}

pub(super) fn align_up_u64(value: u64, alignment: u64) -> u64 {
    let mask = alignment.saturating_sub(1);
    value.saturating_add(mask) & !mask
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should advance")
        .as_millis() as u64
}

impl StoreClient {
    pub(super) fn route_ops(&self) -> RouteOperations {
        RouteOperations::new(self.route_directory.clone(), self.lease.clone())
    }

    pub fn wait_for_restore_promotions(&self) {
        crate::client::cold_tier::wait_for_restore_promotions(self);
    }

    pub fn local_memory_base_addr(&self) -> Result<*mut c_void> {
        self.ensure_local_memory()?;
        let segment = self.segment_name()?;
        let state = self.state.lock();
        state.memory_ref()?.storage_address(&segment, 0)
    }

    pub fn local_memory_registration_bytes(&self) -> u64 {
        let total = self
            .local_memory
            .storage_bytes
            .saturating_add(self.local_memory.scratch_bytes);
        u64::try_from(total).unwrap_or(u64::MAX)
    }

    pub fn local_scratch_capacity_bytes(&self) -> usize {
        self.local_memory.scratch_bytes
    }

    pub fn plan_local_scratch(&self, len: usize) -> Result<ScratchReservation> {
        let state = self.state.lock();
        state.memory_ref()?.plan_scratch(&[len.max(1)])
    }

    pub fn registered_buffer_size(&self, buffer: *mut c_void) -> Result<usize> {
        let state = self.state.lock();
        state.registered_buffer_size(buffer)
    }
}

impl RouteHitReporter for StoreClient {
    fn report_route_hits(&self, routes: &[&ObjectRoute]) {
        self.report_route_hits_best_effort(routes.iter().copied());
    }
}
