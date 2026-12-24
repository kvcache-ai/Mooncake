use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::c_void;
use std::ops::Deref;
use std::ptr;
use std::slice;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Condvar as StdCondvar, Mutex as StdMutex, OnceLock,
};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

mod allocator;
mod publication;
use allocator::ReadPinRegistry;
use mooncake_store_core::ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY;
use mooncake_store_core::{
    AllocationRouteIdentity, ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState,
    ClientRuntimeId, ClientStableId, ColdTierDeviceRecord, ColdTierDeviceState,
    ColdTierDeviceUpdate, CompatibilityDescriptor, HandoffKind, HandoffPlan, LogicalObjectId,
    NamespaceScope, ObjectKey, ObjectRoute, ReplicaRoute, ReplicaTier, Result, RouteControlMode,
    RouteState, RouteVersion, SegmentAnnouncement, SegmentLifecycleState, SegmentName,
    SegmentTargetChunk, StoreError, TenantPlacementPolicy, TenantPolicySpec, TenantQuotaPolicy,
    TenantQuotaReservationRequest,
};
use mooncake_store_core::{RouteUpdate as RouteCasRequest, RouteUpdateResult as CasResult};
pub(crate) use mooncake_store_lifecycle::SharedSuspectRuntimeCache;
use mooncake_store_lifecycle::{
    filter_live_client_leases, shared_suspect_runtime_cache, LiveMembership, MembershipSyncHandle,
    NodeLifecycle, RouteWriteGate, RouteWritePermit,
};
use mooncake_store_route::policy::{
    bootstrap_route_policy, resolve_effective_tenant_policy, route_topk_from_tenant_spec,
};
use mooncake_store_route::quota::{QuotaOperation, QuotaPolicyCache, TenantQuota};
use mooncake_store_route::{RouteDirectory, RouteHitReporter, RouteOperations};
use mooncake_store_rs_transport::{
    Opcode, SegmentBuffer, SegmentInfo, TentEngine, TransferBatchHints, TransferPacingMode,
    TransferRequest,
};
use parking_lot::Mutex;
use publication::Publication;
use tracing::{debug, info, info_span, trace, warn};

use mooncake_store_route::reporting::{AsyncReplicaTrackHandle, AsyncRouteHitReportHandle};
mod remote;
use remote::{ColdDeleteTarget, DeletePendingEntry, RemoteAccess};

use crate::memory::{
    execute_copy_instructions, LocalMemoryConfig, LocalMemoryState, PreparedCopy, RegionAllocation,
    ScratchReservation, StorageExtentInfo, StorageRegionSlice, StorageSegmentSpec,
};
use crate::observability::{
    record_api_items, registry, ApiItemTrace, ApiItemsTraceRecord, OperationTracker,
};
use crate::placement::PlacementPlanner;
use crate::route_directory::{
    authority_compare_and_swap, authority_compare_and_swap_many, authority_contains_many,
    authority_get, authority_list_routes_by_replica_owner, authority_replace,
    authority_replace_many, build_route_directory,
};
use crate::transport::{
    registration_chunks, wait_for_batch_completion_detailed, StoreTransport, StoreTransportFactory,
    TentStoreTransport,
};

const DEFAULT_TENANT: &str = "default";
const DEFAULT_TRANSFER_STALL_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_LIVE_CLIENT_SYNC_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_SUSPECT_RUNTIME_TTL: Duration = Duration::from_secs(5);
const DEFAULT_ROUTE_TOPK: usize = 2;
const DEFAULT_REQUEST_TIMEOUT_BASE: Duration = Duration::from_secs(1);
const DEFAULT_REQUEST_TIMEOUT_CAP: Duration = Duration::from_secs(60);
const DEFAULT_REQUEST_FAILOVER_SLACK: Duration = Duration::from_millis(250);
const DEFAULT_REQUEST_THROUGHPUT_FLOOR_BYTES_PER_SEC: u64 = 32 * 1024 * 1024;
const DEFAULT_ROUTE_REFRESH_RETRY_DELAY: Duration = Duration::from_millis(25);
const DEFAULT_PUT_WRITE_RETRY_LIMIT: usize = 4;
const DEFAULT_SEGMENT_PUBLISH_LEASE_TTL_MS: u64 = 30_000;
const DEBUG_PER_KEY_SAMPLE_MODULUS: u64 = 128;
const STABLE_PHASE_HASH_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const STABLE_PHASE_HASH_PRIME: u64 = 0x0000_0001_0000_01b3;
#[allow(dead_code)]
const DEFAULT_OFFLOAD_MATERIALIZE_BATCH: usize = 32;
#[allow(dead_code)]
const DEFAULT_PENDING_OFFLOAD_RETRY_BASE_MS: u64 = 100;
#[allow(dead_code)]
const DEFAULT_PENDING_OFFLOAD_RETRY_MAX_MS: u64 = 5_000;
#[allow(dead_code)]
const DEFAULT_COLD_TIER_CLEANUP_DEVICE_BATCH: usize = 1;
#[allow(dead_code)]
const DEFAULT_COLD_TIER_CLEANUP_VICTIM_BATCH: usize = 32;
#[allow(dead_code)]
const DEFAULT_PENDING_DELETE_GC_BATCH: usize = 64;
const PENDING_DELETE_SHUTDOWN_FLUSH_CAPACITY: usize = 4096;
const TRANSFER_STALL_TIMEOUT_ENV: &str = "MC_STORE_RS_TRANSFER_STALL_TIMEOUT_MS";
const LEGACY_TRANSFER_TIMEOUT_ENV: &str = "MC_STORE_RS_TRANSFER_TIMEOUT_MS";
const REQUEST_TIMEOUT_ENV: &str = "MC_STORE_RS_REQUEST_TIMEOUT_MS";

type SharedLifecycleState = Arc<NodeLifecycle>;

fn record_quota_event(operation: QuotaOperation, outcome: &'static str) {
    match operation {
        QuotaOperation::Reserve => registry::record_tenant_quota_reservation(outcome),
        QuotaOperation::Finalize => registry::record_tenant_quota_finalize(outcome),
        QuotaOperation::Abort => registry::record_tenant_quota_abort(outcome),
        QuotaOperation::Evict => registry::record_tenant_local_eviction(outcome),
    }
}

include!("types.rs");
include!("cold_tier_types.rs");
mod builder;
pub mod migration;
#[cfg(test)]
use builder::startup_prewarm_delay;
use builder::HelperClientFactory;
pub use builder::StoreClientBuilder;
use migration::{LocalMigrationAdapter, LocalMigrationExecutionContext, NodeMigrations};
#[cfg(test)]
use migration::{MigrationExecutionRecord, MigrationWorkItem};
use mooncake_store_lifecycle::{NodeReachability, NodeRegistry};
include!("state_core.rs");
include!("membership_sync.rs");
include!("state_adapters.rs");
include!("state_store.rs");
include!("helpers.rs");
mod deletion;
use deletion::RouteDeleteAction;
mod reclaim;
use reclaim::{ReclaimQueue, ReclaimToken};

/// Cold tier persistent storage backend abstraction.
/// Contains PersistentStorageBackend trait, LocalDir backend, and ColdTierBackendResolver.
#[allow(dead_code)]
#[path = "cold_tier_storage_backend.rs"]
mod cold_tier_storage_backend;
use cold_tier_storage_backend::*;

#[allow(dead_code)]
mod extent_store_engine;
#[allow(dead_code)]
mod extent_store_format;
use extent_store_engine::ExtentStoreStorageBackend;

/// Cold tier device management, admission control, offload pipeline, and cleanup.
#[allow(dead_code)]
pub(crate) mod cold_tier;
use self::cold_tier::{
    backend_load_cold_payload_batch_pinned, backend_remove_pending_source,
    cold_backing_placeholder, payload_checksum, validate_cold_restore_payload,
    validate_resolved_payload_checksum, ColdTierHandle, EvictionReadySignal,
};
#[cfg(test)]
use self::cold_tier::{backend_store_cold_payload_batch, restore_payload_from_cold_backing};
use cold_tier::{refresh_cold_tier_device_cache, ColdTierDeviceManager};

type SharedRouteWriteGate = Arc<RouteWriteGate>;

pub struct StoreClient {
    nodes: NodeRegistry,
    reachability: NodeReachability,
    route_namespace: String,
    bound_tenant: Option<String>,
    helpers: HelperClientFactory,
    route_directory: Arc<dyn RouteDirectory>,
    peer_server: remote::PeerServer,
    migrations: Arc<NodeMigrations>,
    remote: RemoteAccess,
    allocator: Arc<Mutex<LocalAllocatorState>>,
    storage_owner: Arc<StorageOwnerState>,
    lease: ClientLease,
    lease_ttl_ms: u64,
    live_client_cache: SharedLiveClientCache,
    suspect_runtime_cache: SharedSuspectRuntimeCache,
    membership_sync: MembershipSyncHandle,
    _async_eviction: AsyncEvictionHandle,
    async_replica_tracking: AsyncReplicaTrackHandle,
    async_delete_pending: AsyncDeletePendingHandle,
    async_route_hit_reporting: AsyncRouteHitReportHandle,
    default_tenant: String,
    local_memory: LocalMemoryConfig,
    transport: Option<Arc<dyn StoreTransport>>,
    transport_factory: Option<Arc<dyn StoreTransportFactory>>,
    write_mode: WriteMode,
    route_control: RouteControlMode,
    route_topk: usize,
    transfer_stall_timeout: Duration,
    request_timeout_override: Option<Duration>,
    lifecycle_state: SharedLifecycleState,
    route_write_gate: SharedRouteWriteGate,
    startup_activation: mooncake_store_lifecycle::StartupActivation,
    heartbeat_recovery: mooncake_store_lifecycle::DirectHeartbeatRecovery,
    tenant_quota: Arc<TenantQuota>,
    execution_fairness: Option<ExecutionFairness>,
    bandwidth_shaping: Option<BandwidthShaping>,
    allocation_lifecycle: AllocationLifecycleConfig,
    allocation_lifecycle_enabled: bool,
    placement_policy: Option<TenantPlacementPolicy>,
    state: Arc<Mutex<StoreState>>,
    /// True if this client owns shared local runtime state cleanup.
    /// False for worker clones that borrow the same `StoreState`.
    owns_local_state_lifecycle: bool,
    /// True if this client owns the cold tier device lifecycle (bootstrap,
    /// heartbeat, shutdown cleanup).  False for cloned/shared clients.
    #[allow(dead_code)] // used in Drop impl for shutdown cleanup
    owns_cold_tier_lifecycle: bool,
    /// Controls cleanup behavior during client shutdown (Restart vs Decommission).
    #[allow(dead_code)] // used in Drop impl for shutdown cleanup
    cold_tier_shutdown_mode: ColdTierShutdownMode,
    restore_promotions: SharedRestorePromotionQueue,
    cold_tier: cold_tier::ColdTierHandle,
    cold_restore_flights: SharedColdRestoreSingleflight,
    #[allow(dead_code)]
    deferred_cold_tier_reconciles: Mutex<Vec<DeferredColdTierReconcile>>,
}

mod health;
use health::ClientLeasePublisher;
pub use health::{HealthChannel, HealthUpdate, HeartbeatLease};

#[derive(Copy, Clone, Debug)]
struct RequestDeadline {
    deadline: Instant,
}

impl RequestDeadline {
    fn after(timeout: Duration) -> Self {
        Self {
            deadline: Instant::now() + timeout,
        }
    }

    fn instant(self) -> Instant {
        self.deadline
    }

    fn has_expired(self) -> bool {
        Instant::now() >= self.deadline
    }

    fn remaining(self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

pub(crate) fn duration_from_env_ms(keys: &[&str]) -> Option<Duration> {
    keys.iter()
        .find_map(|key| std::env::var(key).ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map(Duration::from_millis)
}

fn transfer_stall_timeout_from_env() -> Duration {
    duration_from_env_ms(&[TRANSFER_STALL_TIMEOUT_ENV, LEGACY_TRANSFER_TIMEOUT_ENV])
        .unwrap_or(DEFAULT_TRANSFER_STALL_TIMEOUT)
}

fn request_timeout_override_from_env() -> Option<Duration> {
    duration_from_env_ms(&[REQUEST_TIMEOUT_ENV])
}

fn estimate_request_timeout(
    bytes: u64,
    attempts: usize,
    transfer_stall_timeout: Duration,
) -> Duration {
    let attempts = attempts.max(1) as u32;
    let transfer_ms = if bytes == 0 {
        0
    } else {
        let bytes_per_sec = u128::from(DEFAULT_REQUEST_THROUGHPUT_FLOOR_BYTES_PER_SEC.max(1));
        let millis = (u128::from(bytes) * 1000).div_ceil(bytes_per_sec);
        millis.min(u128::from(u64::MAX)) as u64
    };
    let failover_slack = DEFAULT_REQUEST_FAILOVER_SLACK.saturating_mul(attempts.saturating_sub(1));
    let timeout = transfer_stall_timeout
        .saturating_mul(attempts)
        .saturating_add(Duration::from_millis(transfer_ms))
        .saturating_add(DEFAULT_REQUEST_TIMEOUT_BASE)
        .saturating_add(failover_slack);
    timeout.clamp(
        transfer_stall_timeout.saturating_add(DEFAULT_REQUEST_TIMEOUT_BASE),
        DEFAULT_REQUEST_TIMEOUT_CAP,
    )
}

fn pending_publish_grace_timeout(
    bytes: u64,
    transfer_stall_timeout: Duration,
    request_timeout_override: Option<Duration>,
) -> Duration {
    request_timeout_override
        .unwrap_or_else(|| estimate_request_timeout(bytes, 1, transfer_stall_timeout))
        .saturating_add(DEFAULT_REQUEST_FAILOVER_SLACK)
}

fn pending_publish_deadline_ms(
    bytes: u64,
    transfer_stall_timeout: Duration,
    request_timeout_override: Option<Duration>,
) -> u64 {
    let grace_ms =
        pending_publish_grace_timeout(bytes, transfer_stall_timeout, request_timeout_override)
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
    now_ms().saturating_add(grace_ms)
}

impl StoreState {
    fn needs_first_transfer<'a>(
        &self,
        mut peers: impl Iterator<Item = &'a ClientRuntimeId>,
    ) -> bool {
        peers.any(|peer| self.confirmed_transfers.get(&peer.stable_id) != Some(&peer.epoch))
    }

    fn confirm_transfers<'a>(&mut self, peers: impl Iterator<Item = &'a ClientRuntimeId>) {
        for peer in peers {
            self.confirmed_transfers
                .entry(peer.stable_id.clone())
                .and_modify(|epoch| *epoch = (*epoch).max(peer.epoch))
                .or_insert(peer.epoch);
        }
    }
}

impl StoreClient {
    fn peer_stall_timeout<'a>(
        &self,
        transport: &dyn StoreTransport,
        peers: impl Iterator<Item = &'a ClientRuntimeId>,
    ) -> Duration {
        if self.transfer_stall_timeout == DEFAULT_TRANSFER_STALL_TIMEOUT
            && transport.uses_auto_gid()
            && self.state.lock().needs_first_transfer(peers)
        {
            Duration::from_secs(30)
        } else {
            self.transfer_stall_timeout
        }
    }

    fn wait_for_peer_batch<'a>(
        &self,
        transport: &dyn StoreTransport,
        batch_id: u64,
        peers: impl Iterator<Item = &'a ClientRuntimeId> + Clone,
        deadline: RequestDeadline,
    ) -> std::result::Result<(), crate::transport::BatchWaitError> {
        let stall = self.peer_stall_timeout(transport, peers.clone());
        wait_for_batch_completion_detailed(transport, batch_id, stall, deadline.instant())?;
        if stall != self.transfer_stall_timeout {
            self.state.lock().confirm_transfers(peers);
        }
        Ok(())
    }

    fn request_deadline_for_transfer(&self, bytes: u64, attempts: usize) -> RequestDeadline {
        let timeout = self.request_timeout_override.unwrap_or_else(|| {
            estimate_request_timeout(bytes, attempts, self.transfer_stall_timeout)
        });
        RequestDeadline::after(timeout)
    }
}

include!("runtime_core.rs");
include!("runtime_alloc.rs");
include!("runtime_io.rs");
include!("runtime_write.rs");
include!("facade.rs");

pub use mooncake_store_lifecycle::stable_phase_spread_ms;

fn stable_debug_log_sample(parts: &[&str]) -> bool {
    is_debug_sample(stable_joined_hash64(parts), DEBUG_PER_KEY_SAMPLE_MODULUS)
}

fn is_debug_sample(hash: u64, modulus: u64) -> bool {
    matches!(hash.checked_rem(modulus), Some(0))
}

fn stable_joined_hash64(parts: &[&str]) -> u64 {
    let mut hash = STABLE_PHASE_HASH_OFFSET;
    for part in parts {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(STABLE_PHASE_HASH_PRIME);
        }
        hash ^= u64::from(b'|');
        hash = hash.wrapping_mul(STABLE_PHASE_HASH_PRIME);
    }
    hash
}

fn log_route_publish_sample(
    runtime: &ClientRuntimeId,
    route: &ObjectRoute,
    value_bytes: usize,
    operation: &'static str,
) {
    trace!(
        runtime = %runtime,
        key = %route.key.0,
        route_version = route.version.0,
        replica_count = route.replicas.len(),
        value_bytes,
        operation,
        replicas = ?route.replicas,
        "route publish completed"
    );
    if stable_debug_log_sample(&["route_publish", operation, &route.key.0]) {
        debug!(
            runtime = %runtime,
            key = %route.key.0,
            route_version = route.version.0,
            replica_count = route.replicas.len(),
            value_bytes,
            operation,
            "sampled route publish"
        );
    }
}

#[cfg(test)]
mod tests;
