use mooncake_store_lifecycle::NodeLifecycle;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::c_void;
use std::fs;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex, OnceLock};
use std::thread::sleep;
use std::time::{Duration, Instant};

use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, ClientEndpointSet, ClientEpoch, ClientLease,
    ClientLifecycleState, ClientRuntimeId, ClientStableId, CompatibilityDescriptor, HandoffKind,
    HandoffPlan, LogicalObjectId, MetadataBackend, NamespaceScope, ObjectKey, ObjectRoute,
    ReplicaRoute, RouteCasRequest, RouteDirectory, RoutePolicy, RoutePolicyDomain,
    RouteReplicaReference, RouteVersion, SegmentAnnouncement, SegmentLifecycleState, SegmentName,
    SegmentReservation, SegmentTargetChunk, StoreError, TenantBandwidthShapingPolicy,
    TenantExecutionFairnessPolicy, TenantObjectAccounting, TenantPlacementPolicy, TenantPolicy,
    TenantPolicyScope, TenantPolicySpec, TenantQuotaAbortOutcome, TenantQuotaFinalizeOutcome,
    TenantQuotaPolicy, TenantQuotaReservation, TenantQuotaReservationOutcome, TenantQuotaState,
    TenantRoutePolicy,
};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;
use mooncake_store_rs_transport::{Opcode, TransferPacingMode};
use parking_lot::Mutex;

use super::{
    align_up_u64, backend_store_cold_payload_batch, bootstrap_route_policy,
    cached_live_client_snapshot, compatibility_matches, control_bind_host, copy_into_region,
    decode_backend_payload, effective_route_policy, encode_backend_component,
    encode_backend_payload, flatten_slices, now_ms, payload_checksum, record_success_metric,
    refresh_live_client_cache, restore_payload_from_cold_backing, route_topk_from_tenant_spec,
    run_bounded_parallel_jobs, scatter_into_buffers, shared_cold_tier_device_cache,
    shared_suspect_runtime_cache, stable_debug_log_sample, startup_prewarm_delay, AllocationSpan,
    ColdObjectRead, ColdObjectWrite, ColdTierBackendResolver, ColdTierKind, ColdTierOffloadMode,
    ColdTierOffloadPriorityConfig, ColdTierRateLimitConfig, ColdTierTargetConfig,
    ColdTierWatermarkConfig, DeletePendingEntry, LiveClientCache, LocalAllocatorAdapter,
    LocalAllocatorState, LocalAuthorityAdapter, LocalDirPersistentStorageBackend,
    PendingEvictionPhase, PendingReclaim, PersistentStorageBackend, ReplicaWriteTarget,
    ResolvedObject, RouteWriteGate, SegmentAllocator, SharedSuspectRuntimeCache,
    StorageOwnerColdTierConfig, StorageOwnerState, StoreState, PENDING_EVICTION_RETRY_MAX_MS,
};
use crate::{
    control_plane::{
        control_address_label, AllocatorService, ControlPlaneClient, ControlPlaneHandle, ReleaseOp,
    },
    memory::{with_test_numa_locations, RegionAllocation},
    metrics_test_lock, render_prometheus_metrics, reset_metrics,
    route_directory::{authority_get, authority_replace, build_route_directory},
    snapshot_metrics, AllocationLifecycleConfig, BandwidthShaping, ExecutionFairness, GetRequest,
    LocalMemoryConfig, MooncakeCompatibilityFacade, MultiBufferGetRequest, MultiBufferPutRequest,
    NamespaceQuota, ObjectRef, PlacementPlanner, PutFromRequest, PutRequest, ReplicationPolicy,
    RouteControlMode, StoreClient, StoreClientBuilder,
};
use mooncake_store_route::RouteAuthorityService;

use mooncake_store_test_utils::transport::TestTransport;

fn test_lifecycle_state(state: ClientLifecycleState) -> Arc<NodeLifecycle> {
    Arc::new(NodeLifecycle::new(state))
}

fn test_route_write_gate() -> Arc<RouteWriteGate> {
    Arc::new(RouteWriteGate::default())
}

fn assert_eviction_guard_event_at_least(metrics: &str, source: &str, outcome: &str, minimum: u64) {
    let source_label = format!("source=\"{source}\"");
    let outcome_label = format!("outcome=\"{outcome}\"");
    let observed = metrics
        .lines()
        .find_map(|line| {
            if line.starts_with("mooncake_store_eviction_guard_event_total{")
                && line.contains(&source_label)
                && line.contains(&outcome_label)
            {
                line.rsplit_once(' ')?.1.parse::<u64>().ok()
            } else {
                None
            }
        })
        .unwrap_or_else(|| {
            panic!(
                "missing eviction guard metric source={source:?} outcome={outcome:?} in {metrics}"
            )
        });
    assert!(
        observed >= minimum,
        "expected eviction guard metric source={source:?} outcome={outcome:?} >= {minimum}, got {observed}"
    );
}

struct NoHotPathMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    deny_tenant_policy_list: bool,
    deny_live_client_list: bool,
    deny_segment_list: bool,
}

struct HotPathBlockedMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    block_hot_path: AtomicBool,
}

impl NoHotPathMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self {
            inner,
            deny_tenant_policy_list: false,
            deny_live_client_list: false,
            deny_segment_list: false,
        }
    }

    fn with_tenant_policy_list_blocked(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self {
            inner,
            deny_tenant_policy_list: true,
            deny_live_client_list: false,
            deny_segment_list: false,
        }
    }
}

impl HotPathBlockedMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self {
            inner,
            block_hot_path: AtomicBool::new(false),
        }
    }

    fn block_hot_path(&self) {
        self.block_hot_path.store(true, Ordering::Relaxed);
    }

    fn hot_path_error(&self, op: &str) -> mooncake_store_core::Result<()> {
        if self.block_hot_path.load(Ordering::Relaxed) {
            return Err(StoreError::Unsupported(format!(
                "metadata hot path is disabled in this test: {op}"
            )));
        }
        Ok(())
    }
}

type BeforeRouteReadHook = (ObjectKey, Box<dyn FnOnce() + Send>);

struct CountingMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    list_live_clients_calls: AtomicUsize,
    fail_live_client_list: AtomicBool,
    before_route_read: Mutex<Option<BeforeRouteReadHook>>,
    fail_next_quota_abort: AtomicBool,
    quota_abort_calls: AtomicUsize,
    get_object_route_calls: AtomicUsize,
    get_object_routes_calls: AtomicUsize,
    upsert_client_lease_calls: AtomicUsize,
    update_client_state_calls: AtomicUsize,
    reject_state_patch: bool,
    filter_expired_live_clients: bool,
}

struct CountingRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    miss_bounded_reads: AtomicBool,
    injected_routes: Mutex<BTreeMap<String, ObjectRoute>>,
    get_object_routes_calls: AtomicUsize,
    bounded_reads: Arc<AtomicUsize>,
    full_reads: Arc<AtomicUsize>,
    single_cas_calls: AtomicUsize,
    batch_cas_calls: AtomicUsize,
    max_cas_batch_size: AtomicUsize,
    owner_list_scans: AtomicUsize,
    allocation_reference_key_queries: AtomicUsize,
    fail_allocation_reference_key_queries: AtomicBool,
}

struct EmptyConflictRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    conflict_key: ObjectKey,
    bounded_reads: Arc<AtomicUsize>,
    conflicted: Arc<AtomicBool>,
}

struct FinalizeFailureMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    fail_reservation_id: String,
}

struct StaticAllocatorAdapter {
    runtime: ClientRuntimeId,
    allocator: Arc<Mutex<LocalAllocatorState>>,
}

impl AllocatorService for StaticAllocatorAdapter {
    fn reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<mooncake_store_core::SegmentReservation> {
        if *owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "allocator rpc targeted runtime {} on {}",
                owner, self.runtime
            )));
        }
        self.allocator.lock().reserve_any(owner, length_bytes)
    }

    fn reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<mooncake_store_core::SegmentReservation> {
        if *owner != self.runtime {
            return Err(StoreError::InvalidState(format!(
                "allocator rpc targeted runtime {} on {}",
                owner, self.runtime
            )));
        }
        self.allocator
            .lock()
            .reserve_specific(owner, segment_name, length_bytes)
    }

    fn release(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> mooncake_store_core::Result<()> {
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
}

#[derive(Default)]
struct NoopEvictionService;

impl crate::control_plane::EvictionService for NoopEvictionService {
    fn batch_report_route_hits(
        &self,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<crate::control_plane::RouteTrafficReport> {
        Ok(crate::control_plane::RouteTrafficReport::new(keys.len(), 0))
    }

    fn batch_track_routes(
        &self,
        routes: &[ObjectRoute],
    ) -> mooncake_store_core::Result<crate::control_plane::RouteTrafficReport> {
        Ok(crate::control_plane::RouteTrafficReport::new(
            routes.len(),
            0,
        ))
    }

    fn batch_notify_delete_pending(
        &self,
        entries: &[crate::control_plane::DeletePendingEntry],
    ) -> mooncake_store_core::Result<usize> {
        Ok(entries.len())
    }
}

struct BlockingCasMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    block_key: ObjectKey,
    empty_conflict_key: Option<ObjectKey>,
    error_key: StdMutex<Option<ObjectKey>>,
    error_cas_failures_remaining: AtomicUsize,
    gate: Arc<(StdMutex<BlockingCasGateState>, Condvar)>,
    omit_current_on_conflict: AtomicBool,
}

struct RecoverableMetadataBackend {
    inner: Arc<InMemoryMetadataBackend>,
    state: StdMutex<RecoverableMetadataState>,
    cold_usage_settlement_gate: StdMutex<Option<ColdUsageSettlementGate>>,
}

type ColdUsageSettlementGate = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

#[derive(Default)]
struct BlockingCasGateState {
    armed: bool,
    entered: bool,
    blocked_count: usize,
    released: bool,
    blocked_once: bool,
}

#[derive(Default)]
struct RecoverableMetadataState {
    lease_failures_remaining: usize,
    hidden_clients: BTreeSet<String>,
    hidden_segments: BTreeSet<String>,
    hide_route_policy: bool,
    failed_route_reads: BTreeSet<ObjectKey>,
}

struct CountingStorageBackend {
    inner: LocalDirPersistentStorageBackend,
    reads: AtomicUsize,
    batch_reads: AtomicUsize,
    delay: Duration,
}

#[derive(Default)]
struct ConcurrentColdWriteProbe {
    active: AtomicUsize,
    max_active: AtomicUsize,
}

impl ConcurrentColdWriteProbe {
    fn begin(&self) {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
    }

    fn end(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }
}

struct ProbedStorageBackend {
    probe: Arc<ConcurrentColdWriteProbe>,
    delay: Duration,
}

impl ProbedStorageBackend {
    fn new(probe: Arc<ConcurrentColdWriteProbe>) -> Self {
        Self {
            probe,
            delay: Duration::from_millis(75),
        }
    }
}

impl PersistentStorageBackend for ProbedStorageBackend {
    fn put_object(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
        _payload: &[u8],
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdBackingRoute> {
        self.probe.begin();
        sleep(self.delay);
        self.probe.end();
        let mut materialized = cold_backing.clone();
        materialized.state = mooncake_store_core::ColdBackingState::Materialized;
        Ok(materialized)
    }

    fn get_object(
        &self,
        _cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn delete_object(
        &self,
        _cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        Ok(true)
    }

    fn put_pending_source(
        &self,
        _cold_backing: &mooncake_store_core::ColdBackingRoute,
        _payload: &[u8],
    ) -> mooncake_store_core::Result<()> {
        Ok(())
    }

    fn get_pending_source(
        &self,
        _cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn delete_pending_source(
        &self,
        _cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        Ok(true)
    }

    fn disable_pending_source(&self) -> bool {
        true
    }
}

impl CountingStorageBackend {
    fn new(inner: LocalDirPersistentStorageBackend) -> Self {
        Self {
            inner,
            reads: AtomicUsize::new(0),
            batch_reads: AtomicUsize::new(0),
            delay: Duration::from_millis(25),
        }
    }

    fn read_count(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn batch_read_count(&self) -> usize {
        self.batch_reads.load(Ordering::SeqCst)
    }
}

impl PersistentStorageBackend for CountingStorageBackend {
    fn put_object(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
        payload: &[u8],
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdBackingRoute> {
        self.inner.put_object(cold_backing, payload)
    }

    fn get_object(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        sleep(self.delay);
        self.inner.get_object(cold_backing)
    }

    fn get_objects_into_batch(
        &self,
        reads: &mut [ColdObjectRead<'_, '_>],
    ) -> Vec<mooncake_store_core::Result<Option<usize>>> {
        self.batch_reads.fetch_add(1, Ordering::SeqCst);
        reads
            .iter_mut()
            .map(|read| {
                self.reads.fetch_add(1, Ordering::SeqCst);
                sleep(self.delay);
                self.inner.get_object_into(read.cold_backing, read.dst)
            })
            .collect()
    }

    fn delete_object(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_object(cold_backing)
    }

    fn put_pending_source(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
        payload: &[u8],
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_pending_source(cold_backing, payload)
    }

    fn get_pending_source(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<Option<Vec<u8>>> {
        self.inner.get_pending_source(cold_backing)
    }

    fn delete_pending_source(
        &self,
        cold_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_pending_source(cold_backing)
    }
}

impl CountingMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self::with_options(inner, false, false)
    }

    fn with_reject_state_patch(
        inner: Arc<InMemoryMetadataBackend>,
        reject_state_patch: bool,
    ) -> Self {
        Self::with_options(inner, reject_state_patch, false)
    }

    fn with_expiring_live_clients(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self::with_options(inner, false, true)
    }

    fn with_options(
        inner: Arc<InMemoryMetadataBackend>,
        reject_state_patch: bool,
        filter_expired_live_clients: bool,
    ) -> Self {
        Self {
            inner,
            list_live_clients_calls: AtomicUsize::new(0),
            fail_live_client_list: AtomicBool::new(false),
            before_route_read: Mutex::new(None),
            fail_next_quota_abort: AtomicBool::new(false),
            quota_abort_calls: AtomicUsize::new(0),
            get_object_route_calls: AtomicUsize::new(0),
            get_object_routes_calls: AtomicUsize::new(0),
            upsert_client_lease_calls: AtomicUsize::new(0),
            update_client_state_calls: AtomicUsize::new(0),
            reject_state_patch,
            filter_expired_live_clients,
        }
    }

    fn list_live_clients_calls(&self) -> usize {
        self.list_live_clients_calls.load(Ordering::Relaxed)
    }

    fn get_object_route_calls(&self) -> usize {
        self.get_object_route_calls.load(Ordering::Relaxed)
    }

    fn upsert_client_lease_calls(&self) -> usize {
        self.upsert_client_lease_calls.load(Ordering::Relaxed)
    }

    fn update_client_state_calls(&self) -> usize {
        self.update_client_state_calls.load(Ordering::Relaxed)
    }

    fn visible_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        let leases = self.inner.list_live_clients()?;
        if !self.filter_expired_live_clients {
            return Ok(leases);
        }
        let now = now_ms();
        Ok(leases
            .into_iter()
            .filter(|lease| lease.expires_at_ms >= now)
            .collect())
    }
}

impl CountingRouteDirectory {
    fn new(inner: Arc<dyn RouteDirectory>) -> Self {
        Self {
            inner,
            miss_bounded_reads: AtomicBool::new(false),
            injected_routes: Mutex::new(BTreeMap::new()),
            get_object_routes_calls: AtomicUsize::new(0),
            bounded_reads: Arc::new(AtomicUsize::new(0)),
            full_reads: Arc::new(AtomicUsize::new(0)),
            single_cas_calls: AtomicUsize::new(0),
            batch_cas_calls: AtomicUsize::new(0),
            max_cas_batch_size: AtomicUsize::new(0),
            owner_list_scans: AtomicUsize::new(0),
            allocation_reference_key_queries: AtomicUsize::new(0),
            fail_allocation_reference_key_queries: AtomicBool::new(false),
        }
    }

    fn with_injected_route(inner: Arc<dyn RouteDirectory>, route: ObjectRoute) -> Self {
        let directory = Self::new(inner);
        directory
            .injected_routes
            .lock()
            .insert(route.key.0.clone(), route);
        directory
    }

    fn injected_route(&self, key: &ObjectKey) -> Option<ObjectRoute> {
        self.injected_routes.lock().get(&key.0).cloned()
    }

    fn injected_route_for_owner(&self, owner: &ClientRuntimeId) -> Option<ObjectRoute> {
        self.injected_routes
            .lock()
            .values()
            .find(|route| route.replicas.iter().any(|replica| replica.owner == *owner))
            .cloned()
    }

    fn get_object_routes_calls(&self) -> usize {
        self.get_object_routes_calls.load(Ordering::Relaxed)
    }

    fn bounded_reads(&self) -> usize {
        self.bounded_reads.load(Ordering::Relaxed)
    }

    fn full_reads(&self) -> usize {
        self.full_reads.load(Ordering::Relaxed)
    }

    fn single_cas_calls(&self) -> usize {
        self.single_cas_calls.load(Ordering::Relaxed)
    }

    fn batch_cas_calls(&self) -> usize {
        self.batch_cas_calls.load(Ordering::Relaxed)
    }

    fn max_cas_batch_size(&self) -> usize {
        self.max_cas_batch_size.load(Ordering::Relaxed)
    }
    fn owner_list_scans(&self) -> usize {
        self.owner_list_scans.load(Ordering::Relaxed)
    }

    fn allocation_reference_key_queries(&self) -> usize {
        self.allocation_reference_key_queries
            .load(Ordering::Relaxed)
    }
}

impl EmptyConflictRouteDirectory {
    fn bounded_reads(&self) -> usize {
        self.bounded_reads.load(Ordering::Relaxed)
    }
}

impl RecoverableMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>) -> Self {
        Self {
            inner,
            state: StdMutex::new(RecoverableMetadataState::default()),
            cold_usage_settlement_gate: StdMutex::new(None),
        }
    }

    fn fail_next_lease_upserts(&self, count: usize) {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .lease_failures_remaining = count;
    }

    fn hide_runtime_metadata(&self, runtime: &ClientRuntimeId) {
        let segments = self
            .inner
            .list_segments(Some(runtime))
            .expect("segments should list before hiding");
        let mut state = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed");
        state.hidden_clients.insert(runtime.storage_key());
        for segment in segments {
            state
                .hidden_segments
                .insert(Self::segment_key(&segment.owner, &segment.segment_name));
        }
    }

    fn hide_route_policy(&self) {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hide_route_policy = true;
    }

    fn fail_route_reads_for(&self, key: ObjectKey) {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .failed_route_reads
            .insert(key);
    }

    fn allow_route_reads_for(&self, key: &ObjectKey) {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .failed_route_reads
            .remove(key);
    }

    fn segment_key(owner: &ClientRuntimeId, segment: &SegmentName) -> String {
        format!("{}:{}", owner.storage_key(), segment.0)
    }
}

impl FinalizeFailureMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>, fail_reservation_id: impl Into<String>) -> Self {
        Self {
            inner,
            fail_reservation_id: fail_reservation_id.into(),
        }
    }
}

impl BlockingCasMetadataBackend {
    fn new(inner: Arc<InMemoryMetadataBackend>, block_key: &str) -> Self {
        Self::with_options(inner, ObjectKey::new(block_key), None, None, usize::MAX)
    }

    fn with_empty_conflict(inner: Arc<InMemoryMetadataBackend>, conflict_key: &str) -> Self {
        Self::with_options(
            inner,
            ObjectKey::new(""),
            Some(ObjectKey::new(conflict_key)),
            None,
            usize::MAX,
        )
    }

    fn with_route_error(inner: Arc<InMemoryMetadataBackend>, error_key: &str) -> Self {
        Self::with_options(
            inner,
            ObjectKey::new(""),
            None,
            Some(ObjectKey::new(error_key)),
            usize::MAX,
        )
    }

    fn with_options(
        inner: Arc<InMemoryMetadataBackend>,
        block_key: ObjectKey,
        empty_conflict_key: Option<ObjectKey>,
        error_key: Option<ObjectKey>,
        error_cas_failures_remaining: usize,
    ) -> Self {
        Self {
            inner,
            block_key,
            empty_conflict_key,
            error_key: StdMutex::new(error_key),
            error_cas_failures_remaining: AtomicUsize::new(error_cas_failures_remaining),
            gate: Arc::new((
                StdMutex::new(BlockingCasGateState {
                    armed: false,
                    entered: false,
                    blocked_count: 0,
                    released: false,
                    blocked_once: false,
                }),
                Condvar::new(),
            )),
            omit_current_on_conflict: AtomicBool::new(false),
        }
    }

    fn arm_blocked_cas(&self) {
        let (lock, _) = &*self.gate;
        let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
        assert!(
            !state.entered || state.released,
            "cannot arm blocked CAS while a previous CAS is still blocked"
        );
        state.armed = true;
        state.entered = false;
        state.blocked_count = 0;
        state.released = false;
        state.blocked_once = false;
    }

    fn wait_until_blocked(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (lock, condvar) = &*self.gate;
        let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
        while !state.entered {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let wait_for = deadline.saturating_duration_since(now);
            let (next, result) = condvar
                .wait_timeout(state, wait_for)
                .expect("blocking CAS gate wait should succeed");
            state = next;
            if result.timed_out() && !state.entered {
                return false;
            }
        }
        true
    }

    fn wait_until_blocked_count(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (lock, condvar) = &*self.gate;
        let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
        while state.blocked_count < count {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let wait_for = deadline.saturating_duration_since(now);
            let (next, result) = condvar
                .wait_timeout(state, wait_for)
                .expect("blocking CAS gate wait should succeed");
            state = next;
            if result.timed_out() && state.blocked_count < count {
                return false;
            }
        }
        true
    }

    fn release_blocked_cas(&self) {
        let (lock, condvar) = &*self.gate;
        let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
        state.released = true;
        condvar.notify_all();
    }

    fn omit_current_on_conflict(&self) {
        self.omit_current_on_conflict.store(true, Ordering::Relaxed);
    }
}

impl MetadataBackend for RecoverableMetadataBackend {
    fn put_cold_tier_device_if_absent(
        &self,
        device: &mooncake_store_core::ColdTierDeviceRecord,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierPutDeviceResult> {
        self.inner.put_cold_tier_device_if_absent(device)
    }

    fn get_cold_tier_device(
        &self,
        device_id: &str,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.get_cold_tier_device(device_id)
    }

    fn update_cold_tier_device(
        &self,
        device_id: &str,
        update: mooncake_store_core::ColdTierDeviceUpdate,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierDeviceRecord> {
        self.inner.update_cold_tier_device(device_id, update)
    }

    fn apply_cold_tier_usage_delta(
        &self,
        device_id: &str,
        delta: mooncake_store_core::ColdTierUsageDelta,
        updated_at_ms: u64,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierDeviceRecord> {
        if delta.used_bytes > 0 {
            let gate = self.cold_usage_settlement_gate.lock().unwrap().take();
            if let Some((entered, release)) = gate {
                entered.send(()).expect("test should wait for settlement");
                release
                    .recv_timeout(Duration::from_secs(10))
                    .expect("test should release settlement");
            }
        }
        self.inner
            .apply_cold_tier_usage_delta(device_id, delta, updated_at_ms)
    }

    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        {
            let mut state = self
                .state
                .lock()
                .expect("recoverable metadata state lock should succeed");
            if state.lease_failures_remaining > 0 {
                state.lease_failures_remaining -= 1;
                return Err(StoreError::Metadata("simulated redis outage".to_string()));
            }
            state.hidden_clients.remove(&lease.runtime.storage_key());
        }
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_client_state(runtime, next)
    }

    fn get_client_lease(
        &self,
        runtime: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        let hidden = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_clients
            .clone();
        let lease = self.inner.get_client_lease(runtime)?;
        Ok(lease.filter(|lease| !hidden.contains(&lease.runtime.storage_key())))
    }

    fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &ClientStableId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        let hidden = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_clients
            .clone();
        let lease = self.inner.get_live_runtime_by_stable_id(stable_id)?;
        Ok(lease.filter(|lease| !hidden.contains(&lease.runtime.storage_key())))
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        let hidden = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_clients
            .clone();
        Ok(self
            .inner
            .list_live_clients()?
            .into_iter()
            .filter(|lease| !hidden.contains(&lease.runtime.storage_key()))
            .collect())
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_segments
            .remove(&Self::segment_key(&segment.owner, &segment.segment_name));
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        let hidden = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_segments
            .clone();
        let segment = self.inner.get_segment(owner, segment)?;
        Ok(segment.filter(|segment| {
            !hidden.contains(&Self::segment_key(&segment.owner, &segment.segment_name))
        }))
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        let hidden = self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hidden_segments
            .clone();
        Ok(self
            .inner
            .list_segments(owner)?
            .into_iter()
            .filter(|segment| {
                !hidden.contains(&Self::segment_key(&segment.owner, &segment.segment_name))
            })
            .collect())
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        if self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .failed_route_reads
            .contains(key)
        {
            return Err(StoreError::Metadata(format!(
                "simulated route read outage for {}",
                key.0
            )));
        }
        self.inner.get_object_route(key)
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        self.inner.list_object_routes()
    }

    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.inner
            .compare_and_swap_object_route(key, expected, next)
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        if self
            .state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hide_route_policy
        {
            return Ok(None);
        }
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hide_route_policy = false;
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.state
            .lock()
            .expect("recoverable metadata state lock should succeed")
            .hide_route_policy = false;
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

impl MetadataBackend for NoHotPathMetadataBackend {
    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_client_state(runtime, next)
    }

    fn get_client_lease(
        &self,
        runtime: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_client_lease(runtime)
    }

    fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &ClientStableId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_live_runtime_by_stable_id(stable_id)
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        if self.deny_live_client_list {
            return Err(StoreError::Unsupported(
                "live client listing is disabled in this test".to_string(),
            ));
        }
        self.inner.list_live_clients()
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        self.inner.get_segment(owner, segment)
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        if self.deny_segment_list {
            return Err(StoreError::Unsupported(
                "segment listing is disabled in this test".to_string(),
            ));
        }
        self.inner.list_segments(owner)
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        _key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        Err(StoreError::Unsupported(
            "metadata route hot path is disabled in this test".to_string(),
        ))
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        Err(StoreError::Unsupported(
            "metadata route listing hot path is disabled in this test".to_string(),
        ))
    }

    fn compare_and_swap_object_route(
        &self,
        _key: &ObjectKey,
        _expected: Option<mooncake_store_core::RouteVersion>,
        _next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        Err(StoreError::Unsupported(
            "metadata route hot path is disabled in this test".to_string(),
        ))
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        if self.deny_tenant_policy_list {
            return Err(StoreError::Unsupported(
                "tenant policy listing is disabled in this test".to_string(),
            ));
        }
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

impl MetadataBackend for HotPathBlockedMetadataBackend {
    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_client_state(runtime, next)
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        self.hot_path_error("list_live_clients")?;
        self.inner.list_live_clients()
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        self.hot_path_error("get_segment")?;
        self.inner.get_segment(owner, segment)
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        self.inner.list_segments(owner)
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        self.hot_path_error("get_object_route")?;
        self.inner.get_object_route(key)
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        self.inner.list_object_routes()
    }

    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.hot_path_error("compare_and_swap_object_route")?;
        self.inner
            .compare_and_swap_object_route(key, expected, next)
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.hot_path_error("get_tenant_policy")?;
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.hot_path_error("get_tenant_object_accounting")?;
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.hot_path_error("reserve_tenant_quota")?;
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        self.hot_path_error("finalize_tenant_quota")?;
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.hot_path_error("abort_tenant_quota")?;
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

impl MetadataBackend for CountingMetadataBackend {
    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        self.upsert_client_lease_calls
            .fetch_add(1, Ordering::Relaxed);
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.update_client_state_calls
            .fetch_add(1, Ordering::Relaxed);
        if self.reject_state_patch {
            return Err(StoreError::NotFound(runtime.storage_key()));
        }
        if self.filter_expired_live_clients
            && !self
                .visible_live_clients()?
                .into_iter()
                .any(|lease| lease.runtime == *runtime)
        {
            return Err(StoreError::NotFound(runtime.storage_key()));
        }
        self.inner.update_client_state(runtime, next)
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        self.list_live_clients_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_live_client_list.load(Ordering::Relaxed) {
            return Err(StoreError::Metadata(
                "injected membership failure".to_string(),
            ));
        }
        self.visible_live_clients()
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        self.inner.get_segment(owner, segment)
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        self.inner.list_segments(owner)
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        self.get_object_route_calls.fetch_add(1, Ordering::Relaxed);
        let hook = {
            let mut pending = self.before_route_read.lock();
            if pending.as_ref().is_some_and(|(target, _)| target == key) {
                pending.take()
            } else {
                None
            }
        };
        if let Some((_, hook)) = hook {
            hook();
        }
        self.inner.get_object_route(key)
    }

    fn get_object_routes(
        &self,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<Option<ObjectRoute>>> {
        self.get_object_routes_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.get_object_routes(keys)
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        self.inner.list_object_routes()
    }

    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.inner
            .compare_and_swap_object_route(key, expected, next)
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.quota_abort_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_next_quota_abort.swap(false, Ordering::Relaxed) {
            return Err(StoreError::Metadata("injected quota abort failure".into()));
        }
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

impl RouteDirectory for CountingRouteDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        self.full_reads.fetch_add(1, Ordering::Relaxed);
        if let Some(route) = self.injected_route(key) {
            return Ok(Some(route));
        }
        self.inner.get_object_route(observer, key)
    }

    fn confirm_replica_reference(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> mooncake_store_core::Result<RouteReplicaReference> {
        self.inner.confirm_replica_reference(observer, key, replica)
    }

    fn get_object_routes(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<Option<ObjectRoute>>> {
        self.get_object_routes_calls.fetch_add(1, Ordering::Relaxed);
        self.full_reads.fetch_add(1, Ordering::Relaxed);
        let mut routes = self.inner.get_object_routes(observer, keys)?;
        for (key, route) in keys.iter().zip(routes.iter_mut()) {
            if let Some(injected) = self.injected_route(key) {
                *route = Some(injected);
            }
        }
        Ok(routes)
    }

    fn get_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<Option<ObjectRoute>>> {
        self.bounded_reads.fetch_add(1, Ordering::Relaxed);
        if self.miss_bounded_reads.load(Ordering::Relaxed) {
            return Ok(vec![None; keys.len()]);
        }
        let mut routes = self.inner.get_object_routes_bounded(observer, keys)?;
        for (key, route) in keys.iter().zip(routes.iter_mut()) {
            if let Some(injected) = self.injected_route(key) {
                *route = Some(injected);
            }
        }
        Ok(routes)
    }

    fn contains_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<bool> {
        if self.injected_route(key).is_some() {
            return Ok(true);
        }
        self.inner.contains_object_route(observer, key)
    }

    fn contains_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<bool>> {
        let mut contains = self.inner.contains_object_routes_bounded(observer, keys)?;
        for (key, present) in keys.iter().zip(contains.iter_mut()) {
            if self.injected_route(key).is_some() {
                *present = true;
            }
        }
        Ok(contains)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.single_cas_calls.fetch_add(1, Ordering::Relaxed);
        self.inner
            .compare_and_swap_object_route(observer, key, expected, next)
    }

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteCasRequest],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<mooncake_store_core::CasResult>>>
    {
        self.batch_cas_calls.fetch_add(1, Ordering::Relaxed);
        self.max_cas_batch_size
            .fetch_max(requests.len(), Ordering::Relaxed);
        self.inner
            .compare_and_swap_object_routes(observer, requests)
    }

    fn list_routes_by_replica_owner(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.owner_list_scans.fetch_add(1, Ordering::Relaxed);
        let mut routes = self.inner.list_routes_by_replica_owner(observer, owner)?;
        if let Some(injected) = self.injected_route_for_owner(owner) {
            routes.retain(|route| route.key != injected.key);
            routes.push(injected);
        }
        Ok(routes)
    }

    fn visit_routes_by_replica_owner_consistent(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> mooncake_store_core::Result<()>,
    ) -> mooncake_store_core::Result<()> {
        self.owner_list_scans.fetch_add(1, Ordering::Relaxed);
        self.inner
            .visit_routes_by_replica_owner_consistent(observer, owner, visitor)?;
        if let Some(injected) = self.injected_route_for_owner(owner) {
            visitor(injected)?;
        }
        Ok(())
    }

    fn list_routes_in_scope(
        &self,
        observer: &ClientLease,
        scope: &NamespaceScope,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.inner.list_routes_in_scope(observer, scope)
    }

    fn list_reuse_candidates(
        &self,
        observer: &ClientLease,
        reuse: &mooncake_store_core::ReuseIdentity,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.inner.list_reuse_candidates(observer, reuse)
    }

    fn get_version_floor(&self, observer: &ClientLease, key: &ObjectKey) -> Option<RouteVersion> {
        self.inner.get_version_floor(observer, key)
    }

    fn get_version_floors(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Vec<Option<RouteVersion>> {
        self.inner.get_version_floors(observer, keys)
    }

    fn get_allocation_route_reference_keys_consistent(
        &self,
        observer: &ClientLease,
        identities: &[AllocationRouteIdentity],
    ) -> mooncake_store_core::Result<Vec<AllocationRouteReference>> {
        self.allocation_reference_key_queries
            .fetch_add(1, Ordering::Relaxed);
        if self
            .fail_allocation_reference_key_queries
            .load(Ordering::Relaxed)
        {
            return Err(StoreError::Transport(
                "injected allocation reference key query failure".to_string(),
            ));
        }
        self.inner
            .get_allocation_route_reference_keys_consistent(observer, identities)
    }

    fn get_allocation_route_references_consistent(
        &self,
        observer: &ClientLease,
        identities: &[AllocationRouteIdentity],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::AllocationRouteReferenceState>> {
        self.inner
            .get_allocation_route_references_consistent(observer, identities)
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

impl RouteDirectory for EmptyConflictRouteDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        if self.conflicted.load(Ordering::Relaxed) {
            return Err(StoreError::Unsupported(format!(
                "unbounded route read is disabled for {}",
                key.0
            )));
        }
        self.inner.get_object_route(observer, key)
    }

    fn get_object_routes(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<Option<ObjectRoute>>> {
        if self.conflicted.load(Ordering::Relaxed) {
            return Err(StoreError::Unsupported(
                "unbounded route batch read is disabled after conflict".to_string(),
            ));
        }
        self.inner.get_object_routes(observer, keys)
    }

    fn get_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<Option<ObjectRoute>>> {
        self.bounded_reads.fetch_add(1, Ordering::Relaxed);
        self.inner.get_object_routes_bounded(observer, keys)
    }

    fn contains_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.contains_object_route(observer, key)
    }

    fn contains_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<Vec<bool>> {
        self.inner.contains_object_routes_bounded(observer, keys)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        if *key == self.conflict_key {
            self.conflicted.store(true, Ordering::Relaxed);
            return Ok(mooncake_store_core::CasResult {
                applied: false,
                current: None,
                delete_version: None,
                version_floor: None,
            });
        }
        self.inner
            .compare_and_swap_object_route(observer, key, expected, next)
    }

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteCasRequest],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<mooncake_store_core::CasResult>>>
    {
        if requests
            .iter()
            .any(|request| request.key == self.conflict_key)
        {
            self.conflicted.store(true, Ordering::Relaxed);
            return Ok(requests
                .iter()
                .map(|request| {
                    if request.key == self.conflict_key {
                        Ok(mooncake_store_core::CasResult {
                            applied: false,
                            current: None,
                            delete_version: None,
                            version_floor: None,
                        })
                    } else {
                        self.inner.compare_and_swap_object_route(
                            observer,
                            &request.key,
                            request.expected,
                            request.next.as_ref(),
                        )
                    }
                })
                .collect());
        }
        self.inner
            .compare_and_swap_object_routes(observer, requests)
    }

    fn list_routes_by_replica_owner(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.inner.list_routes_by_replica_owner(observer, owner)
    }

    fn list_routes_in_scope(
        &self,
        observer: &ClientLease,
        scope: &NamespaceScope,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.inner.list_routes_in_scope(observer, scope)
    }

    fn list_reuse_candidates(
        &self,
        observer: &ClientLease,
        reuse: &mooncake_store_core::ReuseIdentity,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        self.inner.list_reuse_candidates(observer, reuse)
    }

    fn get_version_floor(&self, observer: &ClientLease, key: &ObjectKey) -> Option<RouteVersion> {
        self.inner.get_version_floor(observer, key)
    }

    fn get_version_floors(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Vec<Option<RouteVersion>> {
        self.inner.get_version_floors(observer, keys)
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

impl MetadataBackend for FinalizeFailureMetadataBackend {
    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_client_state(runtime, next)
    }

    fn get_client_lease(
        &self,
        runtime: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_client_lease(runtime)
    }

    fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &ClientStableId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_live_runtime_by_stable_id(stable_id)
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        self.inner.list_live_clients()
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        self.inner.get_segment(owner, segment)
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        self.inner.list_segments(owner)
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        self.inner.get_object_route(key)
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        self.inner.list_object_routes()
    }

    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.inner
            .compare_and_swap_object_route(key, expected, next)
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        if request.reservation_id == self.fail_reservation_id {
            return Err(StoreError::InvalidState(format!(
                "injected finalize failure for {}",
                request.reservation_id
            )));
        }
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

impl MetadataBackend for BlockingCasMetadataBackend {
    fn put_cold_tier_device_if_absent(
        &self,
        device: &mooncake_store_core::ColdTierDeviceRecord,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierPutDeviceResult> {
        self.inner.put_cold_tier_device_if_absent(device)
    }

    fn get_cold_tier_device(
        &self,
        device_id: &str,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.get_cold_tier_device(device_id)
    }

    fn update_cold_tier_device(
        &self,
        device_id: &str,
        update: mooncake_store_core::ColdTierDeviceUpdate,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierDeviceRecord> {
        self.inner.update_cold_tier_device(device_id, update)
    }

    fn apply_cold_tier_usage_delta(
        &self,
        device_id: &str,
        delta: mooncake_store_core::ColdTierUsageDelta,
        updated_at_ms: u64,
    ) -> mooncake_store_core::Result<mooncake_store_core::ColdTierDeviceRecord> {
        self.inner
            .apply_cold_tier_usage_delta(device_id, delta, updated_at_ms)
    }

    fn route_namespace(&self) -> String {
        self.inner.route_namespace()
    }

    fn upsert_client_lease(&self, lease: &ClientLease) -> mooncake_store_core::Result<()> {
        self.inner.upsert_client_lease(lease)
    }

    fn allocate_client_lease(
        &self,
        template: &ClientLease,
    ) -> mooncake_store_core::Result<ClientRuntimeId> {
        self.inner.allocate_client_lease(template)
    }

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_client_state(runtime, next)
    }

    fn get_client_lease(
        &self,
        runtime: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_client_lease(runtime)
    }

    fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &ClientStableId,
    ) -> mooncake_store_core::Result<Option<ClientLease>> {
        self.inner.get_live_runtime_by_stable_id(stable_id)
    }

    fn list_live_clients(&self) -> mooncake_store_core::Result<Vec<ClientLease>> {
        self.inner.list_live_clients()
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> mooncake_store_core::Result<()> {
        self.inner.publish_segment(segment)
    }

    fn unpublish_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<()> {
        self.inner.unpublish_segment(owner, segment)
    }

    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> mooncake_store_core::Result<Option<SegmentAnnouncement>> {
        self.inner.get_segment(owner, segment)
    }

    fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> mooncake_store_core::Result<Vec<SegmentAnnouncement>> {
        self.inner.list_segments(owner)
    }

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> mooncake_store_core::Result<()> {
        self.inner.update_segment_state(owner, segment, next)
    }

    fn get_object_route(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::ObjectRoute>> {
        self.inner.get_object_route(key)
    }

    fn list_object_routes(
        &self,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ObjectRoute>> {
        self.inner.list_object_routes()
    }

    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&mooncake_store_core::ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        if *key == self.block_key {
            let (lock, condvar) = &*self.gate;
            let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
            if state.armed && !state.blocked_once {
                state.entered = true;
                state.blocked_count += 1;
                condvar.notify_all();
                while !state.released {
                    state = condvar
                        .wait(state)
                        .expect("blocking CAS gate wait should succeed");
                }
                state.blocked_once = true;
                state.armed = false;
            }
        }
        if self
            .empty_conflict_key
            .as_ref()
            .is_some_and(|conflict_key| conflict_key == key)
        {
            return Ok(mooncake_store_core::CasResult {
                applied: false,
                current: None,
                delete_version: None,
                version_floor: None,
            });
        }
        let should_error = self
            .error_key
            .lock()
            .expect("blocking CAS error key lock should succeed")
            .as_ref()
            .is_some_and(|error_key| error_key == key);
        if should_error {
            let remaining = self.error_cas_failures_remaining.load(Ordering::SeqCst);
            if remaining == usize::MAX || {
                // Keep fetch_update for compatibility with Rust versions before 1.95.
                #[allow(deprecated)]
                let update_result = self.error_cas_failures_remaining.fetch_update(
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |current| current.checked_sub(1),
                );
                update_result.is_ok()
            } {
                return Err(StoreError::Metadata(format!(
                    "injected CAS error for {}",
                    key.0
                )));
            }
        }
        let result = self
            .inner
            .compare_and_swap_object_route(key, expected, next)?;
        if self.omit_current_on_conflict.load(Ordering::Relaxed) && !result.applied {
            return Ok(mooncake_store_core::CasResult {
                applied: false,
                current: None,
                delete_version: None,
                version_floor: None,
            });
        }
        Ok(result)
    }

    fn get_route_policy(
        &self,
        domain: &RoutePolicyDomain,
    ) -> mooncake_store_core::Result<Option<RoutePolicy>> {
        self.inner.get_route_policy(domain)
    }

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.put_route_policy_if_absent(domain, policy)
    }

    fn put_route_policy(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_route_policy(domain, policy)
    }

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> mooncake_store_core::Result<bool> {
        self.inner.delete_route_policy(domain)
    }

    fn list_route_policies(
        &self,
    ) -> mooncake_store_core::Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
        self.inner.list_route_policies()
    }

    fn get_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantPolicy>> {
        self.inner.get_tenant_policy(scope)
    }

    fn list_tenant_policies(
        &self,
        tenant: Option<&str>,
    ) -> mooncake_store_core::Result<Vec<TenantPolicy>> {
        self.inner.list_tenant_policies(tenant)
    }

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<TenantPolicy> {
        self.inner.put_tenant_policy(policy, expected_version)
    }

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> mooncake_store_core::Result<bool> {
        self.inner.delete_tenant_policy(scope, expected_version)
    }

    fn get_tenant_quota_state(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Option<TenantQuotaState>> {
        self.inner.get_tenant_quota_state(scope)
    }

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<TenantObjectAccounting>> {
        self.inner.get_tenant_object_accounting(key)
    }

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<Option<TenantQuotaReservation>> {
        self.inner.get_tenant_quota_reservation(reservation_id)
    }

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> mooncake_store_core::Result<Vec<TenantObjectAccounting>> {
        self.inner.list_tenant_eviction_candidates(scope, limit)
    }

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> mooncake_store_core::Result<Vec<TenantQuotaReservation>> {
        self.inner.list_tenant_quota_reservations(scope)
    }

    fn reserve_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaReservationRequest,
    ) -> mooncake_store_core::Result<TenantQuotaReservationOutcome> {
        self.inner.reserve_tenant_quota(request)
    }

    fn finalize_tenant_quota(
        &self,
        request: &mooncake_store_core::TenantQuotaFinalizeRequest,
    ) -> mooncake_store_core::Result<TenantQuotaFinalizeOutcome> {
        self.inner.finalize_tenant_quota(request)
    }

    fn abort_tenant_quota(
        &self,
        reservation_id: &str,
    ) -> mooncake_store_core::Result<TenantQuotaAbortOutcome> {
        self.inner.abort_tenant_quota(reservation_id)
    }

    fn put_handoff(
        &self,
        handoff: &mooncake_store_core::HandoffPlan,
    ) -> mooncake_store_core::Result<()> {
        self.inner.put_handoff(handoff)
    }

    fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> mooncake_store_core::Result<Option<mooncake_store_core::HandoffPlan>> {
        self.inner.get_handoff(stable_id)
    }

    fn list_cold_tier_devices(
        &self,
        filter: &mooncake_store_core::ColdTierDeviceFilter,
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::ColdTierDeviceRecord>> {
        self.inner.list_cold_tier_devices(filter)
    }
}

fn storage_config() -> LocalMemoryConfig {
    LocalMemoryConfig::new()
        .numa_aware(false)
        .storage_bytes(4096)
        .scratch_bytes(4096)
        .reclaim_grace_ms(0)
        .eviction_poll_interval(Duration::ZERO)
}

fn storage_config_with_bytes(storage_bytes: usize) -> LocalMemoryConfig {
    LocalMemoryConfig::new()
        .numa_aware(false)
        .storage_bytes(storage_bytes)
        .scratch_bytes(4096)
        .alignment(1)
        .reclaim_grace_ms(0)
        .eviction_poll_interval(Duration::ZERO)
}

fn storage_config_with_background_eviction(
    storage_bytes: usize,
    high_percent: u8,
    low_percent: u8,
) -> LocalMemoryConfig {
    LocalMemoryConfig::new()
        .numa_aware(false)
        .storage_bytes(storage_bytes)
        .scratch_bytes(4096)
        .alignment(1)
        .reclaim_grace_ms(0)
        .eviction_watermarks(high_percent, low_percent)
        .eviction_poll_interval(Duration::from_millis(10))
}

fn storage_config_with_layout(
    storage_bytes: usize,
    scratch_bytes: usize,
    alignment: usize,
) -> LocalMemoryConfig {
    LocalMemoryConfig::new()
        .numa_aware(false)
        .storage_bytes(storage_bytes)
        .scratch_bytes(scratch_bytes)
        .alignment(alignment)
        .reclaim_grace_ms(0)
        .eviction_poll_interval(Duration::ZERO)
}

fn rw_only_config() -> LocalMemoryConfig {
    storage_config_with_layout(0, 4096, 1)
}

fn fast_live_client_sync_interval() -> Duration {
    Duration::from_millis(25)
}

fn resolved_object_for_route(
    reader: &StoreClient,
    tenant: &str,
    key: &str,
    route: ObjectRoute,
) -> ResolvedObject {
    let local_segments = reader.local_storage_segments();
    let readable_runtimes = reader
        .readable_runtime_set(true)
        .expect("readable runtime refresh should succeed");
    let replica = StoreClient::select_readable_replica(
        &route,
        reader.runtime_id(),
        &local_segments,
        &readable_runtimes,
    )
    .expect("route should expose a readable replica");
    let fallback_replicas = StoreClient::fallback_replicas_for_route(
        &route,
        &replica,
        reader.runtime_id(),
        &local_segments,
        &readable_runtimes,
    );
    ResolvedObject {
        tenant: tenant.to_string(),
        key: key.to_string(),
        route,
        replica,
        fallback_replicas,
        transient_nof_read: None,
    }
}

fn test_future_expiry_ms() -> u64 {
    now_ms().saturating_add(30_000)
}

fn cold_tier_existing_test_root(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "mooncake-store-client-cold-tier-test-{}-{name}",
        std::process::id()
    ))
}

fn cold_tier_test_root(name: &str) -> std::path::PathBuf {
    let root = cold_tier_existing_test_root(name);
    let _ = std::fs::remove_dir_all(&root);
    root
}

#[allow(dead_code)]
fn cold_tier_test_config(name: &str) -> ColdTierTargetConfig {
    ColdTierTargetConfig::directory(name, ColdTierKind::Ssd, cold_tier_test_root(name))
}

fn cold_tier_test_config_with_root(name: &str, root: std::path::PathBuf) -> ColdTierTargetConfig {
    ColdTierTargetConfig::directory(name, ColdTierKind::Ssd, root)
}

fn test_backend_for(
    cold_backing: &mooncake_store_core::ColdBackingRoute,
) -> LocalDirPersistentStorageBackend {
    LocalDirPersistentStorageBackend::new_with_root(cold_tier_existing_test_root(
        &cold_backing.cold_tier_id,
    ))
}

fn store_test_cold_payload(cold_backing: &mooncake_store_core::ColdBackingRoute, payload: &[u8]) {
    let writes = [ColdObjectWrite {
        route: None,
        cold_backing,
        payload,
    }];
    let mut results = backend_store_cold_payload_batch(&test_backend_for(cold_backing), &writes);
    results
        .pop()
        .expect("cold payload store should return one result")
        .expect("cold payload store should succeed");
}

fn wait_for_materialized_cold_backing(
    client: &StoreClient,
    key: &str,
) -> mooncake_store_core::ColdBackingRoute {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let route = client
            .query_route(key)
            .expect("route query should succeed")
            .expect("route should exist");
        if let Some(cold_backing) = route.cold_backing.as_ref() {
            if cold_backing.state == mooncake_store_core::ColdBackingState::Materialized {
                return cold_backing.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "cold backing did not materialize in time: route={route:?}"
        );
        sleep(Duration::from_millis(10));
    }
}

fn force_cold_only_route(client: &StoreClient, key: &str) {
    let route = client
        .query_route(key)
        .expect("route query should succeed")
        .expect("route should exist");
    let mut next = route.clone();
    next.version = route.version.next();
    next.replicas.clear();
    assert!(
        client
            .cas_route(key, Some(route.version), Some(&next))
            .expect("cold-only route CAS should succeed")
            .applied
    );
}

fn wait_for_route_replica_on_owner(
    client: &StoreClient,
    key: &str,
    owner: &ClientRuntimeId,
) -> ObjectRoute {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let route = client
            .query_route(key)
            .expect("route query should succeed")
            .expect("route should exist after restore");
        if route.replicas.len() == 1 && route.replicas[0].owner == *owner {
            return route;
        }
        assert!(
            Instant::now() < deadline,
            "route was not promoted onto expected owner in time"
        );
        sleep(Duration::from_millis(10));
    }
}

include!("cold_tier_restore_flow_tests.rs");
include!("nof_runtime_tests.rs");

fn test_storage_owner_state(
    runtime: &ClientRuntimeId,
    allocator: Arc<Mutex<LocalAllocatorState>>,
) -> Arc<StorageOwnerState> {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let live_client_cache = Arc::new(Mutex::new(LiveClientCache::default()));
    let control_client = Arc::new(ControlPlaneClient::new().expect("control client should build"));
    let lease = ClientLease {
        runtime: runtime.clone(),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: test_future_expiry_ms(),
    };
    let route_directory = build_route_directory(
        crate::route_directory::RouteDirectoryBuildConfig {
            mode: RouteControlMode::MetadataOnly,
            route_topk: 2,
            delete_marker_budget_bytes: 64 * 1024 * 1024,
        },
        metadata.clone(),
        &lease,
        control_client.clone(),
        live_client_cache.clone(),
        SharedSuspectRuntimeCache::default(),
    );
    Arc::new(StorageOwnerState::new(
        runtime.clone(),
        mooncake_store_route::RouteOperations::new(route_directory, lease),
        metadata.clone(),
        allocator,
        Arc::new(Mutex::new(StoreState::default())),
        StorageOwnerColdTierConfig {
            resolver: ColdTierBackendResolver::from_handles(String::new(), BTreeMap::new()),
            nof_targets: cold_tier::nof::NofTargetManager::new(
                Vec::new(),
                1,
                runtime.clone(),
                metadata.clone(),
                live_client_cache,
                String::new(),
            )
            .unwrap(),
            devices: shared_cold_tier_device_cache("test"),
            watermarks: ColdTierWatermarkConfig::default(),
            rate_limits: ColdTierRateLimitConfig::default(),
            offload_mode: ColdTierOffloadMode::default(),
            offload_priority: ColdTierOffloadPriorityConfig::default(),
            runtime: runtime.clone(),
        },
    ))
}

fn test_storage_owner_state_with_route_directory(
    client: &StoreClient,
    route_directory: Arc<dyn RouteDirectory>,
    offload_priority: ColdTierOffloadPriorityConfig,
) -> Arc<StorageOwnerState> {
    Arc::new(StorageOwnerState::new(
        client.runtime_id().clone(),
        mooncake_store_route::RouteOperations::new(route_directory, client.lease.clone()),
        client.metadata.clone(),
        client.allocator.clone(),
        client.state.clone(),
        StorageOwnerColdTierConfig {
            resolver: ColdTierBackendResolver::from_handles(String::new(), BTreeMap::new()),
            nof_targets: cold_tier::nof::NofTargetManager::new(
                Vec::new(),
                1,
                client.runtime_id().clone(),
                client.metadata.clone(),
                client.live_client_cache.clone(),
                String::new(),
            )
            .unwrap(),
            devices: shared_cold_tier_device_cache("test"),
            watermarks: ColdTierWatermarkConfig::default(),
            rate_limits: ColdTierRateLimitConfig::default(),
            offload_mode: ColdTierOffloadMode::default(),
            offload_priority,
            runtime: client.runtime_id().clone(),
        },
    ))
}

fn publish_storage_node(
    metadata: &Arc<InMemoryMetadataBackend>,
    transport: &Arc<TestTransport>,
    stable_id: &str,
    segment_name: &str,
    pool: &str,
) -> ClientRuntimeId {
    publish_storage_node_with_capacity(metadata, transport, stable_id, segment_name, pool, 4096, 64)
}

fn publish_storage_node_with_capacity(
    metadata: &Arc<InMemoryMetadataBackend>,
    transport: &Arc<TestTransport>,
    stable_id: &str,
    segment_name: &str,
    pool: &str,
    capacity_bytes: u64,
    alignment_bytes: u64,
) -> ClientRuntimeId {
    let storage_transport = Arc::new(transport.peer(segment_name));
    let storage = Arc::new(
        StoreClientBuilder::new(metadata.clone(), stable_id)
            .state(ClientLifecycleState::Active)
            .label("pool", pool)
            .label("storage", "true")
            .segment_name(segment_name)
            .live_client_sync_interval(fast_live_client_sync_interval())
            .transport(storage_transport)
            .local_memory(storage_config_with_layout(
                capacity_bytes as usize,
                4096,
                alignment_bytes as usize,
            ))
            .build(test_future_expiry_ms())
            .expect("storage client build should succeed"),
    );
    storage
        .register_local_memory()
        .expect("storage memory should register");
    let runtime = storage.runtime_id().clone();
    metadata
        .upsert_client_lease(&storage.lease())
        .expect("storage lease should upsert");
    test_storage_nodes().lock().push(storage);
    runtime
}

#[allow(clippy::too_many_arguments)]
fn publish_labeled_storage_node_with_capacity(
    metadata: &Arc<InMemoryMetadataBackend>,
    transport: &TestTransport,
    stable_id: &str,
    segment_name: &str,
    pool: &str,
    capacity_bytes: u64,
    alignment_bytes: u64,
    domain: Option<&str>,
    object_set: Option<&str>,
    qos_tier: Option<&str>,
) -> ClientRuntimeId {
    let storage_transport = Arc::new(transport.peer(segment_name));
    let mut builder = StoreClientBuilder::new(metadata.clone(), stable_id)
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", pool)
        .label("storage", "true")
        .segment_name(segment_name)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_layout(
            capacity_bytes as usize,
            4096,
            alignment_bytes as usize,
        ));
    if let Some(domain) = domain {
        builder = builder.label("domain", domain);
    }
    if let Some(object_set) = object_set {
        builder = builder.label("object_set", object_set);
    }
    if let Some(qos_tier) = qos_tier {
        builder = builder.label("qos_tier", qos_tier);
    }
    let storage = Arc::new(
        builder
            .build(test_future_expiry_ms())
            .expect("labeled storage client build should succeed"),
    );
    storage
        .register_local_memory()
        .expect("labeled storage memory should register");
    let runtime = storage.runtime_id().clone();
    metadata
        .upsert_client_lease(&storage.lease())
        .expect("labeled storage lease should upsert");
    test_storage_nodes().lock().push(storage);
    runtime
}

fn test_segment_target_chunks(
    transport: &TestTransport,
    segment_name: &str,
) -> Vec<SegmentTargetChunk> {
    let (base, len) = transport
        .segment_bounds(segment_name)
        .expect("test transport segment should expose target bounds");
    vec![SegmentTargetChunk {
        logical_offset: 0,
        target_offset: base,
        length_bytes: len,
    }]
}

fn test_storage_nodes() -> &'static Mutex<Vec<Arc<StoreClient>>> {
    static STORAGE_NODES: OnceLock<Mutex<Vec<Arc<StoreClient>>>> = OnceLock::new();
    STORAGE_NODES.get_or_init(|| Mutex::new(Vec::new()))
}

struct ColdTierEnvGuard {
    _guard: parking_lot::lock_api::ReentrantMutexGuard<
        'static,
        parking_lot::RawMutex,
        parking_lot::RawThreadId,
        (),
    >,
    previous: Option<String>,
}

impl Drop for ColdTierEnvGuard {
    fn drop(&mut self) {
        const ENABLE_COLD_TIER_ENV: &str = "MC_STORE_RS_ENABLE_COLD_TIER";
        match self.previous.take() {
            Some(value) => std::env::set_var(ENABLE_COLD_TIER_ENV, value),
            None => std::env::remove_var(ENABLE_COLD_TIER_ENV),
        }
    }
}

fn enable_cold_tier_for_test() -> ColdTierEnvGuard {
    let guard = crate::observability::test_process_lock().lock();
    const ENABLE_COLD_TIER_ENV: &str = "MC_STORE_RS_ENABLE_COLD_TIER";
    let previous = std::env::var(ENABLE_COLD_TIER_ENV).ok();
    std::env::set_var(ENABLE_COLD_TIER_ENV, "1");
    ColdTierEnvGuard {
        _guard: guard,
        previous,
    }
}

fn wait_for_runtime_visibility(client: &StoreClient, runtime: &ClientRuntimeId) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if client.lookup_runtime_lease(runtime).is_ok() {
            return;
        }
        sleep(Duration::from_millis(10));
    }
    panic!(
        "runtime {} did not become visible in the client snapshot in time",
        runtime
    );
}

fn wait_for_membership_convergence(clients: &[&StoreClient]) {
    let runtimes = clients
        .iter()
        .map(|client| client.runtime_id().clone())
        .collect::<Vec<_>>();
    for client in clients {
        for runtime in &runtimes {
            if runtime == client.runtime_id() {
                continue;
            }
            wait_for_runtime_visibility(client, runtime);
        }
    }
}

fn wait_for_active_stream_session(client: &ControlPlaneClient, context: &'static str) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if client.active_stream_sessions() >= 1 {
            return;
        }
        sleep(Duration::from_millis(10));
    }
    panic!("{context}");
}

fn wait_for_storage_clock_hot(storage: &StoreClient, route: &ObjectRoute) {
    wait_for_storage_clock_route(storage, route, true);
}

fn wait_for_storage_clock_route(storage: &StoreClient, route: &ObjectRoute, require_hot: bool) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let found = {
            let clock = storage.storage_owner.hot_replicas.clock.lock();
            clock
                .entries
                .iter()
                .filter_map(Option::as_ref)
                .any(|entry| {
                    entry.id.route_key == route.key
                        && route.replicas.iter().any(|replica| {
                            replica.owner == *storage.runtime_id()
                                && replica.segment_name == entry.id.segment_name
                                && replica.segment_offset == entry.id.segment_offset
                        })
                        && (!require_hot || entry.hot)
                })
        };
        if found {
            return;
        }
        sleep(Duration::from_millis(10));
    }
    if require_hot {
        panic!(
            "route {} did not become hot on storage owner {} in time",
            route.key.0,
            storage.runtime_id()
        );
    } else {
        panic!(
            "route {} was not tracked by storage owner {} in time",
            route.key.0,
            storage.runtime_id()
        );
    }
}

fn wait_for_authority_route(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> ObjectRoute {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match crate::route_directory::authority_get(namespace, authority, key) {
            Ok(Some(route)) => return route,
            Ok(None) => {}
            Err(error) => panic!("authority route query failed: {error}"),
        }
        sleep(Duration::from_millis(10));
    }
    panic!(
        "route {} did not become visible on authority {}",
        key.0, authority
    );
}

fn tc_replica2_payload(key: &str) -> Vec<u8> {
    format!("tc-replica2-payload::{key}").into_bytes()
}

#[test]
fn hot_upgrade_handoff_is_published_after_draining() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut client = StoreClientBuilder::new(metadata.clone(), "client-a")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7001")
        .segment_name("client-a-segment")
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client.enter_draining().expect("draining should succeed");
    let handoff = client
        .plan_handoff(ClientEpoch(2), HandoffKind::HotUpgrade, 7, 100, Some(1_000))
        .expect("handoff planning should succeed");

    let leases = metadata
        .list_live_clients()
        .expect("list clients should succeed");
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].state, ClientLifecycleState::Draining);

    let stored = metadata
        .get_handoff(&handoff.stable_id)
        .expect("get handoff should succeed")
        .expect("handoff should exist");
    assert_eq!(stored.from.epoch, ClientEpoch(1));
    assert_eq!(stored.to.epoch, ClientEpoch(2));
    assert_eq!(stored.kind, HandoffKind::HotUpgrade);
}

#[test]
fn register_local_memory_preserves_segment_name_and_publishes_transport_endpoint() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let logical_segment = SegmentName::new("logical-segment");
    let transport_endpoint = "189.144.184.2:12001";
    let transport_descriptor = r#"{"name":"189.144.184.2","protocol":"rdma","devices":[{"name":"mlx5_0","lid":0,"gid":"2001:db8::1"}],"buffers":[],"priority_matrix":{},"tcp_data_port":0}"#;
    let transport = Arc::new(TestTransport::new(transport_endpoint));
    transport.set_local_segment_descriptor(transport_descriptor);
    let client = StoreClientBuilder::new(metadata.clone(), "p2p-publish")
        .state(ClientLifecycleState::Active)
        .segment_name(logical_segment.0.clone())
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .register_local_memory()
        .expect("local memory should register");

    let segment = metadata
        .get_segment(client.runtime_id(), &logical_segment)
        .expect("segment lookup should succeed")
        .expect("logical segment should be published");
    assert_eq!(segment.segment_name, logical_segment);
    assert_eq!(
        segment.transport_endpoint.as_deref(),
        Some(transport_endpoint)
    );
    assert_eq!(
        segment.transport_segment_descriptor.as_deref(),
        Some(transport_descriptor)
    );
}

#[test]
fn routed_io_opens_transport_endpoint_while_routes_keep_segment_name() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let logical_segment = SegmentName::new("storage-logical-segment");
    let transport_endpoint = "189.144.184.2:12001";
    let transport_descriptor = r#"{"name":"189.144.184.2","protocol":"rdma","devices":[{"name":"mlx5_0","lid":0,"gid":"2001:db8::1"}],"buffers":[],"priority_matrix":{},"tcp_data_port":0}"#;
    let storage_transport = Arc::new(TestTransport::new(transport_endpoint));
    storage_transport.set_local_segment_descriptor(transport_descriptor);
    let writer_transport = Arc::new(storage_transport.peer("writer-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "p2p-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .segment_name(logical_segment.0.clone())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "p2p-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_transport.clone())
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer scratch should register");

    writer
        .put("p2p-key", b"payload")
        .expect("writer should put through transport endpoint");
    assert_eq!(
        writer
            .get("p2p-key")
            .expect("writer should read through transport endpoint"),
        b"payload"
    );

    let route = writer
        .query_route("p2p-key")
        .expect("route query should succeed")
        .expect("route should exist");
    assert_eq!(route.replicas[0].segment_name, logical_segment);
    assert!(
        writer_transport
            .cached_segment_descriptors()
            .iter()
            .any(|(segment_name, descriptor)| {
                segment_name == transport_endpoint && descriptor == transport_descriptor
            }),
        "writer should preload the full TE descriptor before opening the P2P endpoint"
    );
}

#[test]
fn hot_upgrade_successor_discovery_uses_same_stable_higher_epoch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let predecessor = StoreClientBuilder::new(metadata.clone(), "upgrade-find")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7101")
        .segment_name("upgrade-find-old")
        .build(test_future_expiry_ms())
        .expect("predecessor build should succeed");
    let successor = StoreClientBuilder::new(metadata.clone(), "upgrade-find")
        .state(ClientLifecycleState::Standby)
        .rpc_address("127.0.0.1:7102")
        .segment_name("upgrade-find-new")
        .build(test_future_expiry_ms())
        .expect("successor build should succeed");
    let _other_stable = StoreClientBuilder::new(metadata, "upgrade-other")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7103")
        .segment_name("upgrade-other")
        .build(test_future_expiry_ms())
        .expect("other stable build should succeed");

    let found = predecessor
        .find_hot_upgrade_successor()
        .expect("successor lookup should succeed")
        .expect("successor should exist");
    assert_eq!(found.runtime, successor.runtime_id().clone());
}

#[test]
fn targeted_hot_upgrade_handoff_promotes_standby_successor() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut predecessor = StoreClientBuilder::new(metadata.clone(), "upgrade-promote")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7111")
        .segment_name("upgrade-promote-old")
        .build(test_future_expiry_ms())
        .expect("predecessor build should succeed");
    let mut successor = StoreClientBuilder::new(metadata, "upgrade-promote")
        .state(ClientLifecycleState::Standby)
        .rpc_address("127.0.0.1:7112")
        .segment_name("upgrade-promote-new")
        .build(test_future_expiry_ms())
        .expect("successor build should succeed");

    predecessor
        .enter_draining()
        .expect("predecessor should drain");
    predecessor
        .plan_handoff(
            ClientEpoch(2),
            HandoffKind::HotUpgrade,
            8,
            100,
            Some(u64::MAX),
        )
        .expect("handoff planning should succeed");

    let plan = successor
        .activate_if_targeted_handoff()
        .expect("successor activation should succeed")
        .expect("targeted handoff should be consumed");
    assert_eq!(plan.from, predecessor.runtime_id().clone());
    assert_eq!(plan.to, successor.runtime_id().clone());
    assert_eq!(successor.lease().state, ClientLifecycleState::Active);
    assert_eq!(
        predecessor
            .runtime_state(successor.runtime_id())
            .expect("runtime state lookup should succeed"),
        Some(ClientLifecycleState::Active)
    );
}

#[test]
fn query_route_uses_default_tenant_scope() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let client = StoreClientBuilder::new(metadata.clone(), "client-a")
        .tenant("tenant-a")
        .rpc_address("127.0.0.1:7001")
        .segment_name("client-a-segment")
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    assert!(client
        .query_route("same-key")
        .expect("query should succeed")
        .is_none());
    assert!(client
        .query_route_in_tenant("tenant-a", "same-key")
        .expect("tenant query should succeed")
        .is_none());
    assert!(client
        .query_route_in_scope(
            &NamespaceScope::with_defaults(Some("tenant-a"), None, None),
            "same-key"
        )
        .expect("scope query should succeed")
        .is_none());
}

#[test]
fn routed_batch_put_rejects_duplicate_scoped_keys() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("router-segment"));
    let planner = PlacementPlanner::new(metadata.clone());
    let client = StoreClientBuilder::new(metadata, "router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let error = client
        .batch_put(&[
            PutRequest::new("dup-key", b"left").tenant("tenant-a"),
            PutRequest::new("dup-key", b"right").tenant("tenant-a"),
        ])
        .expect_err("duplicate scoped key should fail");

    assert!(matches!(error, StoreError::Conflict(_)));
    assert!(error
        .to_string()
        .contains("duplicate scoped key tenant-a::dup-key"));
}

#[test]
fn remove_force_true_skips_missing_key() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("client-segment"));
    let client = StoreClientBuilder::new(metadata, "client-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .remove("missing-key", true)
        .expect("force remove should ignore missing key");

    let error = client
        .remove("missing-key", false)
        .expect_err("non-force remove should fail for missing key");
    assert!(matches!(error, StoreError::NotFound(_)));
}

#[test]
fn batch_remove_force_true_skips_missing_keys() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("client-segment"));
    let client = StoreClientBuilder::new(metadata, "client-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .put("existing-key", b"data")
        .expect("put should succeed");
    let objects = [
        ObjectRef::new("existing-key"),
        ObjectRef::new("missing-key"),
    ];

    client
        .batch_remove(&objects, true)
        .expect("force batch remove should ignore missing keys");
    assert!(client
        .query_route("existing-key")
        .expect("route query should succeed")
        .is_none());
    assert!(client
        .query_route("missing-key")
        .expect("route query should succeed")
        .is_none());

    let error = client
        .batch_remove(&objects, false)
        .expect_err("non-force batch remove should fail for missing key");
    assert!(matches!(error, StoreError::NotFound(_)));
}

#[test]
fn remove_retries_after_route_delete_conflict_with_fresher_current() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let block_key = ObjectKey::from_scope(
        &NamespaceScope::with_defaults(Some("default"), None, None),
        "conflict-key",
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::new(
        inner.clone(),
        block_key.0.as_str(),
    ));
    let writer_transport = Arc::new(TestTransport::new("delete-conflict-writer"));
    let remover_transport = Arc::new(TestTransport::new("delete-conflict-remover"));
    let writer = StoreClientBuilder::new(metadata.clone(), "delete-conflict-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let remover = Arc::new(
        StoreClientBuilder::new(metadata.clone(), "delete-conflict-remover")
            .state(ClientLifecycleState::Active)
            .route_control(RouteControlMode::MetadataOnly)
            .transport(remover_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("remover build should succeed"),
    );

    writer
        .register_local_memory()
        .expect("writer memory should register");
    remover
        .register_local_memory()
        .expect("remover memory should register");

    let route_v1 = writer
        .put("conflict-key", b"payload")
        .expect("seed put should succeed");

    metadata.arm_blocked_cas();
    let remover_task = {
        let remover = Arc::clone(&remover);
        std::thread::spawn(move || remover.remove("conflict-key", true))
    };
    assert!(
        metadata.wait_until_blocked(Duration::from_secs(1)),
        "delete CAS should block before the route update race is injected"
    );

    let mut route_v2 = route_v1.clone();
    let successor_runtime = ClientRuntimeId::new("delete-conflict-writer", ClientEpoch(2));
    metadata
        .put_handoff(&HandoffPlan {
            stable_id: route_v1.replicas[0].owner.stable_id.clone(),
            from: route_v1.replicas[0].owner.clone(),
            to: successor_runtime.clone(),
            kind: HandoffKind::HotUpgrade,
            barrier_version: route_v1.version.0,
            created_at_ms: now_ms(),
            deadline_ms: None,
        })
        .expect("handoff plan should publish");
    route_v2.version = route_v1.version.next();
    route_v2.replicas[0].owner = successor_runtime;
    route_v2.replicas[0].segment_name = SegmentName::new("delete-conflict-writer-successor");
    let cas = inner
        .compare_and_swap_object_route(&route_v1.key, Some(route_v1.version), Some(&route_v2))
        .expect("concurrent route update should succeed");
    assert!(
        cas.applied,
        "concurrent route update should become authoritative"
    );

    metadata.release_blocked_cas();
    remover_task
        .join()
        .expect("remove worker should join")
        .expect("remove should retry with the fresher current route");
    assert!(
        writer
            .query_route("conflict-key")
            .expect("route query should succeed")
            .is_none(),
        "route should be deleted after retrying with the fresher current route"
    );
}

#[test]
fn batch_remove_retries_after_route_delete_conflict_with_fresher_current() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let block_key = ObjectKey::from_scope(
        &NamespaceScope::with_defaults(Some("default"), None, None),
        "batch-conflict-key",
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::new(
        inner.clone(),
        block_key.0.as_str(),
    ));
    let writer_transport = Arc::new(TestTransport::new("batch-delete-conflict-writer"));
    let remover_transport = Arc::new(TestTransport::new("batch-delete-conflict-remover"));
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-delete-conflict-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let remover = Arc::new(
        StoreClientBuilder::new(metadata.clone(), "batch-delete-conflict-remover")
            .state(ClientLifecycleState::Active)
            .route_control(RouteControlMode::MetadataOnly)
            .transport(remover_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("remover build should succeed"),
    );

    writer
        .register_local_memory()
        .expect("writer memory should register");
    remover
        .register_local_memory()
        .expect("remover memory should register");

    let route_v1 = writer
        .put("batch-conflict-key", b"payload")
        .expect("seed put should succeed");

    metadata.arm_blocked_cas();
    let remover_task = {
        let remover = Arc::clone(&remover);
        std::thread::spawn(move || {
            remover.batch_remove(&[ObjectRef::new("batch-conflict-key")], true)
        })
    };
    assert!(
        metadata.wait_until_blocked(Duration::from_secs(1)),
        "batch delete CAS should block before the route update race is injected"
    );

    let mut route_v2 = route_v1.clone();
    let successor_runtime = ClientRuntimeId::new("batch-delete-conflict-writer", ClientEpoch(2));
    metadata
        .put_handoff(&HandoffPlan {
            stable_id: route_v1.replicas[0].owner.stable_id.clone(),
            from: route_v1.replicas[0].owner.clone(),
            to: successor_runtime.clone(),
            kind: HandoffKind::HotUpgrade,
            barrier_version: route_v1.version.0,
            created_at_ms: now_ms(),
            deadline_ms: None,
        })
        .expect("handoff plan should publish");
    route_v2.version = route_v1.version.next();
    route_v2.replicas[0].owner = successor_runtime;
    route_v2.replicas[0].segment_name = SegmentName::new("batch-delete-conflict-writer-successor");
    let cas = inner
        .compare_and_swap_object_route(&route_v1.key, Some(route_v1.version), Some(&route_v2))
        .expect("concurrent route update should succeed");
    assert!(
        cas.applied,
        "concurrent route update should become authoritative"
    );

    metadata.release_blocked_cas();
    remover_task
        .join()
        .expect("batch remove worker should join")
        .expect("batch remove should retry with the fresher current route");
    assert!(
        writer
            .query_route("batch-conflict-key")
            .expect("route query should succeed")
            .is_none(),
        "route should be deleted after batch remove retries with the fresher current route"
    );
}

#[test]
fn remove_retries_after_route_delete_conflict_with_standby_promotion_successor_current() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let block_key = ObjectKey::from_scope(
        &NamespaceScope::with_defaults(Some("default"), None, None),
        "standby-promotion-conflict-key",
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::new(
        inner.clone(),
        block_key.0.as_str(),
    ));
    let writer_transport = Arc::new(TestTransport::new("standby-promotion-writer"));
    let remover_transport = Arc::new(TestTransport::new("standby-promotion-remover"));
    let writer = StoreClientBuilder::new(metadata.clone(), "standby-promotion-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let remover = Arc::new(
        StoreClientBuilder::new(metadata.clone(), "standby-promotion-remover")
            .state(ClientLifecycleState::Active)
            .route_control(RouteControlMode::MetadataOnly)
            .transport(remover_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("remover build should succeed"),
    );

    writer
        .register_local_memory()
        .expect("writer memory should register");
    remover
        .register_local_memory()
        .expect("remover memory should register");

    let route_v1 = writer
        .put("standby-promotion-conflict-key", b"payload")
        .expect("seed put should succeed");

    metadata.arm_blocked_cas();
    let remover_task = {
        let remover = Arc::clone(&remover);
        std::thread::spawn(move || remover.remove("standby-promotion-conflict-key", true))
    };
    assert!(
        metadata.wait_until_blocked(Duration::from_secs(1)),
        "delete CAS should block before the standby-promotion route update is injected"
    );

    let mut route_v2 = route_v1.clone();
    let successor_runtime = ClientRuntimeId::new("standby-promotion-writer", ClientEpoch(2));
    metadata
        .put_handoff(&HandoffPlan {
            stable_id: route_v1.replicas[0].owner.stable_id.clone(),
            from: route_v1.replicas[0].owner.clone(),
            to: successor_runtime.clone(),
            kind: HandoffKind::HotStandbyPromotion,
            barrier_version: route_v1.version.0,
            created_at_ms: now_ms(),
            deadline_ms: None,
        })
        .expect("handoff plan should publish");
    route_v2.version = route_v1.version.next();
    route_v2.replicas[0].owner = successor_runtime;
    route_v2.replicas[0].segment_name = SegmentName::new("standby-promotion-writer-successor");
    let cas = inner
        .compare_and_swap_object_route(&route_v1.key, Some(route_v1.version), Some(&route_v2))
        .expect("concurrent route update should succeed");
    assert!(
        cas.applied,
        "concurrent route update should become authoritative"
    );

    metadata.release_blocked_cas();
    remover_task
        .join()
        .expect("remove worker should join")
        .expect("remove should retry with the standby-promotion successor route");
    assert!(
        writer
            .query_route("standby-promotion-conflict-key")
            .expect("route query should succeed")
            .is_none(),
        "route should be deleted after retrying with the standby-promotion successor route"
    );
}

#[test]
fn remove_force_true_keeps_conflict_for_fresher_rewrite_route() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let block_key = ObjectKey::from_scope(
        &NamespaceScope::with_defaults(Some("default"), None, None),
        "rewrite-conflict-key",
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::new(
        inner.clone(),
        block_key.0.as_str(),
    ));
    let writer_transport = Arc::new(TestTransport::new("rewrite-conflict-writer"));
    let remover_transport = Arc::new(TestTransport::new("rewrite-conflict-remover"));
    let writer = StoreClientBuilder::new(metadata.clone(), "rewrite-conflict-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let remover = Arc::new(
        StoreClientBuilder::new(metadata.clone(), "rewrite-conflict-remover")
            .state(ClientLifecycleState::Active)
            .route_control(RouteControlMode::MetadataOnly)
            .transport(remover_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("remover build should succeed"),
    );

    writer
        .register_local_memory()
        .expect("writer memory should register");
    remover
        .register_local_memory()
        .expect("remover memory should register");

    let route_v1 = writer
        .put("rewrite-conflict-key", b"payload")
        .expect("seed put should succeed");

    metadata.arm_blocked_cas();
    let remover_task = {
        let remover = Arc::clone(&remover);
        std::thread::spawn(move || remover.remove("rewrite-conflict-key", true))
    };
    assert!(
        metadata.wait_until_blocked(Duration::from_secs(1)),
        "delete CAS should block before the same-payload rewrite route is injected"
    );

    let mut route_v2 = route_v1.clone();
    route_v2.version = route_v1.version.next();
    route_v2.replicas[0].segment_name = SegmentName::new("rewrite-conflict-alt-segment");
    route_v2.replicas[0].offset = Some(route_v1.replicas[0].offset.unwrap_or_default() + 4096);
    route_v2.replicas[0].segment_offset = route_v1.replicas[0].segment_offset + 4096;
    let cas = inner
        .compare_and_swap_object_route(&route_v1.key, Some(route_v1.version), Some(&route_v2))
        .expect("concurrent same-payload rewrite route update should succeed");
    assert!(
        cas.applied,
        "concurrent same-payload rewrite route update should become authoritative"
    );

    metadata.release_blocked_cas();
    let error = remover_task
        .join()
        .expect("remove worker should join")
        .expect_err("force remove should keep conflict for a fresher rewrite route");
    assert!(
        matches!(error, StoreError::Conflict(_)),
        "expected conflict, got {error:?}"
    );
    assert_eq!(
        writer
            .query_route("rewrite-conflict-key")
            .expect("route query should succeed"),
        Some(route_v2),
        "same-payload rewrite route should stay authoritative after delete conflict"
    );
}

#[test]
fn remove_retries_after_route_delete_conflict_with_partial_multi_replica_handoff() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let block_key = ObjectKey::from_scope(
        &NamespaceScope::with_defaults(Some("default"), None, None),
        "multi-replica-conflict-key",
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::new(
        inner.clone(),
        block_key.0.as_str(),
    ));
    let writer_transport = Arc::new(TestTransport::new("multi-replica-conflict-writer"));
    let remover_transport = Arc::new(TestTransport::new("multi-replica-conflict-remover"));
    let writer = StoreClientBuilder::new(metadata.clone(), "multi-replica-conflict-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let remover = Arc::new(
        StoreClientBuilder::new(metadata.clone(), "multi-replica-conflict-remover")
            .state(ClientLifecycleState::Active)
            .route_control(RouteControlMode::MetadataOnly)
            .transport(remover_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("remover build should succeed"),
    );

    writer
        .register_local_memory()
        .expect("writer memory should register");
    remover
        .register_local_memory()
        .expect("remover memory should register");

    let object_id =
        mooncake_store_core::scoped_logical_object_id("default", "multi-replica-conflict-key");
    let checksum = payload_checksum(b"payload");
    let owner_a_v1 = ClientRuntimeId::new("multi-replica-store-a", ClientEpoch(1));
    let owner_a_v2 = ClientRuntimeId::new("multi-replica-store-a", ClientEpoch(2));
    let owner_b_v1 = ClientRuntimeId::new("multi-replica-store-b", ClientEpoch(1));
    let mut route_v1 = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::from_logical_id(&object_id),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some(mooncake_store_core::DEFAULT_QOS_TIER.to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: writer.lease().compatibility.clone(),
        replicas: vec![
            ReplicaRoute {
                owner: owner_a_v1.clone(),
                segment_name: SegmentName::new("multi-replica-store-a-segment-v1"),
                allocation_id: None,
                offset: Some(1024),
                segment_offset: 0,
                length: 7,
                checksum: Some(checksum),
                tier: mooncake_store_core::ReplicaTier::Dram,
                priority: 0,
            },
            ReplicaRoute {
                owner: owner_b_v1.clone(),
                segment_name: SegmentName::new("multi-replica-store-b-segment-v1"),
                allocation_id: None,
                offset: Some(2048),
                segment_offset: 0,
                length: 7,
                checksum: Some(checksum),
                tier: mooncake_store_core::ReplicaTier::Dram,
                priority: 1,
            },
        ],
        cold_backing: None,
        nof_backing: None,
    };
    mooncake_store_core::apply_route_identity(&mut route_v1, &object_id);
    let published = inner
        .compare_and_swap_object_route(&route_v1.key, None, Some(&route_v1))
        .expect("seed route publish should succeed");
    assert!(published.applied, "seed route should publish");

    metadata
        .put_handoff(&HandoffPlan {
            stable_id: owner_a_v1.stable_id.clone(),
            from: owner_a_v1.clone(),
            to: owner_a_v2.clone(),
            kind: HandoffKind::HotUpgrade,
            barrier_version: route_v1.version.0,
            created_at_ms: now_ms(),
            deadline_ms: None,
        })
        .expect("handoff plan should publish");

    metadata.arm_blocked_cas();
    let remover_task = {
        let remover = Arc::clone(&remover);
        std::thread::spawn(move || remover.remove("multi-replica-conflict-key", true))
    };
    assert!(
        metadata.wait_until_blocked(Duration::from_secs(1)),
        "delete CAS should block before the partial multi-replica route update is injected"
    );

    let mut route_v2 = route_v1.clone();
    route_v2.version = route_v1.version.next();
    route_v2.replicas[0].owner = owner_a_v2;
    route_v2.replicas[0].segment_name = SegmentName::new("multi-replica-store-a-segment-v2");
    route_v2.replicas[0].offset = Some(4096);
    route_v2.replicas[0].segment_offset = 512;
    let cas = inner
        .compare_and_swap_object_route(&route_v1.key, Some(route_v1.version), Some(&route_v2))
        .expect("concurrent partial multi-replica route update should succeed");
    assert!(
        cas.applied,
        "concurrent partial multi-replica route update should become authoritative"
    );

    metadata.release_blocked_cas();
    remover_task
        .join()
        .expect("remove worker should join")
        .expect("remove should retry with the partial multi-replica successor route");
    assert!(
        writer
            .query_route("multi-replica-conflict-key")
            .expect("route query should succeed")
            .is_none(),
        "route should be deleted after retrying with the partial multi-replica successor route"
    );
}

#[test]
fn batch_get_into_multi_buffers_rejects_insufficient_capacity() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("client-segment"));
    let client = StoreClientBuilder::new(metadata, "client-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client.put("blob", b"abcdefgh").expect("put should succeed");
    let mut part_a = [0u8; 3];
    let mut part_b = [0u8; 3];
    let mut buffers: [&mut [u8]; 2] = [&mut part_a, &mut part_b];
    let mut requests = [MultiBufferGetRequest::new("blob", &mut buffers)];

    let error = client
        .batch_get_into_multi_buffers(&mut requests)
        .expect_err("insufficient multi-buffer capacity should fail");

    assert!(matches!(error, StoreError::Allocator(_)));
    assert!(error
        .to_string()
        .contains("multi-buffer capacity too small"));
}

#[test]
fn observability_metrics_render_after_put_and_get() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("metrics-segment"));
    let client = StoreClientBuilder::new(metadata, "client-metrics")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .put("metrics-key", b"abcdefgh")
        .expect("put should succeed");
    let value = client.get("metrics-key").expect("get should succeed");
    assert_eq!(value, b"abcdefgh");

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("mooncake_store_operation_total"));
    assert!(metrics.contains("operation=\"put\",status=\"ok\""));
    assert!(metrics.contains("operation=\"get\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_local_copy\",status=\"ok\""));
    assert!(metrics.contains("operation=\"get_local_copy\",status=\"ok\""));
    assert!(metrics.contains("mooncake_store_operation_bytes_out_total"));
}

#[test]
fn observability_metrics_render_remote_datapaths() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("metrics-remote-writer-segment"));
    let reader_transport = Arc::new(writer_transport.peer("metrics-remote-reader-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "metrics-storage-remote",
        "metrics-seg-remote",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "client-metrics-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "client-metrics-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 4, 1))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    writer
        .batch_put(&[
            PutRequest::new("metrics-remote-a", b"aaaa").replication(
                ReplicationPolicy::new()
                    .prefer_local(false)
                    .preferred_storage_owner(remote_owner.storage_key()),
            ),
            PutRequest::new("metrics-remote-b", b"bbbb").replication(
                ReplicationPolicy::new()
                    .prefer_local(false)
                    .preferred_storage_owner(remote_owner.storage_key()),
            ),
        ])
        .expect("remote batch put should succeed");
    let mut direct = [0u8; 8];
    writer
        .put_with_policy(
            "metrics-remote-c",
            b"abcdefgh",
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owner(remote_owner.storage_key()),
        )
        .expect("remote put should succeed");
    let batch = reader
        .batch_get(&[
            ObjectRef::new("metrics-remote-a"),
            ObjectRef::new("metrics-remote-b"),
        ])
        .expect("remote batch get should succeed");
    assert_eq!(batch, vec![b"aaaa".to_vec(), b"bbbb".to_vec()]);
    let direct_sizes = reader
        .batch_get_into(&mut [GetRequest::new("metrics-remote-c", &mut direct)])
        .expect("remote direct get should succeed");
    assert_eq!(direct_sizes, vec![8]);
    assert_eq!(&direct, b"abcdefgh");

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("operation=\"route_lookup_many\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_stage_load_route\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_stage_reserve\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_stage_write\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_stage_route_cas\",status=\"ok\""));
    assert!(metrics.contains("operation=\"put_remote_batch_write\",status=\"ok\""));
    assert!(metrics.contains("operation=\"get_remote_batch_chunk\",status=\"ok\""));
    assert!(metrics.contains("operation=\"get_remote_direct\",status=\"ok\""));
    assert!(metrics
        .contains("mooncake_store_replication_publish_duration_seconds_count{tenant=\"default\",result=\"ok\"}"));
    assert!(metrics
        .contains("mooncake_store_replication_publish_total{tenant=\"default\",result=\"ok\"}"));
    assert!(metrics.contains(
        "mooncake_store_transport_operation_total{tenant=\"default\",direction=\"write\",peer_kind=\"storage\",result=\"ok\"}"
    ));
    assert!(metrics.contains(
        "mooncake_store_transport_operation_total{tenant=\"default\",direction=\"read\",peer_kind=\"storage\",result=\"ok\"}"
    ));
    assert!(metrics.contains(
        "mooncake_store_transport_bytes_total{tenant=\"default\",direction=\"write\",peer_kind=\"storage\"}"
    ));
    assert!(metrics.contains(
        "mooncake_store_transport_bytes_total{tenant=\"default\",direction=\"read\",peer_kind=\"storage\"}"
    ));
    assert!(metrics
        .contains("mooncake_store_checksum_validation_total{tenant=\"default\",result=\"ok\"}"));
}

#[test]
fn observability_metrics_render_fast_batch_put_stages() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("metrics-fast-batch-segment"));
    publish_storage_node(
        &metadata,
        &transport,
        "metrics-fast-storage",
        "metrics-fast-storage-seg",
        "pool-a",
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "metrics-fast-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    writer
        .batch_put(&[
            PutRequest::new("fast-batch-a", b"left"),
            PutRequest::new("fast-batch-b", b"right"),
        ])
        .expect("fast routed batch put should succeed");

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("operation=\"batch_put_stage_rank\",status=\"ok\""));
    assert!(metrics.contains("operation=\"batch_put_stage_reserve\",status=\"ok\""));
    assert!(
        !metrics.contains("operation=\"batch_put_stage_load_routes\",status=\"ok\""),
        "quota-free batch put should skip the route preload"
    );
    assert!(metrics.contains("operation=\"batch_put_stage_write\",status=\"ok\""));
    assert!(metrics.contains("operation=\"batch_put_stage_route_cas\",status=\"ok\""));
}

#[test]
fn observability_metrics_render_fast_batch_put_stages_for_shared_policy() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("metrics-fast-shared-policy-segment"));
    publish_storage_node(
        &metadata,
        &transport,
        "metrics-fast-shared-policy-storage",
        "metrics-fast-shared-policy-storage-seg",
        "pool-a",
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "metrics-fast-shared-policy-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_segment("metrics-fast-shared-policy-storage-seg");
    let routes = writer
        .batch_put(&[
            PutRequest::new("fast-policy-a", b"left").replication(policy.clone()),
            PutRequest::new("fast-policy-b", b"right").replication(policy),
        ])
        .expect("shared-policy fast routed batch put should succeed");
    assert_eq!(routes.len(), 2);
    assert!(routes.iter().all(|route| {
        route.replicas.len() == 1
            && route.replicas[0].segment_name
                == SegmentName::new("metrics-fast-shared-policy-storage-seg")
    }));

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("operation=\"batch_put_stage_rank\",status=\"ok\""));
    assert!(metrics.contains("operation=\"batch_put_stage_reserve\",status=\"ok\""));
    assert!(
        !metrics.contains("operation=\"batch_put_stage_load_routes\",status=\"ok\""),
        "quota-free shared-policy batch put should skip the route preload"
    );
    assert!(metrics.contains("operation=\"batch_put_stage_write\",status=\"ok\""));
    assert!(metrics.contains("operation=\"batch_put_stage_route_cas\",status=\"ok\""));
}

#[test]
fn rw_only_client_registers_without_segments_and_routes_to_remote_storage() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("rw-only-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("rw-only-writer-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "rw-only-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage local memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "rw-only-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("rw-only writer should build");
    writer
        .register_local_memory()
        .expect("rw-only writer scratch should register");

    assert!(writer
        .list_segments()
        .expect("rw-only segment listing should succeed")
        .is_empty());

    writer
        .put("remote-key", b"payload")
        .expect("remote put should succeed");
    writer
        .batch_put(&[
            PutRequest::new("remote-batch-a", b"left"),
            PutRequest::new("remote-batch-b", b"right"),
        ])
        .expect("remote batch put should succeed");

    let route = writer
        .query_route("remote-key")
        .expect("route lookup should succeed")
        .expect("route should exist");
    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner.stable_id.0, "rw-only-storage");
    assert_eq!(
        writer.get("remote-key").expect("remote get should succeed"),
        b"payload"
    );

    let values = writer
        .batch_get(&[
            ObjectRef::new("remote-batch-a"),
            ObjectRef::new("remote-batch-b"),
        ])
        .expect("remote batch get should succeed");
    assert_eq!(values, vec![b"left".to_vec(), b"right".to_vec()]);
    assert!(writer
        .list_segments()
        .expect("rw-only segment listing should still succeed")
        .is_empty());
}

#[test]
fn builder_rejects_storage_true_without_storage_bytes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("invalid-storage-role-segment"));
    let result = StoreClientBuilder::new(metadata, "invalid-storage-role")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms());
    let error = match result {
        Ok(_) => panic!("builder should reject storage=true without storage bytes"),
        Err(error) => error,
    };
    assert!(matches!(error, StoreError::InvalidState(_)));
}

#[test]
fn builder_defaults_storage_label_to_false_when_storage_bytes_is_zero() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("rw-default-storage-false-segment"));
    let client = StoreClientBuilder::new(metadata, "rw-default-storage-false")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("builder should succeed");
    assert_eq!(
        client
            .lease()
            .endpoints
            .labels
            .get("storage")
            .map(String::as_str),
        Some("false")
    );
    assert_eq!(
        client
            .lease()
            .endpoints
            .labels
            .get("route")
            .map(String::as_str),
        Some("false")
    );
}

#[test]
fn builder_keeps_explicit_route_true_for_rw_only_client() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("rw-explicit-route-segment"));
    let client = StoreClientBuilder::new(metadata, "rw-explicit-route")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(rw_only_config())
        .label("route", "true")
        .build(test_future_expiry_ms())
        .expect("builder should succeed");
    assert_eq!(
        client
            .lease()
            .endpoints
            .labels
            .get("storage")
            .map(String::as_str),
        Some("false")
    );
    assert_eq!(
        client
            .lease()
            .endpoints
            .labels
            .get("route")
            .map(String::as_str),
        Some("true")
    );
}

#[test]
fn lookup_runtime_lease_reuses_live_client_snapshot() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-cache-segment"));
    let client_transport = Arc::new(storage_transport.peer("client-cache-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let client = StoreClientBuilder::new(metadata.clone(), "client-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(client_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let runtime = storage.runtime_id().clone();
    let after_build = metadata.list_live_clients_calls();
    let lease = client
        .lookup_runtime_lease(&runtime)
        .expect("runtime lookup should succeed");
    assert_eq!(lease.runtime, runtime);
    let lease = client
        .lookup_runtime_lease(&runtime)
        .expect("second runtime lookup should succeed");
    assert_eq!(lease.runtime, runtime);
    let after_second = metadata.list_live_clients_calls();

    assert_eq!(after_second, after_build);
}

#[test]
fn lookup_runtime_lease_refreshes_when_snapshot_misses_runtime() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-refresh-segment"));
    let client_transport = Arc::new(storage_transport.peer("client-refresh-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-refresh")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let client = StoreClientBuilder::new(metadata.clone(), "client-refresh")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(client_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .live_client_cache
        .lock()
        .store(vec![client.lease().clone()]);

    let runtime = storage.runtime_id().clone();
    let after_clobber = metadata.list_live_clients_calls();
    let lease = client
        .lookup_runtime_lease(&runtime)
        .expect("runtime lookup should refresh when the cached snapshot misses a live runtime");
    assert_eq!(lease.runtime, runtime);
    assert!(
        metadata.list_live_clients_calls() > after_clobber,
        "runtime lookup should force-refresh membership after a snapshot miss"
    );
}

#[test]
fn rw_only_client_can_expand_into_primary_segment() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("rw-expand-segment"));
    let client = StoreClientBuilder::new(metadata, "rw-expand")
        .state(ClientLifecycleState::Active)
        .label("route", "true")
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("rw-only client should build");

    client
        .register_local_memory()
        .expect("scratch-only registration should succeed");
    assert!(client
        .list_segments()
        .expect("scratch-only segment listing should succeed")
        .is_empty());

    let primary = client.segment_name().expect("primary segment should exist");
    let expanded = client
        .expand_local_memory(256)
        .expect("rw-only expansion should succeed");
    assert_eq!(expanded.segment_name, primary);

    let listed = client.list_segments().expect("segment list should succeed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].segment_name, primary);
    assert_eq!(listed[0].capacity_bytes, 256);

    client
        .put("local-after-expand", b"hello")
        .expect("local put after expansion should succeed");
    assert_eq!(
        client
            .get("local-after-expand")
            .expect("local get after expansion should succeed"),
        b"hello"
    );
}

#[test]
fn register_local_memory_keeps_initial_storage_single_despite_registration_limit() {
    with_test_numa_locations(&["cpu:0", "cpu:1"], || {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let transport = Arc::new(TestTransport::new("split-storage-store"));
        transport.set_max_registration_bytes(Some(64));
        let client = StoreClientBuilder::new(metadata, "split-storage")
            .state(ClientLifecycleState::Active)
            .label("pool", "pool-a")
            .label("storage", "true")
            .transport(transport.clone())
            .transport_factory(transport.factory())
            .local_memory(
                storage_config_with_bytes(160)
                    .scratch_bytes(16)
                    .location("cpu:0")
                    .numa_aware(true),
            )
            .build(test_future_expiry_ms())
            .expect("client build should succeed");

        client
            .register_local_memory()
            .expect("local memory registration should succeed");

        let capacities = client
            .list_segments()
            .expect("segments should list")
            .into_iter()
            .map(|segment| segment.capacity_bytes)
            .collect::<Vec<_>>();
        assert_eq!(capacities, vec![160]);
    });
}

#[test]
fn embedded_wrh_route_directory_reuses_authority_snapshot() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-route-cache-segment"));
    let writer_transport = Arc::new(storage_transport.peer("writer-route-cache-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-route-cache-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-route-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-route-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-route-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    writer
        .put_in_tenant("tenant-a", "route-cache-key", b"route-cache-payload")
        .expect("writer put should succeed");
    assert!(
        metadata
            .inner
            .get_object_route(&ObjectKey::new("tenant-a::route-cache-key"))
            .expect("metadata query should succeed")
            .is_none(),
        "embedded WRH should keep route state off metadata"
    );

    let after_build = metadata.list_live_clients_calls();
    let route_calls_before = metadata.get_object_route_calls();
    let route = reader
        .query_route_in_tenant("tenant-a", "route-cache-key")
        .expect("route query should succeed")
        .expect("route should exist");
    assert_eq!(route.key, ObjectKey::new("tenant-a::route-cache-key"));

    let route = reader
        .query_route_in_tenant("tenant-a", "route-cache-key")
        .expect("second route query should succeed")
        .expect("route should exist");
    assert_eq!(route.key, ObjectKey::new("tenant-a::route-cache-key"));
    let after_second = metadata.list_live_clients_calls();
    let route_calls_after = metadata.get_object_route_calls();

    assert_eq!(after_second, after_build);
    assert_eq!(
        route_calls_after, route_calls_before,
        "embedded WRH get/query hot path must not query metadata routes when authorities resolve"
    );
}

#[test]
fn embedded_wrh_evacuation_route_facade_reuses_live_snapshot() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let store_a_transport = Arc::new(TestTransport::new("evacuation-authority-cache-a-segment"));
    let store_b_transport =
        Arc::new(store_a_transport.peer("evacuation-authority-cache-b-segment"));
    let router_transport =
        Arc::new(store_a_transport.peer("evacuation-authority-cache-router-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "evacuation-authority-cache-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "evacuation-authority-cache-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "evacuation-authority-cache-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");

    wait_for_membership_convergence(&[&store_a, &store_b, &router]);

    let key = "evacuation-authority-cache-key";
    let value = b"payload".to_vec();
    router
        .put_with_policy(
            key,
            &value,
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owner(store_a.runtime_id().storage_key()),
        )
        .expect("seed put should succeed");
    let route = router
        .query_route(key)
        .expect("route query should succeed")
        .expect("route should exist");
    assert_eq!(route.replicas[0].owner, *store_a.runtime_id());

    let after_seed = metadata.list_live_clients_calls();
    let policy = router
        .migration_policy_for_route(&route, router.runtime_id())
        .expect("migration policy should resolve from the shared snapshot");
    let after_policy = metadata.list_live_clients_calls();
    assert!(
        !policy.preferred_storage_owners.is_empty(),
        "migration policy should retain at least one active target"
    );
    assert_eq!(
        after_policy, after_seed,
        "migration policy should reuse the shared live snapshot"
    );

    router
        .ensure_object_route_at_least(&route)
        .expect("route facade update should succeed");
    let after_sync = metadata.list_live_clients_calls();
    assert_eq!(
        after_sync, after_seed,
        "route facade update should not refresh live-authority snapshots"
    );
}

#[test]
fn routed_put_reuses_live_client_snapshot_for_placement() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-placement-cache-segment"));
    let writer_transport = Arc::new(storage_transport.peer("writer-placement-cache-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-placement-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-placement-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let after_build = metadata.list_live_clients_calls();
    writer
        .put_in_tenant("tenant-a", "placement-cache-a", b"alpha")
        .expect("first put should succeed");

    writer
        .put_in_tenant("tenant-a", "placement-cache-b", b"beta")
        .expect("second put should succeed");
    let after_second = metadata.list_live_clients_calls();

    assert_eq!(
        after_second, after_build,
        "steady-state routed put should reuse the client live snapshot"
    );
}

#[test]
fn build_prewarms_live_client_snapshot_for_first_routed_put() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-first-put-shared-cache-segment"));
    let writer_transport =
        Arc::new(storage_transport.peer("writer-first-put-shared-cache-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-first-put-shared-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-first-put-shared-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let after_build = metadata.list_live_clients_calls();
    writer
        .put_in_tenant_with_policy(
            "tenant-a",
            "cold-start-key",
            b"payload",
            &ReplicationPolicy::new().prefer_local(false),
        )
        .expect("cold-start routed put should succeed");
    let after_first = metadata.list_live_clients_calls();

    assert_eq!(
        after_first, after_build,
        "first routed put should use the prewarmed live-client snapshot without an on-request refresh"
    );
}

#[test]
fn startup_prewarm_delay_is_stably_spread_and_bounded() {
    let runtime = ClientRuntimeId::new("startup-prewarm", ClientEpoch(4));
    let delay = startup_prewarm_delay(&runtime, Duration::from_millis(250));
    assert!((1..=250).contains(&delay.as_millis()));
    assert_eq!(
        delay,
        startup_prewarm_delay(&runtime, Duration::from_millis(250))
    );
    assert_eq!(
        startup_prewarm_delay(&runtime, Duration::ZERO),
        Duration::ZERO
    );
}

#[test]
fn stable_debug_log_sample_is_deterministic_and_sparse() {
    let key = ["route_authority_object_route", "namespace", "key-42"];
    assert_eq!(stable_debug_log_sample(&key), stable_debug_log_sample(&key));

    let sampled = (0..1024)
        .filter(|index| {
            let key = format!("key-{index}");
            stable_debug_log_sample(&["storage_owner_evicted_replica", &key])
        })
        .count();
    assert!((1..32).contains(&sampled), "sampled={sampled}");
}

#[test]
fn routed_batch_put_reuses_live_client_snapshot_for_placement() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-batch-placement-cache-segment"));
    let writer_transport = Arc::new(storage_transport.peer("writer-batch-placement-cache-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-batch-placement-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-placement-cache")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let after_build = metadata.list_live_clients_calls();
    writer
        .batch_put(&[
            PutRequest::new("placement-batch-a", b"alpha").tenant("tenant-a"),
            PutRequest::new("placement-batch-b", b"bravo").tenant("tenant-a"),
        ])
        .expect("first batch put should succeed");

    writer
        .batch_put(&[
            PutRequest::new("placement-batch-c", b"charlie").tenant("tenant-a"),
            PutRequest::new("placement-batch-d", b"delta").tenant("tenant-a"),
        ])
        .expect("second batch put should succeed");
    let after_second = metadata.list_live_clients_calls();

    assert_eq!(
        after_second, after_build,
        "steady-state routed batch put should reuse the client live snapshot"
    );
}

#[test]
fn background_live_client_sync_refreshes_snapshot_without_request_refresh() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let writer_transport = Arc::new(TestTransport::new("writer-background-sync-segment"));

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-background-sync")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_millis(25))
        .transport(writer_transport.clone())
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let after_build = metadata.list_live_clients_calls();
    let storage_runtime = publish_storage_node(
        &metadata.inner,
        &writer_transport,
        "storage-background-sync",
        "storage-background-sync-seg",
        "pool-a",
    );

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if writer.lookup_runtime_lease(&storage_runtime).is_ok()
            && metadata.list_live_clients_calls() > after_build
        {
            return;
        }
        sleep(Duration::from_millis(10));
    }

    panic!("background live-client sync did not observe the new storage runtime in time");
}

#[test]
fn singleton_control_plane_paths_use_stream_sessions() {
    let metadata = Arc::new(NoHotPathMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-single-stream-segment"));
    let router_transport = Arc::new(storage_transport.peer("router-single-stream-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-single-stream-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-single-stream")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let router = StoreClientBuilder::new(metadata.clone(), "router-single-stream")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-single-stream")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&storage, &router, &reader]);

    assert_eq!(router.control_client.active_stream_sessions(), 0);
    let route = router
        .put_in_tenant("tenant-a", "single-stream-key", b"single-stream-payload")
        .expect("routed put should succeed");
    assert!(
        router.control_client.active_stream_sessions() >= 1,
        "single-item allocator path should open a reusable control stream"
    );

    assert_eq!(reader.control_client.active_stream_sessions(), 0);
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "single-stream-key")
            .expect("reader get should succeed"),
        b"single-stream-payload"
    );
    wait_for_active_stream_session(
        &reader.control_client,
        "async route hit reporting should open a reusable control stream",
    );
    wait_for_storage_clock_hot(&storage, &route);
}

#[test]
fn routed_batch_put_publishes_replicated_route_with_absolute_offsets() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("router-segment"));
    let owner_a = publish_storage_node(&metadata, &transport, "storage-a", "seg-a", "pool-a");
    let owner_b = publish_storage_node(&metadata, &transport, "storage-b", "seg-b", "pool-a");
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let client = StoreClientBuilder::new(metadata.clone(), "router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    wait_for_runtime_visibility(&client, &owner_a);
    wait_for_runtime_visibility(&client, &owner_b);

    let payload = b"routed-payload";
    let routes = client
        .batch_put(&[PutRequest::new("key-a", payload).tenant("tenant-a")])
        .expect("batch routed put should succeed");

    assert_eq!(routes.len(), 1);
    let route = &routes[0];
    assert_eq!(route.key, ObjectKey::new("tenant-a::key-a"));
    assert_eq!(
        route.namespace,
        Some(NamespaceScope::with_defaults(Some("tenant-a"), None, None))
    );
    assert_eq!(route.logical_key.as_deref(), Some("key-a"));
    assert_eq!(
        route.canonical_key.as_deref(),
        Some("tenant-a/default/default/key-a")
    );
    assert_eq!(route.sharing_scope.as_deref(), Some("tenant-a"));
    assert_eq!(route.qos_tier.as_deref(), Some("default"));
    assert_eq!(route.version.0, 1);
    assert_eq!(route.replicas.len(), 2);
    assert_eq!(
        route
            .replicas
            .iter()
            .map(|replica| replica.priority)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );

    let owners = route
        .replicas
        .iter()
        .map(|replica| replica.owner.clone())
        .collect::<BTreeSet<_>>();
    assert!(!owners.contains(client.runtime_id()));
    assert!(owners.contains(&owner_a));
    assert!(owners.contains(&owner_b));

    for replica in &route.replicas {
        let (base, len) = transport
            .segment_bounds(&replica.segment_name.0)
            .expect("segment bounds should exist");
        let offset = replica
            .offset
            .expect("new writes should publish target offset");
        assert!(offset >= base);
        assert!(offset + replica.length <= base + len);
        assert_eq!(replica.length as usize, payload.len());
    }

    assert!(
        metadata
            .get_object_route(&ObjectKey::new("tenant-a::key-a"))
            .expect("metadata query should succeed")
            .is_none(),
        "embedded WRH authority should keep routes off metadata backend"
    );
    assert_eq!(
        client
            .query_route_in_tenant("tenant-a", "key-a")
            .expect("route query should succeed")
            .expect("route should exist"),
        *route
    );
    assert_eq!(
        client
            .get_in_tenant("tenant-a", "key-a")
            .expect("get should succeed"),
        payload
    );
}

#[test]
fn embedded_wrh_route_directory_serves_peer_clients_without_metadata_routes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-segment"));
    let writer = StoreClientBuilder::new(metadata.clone(), "writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    writer
        .put_in_tenant("tenant-a", "peer-key", b"peer-payload")
        .expect("writer put should succeed");

    assert!(
        metadata
            .get_object_route(&ObjectKey::new("tenant-a::peer-key"))
            .expect("metadata query should succeed")
            .is_none(),
        "WRH route directory should keep peer route state off metadata backend"
    );
    assert_eq!(
        reader
            .query_route_in_tenant("tenant-a", "peer-key")
            .expect("reader route query should succeed")
            .expect("route should exist")
            .key,
        ObjectKey::new("tenant-a::peer-key")
    );
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "peer-key")
            .expect("reader get should succeed"),
        b"peer-payload"
    );
}

#[test]
fn first_transfer_window_only_closes_on_completion() {
    use crate::transport::tests::ScriptedTransport;
    use mooncake_store_rs_transport::{TransferProgress, TransferStatus};

    let client = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), "gid-window")
        .transfer_timeout(Duration::from_secs(10))
        .build(test_future_expiry_ms())
        .unwrap();
    let peer = ClientRuntimeId::new("peer", ClientEpoch(1));
    let transport = ScriptedTransport::new(
        [
            TransferStatus::Failed,
            TransferStatus::Pending,
            TransferStatus::Completed,
        ]
        .map(|status| TransferProgress {
            status,
            transferred_bytes: 0,
        }),
    );
    let stall = || client.peer_stall_timeout(&transport, std::iter::once(&peer));
    let wait = |timeout| {
        client.wait_for_peer_batch(
            &transport,
            1,
            std::iter::once(&peer),
            super::RequestDeadline::after(timeout),
        )
    };
    assert_eq!(stall(), Duration::from_secs(30));
    assert!(wait(Duration::from_secs(1)).is_err());
    assert_eq!(stall(), Duration::from_secs(30));
    assert!(wait(Duration::ZERO).is_err());
    assert_eq!(stall(), Duration::from_secs(30));
    wait(Duration::from_secs(1)).unwrap();
    assert_eq!(stall(), Duration::from_secs(10));
}

#[test]
fn first_transfer_window_tracks_success_by_runtime() {
    let mut state = StoreState::default();
    let peer = ClientRuntimeId::new("peer", ClientEpoch(1));
    let restarted = ClientRuntimeId::new("peer", ClientEpoch(2));
    let other = ClientRuntimeId::new("other", ClientEpoch(1));
    assert!(state.needs_first_transfer([&peer].into_iter()));
    assert!(state.needs_first_transfer([&peer].into_iter()));
    state.confirm_transfers([&peer].into_iter());
    assert!(!state.needs_first_transfer([&peer].into_iter()));
    assert!(state.needs_first_transfer([&peer, &other].into_iter()));
    assert!(state.needs_first_transfer([&restarted].into_iter()));
    state.confirm_transfers([&restarted, &other].into_iter());
    state.confirm_transfers([&peer].into_iter());
    assert!(!state.needs_first_transfer([&restarted, &other].into_iter()));
}

#[test]
fn routed_read_skips_inactive_primary_replica_and_prunes_stale_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("inactive-primary-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("inactive-primary-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("inactive-primary-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("inactive-primary-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "inactive-primary-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "inactive-primary-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "inactive-primary-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "inactive-primary-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "inactive-primary-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "inactive-primary-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "inactive-primary-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "inactive-primary-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    writer
        .put_with_policy(
            "inactive-primary-key",
            b"inactive-primary-payload",
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");

    let seeded = reader
        .query_route("inactive-primary-key")
        .expect("seeded route query should succeed")
        .expect("seeded route should exist");
    assert_eq!(seeded.replicas[0].owner, *store_a.runtime_id());
    assert_eq!(seeded.replicas[1].owner, *store_b.runtime_id());

    metadata
        .update_client_state(store_a.runtime_id(), ClientLifecycleState::Offline)
        .expect("store-a state should update");
    assert_eq!(
        reader
            .runtime_state(store_a.runtime_id())
            .expect("runtime state query should succeed"),
        Some(ClientLifecycleState::Offline)
    );

    assert_eq!(
        reader
            .get("inactive-primary-key")
            .expect("reader get should succeed via live secondary"),
        b"inactive-primary-payload"
    );

    let repaired = reader
        .query_route("inactive-primary-key")
        .expect("repaired route query should succeed")
        .expect("repaired route should exist");
    assert_eq!(repaired.replicas.len(), 1);
    assert_eq!(repaired.replicas[0].owner, *store_b.runtime_id());
    assert_eq!(repaired.replicas[0].priority, 0);
}

#[test]
fn routed_read_fails_over_within_same_request_after_primary_transport_failure() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("transport-failed-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("transport-failed-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("transport-failed-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("transport-failed-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "transport-failed-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "transport-failed-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "transport-failed-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "transport-failed-reader-0")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    writer
        .put_with_policy(
            "transport-failed-key",
            b"transport-failed-payload",
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");

    let seeded = reader
        .query_route("transport-failed-key")
        .expect("seeded route query should succeed")
        .expect("seeded route should exist");
    assert_eq!(seeded.replicas[0].owner, *store_a.runtime_id());
    assert_eq!(seeded.replicas[1].owner, *store_b.runtime_id());
    assert_eq!(
        reader
            .runtime_state(store_a.runtime_id())
            .expect("runtime state query should succeed"),
        Some(ClientLifecycleState::Active)
    );

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("transport-failed-a-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    let mut fallback_replicas = VecDeque::new();
    fallback_replicas.push_back(seeded.replicas[1].clone());
    let mut resolved = ResolvedObject {
        tenant: "default".to_string(),
        key: "transport-failed-key".to_string(),
        route: seeded.clone(),
        replica: seeded.replicas[0].clone(),
        fallback_replicas,
        transient_nof_read: None,
    };
    let mut buffer = vec![0u8; resolved.replica.length as usize];
    let transport = reader.transport().expect("reader transport should exist");
    let mut checked_runtimes = BTreeSet::new();
    let local_segments = reader.local_storage_segments();
    let request_deadline = reader.request_deadline_for_transfer(buffer.len() as u64, 1);
    reader
        .read_single_object_with_failover(
            transport,
            &mut resolved,
            &mut buffer,
            &mut checked_runtimes,
            &local_segments,
            request_deadline,
        )
        .expect("reader get should fail over to live secondary in the same request");
    assert_eq!(buffer, b"transport-failed-payload");
    assert_eq!(resolved.replica.owner, *store_b.runtime_id());

    let repaired = reader
        .query_route("transport-failed-key")
        .expect("repaired route query should succeed")
        .expect("repaired route should exist");
    assert_eq!(repaired.replicas.len(), 1);
    assert_eq!(repaired.replicas[0].owner, *store_b.runtime_id());
    assert_eq!(repaired.replicas[0].priority, 0);
}

#[test]
fn routed_read_probes_cached_remote_segment_before_reuse() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("cached-probe-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("cached-probe-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("cached-probe-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("cached-probe-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "cached-probe-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "cached-probe-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "cached-probe-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "cached-probe-reader-0")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    writer
        .put_with_policy(
            "cached-probe-key",
            b"cached-probe-payload",
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");

    assert_eq!(
        reader
            .get("cached-probe-key")
            .expect("first read should cache the primary remote segment"),
        b"cached-probe-payload"
    );

    let primary_segment = store_a
        .segment_name()
        .expect("store-a segment should exist");
    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove(&primary_segment.0)
            .expect("primary segment handle should exist");
        state
            .segments_by_handle
            .remove(&handle)
            .expect("primary segment body should exist");
    }

    assert_eq!(
        reader
            .get("cached-probe-key")
            .expect("second read should probe cached primary and fail over"),
        b"cached-probe-payload"
    );
    assert!(
        reader.suspect_runtime_cache.contains(store_a.runtime_id()),
        "dead primary must be quarantined even when its segment handle is cached"
    );
    let repaired = reader
        .query_route("cached-probe-key")
        .expect("repaired route query should succeed")
        .expect("repaired route should exist");
    assert_eq!(repaired.replicas.len(), 1);
    assert_eq!(repaired.replicas[0].owner, *store_b.runtime_id());
}

#[test]
fn batch_get_fails_over_within_same_request_after_primary_transport_failure() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("batch-transport-failed-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("batch-transport-failed-b-segment"));
    let writer_transport =
        Arc::new(store_a_transport.peer("batch-transport-failed-writer-segment"));
    let reader_transport =
        Arc::new(store_a_transport.peer("batch-transport-failed-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "batch-transport-failed-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "batch-transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "batch-transport-failed-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "batch-transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-transport-failed-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "batch-transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "batch-transport-failed-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "batch-transport-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    for (key, payload) in [
        (
            "batch-transport-failed-key-a",
            b"batch-transport-payload-a".as_slice(),
        ),
        (
            "batch-transport-failed-key-b",
            b"batch-transport-payload-b".as_slice(),
        ),
    ] {
        writer
            .put_with_policy(
                key,
                payload,
                &ReplicationPolicy::new()
                    .replica_count(2)
                    .prefer_local(false)
                    .preferred_storage_owners([
                        store_a.runtime_id().storage_key(),
                        store_b.runtime_id().storage_key(),
                    ]),
            )
            .expect("replicated put should succeed");
    }

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("batch-transport-failed-a-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    let values = reader
        .batch_get(&[
            ObjectRef::new("batch-transport-failed-key-a"),
            ObjectRef::new("batch-transport-failed-key-b"),
        ])
        .expect("batch_get should fail over to surviving replicas");
    assert_eq!(
        values,
        vec![
            b"batch-transport-payload-a".to_vec(),
            b"batch-transport-payload-b".to_vec()
        ]
    );
}

#[test]
fn registered_batch_get_fails_over_after_primary_transport_failure() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new(
        "registered-batch-transport-failed-a-segment",
    ));
    let store_b_transport =
        Arc::new(store_a_transport.peer("registered-batch-transport-failed-b-segment"));
    let writer_transport =
        Arc::new(store_a_transport.peer("registered-batch-transport-failed-writer-segment"));
    let reader_transport =
        Arc::new(store_a_transport.peer("registered-batch-transport-failed-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "registered-batch-failed-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "registered-batch-failed-pool")
        .label("storage", "true")
        .label("route_scope", "registered-batch-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "registered-batch-failed-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "registered-batch-failed-pool")
        .label("storage", "true")
        .label("route_scope", "registered-batch-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "registered-batch-failed-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "registered-batch-failed-pool")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "registered-batch-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "registered-batch-failed-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "registered-batch-failed-pool")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "registered-batch-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    for (key, payload) in [
        ("registered-batch-failed-key-a", b"registered-a".as_slice()),
        ("registered-batch-failed-key-b", b"registered-b".as_slice()),
    ] {
        writer
            .put_with_policy(
                key,
                payload,
                &ReplicationPolicy::new()
                    .replica_count(2)
                    .prefer_local(false)
                    .preferred_storage_owners([
                        store_a.runtime_id().storage_key(),
                        store_b.runtime_id().storage_key(),
                    ]),
            )
            .expect("replicated put should succeed");
    }

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("registered-batch-transport-failed-a-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    let mut target = [0u8; 32];
    reader
        .register_buffer(target.as_mut_ptr().cast(), target.len())
        .expect("reader register buffer should succeed");
    let (first, tail) = target.split_at_mut(12);
    let (_, second) = tail.split_at_mut(4);
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("registered-batch-failed-key-a", first),
            GetRequest::new("registered-batch-failed-key-b", &mut second[..12]),
        ])
        .expect("registered batch_get_into should fail over to surviving replicas");

    assert_eq!(sizes, vec![12, 12]);
    assert_eq!(&target[..12], b"registered-a");
    assert_eq!(&target[16..28], b"registered-b");
}

#[test]
fn route_lookup_many_stays_ok_when_live_replica_survives_and_snapshot_converges() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("route-lookup-live-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("route-lookup-live-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("route-lookup-live-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("route-lookup-live-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let short_expiry_ms = now_ms().saturating_add(1_000);

    let store_a = StoreClientBuilder::new(metadata.clone(), "route-lookup-live-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "route-lookup-live-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(short_expiry_ms)
        .expect("store-a build should succeed");
    let mut store_b = StoreClientBuilder::new(metadata.clone(), "route-lookup-live-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "route-lookup-live-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(short_expiry_ms)
        .expect("store-b build should succeed");
    let mut writer = StoreClientBuilder::new(metadata.clone(), "route-lookup-live-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "route-lookup-live-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(short_expiry_ms)
        .expect("writer build should succeed");
    let mut reader = StoreClientBuilder::new(metadata.clone(), "route-lookup-live-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "route-lookup-live-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(short_expiry_ms)
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    writer
        .put_with_policy(
            "route-lookup-live-key",
            b"route-lookup-live-payload",
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("route-lookup-live-a-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    assert_eq!(
        reader
            .get("route-lookup-live-key")
            .expect("first read should fail over to the surviving replica"),
        b"route-lookup-live-payload"
    );

    for _ in 0..3 {
        assert_eq!(
            reader
                .get("route-lookup-live-key")
                .expect("subsequent reads should keep using the surviving replica"),
            b"route-lookup-live-payload"
        );
    }

    sleep(Duration::from_millis(1_100));
    let refreshed_expiry = now_ms().saturating_add(30_000);
    store_b
        .heartbeat(refreshed_expiry)
        .expect("store-b heartbeat should extend its lease");
    writer
        .heartbeat(refreshed_expiry)
        .expect("writer heartbeat should extend its lease");
    reader
        .heartbeat(refreshed_expiry)
        .expect("reader heartbeat should extend its lease");
    sleep(fast_live_client_sync_interval() * 3);

    assert_eq!(
        reader
            .get("route-lookup-live-key")
            .expect("read should still succeed after live snapshot drops the dead lease"),
        b"route-lookup-live-payload"
    );

    let metrics = snapshot_metrics();
    let ok = metrics
        .iter()
        .find(|snapshot| snapshot.operation == "route_lookup_many" && snapshot.status == "ok")
        .expect("route lookup should stay healthy with a surviving replica");
    assert!(ok.calls_total >= 4);
    assert!(
        metrics
            .iter()
            .all(|snapshot| !(snapshot.operation == "route_lookup_many"
                && snapshot.status == "error")),
        "route lookup should not report persistent errors when a live replica still exists"
    );
}

#[test]
fn route_lookup_many_records_miss_after_killed_single_replica_is_quarantined() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("route-lookup-miss-store-segment"));
    let writer_transport = Arc::new(store_transport.peer("route-lookup-miss-writer-segment"));
    let reader_transport = Arc::new(store_transport.peer("route-lookup-miss-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "route-lookup-miss-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "route-lookup-miss-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "route-lookup-miss-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "route-lookup-miss-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "route-lookup-miss-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "route-lookup-miss-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &writer, &reader]);

    writer
        .put_with_policy(
            "route-lookup-miss-key",
            b"route-lookup-miss-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owner(store.runtime_id().storage_key()),
        )
        .expect("single-replica put should succeed");

    {
        let mut state = store_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("route-lookup-miss-store-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    let first = reader.get("route-lookup-miss-key");
    assert!(matches!(
        first,
        Err(StoreError::NotFound(_))
            | Err(StoreError::Transport(_))
            | Err(StoreError::InvalidState(_))
    ));

    let second = reader.get("route-lookup-miss-key");
    assert!(matches!(second, Err(StoreError::NotFound(_))));

    let metrics = snapshot_metrics();
    let ok = metrics
        .iter()
        .find(|snapshot| snapshot.operation == "route_lookup_many" && snapshot.status == "ok")
        .expect("route lookup should record the initial successful resolve");
    assert!(ok.calls_total >= 1);
    let miss = metrics
        .iter()
        .find(|snapshot| snapshot.operation == "route_lookup_many" && snapshot.status == "miss")
        .expect("route lookup should record miss after the dead replica is quarantined");
    assert!(miss.calls_total >= 1);
    assert!(
        metrics
            .iter()
            .all(|snapshot| !(snapshot.operation == "route_lookup_many"
                && snapshot.status == "error")),
        "route lookup miss should not be counted as an error"
    );
}

#[test]
fn tc05_style_replica2_kill_hash_prefix_changes_victim_coverage() {
    const NUM_KEYS: usize = 30;

    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("tc05-hash-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("tc05-hash-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("tc05-hash-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("tc05-hash-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("tc05-hash-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "tc05-hash-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-hash-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "tc05-hash-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-hash-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "tc05-hash-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-hash-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "tc05-hash-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "tc05-hash-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "tc05-hash-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "tc05-hash-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    let victim = store_a.runtime_id().clone();
    let ownership_pattern = |prefix: &str| -> Vec<(String, bool)> {
        let mut result = Vec::with_capacity(NUM_KEYS);
        for index in 0..NUM_KEYS {
            let key = format!("{prefix}-{index}");
            let payload = tc_replica2_payload(&key);
            let route = writer
                .put_with_policy(
                    &key,
                    &payload,
                    &ReplicationPolicy::new()
                        .replica_count(2)
                        .prefer_local(false),
                )
                .expect("replica=2 put should succeed");
            let victim_owned = route.replicas.iter().any(|replica| replica.owner == victim);
            result.push((key, victim_owned));
        }
        result
    };

    let tcp_pattern = ownership_pattern("tc-replica2-tcp");
    let rdma_pattern = ownership_pattern("tc-replica2-rdma");
    let tcp_victim_owned = tcp_pattern
        .iter()
        .filter(|(_, victim_owned)| *victim_owned)
        .count();
    let rdma_victim_owned = rdma_pattern
        .iter()
        .filter(|(_, victim_owned)| *victim_owned)
        .count();

    assert!(
        tcp_victim_owned > 0 && tcp_victim_owned < NUM_KEYS,
        "TC-05 style free placement should leave some keys on victim and some keys away from victim",
    );
    assert!(
        rdma_victim_owned > 0 && rdma_victim_owned < NUM_KEYS,
        "TC-10 style key prefix should also only cover victim on a subset of keys",
    );
    assert_ne!(
        tcp_pattern
            .iter()
            .map(|(_, victim_owned)| *victim_owned)
            .collect::<Vec<_>>(),
        rdma_pattern
            .iter()
            .map(|(_, victim_owned)| *victim_owned)
            .collect::<Vec<_>>(),
        "changing only the key prefix should perturb which keys place a replica on the killed node",
    );

    let tcp_key_without_victim = tcp_pattern
        .iter()
        .find_map(|(key, victim_owned)| (!*victim_owned).then_some(key.clone()))
        .expect("tc-replica2-tcp should include a key that never touched victim");
    let tcp_key_with_victim = tcp_pattern
        .iter()
        .find_map(|(key, victim_owned)| (*victim_owned).then_some(key.clone()))
        .expect("tc-replica2-tcp should include a key that used victim");

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("tc05-hash-a-segment")
            .expect("victim segment handle should exist");
        state
            .segments_by_handle
            .remove(&handle)
            .expect("victim segment body should exist");
    }

    assert_eq!(
        reader
            .get(&tcp_key_without_victim)
            .expect("key that never used victim should still read"),
        tc_replica2_payload(&tcp_key_without_victim),
    );
    assert_eq!(
        reader
            .get(&tcp_key_with_victim)
            .expect("key that lost victim should fail over to its surviving replica"),
        tc_replica2_payload(&tcp_key_with_victim),
    );
}

#[test]
fn tc05_style_replica2_kill_survives_when_every_key_loses_victim_replica() {
    const NUM_KEYS: usize = 30;

    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("tc05-forced-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("tc05-forced-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("tc05-forced-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("tc05-forced-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("tc05-forced-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "tc05-forced-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-forced-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "tc05-forced-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-forced-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "tc05-forced-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "tc05-forced-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "tc05-forced-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "tc05-forced-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "tc05-forced-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "tc05-forced-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    let victim = store_a.runtime_id().clone();
    let survivor = store_b.runtime_id().clone();

    for index in 0..NUM_KEYS {
        let key = format!("tc-replica2-forced-{index}");
        let payload = tc_replica2_payload(&key);
        let route = writer
            .put_with_policy(
                &key,
                &payload,
                &ReplicationPolicy::new()
                    .replica_count(2)
                    .prefer_local(false)
                    .preferred_storage_owners([victim.storage_key(), survivor.storage_key()]),
            )
            .expect("forced victim+survivor put should succeed");
        let owners = route
            .replicas
            .iter()
            .map(|replica| replica.owner.clone())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            owners,
            BTreeSet::from([victim.clone(), survivor.clone()]),
            "each TC-05 key must actually lose one replica on the victim after kill",
        );
    }

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("tc05-forced-a-segment")
            .expect("victim segment handle should exist");
        state
            .segments_by_handle
            .remove(&handle)
            .expect("victim segment body should exist");
    }

    for index in 0..NUM_KEYS {
        let key = format!("tc-replica2-forced-{index}");
        assert_eq!(
            reader
                .get(&key)
                .expect("reader should fail over to the surviving forced replica"),
            tc_replica2_payload(&key),
        );
    }
}

#[test]
fn suspect_authority_quarantine_is_shared_across_clients() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let suspect_runtime_cache = shared_suspect_runtime_cache(&metadata.route_namespace());
    let store_a_transport = Arc::new(TestTransport::new("shared-suspect-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("shared-suspect-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("shared-suspect-writer-segment"));
    let reader_a_transport = Arc::new(store_a_transport.peer("shared-suspect-reader-a-segment"));
    let reader_b_transport = Arc::new(store_a_transport.peer("shared-suspect-reader-b-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "shared-suspect-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "shared-suspect-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "shared-suspect-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "shared-suspect-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "shared-suspect-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "shared-suspect-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader_a = StoreClientBuilder::new(metadata.clone(), "shared-suspect-reader-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "shared-suspect-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader-a build should succeed");
    let reader_b = StoreClientBuilder::new(metadata.clone(), "shared-suspect-reader-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "shared-suspect-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader-b build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader_a
        .register_local_memory()
        .expect("reader-a memory should register");
    reader_b
        .register_local_memory()
        .expect("reader-b memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader_a, &reader_b]);

    let route = writer
        .put_with_policy(
            "shared-suspect-key",
            b"shared-suspect-payload",
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_b.runtime_id().storage_key(),
                    store_a.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");
    // Quarantining A also removes it from route-authority selection. Ensure
    // the surviving authority has received the asynchronous publication first.
    let mirrored = wait_for_authority_route(
        &metadata.route_namespace(),
        &store_b.runtime_id().stable_id,
        &route.key,
    );
    assert_eq!(mirrored.version, route.version);
    let dead_replica = route
        .replicas
        .iter()
        .find(|replica| replica.owner == *store_a.runtime_id())
        .expect("route should include the store-a replica")
        .clone();

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("shared-suspect-a-segment")
            .expect("primary segment handle should exist");
        state.segments_by_handle.remove(&handle);
    }

    let dead_runtime = store_a.runtime_id().clone();
    let failed_read = ResolvedObject {
        tenant: "default".to_string(),
        key: "shared-suspect-key".to_string(),
        route,
        replica: dead_replica,
        fallback_replicas: VecDeque::new(),
        transient_nof_read: None,
    };
    reader_a.note_remote_read_failure(
        &[&failed_read],
        &StoreError::Transport("dead replica read failed".to_string()),
        "shared_suspect_test",
        true,
    );
    assert!(
        suspect_runtime_cache.contains(&dead_runtime),
        "first reader should mark the dead replica runtime as suspect in the shared cache"
    );
    assert!(
        reader_a
            .suspect_runtime_cache
            .contains(store_a.runtime_id()),
        "first reader should quarantine the failed storage runtime"
    );
    assert!(
        reader_b
            .suspect_runtime_cache
            .contains(store_a.runtime_id()),
        "second reader should observe the shared quarantine entry"
    );
    assert_eq!(
        reader_b
            .get("shared-suspect-key")
            .expect(
                "second reader should reuse the shared quarantine and avoid a fresh dead-replica failure"
            ),
        b"shared-suspect-payload"
    );
}

#[test]
fn request_deadline_failure_does_not_quarantine_remote_runtime() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("deadline-store-segment"));
    let reader_transport = Arc::new(store_transport.peer("deadline-reader-segment"));

    let store = StoreClientBuilder::new(metadata.clone(), "deadline-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "deadline-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let reader = StoreClientBuilder::new(metadata, "deadline-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "deadline-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    let replica = ReplicaRoute {
        owner: store.runtime_id().clone(),
        segment_name: SegmentName::new("deadline-store-segment"),
        allocation_id: None,
        offset: Some(0),
        segment_offset: 0,
        length: 4,
        checksum: None,
        tier: mooncake_store_core::ReplicaTier::Dram,
        priority: 0,
    };
    let resolved = ResolvedObject {
        tenant: "default".to_string(),
        key: "deadline-key".to_string(),
        route: mooncake_store_core::ObjectRoute {
            storage_policy: None,
            key: reader.scoped_key("default", "deadline-key"),
            version: RouteVersion(1),
            state: mooncake_store_core::RouteState::Active,
            namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
            logical_key: Some("deadline-key".to_string()),
            canonical_key: None,
            sharing_scope: Some("default".to_string()),
            qos_tier: Some("default".to_string()),
            compatibility: reader.lease.compatibility.clone(),
            replicas: vec![replica.clone()],
            cold_backing: None,
            nof_backing: None,
        },
        replica,
        fallback_replicas: VecDeque::new(),
        transient_nof_read: None,
    };

    reader.note_remote_read_failure(
        &[&resolved],
        &StoreError::Transport("request deadline exceeded".to_string()),
        "deadline_test",
        false,
    );

    assert!(
        !reader.suspect_runtime_cache.contains(store.runtime_id()),
        "request deadline exhaustion must not quarantine a runtime without a stall signal"
    );
}

#[test]
fn routed_put_skips_transport_failed_storage_owner_and_uses_live_peer() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("put-failed-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("put-failed-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("put-failed-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "put-failed-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "put-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "put-failed-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "put-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "put-failed-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "put-failed-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer]);

    let mut stale_lease = store_a.lease().clone();
    stale_lease.endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:1".to_string(),
    );
    metadata
        .upsert_client_lease(&stale_lease)
        .expect("stale lease update should succeed");
    sleep(fast_live_client_sync_interval() * 3);

    let dead_runtime = store_a.runtime_id().clone();
    let dead_storage_key = dead_runtime.storage_key();
    let live_runtime = store_b.runtime_id().clone();
    let live_storage_key = live_runtime.storage_key();

    let route = writer
        .put_with_policy(
            "put-failed-key",
            b"put-failed-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([dead_storage_key, live_storage_key]),
        )
        .expect("put should skip dead preferred owner");
    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, live_runtime);
    assert_ne!(route.replicas[0].owner, dead_runtime);
    assert_eq!(
        writer
            .get("put-failed-key")
            .expect("writer get should succeed"),
        b"put-failed-payload"
    );
}

#[test]
fn routed_put_retries_after_mid_transfer_failure_and_uses_surviving_peer() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("put-retry-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("put-retry-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("put-retry-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("put-retry-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "put-retry-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "put-retry-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "put-retry-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "put-retry-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    let store_a_segment = store_a
        .segment_name()
        .expect("store-a segment should exist");
    store_a_transport.fail_next_submit_for_segment(&store_a_segment.0);

    let route = writer
        .put_with_policy(
            "put-retry-key",
            b"put-retry-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .with_soft_pin(true)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("put should retry after the first target fails mid-transfer");

    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, *store_b.runtime_id());
    assert!(
        writer.suspect_runtime_cache.contains(store_a.runtime_id()),
        "failed write target should be quarantined before retrying placement"
    );
    assert_eq!(
        reader
            .get("put-retry-key")
            .expect("reader should see retried write"),
        b"put-retry-payload"
    );
}

#[test]
fn routed_put_default_policy_retries_after_mid_transfer_failure() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("put-default-retry-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("put-default-retry-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("put-default-retry-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "put-default-retry-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "put-default-retry-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata, "put-default-retry-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer]);

    let store_a_segment = store_a
        .segment_name()
        .expect("store-a segment should exist");
    store_a_transport.fail_next_submit_for_segment(&store_a_segment.0);

    let route = writer
        .put_with_policy(
            "put-default-retry-key",
            b"put-default-retry-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("default put should retry after the first target fails mid-transfer");

    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, *store_b.runtime_id());
    assert!(
        writer.suspect_runtime_cache.contains(store_a.runtime_id()),
        "failed write target should be quarantined before retrying placement"
    );
}

#[test]
fn routed_put_retries_past_default_limit_for_soft_preferred_owners() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let root_transport = Arc::new(TestTransport::new("put-many-retry-store-0-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut stores = Vec::new();
    let mut store_transports = Vec::new();
    for index in 0..6 {
        let transport = if index == 0 {
            root_transport.clone()
        } else {
            Arc::new(root_transport.peer(&format!("put-many-retry-store-{index}-segment")))
        };
        let store =
            StoreClientBuilder::new(metadata.clone(), format!("put-many-retry-store-{index}"))
                .state(ClientLifecycleState::Active)
                .label("pool", "pool-a")
                .label("storage", "true")
                .route_control(RouteControlMode::MetadataOnly)
                .live_client_sync_interval(fast_live_client_sync_interval())
                .transport(transport.clone())
                .local_memory(storage_config())
                .build(test_future_expiry_ms())
                .expect("store build should succeed");
        store_transports.push(transport);
        stores.push(store);
    }

    let writer_transport = Arc::new(root_transport.peer("put-many-retry-writer-segment"));
    let writer = StoreClientBuilder::new(metadata, "put-many-retry-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    for store in &stores {
        store
            .register_local_memory()
            .expect("store memory should register");
    }
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let mut clients = stores.iter().collect::<Vec<_>>();
    clients.push(&writer);
    wait_for_membership_convergence(&clients);

    for (store, transport) in stores.iter().zip(store_transports.iter()).take(5) {
        let segment = store.segment_name().expect("store segment should exist");
        transport.fail_next_submit_for_segment(&segment.0);
    }
    let preferred_owners = stores
        .iter()
        .map(|store| store.runtime_id().storage_key())
        .collect::<Vec<_>>();

    let route = writer
        .put_with_policy(
            "put-many-retry-key",
            b"put-many-retry-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners(preferred_owners),
        )
        .expect("put should keep retrying soft owners until a live target succeeds");

    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, *stores[5].runtime_id());
    for store in stores.iter().take(5) {
        assert!(
            writer.suspect_runtime_cache.contains(store.runtime_id()),
            "failed write target should be quarantined before trying later soft owners"
        );
    }
}

#[test]
fn routed_batch_put_from_retries_after_mid_transfer_failure_and_uses_surviving_peer() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("batch-put-retry-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("batch-put-retry-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("batch-put-retry-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("batch-put-retry-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "batch-put-retry-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "batch-put-retry-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-put-retry-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "batch-put-retry-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    let source_a = b"batch-put-retry-payload-a".to_vec();
    let source_b = b"batch-put-retry-payload-b".to_vec();
    writer
        .register_buffer(source_a.as_ptr() as *mut c_void, source_a.len())
        .expect("source-a buffer should register");
    writer
        .register_buffer(source_b.as_ptr() as *mut c_void, source_b.len())
        .expect("source-b buffer should register");

    let store_a_segment = store_a
        .segment_name()
        .expect("store-a segment should exist");
    store_a_transport.fail_next_submit_for_segment(&store_a_segment.0);

    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owners([
            store_a.runtime_id().storage_key(),
            store_b.runtime_id().storage_key(),
        ]);
    let routes = writer
        .batch_put_from(&[
            PutFromRequest::new(
                "batch-put-retry-key-a",
                source_a.as_ptr().cast(),
                source_a.len(),
            )
            .replication(policy.clone()),
            PutFromRequest::new(
                "batch-put-retry-key-b",
                source_b.as_ptr().cast(),
                source_b.len(),
            )
            .replication(policy),
        ])
        .expect("batch_put_from should retry after the first target fails mid-transfer");

    assert_eq!(routes.len(), 2);
    for route in &routes {
        assert_eq!(route.replicas.len(), 1);
        assert_eq!(route.replicas[0].owner, *store_b.runtime_id());
    }
    assert!(
        writer.suspect_runtime_cache.contains(store_a.runtime_id()),
        "failed batch write target should be quarantined before retrying placement"
    );
    assert_eq!(
        store_a.allocator.lock().usage_bytes().0,
        0,
        "failed remote writes must release prepared reservations before retrying"
    );
    assert_eq!(
        reader
            .get("batch-put-retry-key-a")
            .expect("reader should see first retried write"),
        source_a
    );
    assert_eq!(
        reader
            .get("batch-put-retry-key-b")
            .expect("reader should see second retried write"),
        source_b
    );
}

#[test]
fn ambiguous_remote_write_failure_does_not_quarantine_every_target() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("ambiguous-write-writer-segment"));
    let writer = StoreClientBuilder::new(metadata, "ambiguous-write-writer")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let runtime_a = ClientRuntimeId::new("ambiguous-write-store-a", ClientEpoch(1));
    let runtime_b = ClientRuntimeId::new("ambiguous-write-store-b", ClientEpoch(1));
    let targets = [
        ReplicaWriteTarget {
            storage_runtime: runtime_a.clone(),
            segment_name: SegmentName::new("ambiguous-write-store-a-segment"),
            transport_endpoint: None,
            target_chunks: Vec::new(),
        },
        ReplicaWriteTarget {
            storage_runtime: runtime_b.clone(),
            segment_name: SegmentName::new("ambiguous-write-store-b-segment"),
            transport_endpoint: None,
            target_chunks: Vec::new(),
        },
    ];

    writer.note_remote_write_failure(
        &targets,
        &StoreError::Transport("ambiguous batch failure".to_string()),
        "test_ambiguous_remote_write_failure",
    );

    let suspects = &writer.suspect_runtime_cache;
    assert!(!suspects.contains(&runtime_a));
    assert!(!suspects.contains(&runtime_b));
}

#[test]
fn allocator_backpressure_skips_only_soft_placement_candidates() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("backpressure-writer-segment"));
    let writer = StoreClientBuilder::new(metadata, "backpressure-writer")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let error = StoreError::Backpressure("pending publication ledger is full".to_string());

    assert!(writer.should_skip_candidate(&error, true));
    assert!(!writer.should_skip_candidate(&error, false));
}

#[test]
fn routed_put_skips_owner_with_full_publication_ledger() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("ledger-full-store-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("ledger-full-store-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("ledger-full-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "ledger-full-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .allocation_lifecycle(
            AllocationLifecycleConfig::new()
                .max_pending_publications(1)
                .max_pending_publication_bytes(1024),
        )
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "ledger-full-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata, "ledger-full-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer]);

    let _held = store_a
        .reserve_local_pending(store_a.runtime_id(), None, 16)
        .expect("first pending publication should fill store-a ledger");
    let route = writer
        .put_with_policy(
            "ledger-full-key",
            b"ledger-full-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("writer should skip a saturated soft owner");

    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, *store_b.runtime_id());
    assert!(
        !writer.suspect_runtime_cache.contains(store_a.runtime_id()),
        "allocator backpressure must not quarantine the saturated owner"
    );
}

#[test]
fn single_object_put_paths_retry_after_reservation_membership_refresh() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("single-put-refresh-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("single-put-refresh-b-segment"));
    let successor_transport =
        Arc::new(store_a_transport.peer("single-put-refresh-successor-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("single-put-refresh-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "single-put-refresh-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "single-put-refresh-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let mut successor = StoreClientBuilder::new(metadata.clone(), "single-put-refresh-successor")
        .state(ClientLifecycleState::Standby)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(successor_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("successor build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "single-put-refresh-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    successor
        .register_local_memory()
        .expect("successor memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &successor, &writer]);

    store_a.enter_draining().expect("old owner should drain");
    let stale_membership = writer
        .live_clients_snapshot(true)
        .expect("pre-activation membership should refresh");
    assert!(stale_membership.iter().any(|lease| {
        lease.runtime == *store_a.runtime_id() && lease.state == ClientLifecycleState::Draining
    }));
    assert!(stale_membership.iter().any(|lease| {
        lease.runtime == *successor.runtime_id() && lease.state == ClientLifecycleState::Standby
    }));
    successor.activate().expect("successor should activate");
    writer
        .live_client_cache
        .lock()
        .store(stale_membership.clone());

    let policy = ReplicationPolicy::new()
        .replica_count(2)
        .prefer_local(false);
    let value = b"single-put-refresh-payload";
    let route = writer
        .put_with_policy("single-put-refresh-key", value, &policy)
        .expect("single put should refresh stale membership and retry");
    assert_eq!(route.replicas.len(), 2);
    assert!(route
        .replicas
        .iter()
        .any(|replica| replica.owner == *successor.runtime_id()));
    assert_eq!(writer.get("single-put-refresh-key").unwrap(), value);

    // Exercise the same reserve retry through the registered-buffer entry point.
    writer
        .live_client_cache
        .lock()
        .store(stale_membership.clone());
    let registered_value = b"registered-put-refresh-payload".to_vec();
    writer
        .register_buffer(
            registered_value.as_ptr() as *mut c_void,
            registered_value.len(),
        )
        .expect("registered source should register");
    let registered_route = writer
        .put_from_with_policy(
            "registered-put-refresh-key",
            registered_value.as_ptr().cast(),
            registered_value.len(),
            &policy,
        )
        .expect("registered-buffer put should refresh stale membership and retry");
    assert_eq!(registered_route.replicas.len(), 2);
    assert!(registered_route
        .replicas
        .iter()
        .any(|replica| replica.owner == *successor.runtime_id()));
    assert_eq!(
        writer.get("registered-put-refresh-key").unwrap(),
        registered_value
    );

    // Different per-item policies intentionally select batch_put's single-object fallback.
    writer.live_client_cache.lock().store(stale_membership);
    let batch_value = b"fallback-batch-replica-two";
    let single_value = b"fallback-batch-replica-one";
    let routes = writer
        .batch_put(&[
            PutRequest::new("fallback-batch-two", batch_value).replication(policy),
            PutRequest::new("fallback-batch-one", single_value).replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false),
            ),
        ])
        .expect("single-object batch fallback should handle stale membership");
    assert_eq!(routes[0].replicas.len(), 2);
    assert!(routes[0]
        .replicas
        .iter()
        .any(|replica| replica.owner == *successor.runtime_id()));
    assert_eq!(routes[1].replicas.len(), 1);
    assert_eq!(writer.get("fallback-batch-two").unwrap(), batch_value);
    assert_eq!(writer.get("fallback-batch-one").unwrap(), single_value);
}

#[test]
fn routed_batch_put_from_replans_after_membership_refresh_and_uses_new_runtime() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("batch-put-replan-a-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("batch-put-replan-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("batch-put-replan-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "batch-put-replan-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-put-replan-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "batch-put-replan-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &writer, &reader]);

    let source = b"batch-put-replan-payload".to_vec();
    writer
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    // Simulate a rollout successor appearing after the writer already cached membership.
    let store_b_transport = Arc::new(store_a_transport.peer("batch-put-replan-b-segment"));
    let store_b = StoreClientBuilder::new(metadata.clone(), "batch-put-replan-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");

    // Simulate a stale shared membership view that predates the successor rollout.
    writer
        .live_client_cache
        .lock()
        .store(vec![store_a.lease(), writer.lease(), reader.lease()]);

    let store_a_segment = store_a
        .segment_name()
        .expect("store-a segment should exist");
    store_a_transport.fail_next_submit_for_segment(&store_a_segment.0);
    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owners([store_a.runtime_id().storage_key()]);

    let routes = writer
        .batch_put_from(&[PutFromRequest::new(
            "batch-put-replan-key",
            source.as_ptr().cast(),
            source.len(),
        )
        .replication(policy)])
        .expect("batch_put_from should replan after membership refresh");

    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].replicas.len(), 1);
    assert_eq!(routes[0].replicas[0].owner, *store_b.runtime_id());
    assert!(
        writer.suspect_runtime_cache.contains(store_a.runtime_id()),
        "failed stale target should be quarantined before replanning"
    );
    assert_eq!(
        reader
            .get("batch-put-replan-key")
            .expect("reader should see replanned write"),
        source
    );
}

#[test]
fn routed_batch_put_from_mixed_batch_keeps_live_targets_when_one_ranked_runtime_is_missing() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let metadata = Arc::new(RecoverableMetadataBackend::new(inner));
    let stale_transport = Arc::new(TestTransport::new("batch-put-mixed-missing-a-segment"));
    let live_transport = Arc::new(stale_transport.peer("batch-put-mixed-missing-b-segment"));
    let writer_transport = Arc::new(stale_transport.peer("batch-put-mixed-missing-writer-segment"));
    let reader_transport = Arc::new(stale_transport.peer("batch-put-mixed-missing-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let stale_store = StoreClientBuilder::new(metadata.clone(), "batch-put-mixed-missing-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(stale_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("stale store build should succeed");
    let live_store = StoreClientBuilder::new(metadata.clone(), "batch-put-mixed-missing-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(live_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("live store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-put-mixed-missing-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner.clone(), 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "batch-put-mixed-missing-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    stale_store
        .register_local_memory()
        .expect("stale store memory should register");
    live_store
        .register_local_memory()
        .expect("live store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&stale_store, &live_store, &writer, &reader]);

    let cached_membership = vec![
        stale_store.lease(),
        live_store.lease(),
        writer.lease(),
        reader.lease(),
    ];
    metadata.hide_runtime_metadata(stale_store.runtime_id());
    writer.live_client_cache.lock().store(cached_membership);

    let mut stale_first_key = None;
    let mut live_first_key = None;
    for index in 0..512usize {
        let key = format!("batch-put-mixed-missing-key-{index}");
        let ranked = planner
            .ranked_candidates(&writer, &ObjectRef::new(&key))
            .expect("ranked candidates should resolve from the cached membership");
        match ranked.first() {
            Some(runtime) if *runtime == *stale_store.runtime_id() && stale_first_key.is_none() => {
                stale_first_key = Some(key.clone());
            }
            Some(runtime) if *runtime == *live_store.runtime_id() && live_first_key.is_none() => {
                live_first_key = Some(key.clone());
            }
            _ => {}
        }
        if stale_first_key.is_some() && live_first_key.is_some() {
            break;
        }
    }
    let stale_first_key = stale_first_key.expect("one key should rank the hidden runtime first");
    let live_first_key = live_first_key.expect("one key should rank the surviving runtime first");

    let source_a = b"batch-put-mixed-missing-payload-a".to_vec();
    let source_b = b"batch-put-mixed-missing-payload-b".to_vec();
    writer
        .register_buffer(source_a.as_ptr() as *mut c_void, source_a.len())
        .expect("source-a buffer should register");
    writer
        .register_buffer(source_b.as_ptr() as *mut c_void, source_b.len())
        .expect("source-b buffer should register");

    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false);
    let routes = writer
        .batch_put_from(&[
            PutFromRequest::new(
                stale_first_key.as_str(),
                source_a.as_ptr().cast(),
                source_a.len(),
            )
            .replication(policy.clone()),
            PutFromRequest::new(
                live_first_key.as_str(),
                source_b.as_ptr().cast(),
                source_b.len(),
            )
            .replication(policy),
        ])
        .expect(
            "batch_put_from should preserve live targets even when one ranked runtime vanished",
        );

    assert_eq!(routes.len(), 2);
    for route in &routes {
        assert_eq!(route.replicas.len(), 1);
        assert_eq!(route.replicas[0].owner, *live_store.runtime_id());
    }
    assert_eq!(
        reader
            .get(stale_first_key.as_str())
            .expect("reader should fetch the first batch payload"),
        source_a
    );
    assert_eq!(
        reader
            .get(live_first_key.as_str())
            .expect("reader should fetch the second batch payload"),
        source_b
    );
}

#[test]
fn batch_candidate_cursor_take_next_candidate_ordering_and_fallback() {
    use super::{BatchCandidateCursor, ReplicaPlacementCandidate, ReplicaPlacementTarget};

    let req_owner = ClientRuntimeId::new("req-owner", ClientEpoch(1));
    let hint_owner = ClientRuntimeId::new("hint-owner", ClientEpoch(1));
    let pref_owner = ClientRuntimeId::new("pref-owner", ClientEpoch(1));
    let local_owner = ClientRuntimeId::new("local-owner", ClientEpoch(1));
    let ranked_ok_a = ClientRuntimeId::new("ranked-a", ClientEpoch(1));
    let ranked_suspect = ClientRuntimeId::new("ranked-suspect", ClientEpoch(1));
    let ranked_ok_b = ClientRuntimeId::new("ranked-b", ClientEpoch(1));

    let ranked_owners = vec![
        hint_owner.clone(),
        local_owner.clone(),
        pref_owner.clone(),
        ranked_ok_a.clone(),
        ranked_ok_b.clone(),
        ranked_suspect.clone(),
        req_owner.clone(),
    ];
    let suspect_runtimes = BTreeSet::from([ranked_suspect.clone()]);

    // Case 1: required preferred segment -> soft tenant policy hint -> preferred runtime
    // -> preferred local -> ranked owners (skipping shared & suspect, no duplicate local fallback).
    let shared_with_local = vec![
        ReplicaPlacementCandidate {
            target: ReplicaPlacementTarget::Segment {
                storage_runtime: req_owner.clone(),
                segment_name: SegmentName::new("seg-req"),
            },
            soft: false,
        },
        ReplicaPlacementCandidate {
            target: ReplicaPlacementTarget::Segment {
                storage_runtime: hint_owner.clone(),
                segment_name: SegmentName::new("seg-hint"),
            },
            soft: true,
        },
        ReplicaPlacementCandidate {
            target: ReplicaPlacementTarget::StorageRuntime(pref_owner.clone()),
            soft: true,
        },
        ReplicaPlacementCandidate {
            target: ReplicaPlacementTarget::StorageRuntime(local_owner.clone()),
            soft: true,
        },
    ];
    let shared_seen_with_local = BTreeSet::from([
        req_owner.clone(),
        hint_owner.clone(),
        pref_owner.clone(),
        local_owner.clone(),
    ]);
    let mut cursor = BatchCandidateCursor::new(
        &[6, 5, 3, 1, 0, 4, 2],
        true,
        shared_seen_with_local.contains(&local_owner),
        false,
    );
    let mut skipped_suspects = Vec::new();
    let mut emitted = Vec::new();
    while let Some(candidate) = cursor.take_next_candidate(
        &shared_with_local,
        &ranked_owners,
        &shared_seen_with_local,
        &suspect_runtimes,
        &local_owner,
        |owner| skipped_suspects.push(owner.clone()),
    ) {
        emitted.push((candidate.target.storage_runtime().clone(), candidate.soft));
    }
    assert_eq!(
        emitted,
        vec![
            (req_owner.clone(), false),
            (hint_owner.clone(), true),
            (pref_owner.clone(), true),
            (local_owner.clone(), true),
            (ranked_ok_a.clone(), true),
            (ranked_ok_b.clone(), true),
        ]
    );
    assert_eq!(skipped_suspects, vec![ranked_suspect.clone()]);
    assert!(!cursor.has_remaining_candidate(
        &shared_with_local,
        &ranked_owners,
        &shared_seen_with_local,
        &suspect_runtimes,
        |_| {},
    ));

    // Case 2: prefer_local=false -> local fallback emitted after ranked when local not in ranked.
    let shared_without_local = shared_with_local[..3].to_vec();
    let shared_seen_without_local =
        BTreeSet::from([req_owner.clone(), hint_owner.clone(), pref_owner.clone()]);
    let mut cursor_fallback = BatchCandidateCursor::new(&[5, 3, 4], true, false, false);
    let mut emitted_fallback = Vec::new();
    while let Some(candidate) = cursor_fallback.take_next_candidate(
        &shared_without_local,
        &ranked_owners,
        &shared_seen_without_local,
        &suspect_runtimes,
        &local_owner,
        |_| {},
    ) {
        emitted_fallback.push((candidate.target.storage_runtime().clone(), candidate.soft));
    }
    assert_eq!(
        emitted_fallback,
        vec![
            (req_owner.clone(), false),
            (hint_owner.clone(), true),
            (pref_owner.clone(), true),
            (ranked_ok_a.clone(), true),
            (ranked_ok_b.clone(), true),
            (local_owner.clone(), true),
        ]
    );

    // Case 3: local present in ranked & healthy -> emitted in ranked position, not duplicated at end.
    let mut cursor_local_ranked = BatchCandidateCursor::new(&[3, 1, 4], true, false, false);
    let mut emitted_local_ranked = Vec::new();
    while let Some(candidate) = cursor_local_ranked.take_next_candidate(
        &[],
        &ranked_owners,
        &BTreeSet::new(),
        &suspect_runtimes,
        &local_owner,
        |_| {},
    ) {
        emitted_local_ranked.push(candidate.target.storage_runtime().clone());
    }
    assert_eq!(
        emitted_local_ranked,
        vec![
            ranked_ok_a.clone(),
            local_owner.clone(),
            ranked_ok_b.clone()
        ]
    );

    // Case 4: local present in ranked AND marked suspect -> skipped in ranked, still emitted as fallback.
    let suspect_including_local = BTreeSet::from([local_owner.clone()]);
    let mut cursor_local_suspect = BatchCandidateCursor::new(&[1, 3], true, false, false);
    let mut emitted_local_suspect = Vec::new();
    while let Some(candidate) = cursor_local_suspect.take_next_candidate(
        &[],
        &ranked_owners,
        &BTreeSet::new(),
        &suspect_including_local,
        &local_owner,
        |_| {},
    ) {
        emitted_local_suspect.push(candidate.target.storage_runtime().clone());
    }
    assert_eq!(
        emitted_local_suspect,
        vec![ranked_ok_a.clone(), local_owner.clone()]
    );

    // Case 5: all ranked suspect and local fallback disabled -> has_remaining_candidate is false.
    let mut cursor_empty = BatchCandidateCursor::new(&[5], false, false, false);
    assert!(!cursor_empty.has_remaining_candidate(
        &[],
        &ranked_owners,
        &BTreeSet::new(),
        &suspect_runtimes,
        |_| {},
    ));

    // Case 6: dedup_ranked_owners=true deduplicates repeated runtime entries in ranked order.
    let dup_owners = vec![
        ranked_ok_a.clone(),
        ranked_ok_a.clone(),
        ranked_ok_b.clone(),
        ranked_ok_b.clone(),
    ];
    let mut cursor_dedup = BatchCandidateCursor::new(&[0, 2, 1, 3], false, false, true);
    let mut emitted_dedup = Vec::new();
    while let Some(candidate) = cursor_dedup.take_next_candidate(
        &[],
        &dup_owners,
        &BTreeSet::new(),
        &BTreeSet::new(),
        &local_owner,
        |_| {},
    ) {
        emitted_dedup.push(candidate.target.storage_runtime().clone());
    }
    assert_eq!(emitted_dedup, vec![ranked_ok_a, ranked_ok_b]);
}

#[test]
fn routed_rank_many_indexed_matches_rank_many_and_batch_put_owners() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("rank-indexed-store-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("rank-indexed-store-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("rank-indexed-store-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("rank-indexed-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "rank-indexed-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(store_a_transport)
        .local_memory(storage_config_with_bytes(64 * 1024))
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "rank-indexed-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(store_b_transport)
        .local_memory(storage_config_with_bytes(64 * 1024))
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "rank-indexed-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(store_c_transport)
        .local_memory(storage_config_with_bytes(64 * 1024))
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "rank-indexed-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner.clone(), 2)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer]);

    let keys: Vec<String> = (0..64)
        .map(|idx| format!("indexed-put-key-{idx}"))
        .collect();
    let payloads: Vec<Vec<u8>> = (0..64)
        .map(|idx| vec![(idx as u8).wrapping_mul(7).wrapping_add(13); 128])
        .collect();
    let refs: Vec<ObjectRef<'_>> = keys.iter().map(|key| ObjectRef::new(key)).collect();

    let expected_plans = planner
        .rank_many(&writer, &refs)
        .expect("rank_many should succeed");
    let indexed = planner
        .rank_many_indexed(&writer, &refs)
        .expect("rank_many_indexed should succeed");
    for (object_index, expected) in expected_plans.iter().enumerate() {
        let materialized: Vec<ClientRuntimeId> = indexed
            .row(object_index)
            .iter()
            .map(|&idx| indexed.runtimes[idx].clone())
            .collect();
        assert_eq!(materialized, expected.owners);
    }

    let policy = ReplicationPolicy::new()
        .replica_count(2)
        .prefer_local(false);
    let requests: Vec<PutRequest<'_>> = keys
        .iter()
        .zip(payloads.iter())
        .map(|(key, value)| {
            PutRequest::new(key.as_str(), value.as_slice()).replication(policy.clone())
        })
        .collect();
    let routes = writer
        .batch_put(&requests)
        .expect("routed batch_put should succeed");
    assert_eq!(routes.len(), keys.len());
    for ((route, expected), (key, payload)) in routes
        .iter()
        .zip(expected_plans.iter())
        .zip(keys.iter().zip(payloads.iter()))
    {
        let owners: Vec<ClientRuntimeId> = route
            .replicas
            .iter()
            .map(|replica| replica.owner.clone())
            .collect();
        assert_eq!(owners, expected.owners[..2].to_vec());
        assert_eq!(
            writer
                .get(key.as_str())
                .expect("get should read back value"),
            *payload
        );
    }
}

fn assert_hard_pin_recovers_suspect_owner_during_segment_lookup(with_alternate_owner: bool) {
    let suffix = if with_alternate_owner {
        "two-owners"
    } else {
        "single-owner"
    };
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new(&format!(
        "hard-pin-recover-{suffix}-a-segment"
    )));
    let writer_transport =
        Arc::new(store_a_transport.peer(&format!("hard-pin-recover-{suffix}-writer-segment")));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(
        metadata.clone(),
        format!("hard-pin-recover-{suffix}-store-a"),
    )
    .state(ClientLifecycleState::Active)
    .label("pool", "pool-a")
    .label("storage", "true")
    .route_control(RouteControlMode::MetadataOnly)
    .live_client_sync_interval(Duration::from_secs(60))
    .transport(store_a_transport.clone())
    .local_memory(storage_config())
    .build(test_future_expiry_ms())
    .expect("store-a build should succeed");
    store_a
        .register_local_memory()
        .expect("store-a memory should register");

    let store_b = with_alternate_owner.then(|| {
        let store_b_transport =
            Arc::new(store_a_transport.peer(&format!("hard-pin-recover-{suffix}-b-segment")));
        let client = StoreClientBuilder::new(
            metadata.clone(),
            format!("hard-pin-recover-{suffix}-store-b"),
        )
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
        client
            .register_local_memory()
            .expect("store-b memory should register");
        client
    });

    let writer = StoreClientBuilder::new(
        metadata.clone(),
        format!("hard-pin-recover-{suffix}-writer"),
    )
    .state(ClientLifecycleState::Active)
    .label("pool", "pool-a")
    .label("storage", "false")
    .route_control(RouteControlMode::MetadataOnly)
    .live_client_sync_interval(Duration::from_secs(60))
    .transport(writer_transport)
    .local_memory(rw_only_config())
    .routed_writes(planner, 1)
    .build(test_future_expiry_ms())
    .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    if let Some(store_b) = store_b.as_ref() {
        wait_for_membership_convergence(&[&store_a, store_b, &writer]);
    } else {
        wait_for_membership_convergence(&[&store_a, &writer]);
    }

    let store_a_segment = store_a
        .segment_name()
        .expect("store-a segment name should exist");
    let stale_lease = store_a.lease();

    // Mark store-a suspect with an already-elapsed quarantine while keeping its stale lease
    // inside `writer.live_client_cache`. During `batch_put`:
    // 1. `rank_many_indexed` reconciles against the cached `stale_lease`, keeping store-a
    //    suspect and excluding it from ranked candidates.
    // 2. `lookup_preferred_segment` misses store-a on its cached pass, then force-refreshes
    //    metadata, observes `renewed_lease`, and clears store-a's suspect entry.
    let elapsed = Instant::now() - Duration::from_millis(1);
    writer
        .suspect_runtime_cache
        .mark(store_a.runtime_id().clone(), elapsed, Some(&stale_lease));
    let mut cached_leases = vec![stale_lease.clone(), writer.lease()];
    if let Some(store_b) = store_b.as_ref() {
        cached_leases.push(store_b.lease());
    }
    writer.live_client_cache.lock().store(cached_leases);

    // Renew store-a's lease in metadata so the forced refresh clears the suspect entry.
    let mut renewed_lease = stale_lease;
    renewed_lease.expires_at_ms = renewed_lease.expires_at_ms.saturating_add(1);
    metadata
        .upsert_client_lease(&renewed_lease)
        .expect("renewed store-a lease should upsert");
    assert!(
        writer.runtime_is_suspect(store_a.runtime_id()),
        "store-a must remain suspect before batch_put ({suffix})"
    );

    let key = format!("hard-pin-recover-key-{suffix}");
    let payload = b"hard-pin-recovered-payload";
    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .with_soft_pin(false)
        .preferred_segment(store_a_segment.0.as_str());
    let routes = writer
        .batch_put(&[PutRequest::new(key.as_str(), payload.as_slice()).replication(policy)])
        .unwrap_or_else(|err| {
            panic!(
                "batch_put should resolve and write to the recovered hard-pinned segment ({suffix}): {err}"
            )
        });

    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].replicas.len(), 1);
    assert_eq!(
        routes[0].replicas[0].owner,
        *store_a.runtime_id(),
        "hard-pinned batch_put must route to recovered store-a ({suffix})"
    );
    assert_eq!(routes[0].replicas[0].segment_name, store_a_segment);
    assert!(
        !writer.runtime_is_suspect(store_a.runtime_id()),
        "suspect entry should be cleared after forced refresh observes renewed lease ({suffix})"
    );
    assert_eq!(
        writer
            .get(key.as_str())
            .expect("reader should fetch recovered hard-pinned payload"),
        payload
    );
}

#[test]
fn routed_batch_put_hard_pin_recovers_suspect_owner_during_segment_lookup() {
    assert_hard_pin_recovers_suspect_owner_during_segment_lookup(true);
}

#[test]
fn routed_batch_put_hard_pin_recovers_only_suspect_owner_during_segment_lookup() {
    assert_hard_pin_recovers_suspect_owner_during_segment_lookup(false);
}

#[test]
fn routed_batch_put_from_retries_after_reserve_phase_membership_refresh_and_uses_new_runtime() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("batch-put-reserve-retry-a-segment"));
    let writer_transport =
        Arc::new(store_a_transport.peer("batch-put-reserve-retry-writer-segment"));
    let reader_transport =
        Arc::new(store_a_transport.peer("batch-put-reserve-retry-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "batch-put-reserve-retry-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-put-reserve-retry-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "batch-put-reserve-retry-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &writer, &reader]);

    let source = b"batch-put-reserve-retry-payload".to_vec();
    writer
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    // Simulate a rollout successor appearing after the writer already cached membership.
    let store_b_transport = Arc::new(store_a_transport.peer("batch-put-reserve-retry-b-segment"));
    let store_b = StoreClientBuilder::new(metadata.clone(), "batch-put-reserve-retry-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");

    // Simulate a stale shared membership view that predates the successor rollout.
    writer
        .live_client_cache
        .lock()
        .store(vec![store_a.lease(), writer.lease(), reader.lease()]);

    // The predecessor stops accepting new reservations before the writer refreshes membership.
    store_a
        .enter_draining()
        .expect("store-a should enter draining before reserve retry");

    let routes = writer
        .batch_put_from(&[PutFromRequest::new(
            "batch-put-reserve-retry-key",
            source.as_ptr().cast(),
            source.len(),
        )])
        .expect("batch_put_from should retry after reserve-stage membership refresh");

    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].replicas.len(), 1);
    assert_eq!(routes[0].replicas[0].owner, *store_b.runtime_id());
    assert_eq!(
        reader
            .get("batch-put-reserve-retry-key")
            .expect("reader should see reserve-stage retried write"),
        source
    );
}

#[test]
fn routed_batch_put_from_waits_through_handoff_gap_until_successor_becomes_active() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("batch-put-handoff-gap-a-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("batch-put-handoff-gap-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("batch-put-handoff-gap-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "batch-put-handoff-gap-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let mut store_b = StoreClientBuilder::new(metadata.clone(), "batch-put-handoff-gap-store-b")
        .state(ClientLifecycleState::Standby)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(Arc::new(
            store_a_transport.peer("batch-put-handoff-gap-b-segment"),
        ))
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "batch-put-handoff-gap-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "batch-put-handoff-gap-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    let source = b"batch-put-handoff-gap-payload".to_vec();
    writer
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    // The writer starts from a stale view that still ranks the predecessor.
    writer
        .live_client_cache
        .lock()
        .store(vec![store_a.lease(), writer.lease(), reader.lease()]);
    store_a
        .enter_draining()
        .expect("store-a should stop accepting new writes");

    std::thread::scope(|scope| {
        let writer_result = scope.spawn(|| {
            writer.batch_put_from(&[PutFromRequest::new(
                "batch-put-handoff-gap-key",
                source.as_ptr().cast(),
                source.len(),
            )])
        });

        sleep(Duration::from_millis(150));
        store_b
            .activate()
            .expect("store-b should become active after the handoff gap");

        let routes = writer_result
            .join()
            .expect("writer thread should join")
            .expect("batch_put_from should survive the handoff gap");
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].replicas.len(), 1);
        assert_eq!(routes[0].replicas[0].owner, *store_b.runtime_id());
    });

    assert_eq!(
        reader
            .get("batch-put-handoff-gap-key")
            .expect("reader should see the write after successor activation"),
        source
    );
}

#[test]
fn embedded_wrh_query_route_repairs_from_old_authority_after_churn() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("repair-old-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("repair-old-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("repair-old-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("repair-old-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("repair-old-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "repair-old-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "0.01")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "repair-old-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner.clone(), 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "repair-old-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    writer
        .put_with_policy(
            "route-repair-old-authority",
            b"route-repair-payload",
            &ReplicationPolicy::new().prefer_local(false),
        )
        .expect("seed routed put should succeed");

    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new("default::route-repair-old-authority");
    let seed_route = reader
        .query_route("route-repair-old-authority")
        .expect("seed route query should succeed")
        .expect("seed route should exist");
    assert_eq!(seed_route.replicas[0].owner, *store_a.runtime_id());
    assert_eq!(
        crate::route_directory::authority_get(
            &namespace,
            &store_a.runtime_id().stable_id,
            &scoped_key,
        )
        .expect("old authority route should be readable"),
        Some(seed_route.clone())
    );
    assert!(
        metadata
            .get_object_route(&scoped_key)
            .expect("metadata query should succeed")
            .is_none(),
        "seed route should stay off metadata in embedded WRH mode"
    );

    let store_b = StoreClientBuilder::new(metadata.clone(), "repair-old-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "1000")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "repair-old-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "1000")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");

    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    assert!(crate::route_directory::authority_get(
        &namespace,
        &store_b.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-b route query should succeed")
    .is_none());
    assert!(crate::route_directory::authority_get(
        &namespace,
        &store_c.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-c route query should succeed")
    .is_none());

    let repaired_route = reader
        .query_route("route-repair-old-authority")
        .expect("repair route query should succeed")
        .expect("repaired route should exist");
    assert_eq!(repaired_route, seed_route);
    assert_eq!(
        crate::route_directory::authority_get(
            &namespace,
            &store_b.runtime_id().stable_id,
            &scoped_key,
        )
        .expect("store-b repaired route should be readable"),
        Some(seed_route.clone())
    );
    assert_eq!(
        crate::route_directory::authority_get(
            &namespace,
            &store_c.runtime_id().stable_id,
            &scoped_key,
        )
        .expect("store-c repaired route should be readable"),
        Some(seed_route.clone())
    );
    assert_eq!(
        reader
            .get("route-repair-old-authority")
            .expect("reader get should succeed after repair"),
        b"route-repair-payload"
    );
}

#[test]
fn embedded_wrh_query_route_ignores_metadata_after_authority_miss() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("repair-meta-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("repair-meta-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("repair-meta-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("repair-meta-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("repair-meta-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "repair-meta-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "0.01")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "repair-meta-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "repair-meta-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    writer
        .put_with_policy(
            "route-repair-metadata",
            b"route-repair-metadata-payload",
            &ReplicationPolicy::new().prefer_local(false),
        )
        .expect("seed routed put should succeed");

    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new("default::route-repair-metadata");
    let seed_route = reader
        .query_route("route-repair-metadata")
        .expect("seed route query should succeed")
        .expect("seed route should exist");
    assert_eq!(seed_route.replicas[0].owner, *store_a.runtime_id());
    metadata
        .compare_and_swap_object_route(&scoped_key, None, Some(&seed_route))
        .expect("metadata route insert should succeed");
    crate::route_directory::authority_replace(
        &namespace,
        &store_a.runtime_id().stable_id,
        &scoped_key,
        None,
    )
    .expect("old authority route removal should succeed");
    assert!(crate::route_directory::authority_get(
        &namespace,
        &store_a.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("old authority route query should succeed")
    .is_none());

    let store_b = StoreClientBuilder::new(metadata.clone(), "repair-meta-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "1000")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "repair-meta-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-scope")
        .label("route_weight", "1000")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");

    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    assert!(
        reader
            .query_route("route-repair-metadata")
            .expect("metadata route lookup should still succeed")
            .is_none(),
        "embedded WRH must ignore metadata-only routes after authority miss"
    );
    assert!(crate::route_directory::authority_get(
        &namespace,
        &store_b.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-b route query should succeed")
    .is_none());
    assert!(crate::route_directory::authority_get(
        &namespace,
        &store_c.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-c route query should succeed")
    .is_none());
    assert!(
        matches!(
            reader.get("route-repair-metadata"),
            Err(StoreError::NotFound(_))
        ),
        "embedded WRH get should fail closed when only metadata still has the route"
    );
}

#[test]
fn embedded_wrh_route_publish_mirrors_secondaries_asynchronously() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("async-mirror-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("async-mirror-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("async-mirror-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "async-mirror-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "async-mirror-scope")
        .route_topk(2)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "async-mirror-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "async-mirror-scope")
        .route_topk(2)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "async-mirror-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "async-mirror-scope")
        .route_topk(2)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer]);

    let route = writer
        .put_with_policy(
            "async-mirror-key",
            b"async-mirror-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([store_a.runtime_id().storage_key()]),
        )
        .expect("routed put should publish a primary route");
    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new("default::async-mirror-key");

    let store_a_route =
        wait_for_authority_route(&namespace, &store_a.runtime_id().stable_id, &scoped_key);
    let store_b_route =
        wait_for_authority_route(&namespace, &store_b.runtime_id().stable_id, &scoped_key);
    assert_eq!(store_a_route, route);
    assert_eq!(store_b_route, route);
}

#[test]
fn embedded_wrh_query_route_repairs_divergent_authorities_from_old_authority() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("repair-stale-old-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("repair-stale-old-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("repair-stale-old-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("repair-stale-old-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("repair-stale-old-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "repair-stale-old-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-stale-scope")
        .label("route_weight", "1000000")
        .route_topk(3)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "repair-stale-old-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-stale-scope")
        .route_topk(3)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(planner.clone(), 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "repair-stale-old-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "repair-stale-scope")
        .route_topk(3)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    writer
        .put_with_policy(
            "route-repair-stale-old",
            b"route-repair-stale-old-v1",
            &ReplicationPolicy::new().prefer_local(false),
        )
        .expect("first routed put should succeed");
    let stale_route = reader
        .query_route("route-repair-stale-old")
        .expect("stale route query should succeed")
        .expect("stale route should exist");
    assert_eq!(stale_route.version, RouteVersion(1));

    writer
        .remove("route-repair-stale-old", false)
        .expect("remove before recreate should succeed");
    writer
        .put_with_policy(
            "route-repair-stale-old",
            b"route-repair-stale-old-v2",
            &ReplicationPolicy::new().prefer_local(false),
        )
        .expect("second routed put should succeed");
    let fresh_route = reader
        .query_route("route-repair-stale-old")
        .expect("fresh route query should succeed")
        .expect("fresh route should exist");
    assert!(fresh_route.version > stale_route.version);
    assert_eq!(
        reader
            .get("route-repair-stale-old")
            .expect("reader should see fresh payload"),
        b"route-repair-stale-old-v2"
    );

    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new("default::route-repair-stale-old");

    let store_b = StoreClientBuilder::new(metadata.clone(), "repair-stale-old-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-stale-scope")
        .label("route_weight", "1000000")
        .route_topk(3)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "repair-stale-old-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "repair-stale-scope")
        .label("route_weight", "1000000")
        .route_topk(3)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");

    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    let mut divergent_route = fresh_route.clone();
    divergent_route.replicas[0].owner =
        ClientRuntimeId::new("zzzz-divergent-old-owner", ClientEpoch(99));
    divergent_route.replicas[0].segment_name = SegmentName::new("zzzz-divergent-old-segment");
    divergent_route.replicas[0].offset = divergent_route.replicas[0]
        .offset
        .map(|offset| offset.saturating_add(1));
    divergent_route.replicas[0].segment_offset =
        divergent_route.replicas[0].segment_offset.saturating_add(1);

    crate::route_directory::authority_replace(
        &namespace,
        &store_b.runtime_id().stable_id,
        &scoped_key,
        Some(&divergent_route),
    )
    .expect("store-b divergent route insert should succeed");
    crate::route_directory::authority_replace(
        &namespace,
        &store_c.runtime_id().stable_id,
        &scoped_key,
        Some(&divergent_route),
    )
    .expect("store-c divergent route insert should succeed");

    let repaired_route = reader
        .query_route("route-repair-stale-old")
        .expect("repaired route query should succeed")
        .expect("repaired route should exist");
    assert_eq!(repaired_route.version, fresh_route.version);
    assert_eq!(repaired_route.replicas, fresh_route.replicas);
    let store_b_route = crate::route_directory::authority_get(
        &namespace,
        &store_b.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-b repaired route should be readable")
    .expect("store-b repaired route should exist");
    let store_c_route = crate::route_directory::authority_get(
        &namespace,
        &store_c.runtime_id().stable_id,
        &scoped_key,
    )
    .expect("store-c repaired route should be readable")
    .expect("store-c repaired route should exist");
    assert_eq!(store_b_route.version, fresh_route.version);
    assert_eq!(store_b_route.replicas, fresh_route.replicas);
    assert_eq!(store_c_route.version, fresh_route.version);
    assert_eq!(store_c_route.replicas, fresh_route.replicas);
    assert_eq!(
        reader
            .get("route-repair-stale-old")
            .expect("reader get should succeed after divergent-authority repair"),
        b"route-repair-stale-old-v2"
    );
}

#[test]
fn embedded_wrh_route_directory_ignores_pool_boundaries_by_default() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("cross-pool-writer-segment"));
    let reader_transport = Arc::new(writer_transport.peer("cross-pool-reader-segment"));
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-cross-pool")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-reclaim")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "reader-cross-pool")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    writer
        .put_in_tenant("tenant-a", "cross-pool-key", b"cross-pool-payload")
        .expect("writer put should succeed");

    assert!(
        metadata
            .get_object_route(&ObjectKey::new("tenant-a::cross-pool-key"))
            .expect("metadata query should succeed")
            .is_none(),
        "WRH route directory should stay off metadata across pools"
    );
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "cross-pool-key")
            .expect("reader get should succeed"),
        b"cross-pool-payload"
    );
}

#[test]
fn routed_io_works_when_metadata_hot_paths_are_disabled() {
    let metadata = Arc::new(NoHotPathMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-hot-path-segment"));
    let router_transport = Arc::new(storage_transport.peer("router-hot-path-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-hot-path-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-hot-path")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let router = StoreClientBuilder::new(metadata.clone(), "router-hot-path")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-hot-path")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&storage, &router, &reader]);

    router
        .put_in_tenant("tenant-a", "hot-path-key", b"hot-path-payload")
        .expect("routed put should succeed without metadata hot paths");
    assert_eq!(
        storage
            .get_in_tenant("tenant-a", "hot-path-key")
            .expect("storage get should succeed"),
        b"hot-path-payload"
    );
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "hot-path-key")
            .expect("reader get should succeed"),
        b"hot-path-payload"
    );
}

#[test]
fn routed_batch_io_works_when_metadata_hot_paths_are_disabled() {
    let metadata = Arc::new(NoHotPathMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-hot-batch-segment"));
    let router_transport = Arc::new(storage_transport.peer("router-hot-batch-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-hot-batch-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-hot-batch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let mut router = StoreClientBuilder::new(metadata.clone(), "router-hot-batch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-hot-batch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&storage, &router, &reader]);

    let route_directory = Arc::new(CountingRouteDirectory::new(router.route_directory.clone()));
    router.route_directory = route_directory.clone();

    let first = router
        .batch_put(&[
            PutRequest::new("hot-batch-a", b"alpha-0")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
            PutRequest::new("hot-batch-b", b"beta-00")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
            PutRequest::new("hot-batch-c", b"gamma-0")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
        ])
        .expect("first batch routed put should succeed");
    assert_eq!(first.len(), 3);
    for key in ["hot-batch-a", "hot-batch-b", "hot-batch-c"] {
        assert!(
            metadata
                .inner
                .get_object_route(&ObjectKey::new(format!("tenant-a::{key}")))
                .expect("metadata query should succeed")
                .is_none(),
            "embedded WRH route directory should keep batch routes off metadata backend"
        );
    }
    let first_values = reader
        .batch_get(&[
            ObjectRef::new("hot-batch-a").tenant("tenant-a"),
            ObjectRef::new("hot-batch-b").tenant("tenant-a"),
            ObjectRef::new("hot-batch-c").tenant("tenant-a"),
        ])
        .expect("reader batch_get should succeed");
    assert_eq!(
        first_values,
        vec![
            b"alpha-0".to_vec(),
            b"beta-00".to_vec(),
            b"gamma-0".to_vec()
        ]
    );

    let route_reads_before = route_directory.get_object_routes_calls();
    let duplicate_statuses = router.batch_put_statuses(&[
        PutRequest::new("hot-batch-duplicate", b"first")
            .tenant("tenant-a")
            .replication(ReplicationPolicy::new().prefer_local(false)),
        PutRequest::new("hot-batch-duplicate", b"second")
            .tenant("tenant-a")
            .replication(ReplicationPolicy::new().prefer_local(false)),
        PutRequest::new("hot-batch-independent", b"third")
            .tenant("tenant-a")
            .replication(ReplicationPolicy::new().prefer_local(false)),
    ]);
    assert!(duplicate_statuses[0].is_ok());
    assert!(matches!(
        duplicate_statuses[1],
        Err(StoreError::Conflict(_))
    ));
    assert!(duplicate_statuses[2].is_ok());
    assert_eq!(
        route_directory.get_object_routes_calls() - route_reads_before,
        0,
        "quota-free duplicate filtering should keep unique items off route lookup"
    );
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "hot-batch-duplicate")
            .expect("reader should see first duplicate payload"),
        b"first"
    );
    assert_eq!(
        reader
            .get_in_tenant("tenant-a", "hot-batch-independent")
            .expect("reader should see independent payload"),
        b"third"
    );

    let error = router
        .batch_put(&[
            PutRequest::new("hot-batch-a", b"alpha-1")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
            PutRequest::new("hot-batch-b", b"beta-11")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
            PutRequest::new("hot-batch-c", b"gamma-1")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
        ])
        .expect_err("duplicate batch routed put must fail");
    assert!(matches!(error, StoreError::Conflict(_)));

    let mut buf_a = [0u8; 7];
    let mut buf_b = [0u8; 7];
    let mut buf_c = [0u8; 7];
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("hot-batch-a", &mut buf_a).tenant("tenant-a"),
            GetRequest::new("hot-batch-b", &mut buf_b).tenant("tenant-a"),
            GetRequest::new("hot-batch-c", &mut buf_c).tenant("tenant-a"),
        ])
        .expect("reader batch_get_into should succeed");
    assert_eq!(sizes, vec![7, 7, 7]);
    assert_eq!(&buf_a, b"alpha-0");
    assert_eq!(&buf_b, b"beta-00");
    assert_eq!(&buf_c, b"gamma-0");
}

#[test]
fn routed_batch_put_from_returns_conflict_to_the_losing_writer() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let blocking = Arc::new(BlockingCasMetadataBackend::new(
        inner,
        "default::batch-put-from-conflict-key",
    ));
    let metadata: Arc<dyn MetadataBackend> = blocking.clone();
    let store_transport = Arc::new(TestTransport::new("batch-put-conflict-store-segment"));
    let writer_a_transport = Arc::new(store_transport.peer("batch-put-conflict-writer-a-segment"));
    let writer_b_transport = Arc::new(store_transport.peer("batch-put-conflict-writer-b-segment"));
    let reader_transport = Arc::new(store_transport.peer("batch-put-conflict-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let writer_a = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-writer-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_a_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner.clone(), 1)
        .build(test_future_expiry_ms())
        .expect("writer-a build should succeed");
    let writer_b = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-writer-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_b_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer-b build should succeed");
    let reader = StoreClientBuilder::new(metadata, "batch-put-conflict-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    writer_a
        .register_local_memory()
        .expect("writer-a memory should register");
    writer_b
        .register_local_memory()
        .expect("writer-b memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &writer_a, &writer_b, &reader]);

    let mut source_a = b"batch-put-conflict-payload-a".to_vec();
    let mut source_b = b"batch-put-conflict-payload-b".to_vec();
    writer_a
        .register_buffer(source_a.as_mut_ptr().cast(), source_a.len())
        .expect("writer-a source buffer should register");
    writer_b
        .register_buffer(source_b.as_mut_ptr().cast(), source_b.len())
        .expect("writer-b source buffer should register");
    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owner(store.runtime_id().storage_key());

    blocking.arm_blocked_cas();
    std::thread::scope(|scope| {
        let writer_a_result = scope.spawn(|| {
            writer_a.batch_put_from(&[PutFromRequest::new(
                "batch-put-from-conflict-key",
                source_a.as_ptr().cast(),
                source_a.len(),
            )
            .replication(policy.clone())])
        });
        assert!(
            blocking.wait_until_blocked(Duration::from_secs(1)),
            "writer-a should reach the blocked route publish point"
        );
        let writer_b_result = scope.spawn(|| {
            writer_b.batch_put_from(&[PutFromRequest::new(
                "batch-put-from-conflict-key",
                source_b.as_ptr().cast(),
                source_b.len(),
            )
            .replication(policy.clone())])
        });
        assert!(
            blocking.wait_until_blocked_count(2, Duration::from_secs(1)),
            "both writers should reach the blocked route publish point"
        );
        blocking.release_blocked_cas();

        let result_a = writer_a_result.join().expect("writer-a thread should join");
        let result_b = writer_b_result.join().expect("writer-b thread should join");
        assert_eq!(result_a.is_ok() as usize + result_b.is_ok() as usize, 1);
        let conflict = result_a
            .err()
            .or_else(|| result_b.err())
            .expect("one conflict");
        assert!(matches!(conflict, StoreError::Conflict(_)));
    });

    let value = reader
        .get("batch-put-from-conflict-key")
        .expect("reader should fetch the published payload");
    assert!(
        value == source_a || value == source_b,
        "the authoritative route should point at one completed writer"
    );
}

#[test]
fn routed_batch_put_from_returns_conflict_when_cas_omits_current() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let blocking = Arc::new(BlockingCasMetadataBackend::new(
        inner,
        "default::batch-put-from-conflict-key-omitted-current",
    ));
    blocking.omit_current_on_conflict();
    let metadata: Arc<dyn MetadataBackend> = blocking.clone();
    let store_transport = Arc::new(TestTransport::new(
        "batch-put-conflict-omitted-store-segment",
    ));
    let writer_a_transport =
        Arc::new(store_transport.peer("batch-put-conflict-omitted-writer-a-segment"));
    let writer_b_transport =
        Arc::new(store_transport.peer("batch-put-conflict-omitted-writer-b-segment"));
    let reader_transport =
        Arc::new(store_transport.peer("batch-put-conflict-omitted-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-omitted-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let writer_a = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-omitted-writer-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_a_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner.clone(), 1)
        .build(test_future_expiry_ms())
        .expect("writer-a build should succeed");
    let writer_b = StoreClientBuilder::new(metadata.clone(), "batch-put-conflict-omitted-writer-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_b_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer-b build should succeed");
    let reader = StoreClientBuilder::new(metadata, "batch-put-conflict-omitted-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    writer_a
        .register_local_memory()
        .expect("writer-a memory should register");
    writer_b
        .register_local_memory()
        .expect("writer-b memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &writer_a, &writer_b, &reader]);

    let mut source_a = b"batch-put-conflict-payload-a".to_vec();
    let mut source_b = b"batch-put-conflict-payload-b".to_vec();
    writer_a
        .register_buffer(source_a.as_mut_ptr().cast(), source_a.len())
        .expect("writer-a source buffer should register");
    writer_b
        .register_buffer(source_b.as_mut_ptr().cast(), source_b.len())
        .expect("writer-b source buffer should register");
    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owner(store.runtime_id().storage_key());

    blocking.arm_blocked_cas();
    std::thread::scope(|scope| {
        let writer_a_result = scope.spawn(|| {
            writer_a.batch_put_from(&[PutFromRequest::new(
                "batch-put-from-conflict-key-omitted-current",
                source_a.as_ptr().cast(),
                source_a.len(),
            )
            .replication(policy.clone())])
        });
        assert!(
            blocking.wait_until_blocked(Duration::from_secs(1)),
            "writer-a should reach the blocked route publish point"
        );
        let writer_b_result = scope.spawn(|| {
            writer_b.batch_put_from(&[PutFromRequest::new(
                "batch-put-from-conflict-key-omitted-current",
                source_b.as_ptr().cast(),
                source_b.len(),
            )
            .replication(policy.clone())])
        });
        assert!(
            blocking.wait_until_blocked_count(2, Duration::from_secs(1)),
            "both writers should reach the blocked route publish point"
        );
        blocking.release_blocked_cas();

        let result_a = writer_a_result.join().expect("writer-a thread should join");
        let result_b = writer_b_result.join().expect("writer-b thread should join");
        assert_eq!(result_a.is_ok() as usize + result_b.is_ok() as usize, 1);
        let conflict = result_a
            .err()
            .or_else(|| result_b.err())
            .expect("one conflict");
        assert!(matches!(conflict, StoreError::Conflict(_)));
    });

    let value = reader
        .get("batch-put-from-conflict-key-omitted-current")
        .expect("reader should fetch the published payload");
    assert!(
        value == source_a || value == source_b,
        "the authoritative route should point at one completed writer"
    );
}

#[test]
fn routed_batch_put_from_rejects_an_existing_route() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let metadata: Arc<dyn MetadataBackend> = inner.clone();
    let storage_transport = Arc::new(TestTransport::new(
        "batch-put-empty-conflict-visible-store-segment",
    ));
    let writer_transport =
        Arc::new(storage_transport.peer("batch-put-empty-conflict-visible-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let storage =
        StoreClientBuilder::new(metadata.clone(), "batch-put-empty-conflict-visible-store")
            .state(ClientLifecycleState::Active)
            .label("pool", "pool-a")
            .label("storage", "true")
            .route_control(RouteControlMode::MetadataOnly)
            .live_client_sync_interval(fast_live_client_sync_interval())
            .transport(storage_transport)
            .local_memory(storage_config())
            .build(test_future_expiry_ms())
            .expect("storage build should succeed");
    let mut writer = StoreClientBuilder::new(metadata, "batch-put-empty-conflict-visible-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    storage
        .register_local_memory()
        .expect("storage memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&storage, &writer]);

    let key = "batch-put-empty-conflict-visible-key";
    let object_id = LogicalObjectId::new(NamespaceScope::default(), key);
    let segment = storage
        .segment_name()
        .expect("storage segment should exist");
    let mut route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::from_logical_id(&object_id),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some(mooncake_store_core::DEFAULT_QOS_TIER.to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: storage.lease().compatibility,
        replicas: vec![ReplicaRoute {
            owner: storage.runtime_id().clone(),
            segment_name: segment,
            allocation_id: None,
            offset: Some(0),
            segment_offset: 0,
            length: 32,
            checksum: None,
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    mooncake_store_core::apply_route_identity(&mut route, &object_id);
    inner
        .compare_and_swap_object_route(&route.key, None, Some(&route))
        .expect("seed route publish should succeed");

    let empty_conflict_route_directory = Arc::new(EmptyConflictRouteDirectory {
        inner: writer.route_directory.clone(),
        conflict_key: route.key.clone(),
        bounded_reads: Arc::new(AtomicUsize::new(0)),
        conflicted: Arc::new(AtomicBool::new(false)),
    });
    writer.route_directory = empty_conflict_route_directory.clone();

    let mut source = b"batch-put-empty-conflict-visible".to_vec();
    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("writer source buffer should register");
    let error = writer
        .batch_put_from(&[
            PutFromRequest::new(key, source.as_ptr().cast(), source.len()).replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false)
                    .preferred_storage_owner(storage.runtime_id().storage_key()),
            ),
        ])
        .expect_err("existing route must reject put");

    assert!(matches!(error, StoreError::Conflict(_)));
    assert_eq!(empty_conflict_route_directory.bounded_reads(), 0);
    assert!(
        writer
            .batch_is_exist(&[ObjectRef::new(key)])
            .expect("exist check should succeed")[0],
        "existing active route must stay visible"
    );
}

#[test]
fn routed_batch_put_from_works_when_metadata_hot_paths_are_disabled() {
    let metadata = Arc::new(NoHotPathMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-hot-batch-from-segment"));
    let router_transport = Arc::new(storage_transport.peer("router-hot-batch-from-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-hot-batch-from-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-hot-batch-from")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let router = StoreClientBuilder::new(metadata.clone(), "router-hot-batch-from")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-hot-batch-from")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&storage, &router, &reader]);

    let mut source = [0u8; 32];
    source[..7].copy_from_slice(b"alpha-0");
    source[16..23].copy_from_slice(b"beta-00");
    router
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("router register buffer should succeed");

    let routes = router
        .batch_put_from(&[
            PutFromRequest::new("hot-batch-from-a", source.as_ptr().cast(), 7)
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().prefer_local(false)),
            PutFromRequest::new(
                "hot-batch-from-b",
                unsafe { source.as_ptr().add(16).cast() },
                7,
            )
            .tenant("tenant-a")
            .replication(ReplicationPolicy::new().prefer_local(false)),
        ])
        .expect("batch_put_from should succeed without metadata hot paths");
    assert_eq!(routes.len(), 2);
    for key in ["hot-batch-from-a", "hot-batch-from-b"] {
        assert!(
            metadata
                .inner
                .get_object_route(&ObjectKey::new(format!("tenant-a::{key}")))
                .expect("metadata query should succeed")
                .is_none(),
            "embedded WRH route directory should keep batch_put_from routes off metadata backend"
        );
    }

    let mut buf_a = [0u8; 7];
    let mut buf_b = [0u8; 7];
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("hot-batch-from-a", &mut buf_a).tenant("tenant-a"),
            GetRequest::new("hot-batch-from-b", &mut buf_b).tenant("tenant-a"),
        ])
        .expect("reader batch_get_into should succeed");
    assert_eq!(sizes, vec![7, 7]);
    assert_eq!(&buf_a, b"alpha-0");
    assert_eq!(&buf_b, b"beta-00");
}

#[test]
fn put_get_family_stays_off_backend_hot_path_after_build() {
    let metadata = Arc::new(HotPathBlockedMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let storage_transport = Arc::new(TestTransport::new("storage-hot-family-segment"));
    let writer_transport = Arc::new(storage_transport.peer("writer-hot-family-segment"));
    let reader_transport = Arc::new(storage_transport.peer("reader-hot-family-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "storage-hot-family")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::ZERO)
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let writer = StoreClientBuilder::new(metadata.clone(), "writer-hot-family")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::ZERO)
        .transport(writer_transport)
        .local_memory(storage_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let reader = StoreClientBuilder::new(metadata.clone(), "reader-hot-family")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::ZERO)
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    {
        let seeded_at_ms = now_ms();
        let mut cache = writer.live_client_cache.lock();
        for tenant in [
            "tenant-explicit",
            "tenant-policy",
            "tenant-batch",
            "tenant-from",
            "tenant-from-policy",
            "tenant-batch-from",
            "tenant-multi",
        ] {
            cache.store_tenant_quota_policy(tenant.to_string(), None, None, seeded_at_ms);
        }
    }

    metadata.block_hot_path();

    let policy = ReplicationPolicy::new().prefer_local(false);
    writer.put("plain", b"alpha").expect("put should succeed");
    writer
        .put_in_tenant("tenant-explicit", "tenant-key", b"bravo")
        .expect("put_in_tenant should succeed");
    writer
        .put_with_policy("policy", b"charlie", &policy)
        .expect("put_with_policy should succeed");
    writer
        .put_in_tenant_with_policy("tenant-policy", "policy-tenant", b"deltaaa", &policy)
        .expect("put_in_tenant_with_policy should succeed");
    writer
        .batch_put(&[
            PutRequest::new("batch-a", b"delta"),
            PutRequest::new("batch-b", b"echoo"),
            PutRequest::new("batch-tenant", b"foxten").tenant("tenant-batch"),
        ])
        .expect("batch_put should succeed");

    let mut source = [0u8; 160];
    source[..5].copy_from_slice(b"foxtt");
    source[16..22].copy_from_slice(b"golf!!");
    source[32..37].copy_from_slice(b"hotel");
    source[48..53].copy_from_slice(b"india");
    source[64..70].copy_from_slice(b"juliet");
    source[80..87].copy_from_slice(b"kilo123");
    source[96..103].copy_from_slice(b"mike999");
    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("register_buffer should succeed");
    writer
        .put_from("from-one", source.as_ptr().cast(), 5)
        .expect("put_from should succeed");
    writer
        .put_from_in_tenant(
            "tenant-from",
            "from-tenant",
            unsafe { source.as_ptr().add(48).cast() },
            5,
        )
        .expect("put_from_in_tenant should succeed");
    writer
        .put_from_with_policy(
            "from-policy",
            unsafe { source.as_ptr().add(64).cast() },
            6,
            &policy,
        )
        .expect("put_from_with_policy should succeed");
    writer
        .put_from_in_tenant_with_policy(
            "tenant-from-policy",
            "from-tenant-policy",
            unsafe { source.as_ptr().add(80).cast() },
            7,
            &policy,
        )
        .expect("put_from_in_tenant_with_policy should succeed");
    writer
        .batch_put_from(&[
            PutFromRequest::new("from-batch-a", unsafe { source.as_ptr().add(16).cast() }, 6),
            PutFromRequest::new("from-batch-b", unsafe { source.as_ptr().add(32).cast() }, 5),
            PutFromRequest::new(
                "from-batch-tenant",
                unsafe { source.as_ptr().add(96).cast() },
                7,
            )
            .tenant("tenant-batch-from"),
        ])
        .expect("batch_put_from should succeed");
    let multi_buffers = [b"jul".as_slice(), b"iet".as_slice()];
    let tenant_multi_buffers = [b"nov".as_slice(), b"ember".as_slice()];
    writer
        .batch_put_from_multi_buffers(&[
            MultiBufferPutRequest::new("from-multi", &multi_buffers),
            MultiBufferPutRequest::new("from-multi-tenant", &tenant_multi_buffers)
                .tenant("tenant-multi")
                .replication(policy.clone()),
        ])
        .expect("batch_put_from_multi_buffers should succeed");

    assert_eq!(reader.get("plain").expect("get should succeed"), b"alpha");
    assert_eq!(
        reader
            .get_in_tenant("tenant-explicit", "tenant-key")
            .expect("get_in_tenant should succeed"),
        b"bravo"
    );
    assert!(
        reader.is_exist("policy").expect("is_exist should succeed"),
        "is_exist should report true"
    );
    assert!(
        reader
            .is_exist_in_tenant("tenant-policy", "policy-tenant")
            .expect("is_exist_in_tenant should succeed"),
        "is_exist_in_tenant should report true"
    );
    assert_eq!(
        reader
            .batch_is_exist(&[
                ObjectRef::new("plain"),
                ObjectRef::new("policy-tenant").tenant("tenant-policy"),
                ObjectRef::new("missing"),
            ])
            .expect("batch_is_exist should succeed"),
        vec![true, true, false]
    );
    assert_eq!(
        reader.get_size("policy").expect("get_size should succeed"),
        7
    );
    assert_eq!(
        reader
            .get_size_in_tenant("tenant-policy", "policy-tenant")
            .expect("get_size_in_tenant should succeed"),
        7
    );
    assert!(
        reader
            .query_route("plain")
            .expect("query_route should succeed")
            .is_some(),
        "query_route should see authoritative route"
    );
    let tenant_scope = NamespaceScope::with_defaults(Some("tenant-policy"), None, None);
    let tenant_policy_route = reader
        .query_route_in_tenant("tenant-policy", "policy-tenant")
        .expect("query_route_in_tenant should succeed")
        .expect("tenant route should exist");
    assert_eq!(
        tenant_policy_route.key,
        reader
            .query_route_in_scope(&tenant_scope, "policy-tenant")
            .expect("query_route_in_scope should succeed")
            .expect("scoped route should exist")
            .key
    );
    assert_eq!(
        tenant_policy_route.key,
        reader
            .query_route_by_object_id(&LogicalObjectId::new(tenant_scope.clone(), "policy-tenant",))
            .expect("query_route_by_object_id should succeed")
            .expect("object-id route should exist")
            .key
    );

    let mut single = [0u8; 7];
    assert_eq!(
        reader
            .get_into("policy", &mut single)
            .expect("get_into should succeed"),
        7
    );
    assert_eq!(&single, b"charlie");
    let mut tenant_single = [0u8; 8];
    assert_eq!(
        reader
            .get_into_in_tenant(
                "tenant-from-policy",
                "from-tenant-policy",
                &mut tenant_single
            )
            .expect("get_into_in_tenant should succeed"),
        7
    );
    assert_eq!(&tenant_single[..7], b"kilo123");

    let values = reader
        .batch_get(&[
            ObjectRef::new("batch-a"),
            ObjectRef::new("batch-b"),
            ObjectRef::new("batch-tenant").tenant("tenant-batch"),
            ObjectRef::new("from-one"),
            ObjectRef::new("from-tenant").tenant("tenant-from"),
            ObjectRef::new("from-policy"),
            ObjectRef::new("from-tenant-policy").tenant("tenant-from-policy"),
            ObjectRef::new("from-batch-a"),
            ObjectRef::new("from-batch-b"),
            ObjectRef::new("from-batch-tenant").tenant("tenant-batch-from"),
            ObjectRef::new("from-multi"),
            ObjectRef::new("from-multi-tenant").tenant("tenant-multi"),
        ])
        .expect("batch_get should succeed");
    assert_eq!(
        values,
        vec![
            b"delta".to_vec(),
            b"echoo".to_vec(),
            b"foxten".to_vec(),
            b"foxtt".to_vec(),
            b"india".to_vec(),
            b"juliet".to_vec(),
            b"kilo123".to_vec(),
            b"golf!!".to_vec(),
            b"hotel".to_vec(),
            b"mike999".to_vec(),
            b"juliet".to_vec(),
            b"november".to_vec(),
        ]
    );
    let buffered = reader
        .batch_get_buffer(&[
            ObjectRef::new("policy"),
            ObjectRef::new("policy-tenant").tenant("tenant-policy"),
            ObjectRef::new("from-policy"),
        ])
        .expect("batch_get_buffer should succeed");
    assert_eq!(buffered[0], b"charlie");
    assert_eq!(buffered[1], b"deltaaa");
    assert_eq!(buffered[2], b"juliet");

    let mut batch_a = [0u8; 5];
    let mut batch_tenant = [0u8; 7];
    let batch_sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("batch-a", &mut batch_a),
            GetRequest::new("policy-tenant", &mut batch_tenant).tenant("tenant-policy"),
        ])
        .expect("batch_get_into should succeed");
    assert_eq!(batch_sizes, vec![5, 7]);
    assert_eq!(&batch_a, b"delta");
    assert_eq!(&batch_tenant, b"deltaaa");

    let mut multi_a = [0u8; 3];
    let mut multi_b = [0u8; 5];
    let mut shards = [&mut multi_a[..], &mut multi_b[..]];
    let multi_sizes = reader
        .batch_get_into_multi_buffers(&mut [MultiBufferGetRequest::new(
            "from-multi-tenant",
            &mut shards,
        )
        .tenant("tenant-multi")])
        .expect("batch_get_into_multi_buffers should succeed");
    assert_eq!(multi_sizes, vec![8]);
    assert_eq!(&multi_a, b"nov");
    assert_eq!(&multi_b, b"ember");
}

#[test]
fn batch_get_fairness_limits_remote_items_per_tenant_per_round() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-fairness-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-fairness-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-fairness",
        "seg-batch-fairness",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-fairness")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .build(10_000)
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-fairness")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 64, 1))
        .execution_fairness(ExecutionFairness::new().max_remote_batch_items_per_tenant(1))
        .build(10_000)
        .expect("reader build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .batch_put(&[
            PutRequest::new("fair-a1", b"aaaa")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("fair-a2", b"bbbb")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("fair-b1", b"cccc")
                .tenant("tenant-b")
                .replication(policy),
        ])
        .expect("remote batch put should succeed");

    let values = reader
        .batch_get(&[
            ObjectRef::new("fair-a1").tenant("tenant-a"),
            ObjectRef::new("fair-a2").tenant("tenant-a"),
            ObjectRef::new("fair-b1").tenant("tenant-b"),
        ])
        .expect("batch_get should honor fairness slicing");
    assert_eq!(
        values,
        vec![b"aaaa".to_vec(), b"bbbb".to_vec(), b"cccc".to_vec()]
    );

    let submitted = writer_transport.submitted_batch_sizes();
    assert!(submitted.windows(2).any(|window| window == [2, 1]));
}

#[test]
fn routed_put_fairness_limits_remote_replica_writes_per_batch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-put-fairness-segment"));
    let remote_a = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-fairness-a",
        "seg-put-fairness-a",
        "pool-a",
        1024,
        1,
    );
    let remote_b = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-fairness-b",
        "seg-put-fairness-b",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-put-fairness")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .execution_fairness(ExecutionFairness::new().max_remote_batch_items_per_tenant(1))
        .build(10_000)
        .expect("writer build should succeed");

    let route = writer
        .put_with_policy(
            "put-fairness",
            b"payload",
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owners([remote_a.storage_key(), remote_b.storage_key()]),
        )
        .expect("routed put should succeed");
    assert_eq!(route.replicas.len(), 2);

    let submitted = transport.submitted_batch_sizes();
    assert_eq!(submitted, vec![1, 1]);
}

#[test]
fn batch_get_shaping_caps_remote_batch_bytes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-shaping-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-shaping-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-shaping",
        "seg-batch-shaping",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-shaping")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .build(10_000)
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-shaping")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 64, 1))
        .bandwidth_shaping(BandwidthShaping::new().max_remote_batch_bytes(4))
        .build(10_000)
        .expect("reader build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .batch_put(&[
            PutRequest::new("shape-a", b"aaaa").replication(policy.clone()),
            PutRequest::new("shape-b", b"bbbb").replication(policy.clone()),
            PutRequest::new("shape-c", b"cccc").replication(policy),
        ])
        .expect("remote batch put should succeed");

    let values = reader
        .batch_get(&[
            ObjectRef::new("shape-a"),
            ObjectRef::new("shape-b"),
            ObjectRef::new("shape-c"),
        ])
        .expect("batch_get should honor shaping limit");
    assert_eq!(
        values,
        vec![b"aaaa".to_vec(), b"bbbb".to_vec(), b"cccc".to_vec()]
    );

    let submitted = writer_transport.submitted_batch_bytes();
    assert!(submitted.iter().filter(|bytes| **bytes == 4).count() >= 3);
}

#[test]
fn batch_get_emits_transport_pacing_hints() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-pacing-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-pacing-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-pacing",
        "seg-batch-pacing",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-pacing")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .build(10_000)
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-pacing")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 64, 1))
        .bandwidth_shaping(BandwidthShaping::new().max_inflight_bytes_per_batch(16))
        .build(10_000)
        .expect("reader build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .put_with_policy("paced-get", b"payload", &policy)
        .expect("remote put should succeed");

    let value = reader.get("paced-get").expect("paced get should succeed");
    assert_eq!(value, b"payload");

    let hints = writer_transport.submitted_batch_hints();
    assert!(
        hints.iter().any(|hint| {
            hint.0.as_deref() == Some("tenant:default")
                && hint.1 == TransferPacingMode::LatencySensitive
                && hint.2 == Some(16)
        }),
        "hints: {hints:?}"
    );
}

#[test]
fn namespace_quota_isolated_per_scope() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("quota-scope-segment"));
    let client = StoreClientBuilder::new(metadata, "quota-scope-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config())
        .namespace_quota(NamespaceQuota::new().max_bytes(64).max_objects(4))
        .build(10_000)
        .expect("client build should succeed");

    let route_a = client
        .batch_put(&[PutRequest::new("key-a", b"alpha")
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("gold")])
        .expect("scope-a write should succeed");
    assert_eq!(route_a.len(), 1);

    let route_b = client
        .batch_put(&[PutRequest::new("key-b", b"bravo")
            .tenant("tenant-a")
            .domain("domain-b")
            .object_set("set-b")
            .qos_tier("silver")])
        .expect("same tenant different scope should keep independent namespace quota state");
    assert_eq!(route_b.len(), 1);

    let other_tenant_route = client
        .batch_put(&[PutRequest::new("key-c", b"bravo")
            .tenant("tenant-b")
            .domain("domain-b")
            .object_set("set-b")
            .qos_tier("silver")])
        .expect("different tenant should have independent quota state");
    assert_eq!(other_tenant_route.len(), 1);

    let scope_a = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-a"), Some("set-a"));
    let scope_b = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-b"), Some("set-b"));
    let tenant_b_scope =
        NamespaceScope::with_defaults(Some("tenant-b"), Some("domain-b"), Some("set-b"));
    let scope_a_routes = client
        .list_routes_in_scope(&scope_a)
        .expect("scope-a listing should succeed");
    let scope_b_routes = client
        .list_routes_in_scope(&scope_b)
        .expect("scope-b listing should succeed");
    let tenant_b_routes = client
        .list_routes_in_scope(&tenant_b_scope)
        .expect("tenant-b scope listing should succeed");
    assert_eq!(scope_a_routes.len(), 1);
    assert_eq!(scope_a_routes[0].logical_key.as_deref(), Some("key-a"));
    assert_eq!(scope_b_routes.len(), 1);
    assert_eq!(scope_b_routes[0].logical_key.as_deref(), Some("key-b"));
    assert_eq!(tenant_b_routes.len(), 1);
    assert_eq!(tenant_b_routes[0].logical_key.as_deref(), Some("key-c"));
}

#[test]
fn namespace_scoped_placement_and_route_views_stay_isolated() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("namespace-isolation-segment"));
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-domain-a",
        "seg-domain-a",
        "pool-a",
        1024,
        1,
        Some("domain-a"),
        Some("set-a"),
        Some("gold"),
    );
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-domain-b",
        "seg-domain-b",
        "pool-a",
        1024,
        1,
        Some("domain-b"),
        Some("set-b"),
        Some("silver"),
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "namespace-isolation-writer")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("writer build should succeed");

    let routes = writer
        .batch_put(&[
            PutRequest::new("key-a", b"payload-a")
                .tenant("tenant-a")
                .domain("domain-a")
                .object_set("set-a")
                .qos_tier("gold")
                .replication(
                    ReplicationPolicy::new()
                        .replica_count(1)
                        .prefer_local(false),
                ),
            PutRequest::new("key-b", b"payload-b")
                .tenant("tenant-a")
                .domain("domain-b")
                .object_set("set-b")
                .qos_tier("silver")
                .replication(
                    ReplicationPolicy::new()
                        .replica_count(1)
                        .prefer_local(false),
                ),
        ])
        .expect("scoped writes should succeed");
    assert_eq!(routes.len(), 2);

    let route_a = routes
        .iter()
        .find(|route| route.logical_key.as_deref() == Some("key-a"))
        .expect("route-a should exist");
    let route_b = routes
        .iter()
        .find(|route| route.logical_key.as_deref() == Some("key-b"))
        .expect("route-b should exist");
    assert_eq!(route_a.replicas[0].owner.stable_id.0, "storage-domain-a");
    assert_eq!(route_b.replicas[0].owner.stable_id.0, "storage-domain-b");
    assert_eq!(
        route_a.namespace.as_ref(),
        Some(&NamespaceScope::with_defaults(
            Some("tenant-a"),
            Some("domain-a"),
            Some("set-a")
        ))
    );
    assert_eq!(
        route_b.namespace.as_ref(),
        Some(&NamespaceScope::with_defaults(
            Some("tenant-a"),
            Some("domain-b"),
            Some("set-b")
        ))
    );
    assert_eq!(route_a.qos_tier.as_deref(), Some("gold"));
    assert_eq!(route_b.qos_tier.as_deref(), Some("silver"));

    let queried_a = writer
        .query_route_by_object_id(&LogicalObjectId::new(
            NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-a"), Some("set-a")),
            "key-a",
        ))
        .expect("route-a query should succeed")
        .expect("route-a should exist");
    let queried_b = writer
        .query_route_by_object_id(&LogicalObjectId::new(
            NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-b"), Some("set-b")),
            "key-b",
        ))
        .expect("route-b query should succeed")
        .expect("route-b should exist");
    assert_eq!(queried_a.namespace, route_a.namespace);
    assert_eq!(queried_b.namespace, route_b.namespace);

    let scope_a = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-a"), Some("set-a"));
    let scope_b = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-b"), Some("set-b"));
    let scope_a_routes = writer
        .list_routes_in_scope(&scope_a)
        .expect("scope-a listing should succeed");
    let scope_b_routes = writer
        .list_routes_in_scope(&scope_b)
        .expect("scope-b listing should succeed");
    assert_eq!(scope_a_routes.len(), 1);
    assert_eq!(scope_a_routes[0].logical_key.as_deref(), Some("key-a"));
    assert_eq!(scope_b_routes.len(), 1);
    assert_eq!(scope_b_routes[0].logical_key.as_deref(), Some("key-b"));

    let reuse_a = writer
        .list_reuse_candidates(&mooncake_store_core::ReuseIdentity::new(
            "tenant-a",
            "domain-a",
            "tenant-a",
            "tenant-a/domain-a/set-a/key-a",
        ))
        .expect("reuse-a listing should succeed");
    let reuse_b = writer
        .list_reuse_candidates(&mooncake_store_core::ReuseIdentity::new(
            "tenant-a",
            "domain-b",
            "tenant-a",
            "tenant-a/domain-b/set-b/key-b",
        ))
        .expect("reuse-b listing should succeed");
    assert_eq!(reuse_a.len(), 1);
    assert_eq!(reuse_a[0].logical_key.as_deref(), Some("key-a"));
    assert_eq!(reuse_b.len(), 1);
    assert_eq!(reuse_b[0].logical_key.as_deref(), Some("key-b"));
}

#[test]
fn same_tenant_scoped_logical_key_coexists_across_domains() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("same-logical-key-segment"));
    let client = StoreClientBuilder::new(metadata, "same-logical-key-client")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("client build should succeed");

    let routes = client
        .batch_put(&[
            PutRequest::new("shared-key", b"payload-a")
                .tenant("tenant-a")
                .domain("domain-a")
                .object_set("set-a"),
            PutRequest::new("shared-key", b"payload-b")
                .tenant("tenant-a")
                .domain("domain-b")
                .object_set("set-b"),
        ])
        .expect("same logical key in different scopes should coexist");
    assert_eq!(routes.len(), 2);
    assert_ne!(routes[0].key, routes[1].key);

    let scope_a = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-a"), Some("set-a"));
    let scope_b = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-b"), Some("set-b"));
    assert_eq!(
        client
            .query_route_by_object_id(&LogicalObjectId::new(scope_a.clone(), "shared-key"))
            .expect("scope-a query should succeed")
            .expect("scope-a route should exist")
            .canonical_key
            .as_deref(),
        Some("tenant-a/domain-a/set-a/shared-key")
    );
    assert_eq!(
        client
            .query_route_by_object_id(&LogicalObjectId::new(scope_b.clone(), "shared-key"))
            .expect("scope-b query should succeed")
            .expect("scope-b route should exist")
            .canonical_key
            .as_deref(),
        Some("tenant-a/domain-b/set-b/shared-key")
    );

    let payloads = client
        .batch_get(&[
            ObjectRef::new("shared-key")
                .tenant("tenant-a")
                .domain("domain-a")
                .object_set("set-a"),
            ObjectRef::new("shared-key")
                .tenant("tenant-a")
                .domain("domain-b")
                .object_set("set-b"),
        ])
        .expect("scoped gets should succeed");
    assert_eq!(payloads, vec![b"payload-a".to_vec(), b"payload-b".to_vec()]);

    let scope_a_routes = client
        .list_routes_in_scope(&scope_a)
        .expect("scope-a listing should succeed");
    let scope_b_routes = client
        .list_routes_in_scope(&scope_b)
        .expect("scope-b listing should succeed");
    assert_eq!(scope_a_routes.len(), 1);
    assert_eq!(scope_b_routes.len(), 1);
    assert_eq!(scope_a_routes[0].key, routes[0].key);
    assert_eq!(scope_b_routes[0].key, routes[1].key);

    client
        .batch_remove(
            &[ObjectRef::new("shared-key")
                .tenant("tenant-a")
                .domain("domain-a")
                .object_set("set-a")],
            false,
        )
        .expect("scoped remove should succeed");
    assert!(client
        .query_route_by_object_id(&LogicalObjectId::new(scope_a, "shared-key"))
        .expect("scope-a query after remove should succeed")
        .is_none());
    assert_eq!(
        client
            .batch_get(&[ObjectRef::new("shared-key")
                .tenant("tenant-a")
                .domain("domain-b")
                .object_set("set-b")])
            .expect("scope-b get should still succeed"),
        vec![b"payload-b".to_vec()]
    );
}

#[test]
fn put_paths_accept_namespace_dimensions_beyond_routed_fast_path() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-namespace-placement-segment"));
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-domain-a",
        "seg-domain-a",
        "pool-a",
        1024,
        1,
        Some("domain-a"),
        Some("set-a"),
        Some("gold"),
    );
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-domain-b",
        "seg-domain-b",
        "pool-a",
        1024,
        1,
        Some("domain-b"),
        Some("set-b"),
        Some("silver"),
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-namespace-placement")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("writer build should succeed");

    let batch_route = writer
        .batch_put(&[PutRequest::new("namespace-key", b"payload")
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("gold")
            .replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false),
            )])
        .expect("batch put should accept namespace dimensions");
    assert_eq!(batch_route.len(), 1);
    assert_eq!(
        batch_route[0].replicas[0].owner.stable_id.0,
        "storage-domain-a"
    );
    assert_eq!(
        batch_route[0].namespace.as_ref(),
        Some(&NamespaceScope::with_defaults(
            Some("tenant-a"),
            Some("domain-a"),
            Some("set-a"),
        ))
    );
    assert_eq!(batch_route[0].qos_tier.as_deref(), Some("gold"));

    let mut source = [0u8; 16];
    source[..6].copy_from_slice(b"direct");
    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("buffer register should succeed");

    let from_route = writer
        .batch_put_from(&[
            PutFromRequest::new("namespace-from", source.as_ptr().cast(), 6)
                .tenant("tenant-a")
                .domain("domain-a")
                .object_set("set-a")
                .qos_tier("gold")
                .replication(
                    ReplicationPolicy::new()
                        .replica_count(1)
                        .prefer_local(false),
                ),
        ])
        .expect("batch put_from should accept namespace dimensions");
    assert_eq!(from_route.len(), 1);
    assert_eq!(
        from_route[0].replicas[0].owner.stable_id.0,
        "storage-domain-a"
    );
    assert_eq!(
        from_route[0].namespace.as_ref(),
        Some(&NamespaceScope::with_defaults(
            Some("tenant-a"),
            Some("domain-a"),
            Some("set-a"),
        ))
    );
    assert_eq!(from_route[0].qos_tier.as_deref(), Some("gold"));

    let slices = [b"multi".as_slice(), b"-gold".as_slice()];
    let multi_route = writer
        .batch_put_from_multi_buffers(&[MultiBufferPutRequest::new("namespace-multi", &slices)
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("gold")
            .replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false),
            )])
        .expect("multi-buffer put should accept namespace dimensions");
    assert_eq!(multi_route.len(), 1);
    assert_eq!(
        multi_route[0].replicas[0].owner.stable_id.0,
        "storage-domain-a"
    );
    assert_eq!(
        multi_route[0].namespace.as_ref(),
        Some(&NamespaceScope::with_defaults(
            Some("tenant-a"),
            Some("domain-a"),
            Some("set-a"),
        ))
    );
    assert_eq!(multi_route[0].qos_tier.as_deref(), Some("gold"));

    writer
        .unregister_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("buffer unregister should succeed");
}

#[test]
fn routed_put_emits_transport_pacing_hints() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-put-pacing-segment"));
    let remote_a = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-pacing-a",
        "seg-put-pacing-a",
        "pool-a",
        1024,
        1,
    );
    let remote_b = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-pacing-b",
        "seg-put-pacing-b",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-put-pacing")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .bandwidth_shaping(BandwidthShaping::new().max_inflight_bytes_per_batch(9))
        .build(10_000)
        .expect("writer build should succeed");

    writer
        .put_with_policy(
            "paced-put",
            b"payload",
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owners([remote_a.storage_key(), remote_b.storage_key()]),
        )
        .expect("routed put should succeed");

    let hints = transport.submitted_batch_hints();
    assert!(
        hints.iter().any(|hint| {
            hint.0.as_deref() == Some("tenant:default")
                && hint.1 == TransferPacingMode::ThroughputOptimized
                && hint.2 == Some(9)
        }),
        "hints: {hints:?}"
    );
}

#[test]
fn routed_batch_put_emits_transport_pacing_hints() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-batch-put-pacing-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-batch-put-pacing",
        "seg-batch-put-pacing",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-batch-put-pacing")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .bandwidth_shaping(BandwidthShaping::new().max_inflight_bytes_per_batch(11))
        .build(10_000)
        .expect("writer build should succeed");

    writer
        .batch_put(&[
            PutRequest::new("paced-a", b"aaaa")
                .tenant("tenant-a")
                .replication(
                    ReplicationPolicy::new()
                        .prefer_local(false)
                        .preferred_storage_owner(remote_owner.storage_key()),
                ),
            PutRequest::new("paced-b", b"bbbb")
                .tenant("tenant-b")
                .replication(
                    ReplicationPolicy::new()
                        .prefer_local(false)
                        .preferred_storage_owner(remote_owner.storage_key()),
                ),
        ])
        .expect("batch routed put should succeed");

    let hints = transport.submitted_batch_hints();
    assert!(
        hints.iter().any(|hint| {
            hint.0.as_deref() == Some("tenant:tenant-a")
                && hint.1 == TransferPacingMode::ThroughputOptimized
                && hint.2 == Some(11)
        }),
        "hints: {hints:?}"
    );
    assert!(
        hints.iter().any(|hint| {
            hint.0.as_deref() == Some("tenant:tenant-b")
                && hint.1 == TransferPacingMode::ThroughputOptimized
                && hint.2 == Some(11)
        }),
        "hints: {hints:?}"
    );
}

#[test]
fn routed_batch_put_coalesces_remote_writes_by_tenant() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-batch-coalesce-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-batch-coalesce",
        "seg-batch-coalesce",
        "pool-a",
        4096,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-batch-coalesce")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("writer build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .batch_put(&[
            PutRequest::new("coalesce-a", b"aaaa")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("coalesce-b", b"bbbb")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("coalesce-c", b"cccc")
                .tenant("tenant-a")
                .replication(policy),
        ])
        .expect("remote batch put should succeed");

    let submitted = transport.submitted_batch_sizes();
    assert!(submitted.contains(&3), "submitted batches: {submitted:?}");
}

#[test]
fn routed_batch_put_chunks_by_scratch_window() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-batch-scratch-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-batch-scratch",
        "seg-batch-scratch",
        "pool-a",
        4096,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-batch-scratch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config_with_layout(4096, 8, 1))
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("writer build should succeed");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .batch_put(&[
            PutRequest::new("scratch-a", b"aaaa")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("scratch-b", b"bbbb")
                .tenant("tenant-a")
                .replication(policy.clone()),
            PutRequest::new("scratch-c", b"cccc")
                .tenant("tenant-a")
                .replication(policy),
        ])
        .expect("remote batch put should chunk by scratch capacity");

    let submitted = transport.submitted_batch_sizes();
    assert!(
        submitted.windows(2).any(|window| window == [2, 1]),
        "submitted batches: {submitted:?}"
    );
}

#[test]
fn routed_put_shaping_caps_remote_batch_bytes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-put-shaping-segment"));
    let remote_a = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-shaping-a",
        "seg-put-shaping-a",
        "pool-a",
        1024,
        1,
    );
    let remote_b = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-put-shaping-b",
        "seg-put-shaping-b",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-put-shaping")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .bandwidth_shaping(BandwidthShaping::new().max_remote_batch_bytes(7))
        .build(10_000)
        .expect("writer build should succeed");

    writer
        .put_with_policy(
            "put-shaping",
            b"payload",
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owners([remote_a.storage_key(), remote_b.storage_key()]),
        )
        .expect("routed put should succeed");

    let submitted = transport.submitted_batch_bytes();
    assert_eq!(submitted, vec![7, 7]);
}

#[test]
fn batch_get_chunks_remote_reads_when_scratch_window_is_small() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-chunk-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-chunk-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-chunk",
        "seg-batch-chunk",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-chunk")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-chunk")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 8, 1))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    writer
        .batch_put(&[
            PutRequest::new("chunk-a", b"aaaa").replication(policy.clone()),
            PutRequest::new("chunk-b", b"bbbb").replication(policy.clone()),
            PutRequest::new("chunk-c", b"cccc").replication(policy),
        ])
        .expect("remote batch put should succeed");

    let values = reader
        .batch_get(&[
            ObjectRef::new("chunk-a"),
            ObjectRef::new("chunk-b"),
            ObjectRef::new("chunk-c"),
        ])
        .expect("batch_get should chunk remote reads");
    assert_eq!(
        values,
        vec![b"aaaa".to_vec(), b"bbbb".to_vec(), b"cccc".to_vec()]
    );
}

#[test]
fn batch_get_into_small_scratch_uses_full_window_and_falls_back_on_oversized() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-get-chunk-size-seg"));
    let reader_transport = Arc::new(writer_transport.peer("reader-get-chunk-size-seg"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-get-chunk-size",
        "seg-get-chunk-size",
        "pool-a",
        8192,
        64,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-get-chunk-size")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-get-chunk-size")
        .request_timeout(Duration::from_millis(250))
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport.clone())
        .local_memory(storage_config_with_layout(4096, 128, 64))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    wait_for_membership_convergence(&[&writer, &reader]);

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    let p0 = vec![0x11u8; 64];
    let p1 = vec![0x22u8; 64];
    let p2 = vec![0x33u8; 64];
    let p_big = vec![0x44u8; 256];
    writer
        .batch_put(&[
            PutRequest::new("g-0", &p0).replication(policy.clone()),
            PutRequest::new("g-1", &p1).replication(policy.clone()),
            PutRequest::new("g-2", &p2).replication(policy.clone()),
            PutRequest::new("g-big", &p_big).replication(policy),
        ])
        .expect("remote batch put should succeed");

    // 128B scratch with 3 x 64B items uses 100% of scratch: [2, 1] chunks (128B then 64B).
    let mut b0 = vec![0u8; 64];
    let mut b1 = vec![0u8; 64];
    let mut b2 = vec![0u8; 64];
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("g-0", &mut b0),
            GetRequest::new("g-1", &mut b1),
            GetRequest::new("g-2", &mut b2),
        ])
        .expect("batch_get_into should chunk into 2 + 1");
    assert_eq!(sizes, vec![64, 64, 64]);
    assert_eq!(b0, p0);
    assert_eq!(b1, p1);
    assert_eq!(b2, p2);
    let submitted_sizes = reader_transport.submitted_batch_sizes();
    assert!(
        submitted_sizes.windows(2).any(|w| w == [2, 1]),
        "expected [2, 1] full-window chunking, got {submitted_sizes:?}"
    );

    // Mixed batch with an oversized 256B item (> 128B scratch) falls back cleanly.
    let mut m0 = vec![0u8; 64];
    let mut m_big = vec![0u8; 256];
    let mut m2 = vec![0u8; 64];
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("g-0", &mut m0),
            GetRequest::new("g-big", &mut m_big),
            GetRequest::new("g-2", &mut m2),
        ])
        .expect("mixed oversized batch_get_into should succeed");
    assert_eq!(sizes, vec![64, 256, 64]);
    assert_eq!(m0, p0);
    assert_eq!(m_big, p_big);
    assert_eq!(m2, p2);

    // Temporary exhaustion must not register each destination as a fallback.
    let held = reader
        .state
        .lock()
        .memory_ref()
        .unwrap()
        .plan_scratch(&[128])
        .unwrap();
    let before = reader_transport.submitted_batch_sizes();
    let error = reader
        .batch_get_into(&mut [GetRequest::new("g-0", &mut b0)])
        .unwrap_err();
    assert!(error.to_string().contains("scratch"));
    assert_eq!(reader_transport.submitted_batch_sizes(), before);
    drop(held);
    b0.fill(0);
    reader
        .batch_get_into(&mut [GetRequest::new("g-0", &mut b0)])
        .unwrap();
    assert_eq!(b0, p0);
}

#[test]
fn routed_batch_put_constrained_scratch_multi_tenant_parity() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-constrained-scratch-seg"));
    let reader_transport = Arc::new(transport.peer("reader-constrained-scratch-seg"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-constrained-scratch",
        "seg-constrained-scratch",
        "pool-a",
        64 * 1024,
        64,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-constrained-scratch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(transport.clone())
        .local_memory(storage_config_with_layout(4096, 64, 64))
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-constrained-scratch")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 256, 64))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");
    wait_for_membership_convergence(&[&writer, &reader]);

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    let keys: Vec<String> = (0..16).map(|i| format!("cs-key-{i:02}")).collect();
    let payloads: Vec<Vec<u8>> = (0..16)
        .map(|i| (0..64).map(|j| ((i * 13 + j) & 0xff) as u8).collect())
        .collect();
    let reqs: Vec<PutRequest<'_>> = keys
        .iter()
        .zip(payloads.iter())
        .enumerate()
        .map(|(i, (k, p))| {
            PutRequest::new(k.as_str(), p.as_slice())
                .tenant(if i % 2 == 0 { "tenant-a" } else { "tenant-b" })
                .replication(policy.clone())
        })
        .collect();
    let routes = writer
        .batch_put(&reqs)
        .expect("constrained-scratch batch_put should succeed");
    assert_eq!(routes.len(), 16);

    let mut out: Vec<Vec<u8>> = (0..16).map(|_| vec![0u8; 64]).collect();
    let mut greqs: Vec<GetRequest<'_>> = keys
        .iter()
        .zip(out.iter_mut())
        .enumerate()
        .map(|(i, (k, b))| {
            GetRequest::new(k.as_str(), b.as_mut_slice()).tenant(if i % 2 == 0 {
                "tenant-a"
            } else {
                "tenant-b"
            })
        })
        .collect();
    let lens = reader
        .batch_get_into(&mut greqs)
        .expect("batch_get_into should read all constrained-scratch writes");
    assert_eq!(lens, vec![64; 16]);
    assert_eq!(out, payloads);
}

#[test]
fn batch_get_into_falls_back_to_direct_when_value_exceeds_scratch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-direct-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-direct-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-direct",
        "seg-batch-direct",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-direct")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-direct")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 4, 1))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    writer
        .put_with_policy(
            "direct-fallback",
            b"abcdefgh",
            &ReplicationPolicy::new()
                .prefer_local(false)
                .preferred_storage_owner(remote_owner.storage_key()),
        )
        .expect("remote put should succeed");

    let mut buffer = [0u8; 8];
    let sizes = reader
        .batch_get_into(&mut [GetRequest::new("direct-fallback", &mut buffer)])
        .expect("batch_get_into should fall back to direct transfer");
    assert_eq!(sizes, vec![8]);
    assert_eq!(&buffer, b"abcdefgh");
}

#[test]
fn batch_get_into_batches_registered_remote_buffers_without_scratch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-registered-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-batch-registered-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-registered",
        "seg-batch-registered",
        "pool-a",
        1024,
        1,
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-batch-registered")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-batch-registered")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config_with_layout(4096, 4, 1))
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    writer
        .batch_put(&[
            PutRequest::new("registered-a", b"abcdefgh").replication(
                ReplicationPolicy::new()
                    .prefer_local(false)
                    .preferred_storage_owner(remote_owner.storage_key()),
            ),
            PutRequest::new("registered-b", b"ijklmnop").replication(
                ReplicationPolicy::new()
                    .prefer_local(false)
                    .preferred_storage_owner(remote_owner.storage_key()),
            ),
        ])
        .expect("remote batch put should succeed");

    let mut target = [0u8; 32];
    reader
        .register_buffer(target.as_mut_ptr().cast(), target.len())
        .expect("reader register buffer should succeed");
    {
        let mut state = writer_transport.state.lock();
        state.submitted_batch_sizes.clear();
        state.submitted_batch_bytes.clear();
        state.submitted_batch_hints.clear();
        state.submitted_request_sources.clear();
        state.submitted_request_opcodes.clear();
    }

    let (first, tail) = target.split_at_mut(8);
    let (_, second) = tail.split_at_mut(8);
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("registered-a", first),
            GetRequest::new("registered-b", &mut second[..8]),
        ])
        .expect("registered buffers should batch direct remote reads");
    assert_eq!(sizes, vec![8, 8]);
    assert_eq!(&target[..8], b"abcdefgh");
    assert_eq!(&target[16..24], b"ijklmnop");
    assert_eq!(writer_transport.submitted_batch_sizes(), vec![2]);
    assert_eq!(writer_transport.submitted_batch_bytes(), vec![16]);
    assert_eq!(
        writer_transport.submitted_request_sources(),
        vec![vec![target.as_mut_ptr() as usize, unsafe {
            target.as_mut_ptr().add(16) as usize
        },]]
    );

    let opcodes = writer_transport.submitted_request_opcodes();
    assert_eq!(opcodes.len(), 1);
    assert!(opcodes[0].iter().all(|opcode| *opcode == Opcode::Read));
}

#[test]
fn batch_put_from_uses_registered_remote_sources_without_scratch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-batch-put-from-segment"));
    writer_transport.set_max_registration_bytes(Some(4));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "storage-batch-put-from",
        "seg-batch-put-from",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let writer = StoreClientBuilder::new(metadata, "writer-batch-put-from")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    wait_for_membership_convergence(&[&writer]);

    let mut source = [0u8; 32];
    source[..8].copy_from_slice(b"abcdefgh");
    source[16..24].copy_from_slice(b"ijklmnop");
    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("writer register buffer should succeed");
    {
        let mut state = writer_transport.state.lock();
        state.submitted_batch_sizes.clear();
        state.submitted_batch_bytes.clear();
        state.submitted_batch_hints.clear();
        state.submitted_request_sources.clear();
        state.submitted_request_opcodes.clear();
    }

    let routes = writer
        .batch_put_from(&[
            PutFromRequest::new("remote-a", source.as_ptr().cast(), 8).replication(
                ReplicationPolicy::new()
                    .prefer_local(false)
                    .preferred_storage_owner(remote_owner.storage_key()),
            ),
            PutFromRequest::new("remote-b", unsafe { source.as_ptr().add(16).cast() }, 8)
                .replication(
                    ReplicationPolicy::new()
                        .prefer_local(false)
                        .preferred_storage_owner(remote_owner.storage_key()),
                ),
        ])
        .expect("batch_put_from should use registered remote sources");
    assert_eq!(routes.len(), 2);
    assert_eq!(writer_transport.submitted_batch_sizes(), vec![4]);
    assert_eq!(writer_transport.submitted_batch_bytes(), vec![16]);
    assert_eq!(
        writer_transport.submitted_request_sources(),
        vec![vec![
            source.as_mut_ptr() as usize,
            unsafe { source.as_mut_ptr().add(4) as usize },
            unsafe { source.as_mut_ptr().add(16) as usize },
            unsafe { source.as_mut_ptr().add(20) as usize },
        ]]
    );
    let opcodes = writer_transport.submitted_request_opcodes();
    assert_eq!(opcodes.len(), 1);
    assert!(opcodes[0].iter().all(|opcode| *opcode == Opcode::Write));
}

#[test]
fn local_only_batch_put_from_uses_registered_batch_write_path() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new(
        "local-only-writer-batch-put-from-segment",
    ));
    writer_transport.set_max_registration_bytes(Some(4));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &writer_transport,
        "local-only-storage-batch-put-from",
        "local-only-seg-batch-put-from",
        "pool-a",
        1024,
        1,
    );
    let mut writer = StoreClientBuilder::new(metadata, "local-only-writer-batch-put-from")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    wait_for_membership_convergence(&[&writer]);
    let route_directory = Arc::new(CountingRouteDirectory::new(writer.route_directory.clone()));
    writer.route_directory = route_directory.clone();

    let mut source = [0u8; 32];
    source[..8].copy_from_slice(b"abcdefgh");
    source[16..24].copy_from_slice(b"ijklmnop");
    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("writer register buffer should succeed");
    {
        let mut state = writer_transport.state.lock();
        state.submitted_batch_sizes.clear();
        state.submitted_batch_bytes.clear();
        state.submitted_batch_hints.clear();
        state.submitted_request_sources.clear();
        state.submitted_request_opcodes.clear();
    }

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(remote_owner.storage_key());
    let routes = writer
        .batch_put_from(&[
            PutFromRequest::new("local-only-remote-a", source.as_ptr().cast(), 8)
                .replication(policy.clone()),
            PutFromRequest::new(
                "local-only-remote-b",
                unsafe { source.as_ptr().add(16).cast() },
                8,
            )
            .replication(policy),
        ])
        .expect("local-only batch_put_from should use registered remote sources");
    assert_eq!(routes.len(), 2);
    assert_eq!(writer_transport.submitted_batch_bytes(), vec![16]);
    assert_eq!(
        writer_transport.submitted_request_sources(),
        vec![vec![
            source.as_mut_ptr() as usize,
            unsafe { source.as_mut_ptr().add(4) as usize },
            unsafe { source.as_mut_ptr().add(16) as usize },
            unsafe { source.as_mut_ptr().add(20) as usize },
        ]]
    );
    let opcodes = writer_transport.submitted_request_opcodes();
    assert_eq!(opcodes.len(), 1);
    assert!(opcodes[0].iter().all(|opcode| *opcode == Opcode::Write));
    assert_eq!(
        route_directory.get_object_routes_calls(),
        0,
        "quota-free create-only batch_put_from should skip route preload"
    );

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("operation=\"batch_put_stage_write\",status=\"ok\""));
    assert!(metrics.contains("operation=\"batch_put_stage_route_cas\",status=\"ok\""));
}

#[test]
fn registered_buffer_subranges_support_put_from_and_batch_get_into() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer_transport = Arc::new(TestTransport::new("writer-subrange-segment"));
    let reader_transport = Arc::new(writer_transport.peer("reader-subrange-segment"));
    let writer = StoreClientBuilder::new(metadata.clone(), "writer-subrange")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "reader-subrange")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    wait_for_membership_convergence(&[&writer, &reader]);

    let mut source = [0u8; 128];
    let payload_a = b"page-one";
    let payload_b = b"page-two!";
    source[..payload_a.len()].copy_from_slice(payload_a);
    source[64..64 + payload_b.len()].copy_from_slice(payload_b);

    writer
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("writer register buffer should succeed");
    let written = writer
        .batch_put_from(&[
            PutFromRequest::new("subrange-a", source.as_ptr().cast(), payload_a.len()),
            PutFromRequest::new(
                "subrange-b",
                unsafe { source.as_ptr().add(64).cast() },
                payload_b.len(),
            ),
        ])
        .expect("batch_put_from should accept registered subranges");
    assert_eq!(written.len(), 2);

    let mut target = [0u8; 128];
    reader
        .register_buffer(target.as_mut_ptr().cast(), target.len())
        .expect("reader register buffer should succeed");
    let sizes = reader
        .batch_get_into(&mut [
            GetRequest::new("subrange-a", unsafe {
                std::slice::from_raw_parts_mut(target.as_mut_ptr(), payload_a.len())
            }),
            GetRequest::new("subrange-b", unsafe {
                std::slice::from_raw_parts_mut(target.as_mut_ptr().add(64), payload_b.len())
            }),
        ])
        .expect("batch_get_into should accept registered subranges");
    assert_eq!(sizes, vec![payload_a.len(), payload_b.len()]);
    assert_eq!(&target[..payload_a.len()], payload_a);
    assert_eq!(&target[64..64 + payload_b.len()], payload_b);
}

#[test]
fn qos_tier_drives_namespace_governance_and_placement() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("qos-governance-segment"));
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-gold",
        "seg-gold",
        "pool-a",
        1024,
        1,
        Some("domain-a"),
        Some("set-a"),
        Some("gold"),
    );
    publish_labeled_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-bronze",
        "seg-bronze",
        "pool-a",
        1024,
        1,
        Some("domain-a"),
        Some("set-a"),
        Some("bronze"),
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let client = StoreClientBuilder::new(metadata.clone(), "qos-governance-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .namespace_quota(NamespaceQuota::new().max_bytes(8).max_objects(2))
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("client build should succeed");

    let gold = client
        .batch_put(&[PutRequest::new("gold-key", b"1234")
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("gold")
            .replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false),
            )])
        .expect("gold write should succeed");
    let bronze = client
        .batch_put(&[PutRequest::new("bronze-key", b"5678")
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("bronze")
            .replication(
                ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false),
            )])
        .expect("bronze write should succeed");

    assert_eq!(gold[0].replicas[0].owner.stable_id.0, "storage-gold");
    assert_eq!(gold[0].qos_tier.as_deref(), Some("gold"));
    assert_eq!(bronze[0].qos_tier.as_deref(), Some("bronze"));

    let scope = NamespaceScope::with_defaults(Some("tenant-a"), Some("domain-a"), Some("set-a"));
    let routes = client
        .list_routes_in_scope(&scope)
        .expect("scope listing should succeed");
    assert_eq!(routes.len(), 2);
    assert!(routes
        .iter()
        .any(|route| route.logical_key.as_deref() == Some("gold-key")));
    assert!(routes
        .iter()
        .any(|route| route.logical_key.as_deref() == Some("bronze-key")));

    let overflow = client
        .batch_put(&[PutRequest::new("gold-overflow", b"x")
            .tenant("tenant-a")
            .domain("domain-a")
            .object_set("set-a")
            .qos_tier("gold")])
        .expect("shared namespace quota should evict within the scope regardless of qos tier");
    assert_eq!(overflow.len(), 1);
    assert_eq!(overflow[0].qos_tier.as_deref(), Some("gold"));

    let routes_after = client
        .list_routes_in_scope(&scope)
        .expect("scope listing after overflow should succeed");
    assert_eq!(routes_after.len(), 2);
    assert!(routes_after
        .iter()
        .any(|route| route.logical_key.as_deref() == Some("gold-overflow")));

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert!(quota.used_bytes <= 8);
    assert!(quota.used_objects <= 2);
}

#[test]
fn remove_reclaims_segment_space_immediately_when_grace_zero() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("reclaim-segment"));
    let client = StoreClientBuilder::new(metadata, "reclaim-client")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let first = client
        .put("key-a", b"abcdefgh")
        .expect("put should succeed");
    let first_offset = first.replicas[0].segment_offset;
    client
        .remove("key-a", true)
        .expect("remove should reclaim the route");
    let second = client
        .put("key-b", b"abcdefgh")
        .expect("put should succeed");

    assert_eq!(second.replicas[0].segment_offset, first_offset);
    assert!(!client.is_exist("key-a").expect("is_exist should succeed"));
}

#[test]
fn remove_defers_reclaim_until_grace_deadline() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("grace-segment"));
    let client = StoreClientBuilder::new(metadata, "grace-client")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(4096)
                .scratch_bytes(4096)
                .reclaim_grace_ms(30),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let first = client
        .put("key-a", b"abcdefgh")
        .expect("put should succeed");
    let first_offset = first.replicas[0].segment_offset;
    client
        .remove("key-a", true)
        .expect("remove should schedule delayed reclaim");
    let second = client
        .put("key-b", b"abcdefgh")
        .expect("put should succeed");
    assert_ne!(second.replicas[0].segment_offset, first_offset);

    sleep(Duration::from_millis(50));
    let third = client
        .put("key-c", b"abcdefgh")
        .expect("put should succeed");
    assert_eq!(third.replicas[0].segment_offset, first_offset);
}

#[test]
fn drop_after_remove_flushes_pending_reclaims_to_remote_storage() {
    // Verify that Drop flushes pending_reclaims so a subsequent writer
    // can reuse the freed remote storage capacity.
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("drop-flush-remote-seg"));
    let _remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-drop-flush",
        "seg-drop-flush",
        "pool-a",
        128,
        1,
    );

    // Writer A: fill remote storage → remove all → drop
    {
        let writer_a_transport = Arc::new(transport.peer("drop-flush-writer-a-seg"));
        let writer_a = StoreClientBuilder::new(metadata.clone(), "writer-drop-flush-a")
            .state(ClientLifecycleState::Active)
            .label("pool", "pool-a")
            .label("storage", "false")
            .transport(writer_a_transport)
            .local_memory(
                LocalMemoryConfig::new()
                    .numa_aware(false)
                    .storage_bytes(0)
                    .scratch_bytes(4096)
                    .reclaim_grace_ms(5000),
            )
            .build(test_future_expiry_ms())
            .expect("writer A build should succeed");

        for i in 0..16 {
            writer_a
                .put(&format!("fill-{i}"), b"abcdefgh")
                .unwrap_or_else(|e| panic!("writer A put fill-{i} should succeed: {e}"));
        }

        for i in 0..16 {
            writer_a
                .remove(&format!("fill-{i}"), true)
                .unwrap_or_else(|e| panic!("writer A remove fill-{i} should succeed: {e}"));
        }
        // writer_a drops here — Drop must flush_all_reclaims before
        // closing RPC channels so the storage node releases the space.
    }

    // Writer B: write to the same remote storage node — must succeed.
    let writer_b_transport = Arc::new(transport.peer("drop-flush-writer-b-seg"));
    let writer_b = StoreClientBuilder::new(metadata, "writer-drop-flush-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(writer_b_transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(0)
                .scratch_bytes(4096)
                .reclaim_grace_ms(0),
        )
        .build(test_future_expiry_ms())
        .expect("writer B build should succeed");

    for i in 0..16 {
        writer_b
            .put(&format!("fresh-{i}"), b"ABCDEFGH")
            .unwrap_or_else(|e| panic!("writer B put fresh-{i} should succeed: {e}"));
    }
}

#[test]
fn replication_policy_prefers_local_before_remote_replica() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-segment"));
    let owner_a = publish_storage_node(&metadata, &transport, "storage-a", "seg-a", "pool-a");
    let owner_b = publish_storage_node(&metadata, &transport, "storage-b", "seg-b", "pool-a");
    let client = StoreClientBuilder::new(metadata.clone(), "writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let route = client
        .put_with_policy(
            "replicated-key",
            b"replicated-payload",
            &ReplicationPolicy::new().replica_count(2),
        )
        .expect("replicated put should succeed");

    assert_eq!(route.replicas.len(), 2);
    assert_eq!(route.replicas[0].owner, client.runtime_id().clone());
    let owners = route
        .replicas
        .iter()
        .map(|replica| replica.owner.clone())
        .collect::<BTreeSet<_>>();
    assert!(owners.contains(client.runtime_id()));
    assert!(owners.contains(&owner_a) || owners.contains(&owner_b));
    assert_eq!(
        client.get("replicated-key").expect("get should succeed"),
        b"replicated-payload"
    );
}

#[test]
fn default_put_spills_to_remote_after_local_capacity_is_exhausted() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-spill-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-spill",
        "seg-spill",
        "pool-a",
        1024,
        1,
    );
    let client = StoreClientBuilder::new(metadata, "writer-spill")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config_with_bytes(8))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    // The compatibility facade defaults to the C++ Store placement
    // (prefer_local = false); pin the writer's own segment so the local tier
    // fills first and the second put exercises the spill path.
    let first = client
        .put_with_policy(
            "spill-a",
            b"abcdefgh",
            &ReplicationPolicy::new().prefer_local(true),
        )
        .expect("first put should succeed");
    let second = client
        .put_with_policy(
            "spill-b",
            b"ijklmnop",
            &ReplicationPolicy::new().prefer_local(true),
        )
        .expect("second put should succeed");

    assert_eq!(first.replicas[0].owner, client.runtime_id().clone());
    assert_eq!(second.replicas[0].owner, remote_owner);
    assert_eq!(
        client.get("spill-a").expect("first get should succeed"),
        b"abcdefgh"
    );
    assert_eq!(
        client.get("spill-b").expect("second get should succeed"),
        b"ijklmnop"
    );
}

#[test]
fn storage_owner_clock_evicts_cold_local_replicas_before_hot_ones() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("clock-local-segment"));
    let client = StoreClientBuilder::new(metadata, "clock-local")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let hot = b"0123456789abcdef";
    let cold = b"fedcba9876543210";
    let fresh = b"abcdefghijklmnop";

    client
        .put("clock-hot", hot)
        .expect("hot put should succeed");
    client
        .put("clock-cold", cold)
        .expect("cold put should succeed");
    assert_eq!(
        client.get("clock-hot").expect("hot get should succeed"),
        hot
    );

    let route = client
        .put("clock-fresh", fresh)
        .expect("fresh put should trigger eviction and succeed");
    assert_eq!(route.replicas[0].owner, client.runtime_id().clone());
    assert!(client
        .query_route("clock-hot")
        .expect("hot route query should succeed")
        .is_some());
    assert!(client
        .query_route("clock-fresh")
        .expect("fresh route query should succeed")
        .is_some());
    assert!(client
        .query_route("clock-cold")
        .expect("cold route query should succeed")
        .is_none());
    assert_eq!(
        client
            .get("clock-hot")
            .expect("hot get should still succeed"),
        hot
    );
    assert_eq!(
        client
            .get("clock-fresh")
            .expect("fresh get should still succeed"),
        fresh
    );
    assert!(matches!(
        client.get("clock-cold"),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn invalid_local_put_preserves_existing_object() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("invalid-local-segment"));
    let client = StoreClientBuilder::new(metadata, "invalid-local")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let keep = b"0123456789abcdef";
    let keep_route = client.put("invalid-local-keep", keep).expect("seed put");
    let segment_name = keep_route.replicas[0].segment_name.clone();
    let oversized = [b'x'; 64];
    for (key, value) in [("empty", &b""[..]), ("oversized", &oversized[..])] {
        assert!(client.put(key, value).is_err(), "{key} put should fail");
        assert_eq!(
            client
                .get("invalid-local-keep")
                .expect("invalid put must preserve the existing object"),
            keep,
            "{key} put evicted the existing object"
        );
    }
    assert!(client
        .reserve_segment_allocation(client.runtime_id(), Some(&segment_name), 64, true)
        .is_err());
    assert_eq!(
        client
            .get("invalid-local-keep")
            .expect("preferred-segment failure must preserve the existing object"),
        keep
    );
}

#[test]
fn terminal_allocation_failures_preserve_existing_object() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("terminal-allocation-segment"));
    let client = StoreClientBuilder::new(metadata, "terminal-allocation")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let keep = b"0123456789abcdef";
    let keep_route = client.put("terminal-keep", keep).expect("seed put");
    let segment_name = keep_route.replicas[0].segment_name.clone();
    {
        let mut allocator = client.allocator.lock();
        let segment = allocator.segments.get_mut(&segment_name).expect("segment");
        segment.next_allocation_id = u64::MAX;
    }
    let generation_error = client
        .reserve_segment_allocation(client.runtime_id(), Some(&segment_name), 16, true)
        .expect_err("generation exhaustion should be terminal");
    assert!(matches!(generation_error, StoreError::InvalidState(_)));
    assert_eq!(
        client
            .get("terminal-keep")
            .expect("generation exhaustion must preserve the existing object"),
        keep
    );

    {
        let mut allocator = client.allocator.lock();
        let segment = allocator.segments.get_mut(&segment_name).expect("segment");
        segment.next_allocation_id = 1;
        segment.announcement.used_bytes = u64::MAX;
        segment.cursor_bytes = 0;
        segment.free_spans.clear();
    }
    let overflow_error = client
        .reserve_segment_allocation(client.runtime_id(), Some(&segment_name), 16, true)
        .expect_err("reservation overflow should be terminal");
    assert!(matches!(overflow_error, StoreError::InvalidState(_)));
    assert_eq!(
        client
            .get("terminal-keep")
            .expect("reservation overflow must preserve the existing object"),
        keep
    );
}

#[test]
fn invalid_remote_put_preserves_existing_object() {
    let _guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("invalid-remote-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("invalid-remote-router-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "invalid-remote-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");
    let router = StoreClientBuilder::new(metadata.clone(), "invalid-remote-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");
    wait_for_membership_convergence(&[&storage, &router]);

    let keep = b"0123456789abcdef";
    router.put("invalid-remote-keep", keep).expect("seed put");
    let oversized = [b'x'; 64];
    for (key, value) in [("empty", &b""[..]), ("oversized", &oversized[..])] {
        assert!(router.put(key, value).is_err(), "{key} put should fail");
        assert_eq!(
            router
                .get("invalid-remote-keep")
                .expect("invalid put must preserve the existing object"),
            keep,
            "{key} put evicted the existing object"
        );
    }
    assert!(router
        .batch_put(&[
            PutRequest::new("batch-empty", b""),
            PutRequest::new("batch-oversized", &oversized),
        ])
        .is_err());
    assert_eq!(
        router
            .get("invalid-remote-keep")
            .expect("batch failure must preserve the existing object"),
        keep
    );
}

#[test]
fn query_route_marks_local_replica_hot_for_eviction() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("query-hot-local-segment"));
    let client = StoreClientBuilder::new(metadata, "query-hot-local")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    client
        .put("query-hot", b"0123456789abcdef")
        .expect("hot put should succeed");
    client
        .put("query-cold", b"fedcba9876543210")
        .expect("cold put should succeed");
    assert!(client
        .query_route("query-hot")
        .expect("query route should succeed")
        .is_some());

    client
        .put("query-fresh", b"abcdefghijklmnop")
        .expect("fresh put should trigger eviction and succeed");
    assert!(client
        .query_route("query-hot")
        .expect("hot route query should succeed")
        .is_some());
    assert!(client
        .query_route("query-fresh")
        .expect("fresh route query should succeed")
        .is_some());
    assert!(client
        .query_route("query-cold")
        .expect("cold route query should succeed")
        .is_none());
}

#[test]
fn remote_hit_reports_drive_storage_owner_clock_eviction() {
    let _guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("clock-remote-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("clock-remote-router-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "clock-remote-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let router = StoreClientBuilder::new(metadata.clone(), "clock-remote-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    router
        .register_local_memory()
        .expect("router memory should register");

    wait_for_membership_convergence(&[&storage, &router]);

    let hot = b"0123456789abcdef";
    let cold = b"fedcba9876543210";
    let fresh = b"abcdefghijklmnop";

    let hot_route = router
        .put("remote-clock-hot", hot)
        .expect("hot put should succeed");
    let cold_route = router
        .put("remote-clock-cold", cold)
        .expect("cold put should succeed");
    assert_eq!(hot_route.replicas[0].owner, storage.runtime_id().clone());
    assert_eq!(cold_route.replicas[0].owner, storage.runtime_id().clone());
    wait_for_storage_clock_route(&storage, &hot_route, false);
    wait_for_storage_clock_route(&storage, &cold_route, false);
    assert_eq!(
        router
            .get("remote-clock-hot")
            .expect("remote hot get should succeed"),
        hot
    );
    wait_for_storage_clock_hot(&storage, &hot_route);

    let fresh_route = router
        .put("remote-clock-fresh", fresh)
        .expect("fresh put should trigger remote eviction and succeed");
    assert_eq!(fresh_route.replicas[0].owner, storage.runtime_id().clone());
    assert!(router
        .query_route("remote-clock-fresh")
        .expect("fresh route query should succeed")
        .is_some());
    assert_eq!(
        router
            .get("remote-clock-fresh")
            .expect("fresh object should be readable"),
        fresh
    );
    assert_eq!(
        router
            .get("remote-clock-hot")
            .expect("hot object should remain readable"),
        hot
    );
    assert!(matches!(
        router.get("remote-clock-cold"),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn remote_get_marks_all_readable_replicas_hot_for_eviction() {
    let _guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("clock-replicated-store-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("clock-replicated-store-b-segment"));
    let router_transport = Arc::new(store_a_transport.peer("clock-replicated-router-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "clock-replicated-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "clock-replicated-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "clock-replicated-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");

    wait_for_membership_convergence(&[&store_a, &store_b, &router]);

    let payload = b"replicated-hot-payload";
    let route = router
        .put_with_policy(
            "replicated-hot",
            payload,
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("replicated put should succeed");
    assert_eq!(route.replicas.len(), 2);
    assert!(route
        .replicas
        .iter()
        .any(|replica| replica.owner == *store_a.runtime_id()));
    assert!(route
        .replicas
        .iter()
        .any(|replica| replica.owner == *store_b.runtime_id()));

    assert_eq!(
        router
            .get("replicated-hot")
            .expect("remote get should succeed"),
        payload
    );

    wait_for_storage_clock_hot(&store_a, &route);
    wait_for_storage_clock_hot(&store_b, &route);
}

#[test]
fn get_marks_route_hot_before_payload_validation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("get-early-hot-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("get-early-hot-router-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "get-early-hot-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "get-early-hot-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    wait_for_membership_convergence(&[&storage, &router]);

    let hot_route = router
        .put("early-hot", b"0123456789abcdef")
        .expect("hot put should succeed");
    let cold_route = router
        .put("early-cold", b"fedcba9876543210")
        .expect("cold put should succeed");
    wait_for_storage_clock_route(&storage, &hot_route, false);
    wait_for_storage_clock_route(&storage, &cold_route, false);

    let current_hot_route = router
        .query_route("early-hot")
        .expect("hot route query should succeed")
        .expect("hot route should exist");
    assert_eq!(
        current_hot_route.replicas[0].owner,
        storage.runtime_id().clone()
    );
    let mut bad_route = current_hot_route.clone();
    bad_route.version = current_hot_route.version.next();
    bad_route.replicas[0].checksum = Some(payload_checksum(b"wrong-payload"));
    let cas = router
        .route_directory
        .compare_and_swap_object_route(
            &router.lease,
            &bad_route.key,
            Some(current_hot_route.version),
            Some(&bad_route),
        )
        .expect("bad checksum route publish should succeed");
    assert!(cas.applied, "bad checksum route publish should apply");

    let error = router
        .get("early-hot")
        .expect_err("checksum mismatch should fail the get after route resolution");
    assert!(
        error.to_string().contains("checksum"),
        "expected checksum failure, got {error}"
    );
    wait_for_storage_clock_hot(&storage, &bad_route);

    router
        .put("early-fresh", b"abcdefghijklmnop")
        .expect("fresh put should trigger eviction and succeed");
    assert!(router
        .query_route("early-hot")
        .expect("hot route query should succeed")
        .is_some());
    assert!(router
        .query_route("early-fresh")
        .expect("fresh route query should succeed")
        .is_some());
    assert!(router
        .query_route("early-cold")
        .expect("cold route query should succeed")
        .is_none());
}

#[test]
fn background_watermark_eviction_reclaims_without_front_path_pressure() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("background-evict-segment"));
    let client = StoreClientBuilder::new(metadata, "background-evict")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_background_eviction(100, 60, 20))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    client
        .put("background-a", &[1u8; 20])
        .expect("put a should succeed");
    client
        .put("background-b", &[2u8; 20])
        .expect("put b should succeed");
    client
        .put("background-c", &[3u8; 20])
        .expect("put c should succeed");

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let used = client
            .list_segments()
            .expect("segment list should succeed")
            .into_iter()
            .map(|segment| segment.used_bytes)
            .sum::<u64>();
        if used <= 20 {
            break;
        }
        sleep(Duration::from_millis(20));
    }

    let used = client
        .list_segments()
        .expect("segment list should succeed")
        .into_iter()
        .map(|segment| segment.used_bytes)
        .sum::<u64>();
    assert!(
        used <= 20,
        "background watermark eviction should reclaim down to the low watermark; used={used}"
    );

    let metrics = snapshot_metrics();
    let background = metrics
        .iter()
        .find(|snapshot| {
            snapshot.operation == "storage_owner_background_eviction" && snapshot.status == "ok"
        })
        .expect("background eviction metric should be recorded");
    assert!(background.calls_total >= 1);
    assert!(background.bytes_out_total >= 1);
}

#[test]
fn background_watermark_eviction_batches_route_cas_for_small_replicas() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("background-batch-evict-segment"));
    let client = StoreClientBuilder::new(metadata, "background-batch-evict")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(100))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let routes = (0..5)
        .map(|index| {
            let key = format!("background-batch-{index}");
            client
                .put(&key, &[index as u8; 20])
                .expect("put should succeed")
        })
        .collect::<Vec<_>>();
    let counting_directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let storage_owner = test_storage_owner_state_with_route_directory(
        &client,
        counting_directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    storage_owner.track_routes(&routes);

    let evicted = storage_owner
        .evict_until_low_watermark(100, 40)
        .expect("background eviction should succeed");

    assert_eq!(evicted, 3);
    assert_eq!(
        counting_directory.single_cas_calls(),
        0,
        "background eviction should not publish one CAS per replica"
    );
    assert_eq!(counting_directory.batch_cas_calls(), 1);
    assert!(counting_directory.max_cas_batch_size() >= 3);

    let metrics = render_prometheus_metrics();
    let counter_value = |name: &str| {
        metrics
            .lines()
            .find(|line| line.starts_with(&format!("{name}{{")))
            .and_then(|line| line.split_whitespace().last())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default()
    };
    assert!(counter_value("mooncake_store_evicted_replicas_total") >= 3);
    assert!(counter_value("mooncake_store_evicted_bytes_total") >= 60);
}

#[test]
fn background_watermark_batch_keeps_allocation_when_route_cas_conflicts() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("background-batch-conflict-segment"));
    let client = StoreClientBuilder::new(metadata, "background-batch-conflict")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(60))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let routes = (0..3)
        .map(|index| {
            let key = format!("background-batch-conflict-{index}");
            client
                .put(&key, &[index as u8; 20])
                .expect("put should succeed")
        })
        .collect::<Vec<_>>();
    let conflicted = Arc::new(AtomicBool::new(false));
    let route_directory = Arc::new(EmptyConflictRouteDirectory {
        inner: client.route_directory.clone(),
        conflict_key: routes[0].key.clone(),
        bounded_reads: Arc::new(AtomicUsize::new(0)),
        conflicted: conflicted.clone(),
    });
    let storage_owner = test_storage_owner_state_with_route_directory(
        &client,
        route_directory,
        ColdTierOffloadPriorityConfig::default(),
    );
    storage_owner.track_routes(&routes);

    let evicted = storage_owner
        .evict_until_low_watermark(100, 0)
        .expect("conflicted batch eviction should preserve authoritative bytes");

    assert!(conflicted.load(Ordering::Relaxed));
    assert_eq!(evicted, 2);
    assert_eq!(client.allocator.lock().usage_bytes().0, 20);
    assert!(client
        .query_route("background-batch-conflict-0")
        .expect("conflicted route query should succeed")
        .is_some());
}

#[test]
fn eviction_reclaims_stale_local_allocation_before_live_clock_victim() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-stale-prepass-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-stale-prepass")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale_route = client
        .put("evict-stale-key", b"0123456789abcdef")
        .expect("stale key put should succeed");
    let hot_payload = b"fedcba9876543210";
    let hot_route = client
        .put("evict-hot-key", hot_payload)
        .expect("hot key put should succeed");
    wait_for_storage_clock_route(&client, &stale_route, false);
    wait_for_storage_clock_route(&client, &hot_route, false);
    assert_eq!(
        client
            .get("evict-hot-key")
            .expect("hot key get should succeed"),
        hot_payload
    );
    wait_for_storage_clock_hot(&client, &hot_route);

    let mut moved_stale_route = stale_route.clone();
    moved_stale_route.version = stale_route.version.next();
    moved_stale_route.replicas[0].owner =
        ClientRuntimeId::new("evict-stale-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &stale_route.key,
            Some(stale_route.version),
            Some(&moved_stale_route),
        )
        .expect("stale route move should succeed");
    assert!(cas.applied, "stale route move should apply");
    assert!(
        client
            .query_route("evict-stale-key")
            .expect("stale key route query should succeed")
            .is_some(),
        "authoritative route should stay published on the successor"
    );
    assert!(
        {
            let clock = client.storage_owner.hot_replicas.clock.lock();
            clock
                .entries
                .iter()
                .filter_map(Option::as_ref)
                .any(|entry| {
                    entry.id.route_key == stale_route.key
                        && entry.id.segment_name == stale_route.replicas[0].segment_name
                        && entry.id.segment_offset == stale_route.replicas[0].segment_offset
                })
        },
        "local CLOCK should still carry the stale replica before eviction reconciles it"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        32,
        "stale replica bytes should still be allocated before the pre-pass runs"
    );

    let fresh_payload = b"abcdefghijklmnop";
    let fresh_route = client
        .put("evict-fresh-key", fresh_payload)
        .expect("fresh key put should reclaim stale bytes and succeed");
    assert_eq!(fresh_route.replicas[0].owner, *client.runtime_id());
    assert!(
        client
            .query_route("evict-stale-key")
            .expect("stale key route query should succeed")
            .is_some(),
        "stale key should stay authoritative on its successor after local cleanup"
    );
    assert!(
        client
            .query_route("evict-hot-key")
            .expect("hot key route query should succeed")
            .is_some(),
        "eviction should reclaim the stale allocation before deleting a live hot key"
    );
    assert_eq!(
        client
            .get("evict-hot-key")
            .expect("hot key should remain readable"),
        hot_payload
    );
    assert_eq!(
        client
            .get("evict-fresh-key")
            .expect("fresh key should remain readable"),
        fresh_payload
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        32,
        "stale allocation should be released so only the hot and fresh keys remain allocated"
    );
}

#[test]
fn eviction_stale_prepass_respects_pending_window_before_reclaiming_orphans() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-pending-orphan-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-pending-orphan")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(48))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale_route = client
        .put("pending-stale-key", b"0123456789abcdef")
        .expect("stale key put should succeed");
    let hot_payload = b"fedcba9876543210";
    let hot_route = client
        .put("pending-hot-key", hot_payload)
        .expect("hot key put should succeed");
    let cold_payload = b"abcdefghijklmnop";
    let cold_route = client
        .put("pending-cold-key", cold_payload)
        .expect("cold key put should succeed");
    wait_for_storage_clock_route(&client, &stale_route, false);
    wait_for_storage_clock_route(&client, &hot_route, false);
    wait_for_storage_clock_route(&client, &cold_route, false);
    assert_eq!(
        client
            .get("pending-hot-key")
            .expect("hot key get should succeed"),
        hot_payload
    );
    wait_for_storage_clock_hot(&client, &hot_route);

    let mut moved_stale_route = stale_route.clone();
    moved_stale_route.version = stale_route.version.next();
    moved_stale_route.replicas[0].owner =
        ClientRuntimeId::new("tiny-stale-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &stale_route.key,
            Some(stale_route.version),
            Some(&moved_stale_route),
        )
        .expect("stale route move should succeed");
    assert!(cas.applied, "stale route move should apply");
    client.allocator.lock().mark_pending_reservation(
        &SegmentReservation {
            owner: client.runtime_id().clone(),
            segment_name: stale_route.replicas[0].segment_name.clone(),
            offset_bytes: stale_route.replicas[0].segment_offset,
            length_bytes: stale_route.replicas[0].length,
            allocation_id: 0,
        },
        now_ms().saturating_add(60_000),
    );

    let fresh_payload = b"ponmlkjihgfedcba";
    client
        .put("pending-fresh-key", fresh_payload)
        .expect("fresh key put should still succeed");

    assert!(
        client
            .query_route("pending-hot-key")
            .expect("hot key route query should succeed")
            .is_some(),
        "protected orphan cleanup must not evict the hot live key"
    );
    assert!(
        client
            .query_route("pending-cold-key")
            .expect("cold key route query should succeed")
            .is_none(),
        "when the orphan is still protected, CLOCK eviction should fall back to a live cold victim"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        48,
        "pending orphan must stay allocated until its protection window expires"
    );
}

#[test]
fn eviction_stale_prepass_keeps_same_key_pending_stale_tracked() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-mixed-pending-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-mixed-pending")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let key = ObjectKey::new("default::mixed-pending-key");
    let (released_reservation, pending_reservation) = {
        let mut allocator = client.allocator.lock();
        (
            allocator
                .reserve_any(client.runtime_id(), 16)
                .expect("first same-key local allocation should reserve"),
            allocator
                .reserve_any(client.runtime_id(), 16)
                .expect("second same-key local allocation should reserve"),
        )
    };
    let released_span = AllocationSpan {
        segment_name: released_reservation.segment_name.clone(),
        offset_bytes: released_reservation.offset_bytes,
        length_bytes: released_reservation.length_bytes,
    };
    let pending_span = AllocationSpan {
        segment_name: pending_reservation.segment_name.clone(),
        offset_bytes: pending_reservation.offset_bytes,
        length_bytes: pending_reservation.length_bytes,
    };
    let local_route = |version: u64, reservation: &SegmentReservation| ObjectRoute {
        storage_policy: None,
        key: key.clone(),
        namespace: None,
        logical_key: Some("mixed-pending-key".to_string()),
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(version),
        state: mooncake_store_core::RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            allocation_id: Some(reservation.allocation_id),
            offset: Some(reservation.offset_bytes),
            segment_offset: reservation.offset_bytes,
            length: reservation.length_bytes,
            checksum: None,
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    let stale_releasable_route = local_route(1, &released_reservation);
    let stale_pending_route = local_route(2, &pending_reservation);
    client.storage_owner.track_route(&stale_releasable_route);
    client.storage_owner.track_route(&stale_pending_route);
    client
        .allocator
        .lock()
        .mark_pending_reservation(&pending_reservation, now_ms().saturating_add(60_000));

    let successor_route = ObjectRoute {
        storage_policy: None,
        key: key.clone(),
        namespace: None,
        logical_key: Some("mixed-pending-key".to_string()),
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(3),
        state: mooncake_store_core::RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: ClientRuntimeId::new("mixed-pending-successor", ClientEpoch(1)),
            segment_name: SegmentName::new("mixed-pending-successor-segment"),
            allocation_id: None,
            offset: Some(0),
            segment_offset: 0,
            length: 16,
            checksum: None,
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &key, None, Some(&successor_route))
        .expect("successor route publish should succeed");
    assert!(cas.applied, "successor route publish should apply");

    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    let reclaimed = client
        .storage_owner
        .reconcile_stale_clock_candidates(None, false)
        .expect("mixed stale pre-pass should succeed");
    assert_eq!(
        reclaimed, 1,
        "only the non-pending same-key stale allocation should be released"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "pending same-key stale allocation should remain allocated"
    );
    let tracked_after_first_pass = {
        let clock = client.storage_owner.hot_replicas.clock.lock();
        clock.allocation_spans_for_key(&key)
    };
    assert!(
        !tracked_after_first_pass.contains(&released_span),
        "released same-key stale allocation should be removed from CLOCK tracking"
    );
    assert!(
        tracked_after_first_pass.contains(&pending_span),
        "pending same-key stale allocation must stay tracked for a later cleanup pass"
    );

    client
        .allocator
        .lock()
        .mark_pending_reservation(&pending_reservation, 0);
    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    let reclaimed_after_deadline = client
        .storage_owner
        .reconcile_stale_clock_candidates(None, false)
        .expect("expired pending stale pre-pass should succeed");
    assert_eq!(
        reclaimed_after_deadline, 1,
        "the previously pending same-key stale allocation should be reclaimed after its deadline"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "both same-key stale allocations should be released after the pending window expires"
    );
    assert!(
        client
            .storage_owner
            .hot_replicas
            .clock
            .lock()
            .allocation_spans_for_key(&key)
            .is_empty(),
        "same-key stale tracking should be empty after both allocations are released"
    );
}

#[test]
fn eviction_reclaims_stale_local_allocation_even_with_tiny_scan_limit() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let transport = Arc::new(TestTransport::new("evict-stale-tiny-scan-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "evict-stale-tiny-scan")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .cold_tier_offload_priority(ColdTierOffloadPriorityConfig::default().eviction_scan_limit(1))
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale_payload = b"stale-00";
    let live_a_payload = b"live-a-0";
    let live_b_payload = b"live-b-1";
    let live_c_payload = b"live-c-2";
    let hot_payload = b"hot-key-";
    let live_d_payload = b"live-d-4";

    let stale_route = client
        .put("tiny-stale", stale_payload)
        .expect("stale put should succeed");
    let live_a_route = client
        .put("tiny-live-a", live_a_payload)
        .expect("live-a put should succeed");
    let live_b_route = client
        .put("tiny-live-b", live_b_payload)
        .expect("live-b put should succeed");
    let live_c_route = client
        .put("tiny-live-c", live_c_payload)
        .expect("live-c put should succeed");
    let hot_route = client
        .put("tiny-hot", hot_payload)
        .expect("hot put should succeed");
    let live_d_route = client
        .put("tiny-live-d", live_d_payload)
        .expect("live-d put should succeed");
    wait_for_storage_clock_route(&client, &stale_route, false);
    assert_eq!(
        client.get("tiny-hot").expect("hot get should succeed"),
        hot_payload
    );
    wait_for_storage_clock_hot(&client, &hot_route);

    let mut moved_stale_route = stale_route.clone();
    moved_stale_route.version = stale_route.version.next();
    moved_stale_route.replicas[0].owner =
        ClientRuntimeId::new("tiny-stale-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &stale_route.key,
            Some(stale_route.version),
            Some(&moved_stale_route),
        )
        .expect("stale route move should succeed");
    assert!(cas.applied, "stale route move should apply");

    let counting_directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let counting_owner = test_storage_owner_state_with_route_directory(
        &client,
        counting_directory.clone(),
        ColdTierOffloadPriorityConfig::default().eviction_scan_limit(1),
    );
    for route in [
        &stale_route,
        &live_a_route,
        &live_b_route,
        &live_c_route,
        &hot_route,
        &live_d_route,
    ] {
        counting_owner.track_route(route);
    }

    let mut total_reclaimed = 0usize;
    for attempt in 0..8 {
        counting_owner
            .stale_candidate_reconcile_completed_at_ms
            .store(0, Ordering::Relaxed);
        let route_reads_before = metadata.get_object_route_calls();
        let bounded_reads_before = counting_directory.bounded_reads();
        let full_reads_before = counting_directory.full_reads();
        let reclaimed = counting_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("bounded stale pre-pass should succeed");
        let route_reads = metadata
            .get_object_route_calls()
            .saturating_sub(route_reads_before);
        let bounded_reads = counting_directory
            .bounded_reads()
            .saturating_sub(bounded_reads_before);
        let full_reads = counting_directory
            .full_reads()
            .saturating_sub(full_reads_before);
        assert!(
            route_reads <= 2,
            "eviction_scan_limit=1 permits one bounded victim lookup plus one exact candidate confirmation; saw {route_reads} reads on attempt {attempt}"
        );
        assert_eq!(
            bounded_reads, 1,
            "stale pre-pass must use the bounded route lookup path for attempt {attempt}"
        );
        assert_eq!(
            full_reads, 0,
            "stale pre-pass must not use the exhaustive route lookup path for attempt {attempt}"
        );
        total_reclaimed = total_reclaimed.saturating_add(reclaimed);
        if total_reclaimed > 0 {
            break;
        }
    }
    assert_eq!(
        total_reclaimed, 1,
        "bounded cursor should eventually reach and reclaim the stale key without sweeping all keys in one attempt"
    );

    client
        .put("tiny-fresh", b"fresh-05")
        .expect("fresh put should reclaim stale bytes even when eviction_scan_limit=1");

    assert!(
        client
            .query_route("tiny-stale")
            .expect("stale route query should succeed")
            .is_some(),
        "authoritative stale key route should stay published after local reclamation"
    );
    assert_eq!(
        client.get("tiny-live-a").expect("live-a should survive"),
        live_a_payload
    );
    assert_eq!(
        client.get("tiny-live-b").expect("live-b should survive"),
        live_b_payload
    );
    assert_eq!(
        client.get("tiny-live-c").expect("live-c should survive"),
        live_c_payload
    );
    assert_eq!(
        client.get("tiny-hot").expect("hot should survive"),
        hot_payload
    );
    assert_eq!(
        client.get("tiny-live-d").expect("live-d should survive"),
        live_d_payload
    );
    assert_eq!(
        client.get("tiny-fresh").expect("fresh should survive"),
        b"fresh-05"
    );
}

#[test]
fn eviction_reclaims_route_deleted_orphan_when_prepass_is_rate_limited() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-deleted-orphan-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-deleted-orphan")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("deleted-orphan-key", b"0123456789abcdef")
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "test setup should allocate the tracked local replica"
    );

    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
        .expect("route delete CAS should succeed");
    assert!(cas.applied, "route delete CAS should apply");
    assert!(
        client
            .query_route("deleted-orphan-key")
            .expect("route query should succeed")
            .is_none(),
        "test setup should simulate a deleted route with local orphan bytes"
    );

    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(now_ms(), Ordering::Relaxed);
    client
        .put("deleted-orphan-fresh", b"fedcba9876543210")
        .expect("fresh key should reclaim and reuse space from the deleted route");

    let tracked_allocations = {
        let clock = client.storage_owner.hot_replicas.clock.lock();
        clock.allocation_spans_for_key(&route.key)
    };
    assert!(
        tracked_allocations.is_empty(),
        "released route-deleted orphan should be removed from CLOCK tracking"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "fresh write should reuse the reclaimed capacity"
    );
}

#[test]
fn eviction_victim_lookup_uses_bounded_route_read() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-bounded-victim-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-bounded-victim")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("bounded-victim-key", b"0123456789abcdef")
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);

    let mut moved_route = route.clone();
    moved_route.version = route.version.next();
    moved_route.replicas[0].owner =
        ClientRuntimeId::new("bounded-victim-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &route.key,
            Some(route.version),
            Some(&moved_route),
        )
        .expect("moved route CAS should succeed");
    assert!(cas.applied, "moved route CAS should apply");

    let counting_directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let counting_owner = test_storage_owner_state_with_route_directory(
        &client,
        counting_directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    counting_owner.track_route(&route);
    let victim = ClockEntryId {
        route_key: route.key.clone(),
        segment_name: route.replicas[0].segment_name.clone(),
        segment_offset: route.replicas[0].segment_offset,
        allocation_id: route.replicas[0].allocation_id,
    };

    assert!(
        counting_owner
            .evict_candidate(&victim)
            .expect("bounded victim eviction should succeed"),
        "stale CLOCK victim should be reclaimed after a bounded route lookup"
    );
    assert_eq!(
        counting_directory.bounded_reads(),
        1,
        "live eviction victim lookup must use bounded route reads"
    );
    assert_eq!(
        counting_directory.full_reads(),
        0,
        "live eviction victim lookup must not use exhaustive route reads"
    );
}

#[test]
fn clean_eviction_victim_lookup_uses_bounded_route_read() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("clean-bounded-victim-segment"));
    let client = StoreClientBuilder::new(metadata, "clean-bounded-victim")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("clean-bounded-victim-key", b"0123456789abcdef")
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);

    let mut materialized_route = route.clone();
    materialized_route.version = route.version.next();
    materialized_route.cold_backing = Some(mooncake_store_core::ColdBackingRoute {
        owner: client.runtime_id().clone(),
        cold_tier_id: "clean-bounded-victim-device".to_string(),
        object_locator: "clean-bounded-victim-key".to_string(),
        length: route.replicas[0].length,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: Vec::new(),
    });
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &route.key,
            Some(route.version),
            Some(&materialized_route),
        )
        .expect("materialized route CAS should succeed");
    assert!(cas.applied, "materialized route CAS should apply");

    let counting_directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let counting_owner = test_storage_owner_state_with_route_directory(
        &client,
        counting_directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    counting_owner.track_route(&materialized_route);
    counting_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(now_ms(), Ordering::Relaxed);

    let reservation = counting_owner
        .evict_one_clean_and_reserve_bounded(16, None)
        .expect("clean evict-and-reserve should succeed")
        .expect("materialized victim should provide a reservation");
    assert_eq!(
        reservation.offset_bytes, route.replicas[0].segment_offset,
        "clean reserve should reuse the selected materialized victim"
    );
    assert_eq!(
        counting_directory.bounded_reads(),
        1,
        "clean eviction victim lookup must use bounded route reads"
    );
    assert_eq!(
        counting_directory.full_reads(),
        0,
        "clean eviction victim lookup must not use exhaustive route reads"
    );
}

#[test]
fn local_disk_put_reclaim_and_watermark_keep_metadata_off_the_request_path() {
    use mooncake_store_test_utils::metadata::CountingMetadataBackend;
    use std::sync::atomic::Ordering as AtomicOrdering;

    let _env = enable_cold_tier_for_test();
    let (metadata, counts) =
        CountingMetadataBackend::wrap(Arc::new(InMemoryMetadataBackend::new()));
    let metadata = metadata as Arc<dyn MetadataBackend>;
    let transport = Arc::new(TestTransport::new("cold-usage-owner"));
    let client = StoreClientBuilder::new(metadata.clone(), "cold-usage-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .routed_writes(PlacementPlanner::new(metadata.clone()), 1)
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .cold_tier_target(cold_tier_test_config("cold-usage-disk"))
        .cold_tier_watermarks(
            ColdTierWatermarkConfig::default()
                .high_bytes(1)
                .low_bytes(1),
        )
        .cold_tier_offload_mode(ColdTierOffloadMode::Passthrough)
        .build(test_future_expiry_ms())
        .expect("cold usage client should build");
    client
        .register_local_memory()
        .expect("local memory should register");

    let device_reads = counts.get_cold_tier_device.load(AtomicOrdering::Relaxed);
    let device_lists = counts.list_cold_tier_devices.load(AtomicOrdering::Relaxed);
    let usage_writes = counts
        .apply_cold_tier_usage_delta
        .load(AtomicOrdering::Relaxed);
    client
        .put("usage-key", b"payload")
        .expect("put should succeed");
    assert_eq!(
        client.get("usage-key").expect("get should succeed"),
        b"payload"
    );
    assert_eq!(
        counts.get_cold_tier_device.load(AtomicOrdering::Relaxed),
        device_reads,
        "local-disk put and get read a device record"
    );
    assert_eq!(
        counts.list_cold_tier_devices.load(AtomicOrdering::Relaxed),
        device_lists,
        "local-disk put and get listed device records"
    );
    assert_eq!(
        counts
            .apply_cold_tier_usage_delta
            .load(AtomicOrdering::Relaxed),
        usage_writes,
        "local-disk put wrote usage before flush"
    );
    client
        .storage_owner
        .materialize_pending_offloads()
        .expect("offload materialization should succeed");
    assert_eq!(
        counts
            .apply_cold_tier_usage_delta
            .load(AtomicOrdering::Relaxed),
        usage_writes + 2,
        "offload reserve and settle must publish usage for other clients"
    );
    let persisted = client
        .metadata
        .get_cold_tier_device("cold-usage-disk")
        .expect("device lookup should succeed")
        .expect("device should exist");
    assert_eq!(persisted.used_bytes, 7);
    assert_eq!(persisted.reserved_bytes, 0);

    let device_reads = counts.get_cold_tier_device.load(AtomicOrdering::Relaxed);
    let device_lists = counts.list_cold_tier_devices.load(AtomicOrdering::Relaxed);
    let usage_writes = counts
        .apply_cold_tier_usage_delta
        .load(AtomicOrdering::Relaxed);
    client
        .remove("usage-key", false)
        .expect("remove should succeed");
    client
        .flush_due_reclaims()
        .expect("reclaim flush should succeed");
    client
        .storage_owner
        .process_cold_pending_deletes(64)
        .expect("pending delete processing should succeed");
    assert_eq!(
        counts.get_cold_tier_device.load(AtomicOrdering::Relaxed),
        device_reads,
        "local-disk reclaim read a device record"
    );
    assert_eq!(
        counts.list_cold_tier_devices.load(AtomicOrdering::Relaxed),
        device_lists,
        "local-disk reclaim listed device records"
    );
    assert_eq!(
        counts
            .apply_cold_tier_usage_delta
            .load(AtomicOrdering::Relaxed),
        usage_writes,
        "local-disk reclaim wrote usage before flush"
    );
    client
        .storage_owner
        .free_cold_tier_until_low_watermark_bounded(4, 4)
        .expect("watermark cleanup should succeed");
    assert_eq!(
        counts.get_cold_tier_device.load(AtomicOrdering::Relaxed),
        device_reads,
        "watermark cleanup read a device record"
    );
    assert_eq!(
        counts.list_cold_tier_devices.load(AtomicOrdering::Relaxed),
        device_lists,
        "watermark cleanup listed device records"
    );

    client.storage_owner.flush_pending_cold_tier_usage();
    let persisted = client
        .metadata
        .get_cold_tier_device("cold-usage-disk")
        .expect("device lookup should succeed")
        .expect("device should exist");
    assert_eq!(persisted.used_bytes, 0);
    assert_eq!(persisted.reserved_bytes, 0);
}

#[test]
fn eviction_materializes_missing_replica_checksum_from_owner_hot_payload() {
    let _cold_tier_env = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-missing-checksum-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-missing-checksum")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .cold_tier_target(cold_tier_test_config("evict-missing-checksum"))
        .cold_tier_offload_mode(ColdTierOffloadMode::EvictTriggered)
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let payload = b"0123456789abcdef";
    let route = client
        .put("evict-missing-checksum-key", payload)
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);

    let mut missing_checksum = route.clone();
    missing_checksum.version = route.version.next();
    missing_checksum.replicas[0].checksum = None;
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &route.key,
            Some(route.version),
            Some(&missing_checksum),
        )
        .expect("missing-checksum route CAS should succeed");
    assert!(cas.applied, "missing-checksum route CAS should apply");
    client.storage_owner.track_route(&missing_checksum);

    let materialized = client
        .storage_owner
        .ensure_materialized_cold_backing_for_eviction(&missing_checksum)
        .expect("owner should materialize missing-checksum route")
        .expect("missing-checksum route should materialize");
    let cold_backing = materialized
        .cold_backing
        .as_ref()
        .expect("materialized route should include cold backing");
    assert_eq!(
        cold_backing.state,
        mooncake_store_core::ColdBackingState::Materialized
    );
    assert_eq!(
        cold_backing.checksum,
        Some(payload_checksum(payload)),
        "owner should compute the cold backing checksum from its local hot payload"
    );
}

#[test]
fn debug_evict_all_does_not_list_all_owner_routes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("debug-evict-all-no-owner-list-segment"));
    let client = StoreClientBuilder::new(metadata, "debug-evict-all-no-owner-list")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("debug-evict-all-no-owner-list", b"0123456789abcdef")
        .expect("initial put should succeed");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    let result = owner
        .evict_all(&client.restore_promotions)
        .expect("debug evict-all should succeed");
    assert!(
        result.completed,
        "debug evict-all should complete: {result:?}"
    );
    assert_eq!(result.evicted, 1);
    assert_eq!(
        directory.owner_list_scans(),
        0,
        "debug evict-all must use bounded normal eviction, not an owner-wide route scan"
    );
}

#[test]
fn debug_evict_all_ignores_deleted_allocation_still_advertised_by_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("debug-evict-all-ghost-route-segment"));
    let client = StoreClientBuilder::new(metadata, "debug-evict-all-ghost-route")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let deleted = client
        .put("ghost-route", b"0123456789abcdef")
        .expect("put should succeed");
    client
        .remove("ghost-route", true)
        .expect("logical delete should succeed");
    let deleted_replica = deleted
        .replicas
        .iter()
        .find(|replica| replica.owner == *client.runtime_id())
        .expect("route should contain the local replica");
    let deleted_allocation = AllocationSpan {
        segment_name: deleted_replica.segment_name.clone(),
        offset_bytes: deleted_replica.segment_offset,
        length_bytes: deleted_replica.length,
    };
    assert!(
        client
            .allocator
            .lock()
            .allocation_identity(&deleted_allocation)
            .is_none(),
        "logical delete must have already released the local allocation"
    );
    assert!(
        client
            .query_route("ghost-route")
            .expect("route query should succeed")
            .is_none(),
        "the primary route view must observe the completed logical delete"
    );

    // Model a ranked authority whose asynchronous delete marker mirror is stale.
    // Debug eviction must not rebuild CLOCK from that stale view.
    let directory = Arc::new(CountingRouteDirectory::with_injected_route(
        client.route_directory.clone(),
        deleted,
    ));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );

    let result = owner
        .evict_all(&client.restore_promotions)
        .expect("stale authority route must not fail debug evict-all");
    assert!(
        result.completed,
        "debug evict-all should complete: {result:?}"
    );
    assert_eq!(result.remaining_hot_replicas, 0);
    assert_eq!(directory.owner_list_scans(), 0);
}

#[test]
fn eviction_stale_prepass_error_falls_back_to_live_clock_eviction() {
    let metadata = Arc::new(RecoverableMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let transport = Arc::new(TestTransport::new("evict-prepass-error-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "evict-prepass-error")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .cold_tier_offload_priority(ColdTierOffloadPriorityConfig::default().eviction_scan_limit(1))
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let hot_route = client
        .put("prepass-error-hot", b"0123456789abcdef")
        .expect("hot put should succeed");
    let cold_route = client
        .put("prepass-error-cold", b"fedcba9876543210")
        .expect("cold put should succeed");
    wait_for_storage_clock_route(&client, &hot_route, false);
    wait_for_storage_clock_route(&client, &cold_route, false);
    assert_eq!(
        client
            .get("prepass-error-hot")
            .expect("hot key get should succeed"),
        b"0123456789abcdef"
    );
    wait_for_storage_clock_hot(&client, &hot_route);
    metadata.fail_route_reads_for(hot_route.key.clone());

    client
        .put("prepass-error-fresh", b"abcdefghijklmnop")
        .expect("stale pre-pass route lookup errors should not block live eviction fallback");
    metadata.allow_route_reads_for(&hot_route.key);

    assert!(
        client
            .query_route("prepass-error-hot")
            .expect("hot route query should succeed")
            .is_some(),
        "pre-pass error key is hot and should not be the live eviction victim"
    );
    assert!(
        client
            .query_route("prepass-error-cold")
            .expect("cold route query should succeed")
            .is_none(),
        "live CLOCK eviction should still reclaim a cold victim after stale pre-pass fails"
    );
}

#[test]
fn eviction_pressure_can_reclaim_stale_allocation_before_reclaim_grace_deadline() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-grace-best-effort-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-grace-best-effort")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale_route = client
        .put("grace-best-effort-stale", b"0123456789abcdef")
        .expect("stale put should succeed");
    let live_route = client
        .put("grace-best-effort-live", b"fedcba9876543210")
        .expect("live put should succeed");
    wait_for_storage_clock_route(&client, &stale_route, false);
    wait_for_storage_clock_route(&client, &live_route, false);

    let mut moved_stale_route = stale_route.clone();
    moved_stale_route.version = stale_route.version.next();
    moved_stale_route.replicas[0].owner =
        ClientRuntimeId::new("grace-best-effort-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &stale_route.key,
            Some(stale_route.version),
            Some(&moved_stale_route),
        )
        .expect("stale route move should succeed");
    assert!(cas.applied, "stale route move should apply");

    client
        .put("grace-best-effort-fresh", b"abcdefghijklmnop")
        .expect(
            "eviction pressure may reclaim stale orphan bytes before writer-side grace expires",
        );

    assert!(
        client
            .query_route("grace-best-effort-live")
            .expect("live route query should succeed")
            .is_some(),
        "best-effort stale cleanup should preserve live route entries"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        32,
        "stale bytes should be reused under pressure even though reclaim_grace_ms is non-zero"
    );
}

#[test]
fn clean_evict_and_reserve_reclaims_stale_before_live_materialized_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("clean-reserve-stale-segment"));
    let client = StoreClientBuilder::new(metadata, "clean-reserve-stale")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale_route = client
        .put("clean-stale", b"0123456789abcdef")
        .expect("stale put should succeed");
    let live_route = client
        .put("clean-live", b"fedcba9876543210")
        .expect("live put should succeed");
    wait_for_storage_clock_route(&client, &stale_route, false);
    wait_for_storage_clock_route(&client, &live_route, false);

    let mut moved_stale_route = stale_route.clone();
    moved_stale_route.version = stale_route.version.next();
    moved_stale_route.replicas[0].owner =
        ClientRuntimeId::new("clean-reserve-stale-successor", ClientEpoch(1));
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &stale_route.key,
            Some(stale_route.version),
            Some(&moved_stale_route),
        )
        .expect("stale route move should succeed");
    assert!(cas.applied, "stale route move should apply");

    let mut materialized_route = live_route.clone();
    materialized_route.version = live_route.version.next();
    materialized_route.cold_backing = Some(mooncake_store_core::ColdBackingRoute {
        owner: client.runtime_id().clone(),
        cold_tier_id: "clean-reserve-device".to_string(),
        object_locator: "clean-live".to_string(),
        length: live_route.replicas[0].length,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: Vec::new(),
    });
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &live_route.key,
            Some(live_route.version),
            Some(&materialized_route),
        )
        .expect("materialized live route CAS should succeed");
    assert!(cas.applied, "materialized live route CAS should apply");

    let reservation = client
        .storage_owner
        .evict_one_clean_and_reserve_bounded(16, None)
        .expect("clean evict-and-reserve should succeed")
        .expect("stale reclaim should free enough space for the reservation");

    assert_eq!(
        reservation.offset_bytes, stale_route.replicas[0].segment_offset,
        "clean reserve should reuse stale bytes before evicting a live materialized route"
    );
    assert!(
        client
            .query_route("clean-stale")
            .expect("stale route query should succeed")
            .is_some(),
        "stale key should remain authoritative on its successor route"
    );
    let live_after = client
        .query_route("clean-live")
        .expect("live route query should succeed")
        .expect("live route should remain authoritative");
    assert_eq!(
        live_after.replicas.len(),
        1,
        "clean reserve should not remove the live materialized replica while stale bytes are available"
    );
}

#[test]
fn eviction_keeps_non_active_routes_tracked_until_delete_cleanup() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("evict-non-active-segment"));
    let client = StoreClientBuilder::new(metadata, "evict-non-active")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("non-active-key", b"0123456789abcdef")
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);

    let mut deleting_route = route.clone();
    deleting_route.state = mooncake_store_core::RouteState::Deleting;
    deleting_route.version = route.version.next();
    let cas = client
        .route_directory
        .compare_and_swap_object_route(
            &client.lease,
            &route.key,
            Some(route.version),
            Some(&deleting_route),
        )
        .expect("deleting route CAS should succeed");
    assert!(cas.applied, "deleting route CAS should apply");

    let victim = ClockEntryId {
        route_key: deleting_route.key.clone(),
        segment_name: deleting_route.replicas[0].segment_name.clone(),
        segment_offset: deleting_route.replicas[0].segment_offset,
        allocation_id: deleting_route.replicas[0].allocation_id,
    };
    assert!(
        !client
            .storage_owner
            .evict_candidate(&victim)
            .expect("non-active victim eviction should not error"),
        "non-active routes should defer reclaim instead of claiming immediate progress"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "non-active route bytes must stay allocated until delete cleanup proves release is safe"
    );
    let tracked_allocations = {
        let clock = client.storage_owner.hot_replicas.clock.lock();
        clock.allocation_spans_for_key(&deleting_route.key)
    };
    assert_eq!(
        tracked_allocations.len(),
        1,
        "non-active route must stay tracked so later delete cleanup can still find its local allocation"
    );
}

#[test]
fn preferred_storage_owner_overrides_local_default_and_falls_back_when_full() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-prefer-segment"));
    let remote_transport = Arc::new(transport.peer("seg-prefer"));
    remote_transport.add_external_segment("seg-prefer", 8);
    let remote_target_chunks = test_segment_target_chunks(&remote_transport, "seg-prefer");
    let remote_owner = ClientRuntimeId::new("storage-prefer", ClientEpoch(1));
    let remote_allocator = Arc::new(Mutex::new(LocalAllocatorState::default()));
    remote_allocator.lock().upsert(&SegmentAnnouncement {
        owner: remote_owner.clone(),
        segment_name: SegmentName::new("seg-prefer"),
        transport_endpoint: None,
        transport_segment_descriptor: None,
        capacity_bytes: 8,
        used_bytes: 0,
        target_chunks: remote_target_chunks.clone(),
        state: SegmentLifecycleState::Active,
        alignment_bytes: 1,
        tags: vec!["dram".to_string()],
    });
    let remote_control = ControlPlaneHandle::spawn(
        "127.0.0.1",
        Arc::new(LocalAuthorityAdapter {
            lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
            route_write_gate: test_route_write_gate(),
        }),
        Arc::new(StaticAllocatorAdapter {
            runtime: remote_owner.clone(),
            allocator: remote_allocator,
        }),
        Arc::new(NoopEvictionService),
    )
    .expect("static storage control plane should spawn");
    // Advertise the legacy allocator API implemented by this fixture
    // so writers exercise the mixed-version fallback.
    let mut remote_compatibility = CompatibilityDescriptor::default();
    remote_compatibility
        .capabilities
        .remove(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY);
    let mut endpoints = ClientEndpointSet {
        rpc_address: "127.0.0.1:0".to_string(),
        segment_name: Some(SegmentName::new("seg-prefer")),
        labels: Default::default(),
    };
    endpoints
        .labels
        .insert("pool".to_string(), "pool-a".to_string());
    endpoints
        .labels
        .insert("storage".to_string(), "false".to_string());
    endpoints
        .labels
        .insert("route".to_string(), "false".to_string());
    endpoints.labels.insert(
        control_address_label().to_string(),
        remote_control.address().to_string(),
    );
    metadata
        .upsert_client_lease(&ClientLease {
            runtime: remote_owner.clone(),
            state: ClientLifecycleState::Active,
            compatibility: remote_compatibility,
            endpoints,
            expires_at_ms: test_future_expiry_ms(),
        })
        .expect("static storage lease should upsert");
    metadata
        .publish_segment(&SegmentAnnouncement {
            owner: remote_owner.clone(),
            segment_name: SegmentName::new("seg-prefer"),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 8,
            used_bytes: 0,
            target_chunks: remote_target_chunks,
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: vec!["dram".to_string()],
        })
        .expect("static storage segment should publish");
    let client = StoreClientBuilder::new(metadata, "writer-prefer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let policy = ReplicationPolicy::new()
        .preferred_storage_owner(remote_owner.storage_key())
        .replica_count(1);
    let first = client
        .put_with_policy("prefer-remote-a", b"abcdefgh", &policy)
        .expect("preferred remote put should succeed");
    let second = client
        .put_with_policy("prefer-remote-b", b"ijklmnop", &policy)
        .expect("fallback put should succeed");

    assert_eq!(first.replicas[0].owner, remote_owner);
    assert_eq!(second.replicas[0].owner, client.runtime_id().clone());
    assert_eq!(
        client
            .get("prefer-remote-a")
            .expect("first preferred get should succeed"),
        b"abcdefgh"
    );
    assert_eq!(
        client
            .get("prefer-remote-b")
            .expect("fallback get should succeed"),
        b"ijklmnop"
    );
    drop(remote_control);
}

#[test]
fn routed_batch_put_prefers_local_before_spilling_remote() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("router-local-first-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-batch",
        "seg-batch",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let client = StoreClientBuilder::new(metadata, "router-local-first")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(8))
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let routes = client
        .batch_put(&[
            PutRequest::new("batch-spill-a", b"abcdefgh"),
            PutRequest::new("batch-spill-b", b"ijklmnop"),
        ])
        .expect("batch put should succeed");

    assert_eq!(routes.len(), 2);
    assert_eq!(routes[0].replicas[0].owner, client.runtime_id().clone());
    assert_eq!(routes[1].replicas[0].owner, remote_owner);
    assert_eq!(
        client
            .get("batch-spill-a")
            .expect("first batch get should succeed"),
        b"abcdefgh"
    );
    assert_eq!(
        client
            .get("batch-spill-b")
            .expect("second batch get should succeed"),
        b"ijklmnop"
    );
}

#[test]
fn routed_batch_put_ignores_local_segments_when_storage_role_is_disabled() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("router-local-disabled-segment"));
    let remote_owner = publish_storage_node_with_capacity(
        &metadata,
        &transport,
        "storage-batch-disabled",
        "seg-batch-disabled",
        "pool-a",
        1024,
        1,
    );
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    let client = StoreClientBuilder::new(metadata, "router-local-disabled")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config_with_bytes(8))
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let routes = client
        .batch_put(&[
            PutRequest::new("batch-remote-a", b"abcdefgh"),
            PutRequest::new("batch-remote-b", b"ijklmnop"),
        ])
        .expect("batch put should succeed");

    assert_eq!(routes.len(), 2);
    assert_eq!(routes[0].replicas[0].owner, remote_owner);
    assert_eq!(routes[1].replicas[0].owner, remote_owner);
    assert_eq!(
        client
            .get("batch-remote-a")
            .expect("first batch get should succeed"),
        b"abcdefgh"
    );
    assert_eq!(
        client
            .get("batch-remote-b")
            .expect("second batch get should succeed"),
        b"ijklmnop"
    );
}

#[test]
fn request_replication_policy_honors_preferred_segment() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("writer-segment"));
    let owner_b = publish_storage_node(&metadata, &transport, "storage-b", "seg-b", "pool-a");
    let client = StoreClientBuilder::new(metadata, "writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let route = client
        .put_with_policy(
            "preferred-key",
            b"preferred-payload",
            &ReplicationPolicy::new()
                .replica_count(1)
                .preferred_segment("seg-b"),
        )
        .expect("preferred-segment put should succeed");

    assert_eq!(route.replicas.len(), 1);
    assert_eq!(route.replicas[0].owner, owner_b);
    assert_eq!(route.replicas[0].segment_name, SegmentName::new("seg-b"));
}

#[test]
fn helper_primitives_and_request_builders_cover_contracts() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();

    let object = ObjectRef::new("alpha")
        .tenant("tenant-a")
        .domain("domain-a")
        .object_set("set-a")
        .qos_tier("gold");
    assert_eq!(object.tenant, Some("tenant-a"));
    assert_eq!(object.domain, Some("domain-a"));
    assert_eq!(object.object_set, Some("set-a"));
    assert_eq!(object.qos_tier, Some("gold"));
    assert_eq!(object.key, "alpha");

    let policy = ReplicationPolicy::new()
        .replica_count(2)
        .with_soft_pin(true)
        .prefer_alloc_in_same_node(true)
        .prefer_local(false)
        .preferred_segment("seg-a")
        .preferred_segments(["seg-b", "seg-c"])
        .preferred_storage_owner("owner-a")
        .preferred_storage_owners(["owner-b", "owner-c"]);
    assert_eq!(policy.replica_count, Some(2));
    assert!(policy.with_soft_pin);
    assert!(policy.prefer_alloc_in_same_node);
    assert!(!policy.prefer_local);
    assert_eq!(
        policy.preferred_segments,
        vec![SegmentName::new("seg-b"), SegmentName::new("seg-c")]
    );
    assert_eq!(
        policy.preferred_storage_owners,
        vec!["owner-b".to_string(), "owner-c".to_string()]
    );

    let put = PutRequest::new("put-key", b"put-value")
        .tenant("tenant-a")
        .domain("domain-a")
        .object_set("set-a")
        .qos_tier("gold")
        .replication(policy.clone());
    assert_eq!(put.tenant, Some("tenant-a"));
    assert_eq!(put.domain, Some("domain-a"));
    assert_eq!(put.object_set, Some("set-a"));
    assert_eq!(put.qos_tier, Some("gold"));
    assert_eq!(put.key, "put-key");
    assert_eq!(put.value, b"put-value");
    assert_eq!(put.policy, Some(policy.clone()));

    let source = [1u8, 2, 3, 4];
    let put_from = PutFromRequest::new("from-key", source.as_ptr().cast(), source.len())
        .tenant("tenant-a")
        .domain("domain-a")
        .object_set("set-a")
        .qos_tier("gold")
        .replication(policy.clone());
    assert_eq!(put_from.tenant, Some("tenant-a"));
    assert_eq!(put_from.domain, Some("domain-a"));
    assert_eq!(put_from.object_set, Some("set-a"));
    assert_eq!(put_from.qos_tier, Some("gold"));
    assert_eq!(put_from.key, "from-key");
    assert_eq!(put_from.size, source.len());
    assert_eq!(put_from.policy, Some(policy.clone()));

    let multi_put_buffers = [b"left".as_slice(), b"-right".as_slice()];
    let multi_put = MultiBufferPutRequest::new("multi-key", &multi_put_buffers)
        .tenant("tenant-a")
        .domain("domain-a")
        .object_set("set-a")
        .qos_tier("gold")
        .replication(policy.clone());
    assert_eq!(multi_put.tenant, Some("tenant-a"));
    assert_eq!(multi_put.domain, Some("domain-a"));
    assert_eq!(multi_put.object_set, Some("set-a"));
    assert_eq!(multi_put.qos_tier, Some("gold"));
    assert_eq!(multi_put.policy, Some(policy.clone()));

    let slices = [b"left".as_slice(), b"-right".as_slice()];
    let multi_put = MultiBufferPutRequest::new("multi-put", &slices)
        .tenant("tenant-a")
        .replication(policy);
    assert_eq!(multi_put.tenant, Some("tenant-a"));
    assert_eq!(multi_put.key, "multi-put");
    assert_eq!(multi_put.buffers.len(), 2);
    assert!(multi_put.policy.is_some());

    let mut get_buffer = [0u8; 8];
    let get = GetRequest::new("get-key", &mut get_buffer).tenant("tenant-a");
    assert_eq!(get.tenant, Some("tenant-a"));
    assert_eq!(get.key, "get-key");
    assert_eq!(get.buffer.len(), 8);

    let mut shard_a = [0u8; 2];
    let mut shard_b = [0u8; 4];
    let mut shard_refs: [&mut [u8]; 2] = [&mut shard_a, &mut shard_b];
    let multi_get = MultiBufferGetRequest::new("multi-get", &mut shard_refs).tenant("tenant-a");
    assert_eq!(multi_get.tenant, Some("tenant-a"));
    assert_eq!(multi_get.key, "multi-get");
    assert_eq!(multi_get.buffers.len(), 2);

    let payload = flatten_slices(&[b"hello".as_slice(), b"-world".as_slice()]);
    assert_eq!(payload, b"hello-world");

    let mut scatter_a = [0u8; 3];
    let mut scatter_b = [0u8; 4];
    let mut scatter_c = [0u8; 2];
    let mut scatter_refs: [&mut [u8]; 3] = [&mut scatter_a, &mut scatter_b, &mut scatter_c];
    scatter_into_buffers(b"hello", &mut scatter_refs);
    assert_eq!(&scatter_a[..], &b"hello"[..scatter_a.len()]);
    assert_eq!(&scatter_b, b"lo\0\0");
    assert_eq!(&scatter_c, b"\0\0");

    let mut region = [0u8; 8];
    copy_into_region(
        RegionAllocation {
            addr: region.as_mut_ptr().cast(),
        },
        b"rust",
    );
    assert_eq!(&region[..4], b"rust");

    let lease_a = ClientLease {
        runtime: ClientRuntimeId::new("compat-a", ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: 1,
    };
    let mut lease_b = lease_a.clone();
    assert!(compatibility_matches(&lease_a, &lease_b));
    lease_b.compatibility.transport_api_version += 1;
    assert!(!compatibility_matches(&lease_a, &lease_b));

    // minor version difference should still be compatible
    let mut lease_c = lease_a.clone();
    lease_c.compatibility.store_api_minor_version += 3;
    assert!(compatibility_matches(&lease_a, &lease_c));
    assert!(compatibility_matches(&lease_c, &lease_a));

    // major version difference should be incompatible
    let mut lease_d = lease_a.clone();
    lease_d.compatibility.store_api_version += 1;
    assert!(!compatibility_matches(&lease_a, &lease_d));

    assert_eq!(control_bind_host(""), "127.0.0.1");
    assert_eq!(control_bind_host("0.0.0.0:7001"), "127.0.0.1");
    assert_eq!(control_bind_host("10.0.0.9:7001"), "10.0.0.9");
    assert_eq!(align_up_u64(17, 8), 24);
    assert_eq!(align_up_u64(64, 64), 64);
    assert!(now_ms() > 0);

    {
        let _guard = metrics_test_lock().lock();
        reset_metrics();
        record_success_metric("helper_metric", 12, 34);
        let metrics = render_prometheus_metrics();
        assert!(metrics.contains("operation=\"helper_metric\",status=\"ok\""));
        assert!(metrics.contains("mooncake_store_operation_bytes_in_total"));
    }

    let metadata = Arc::new(InMemoryMetadataBackend::new());
    assert!(matches!(
        StoreClientBuilder::new(metadata, "builder-tenant-empty")
            .tenant("")
            .build(test_future_expiry_ms()),
        Err(StoreError::InvalidState(_))
    ));

    let custom_compat = CompatibilityDescriptor {
        store_api_version: 7,
        ..CompatibilityDescriptor::default()
    };
    let builder_transport = Arc::new(TestTransport::new("builder-compat-segment"));
    let built = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), "builder-compat")
        .compatibility(custom_compat.clone())
        .route_control(RouteControlMode::MetadataOnly)
        .namespace_quota(NamespaceQuota::new().max_bytes(1024).max_objects(8))
        .state(ClientLifecycleState::Active)
        .transport(builder_transport)
        .build(test_future_expiry_ms())
        .expect("builder with compatibility and route_control should succeed");
    let mut expected_compat = custom_compat;
    expected_compat
        .capabilities
        .remove(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY);
    assert_eq!(built.lease().compatibility, expected_compat);
}

#[test]
fn suspect_runtime_cache_requires_fresh_lease_before_recovery() {
    let runtime = ClientRuntimeId::new("suspect-runtime", ClientEpoch(1));
    let mut endpoints = ClientEndpointSet::default();
    endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:17001".to_string(),
    );
    let lease = ClientLease {
        runtime: runtime.clone(),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints,
        expires_at_ms: test_future_expiry_ms(),
    };
    let elapsed = Instant::now() - Duration::from_millis(1);
    let cache = SharedSuspectRuntimeCache::default();
    cache.mark(runtime.clone(), elapsed, Some(&lease));
    cache.reconcile_with_leases(std::slice::from_ref(&lease));
    assert!(cache.contains(&runtime));

    let mut renewed = lease.clone();
    renewed.expires_at_ms += 1;
    cache.reconcile_with_leases(&[renewed]);
    assert!(!cache.contains(&runtime));

    let cache = SharedSuspectRuntimeCache::default();
    cache.mark(runtime.clone(), elapsed, Some(&lease));
    let mut moved = lease.clone();
    moved.endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:17002".to_string(),
    );
    cache.reconcile_with_leases(&[moved]);
    assert!(!cache.contains(&runtime));
}

#[test]
fn cached_live_client_snapshot_filters_expired_runtimes_without_refresh() {
    let runtime_live = ClientRuntimeId::new("live-runtime", ClientEpoch(1));
    let runtime_dead = ClientRuntimeId::new("dead-runtime", ClientEpoch(1));
    let cache = Arc::new(Mutex::new(LiveClientCache::default()));
    cache.lock().store(vec![
        ClientLease {
            runtime: runtime_live.clone(),
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints: ClientEndpointSet::default(),
            expires_at_ms: test_future_expiry_ms(),
        },
        ClientLease {
            runtime: runtime_dead,
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints: ClientEndpointSet::default(),
            expires_at_ms: now_ms().saturating_sub(1),
        },
    ]);

    let snapshot =
        cached_live_client_snapshot(&cache).expect("cached live-client snapshot should exist");

    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].runtime, runtime_live);
}

#[test]
fn builder_rejects_route_topk_below_two_before_runtime_start() {
    let result = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), "builder-topk")
        .route_topk(1)
        .build(test_future_expiry_ms());
    assert!(matches!(result, Err(StoreError::InvalidState(_))));
}

#[test]
fn bootstrap_route_policy_bootstraps_once_and_rejects_mismatch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer = ClientLease {
        runtime: ClientRuntimeId::new("writer", ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: test_future_expiry_ms(),
    };
    bootstrap_route_policy(
        metadata.as_ref(),
        &writer,
        "default",
        RouteControlMode::EmbeddedWrh,
        3,
    )
    .expect("initial route policy bootstrap should succeed");
    let stored = metadata
        .get_route_policy(&RoutePolicyDomain::Default)
        .expect("route policy get should succeed")
        .expect("route policy should exist");
    assert_eq!(stored.route_topk, 3);
    assert_eq!(stored.route_control, RouteControlMode::EmbeddedWrh);

    let follower = ClientLease {
        runtime: ClientRuntimeId::new("reader", ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: test_future_expiry_ms(),
    };
    bootstrap_route_policy(
        metadata.as_ref(),
        &follower,
        "default",
        RouteControlMode::EmbeddedWrh,
        3,
    )
    .expect("matching route policy should pass");
    let error = bootstrap_route_policy(
        metadata.as_ref(),
        &follower,
        "default",
        RouteControlMode::EmbeddedWrh,
        4,
    )
    .expect_err("mismatched route_topk should fail");
    assert!(matches!(error, StoreError::InvalidState(_)));
}

#[test]
fn builder_auto_allocates_monotonic_epochs_for_same_stable_id() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let first = StoreClientBuilder::new(metadata.clone(), "auto-alloc")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7101")
        .segment_name("auto-alloc-segment-a")
        .build(test_future_expiry_ms())
        .expect("first auto-allocated runtime should build");
    let second = StoreClientBuilder::new(metadata, "auto-alloc")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7102")
        .segment_name("auto-alloc-segment-b")
        .build(test_future_expiry_ms())
        .expect("second auto-allocated runtime should build");

    assert_ne!(first.lease().runtime.epoch, second.lease().runtime.epoch);
    assert!(second.lease().runtime.epoch > first.lease().runtime.epoch);
}

#[test]
fn builder_allows_takeover_of_unreachable_duplicate_runtime() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut endpoints = ClientEndpointSet {
        rpc_address: "127.0.0.1:7103".to_string(),
        segment_name: Some(SegmentName::new("takeover-segment")),
        labels: BTreeMap::new(),
    };
    endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:1".to_string(),
    );
    metadata
        .upsert_client_lease(&ClientLease {
            runtime: ClientRuntimeId::new("takeover-runtime", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints,
            expires_at_ms: test_future_expiry_ms(),
        })
        .expect("stale runtime should publish");

    StoreClientBuilder::new(metadata, "takeover-runtime")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7104")
        .segment_name("takeover-segment")
        .build(test_future_expiry_ms())
        .expect("unreachable duplicate runtime should allow takeover");
}

#[test]
fn builder_auto_allocates_higher_epoch_when_newer_runtime_is_reachable() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let newer = StoreClientBuilder::new(metadata.clone(), "epoch-fence")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7105")
        .segment_name("epoch-fence-newer")
        .build(test_future_expiry_ms())
        .expect("first runtime should build");

    let successor = StoreClientBuilder::new(metadata, "epoch-fence")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7106")
        .segment_name("epoch-fence-older")
        .build(test_future_expiry_ms())
        .expect("successor runtime should auto-allocate a newer epoch");

    assert!(successor.lease().runtime.epoch > newer.lease().runtime.epoch);
}

#[test]
fn builder_rejects_live_segment_name_reuse_across_runtimes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let _owner = StoreClientBuilder::new(metadata.clone(), "segment-owner-a")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7107")
        .segment_name("shared-startup-segment")
        .build(test_future_expiry_ms())
        .expect("segment owner should build");

    let error = match StoreClientBuilder::new(metadata, "segment-owner-b")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7108")
        .segment_name("shared-startup-segment")
        .build(test_future_expiry_ms())
    {
        Ok(_) => panic!("live segment name reuse should be rejected"),
        Err(error) => error,
    };

    assert!(matches!(error, StoreError::Conflict(_)));
}

#[test]
fn builder_ignores_stale_segment_owner_index_without_live_lease() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let owner = StoreClientBuilder::new(inner.clone(), "stale-owner")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7110")
        .segment_name("stale-shared-segment")
        .build(test_future_expiry_ms())
        .expect("segment owner should build");
    inner
        .update_client_state(owner.runtime_id(), ClientLifecycleState::Draining)
        .expect("owner should be marked non-active");

    let metadata = inner;
    let _replacement = StoreClientBuilder::new(metadata, "replacement-owner")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7111")
        .segment_name("stale-shared-segment")
        .build(test_future_expiry_ms())
        .expect("stale owner index without live lease should not block startup");
}

#[test]
fn builder_can_stage_active_until_local_memory_registration() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("staged-active-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "staged-active")
        .state(ClientLifecycleState::Active)
        .activate_on_local_memory_registration()
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
        .expect("staged client should build");

    assert_eq!(client.lease().state, ClientLifecycleState::Standby);
    let before = metadata
        .get_client_lease(client.runtime_id())
        .expect("staged lease lookup should succeed")
        .expect("staged lease should exist");
    assert_eq!(before.state, ClientLifecycleState::Standby);

    client
        .register_local_memory()
        .expect("local memory registration should activate staged client");

    assert_eq!(client.lease().state, ClientLifecycleState::Active);
    let after = metadata
        .list_live_clients()
        .expect("live clients should list")
        .into_iter()
        .find(|lease| lease.runtime == *client.runtime_id())
        .expect("activated lease should exist");
    assert_eq!(after.state, ClientLifecycleState::Active);
}

#[test]
fn staged_activation_republishes_lease_without_state_patch() {
    let metadata = Arc::new(CountingMetadataBackend::with_reject_state_patch(
        Arc::new(InMemoryMetadataBackend::new()),
        true,
    ));
    let transport = Arc::new(TestTransport::new("staged-active-refresh-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "staged-active-refresh")
        .state(ClientLifecycleState::Active)
        .activate_on_local_memory_registration()
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
        .expect("staged client should build");

    let upserts_before = metadata.upsert_client_lease_calls();
    client
        .register_local_memory()
        .expect("local memory registration should republish the active lease");

    assert_eq!(client.lease().state, ClientLifecycleState::Active);
    assert_eq!(metadata.update_client_state_calls(), 0);
    assert!(metadata.upsert_client_lease_calls() > upserts_before);
}

#[test]
fn heartbeat_keeps_staged_client_active_after_local_memory_registration() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("staged-heartbeat-segment"));
    let mut client = StoreClientBuilder::new(metadata.clone(), "staged-heartbeat")
        .state(ClientLifecycleState::Active)
        .activate_on_local_memory_registration()
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
        .expect("staged heartbeat client should build");

    client
        .register_local_memory()
        .expect("local memory registration should activate staged heartbeat client");
    client
        .heartbeat(test_future_expiry_ms())
        .expect("heartbeat should preserve the active lifecycle state");

    let lease = metadata
        .list_live_clients()
        .expect("live clients should list")
        .into_iter()
        .find(|lease| lease.runtime == *client.runtime_id())
        .expect("heartbeat lease should exist");
    assert_eq!(lease.state, ClientLifecycleState::Active);
}

#[test]
fn activate_republishes_lease_without_state_patch() {
    let metadata = Arc::new(CountingMetadataBackend::with_reject_state_patch(
        Arc::new(InMemoryMetadataBackend::new()),
        true,
    ));
    let transport = Arc::new(TestTransport::new("activate-refresh-segment"));
    let mut client = StoreClientBuilder::new(metadata.clone(), "activate-refresh")
        .state(ClientLifecycleState::Standby)
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
        .expect("standby client should build");

    let upserts_before = metadata.upsert_client_lease_calls();
    client
        .activate()
        .expect("activate should republish the lease instead of patching state");

    assert_eq!(client.lease().state, ClientLifecycleState::Active);
    assert_eq!(metadata.update_client_state_calls(), 0);
    assert!(metadata.upsert_client_lease_calls() > upserts_before);
}

#[test]
fn heartbeat_recovery_republishes_local_metadata_after_long_redis_outage() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let metadata = Arc::new(RecoverableMetadataBackend::new(inner));
    let transport = Arc::new(TestTransport::new("redis-recovery-segment"));
    let mut client = match StoreClientBuilder::new(metadata.clone(), "redis-recovery")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:7012")
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
    {
        Ok(client) => client,
        Err(StoreError::Transport(message)) if message.contains("Operation not permitted") => {
            return;
        }
        Err(error) => panic!("client build should succeed: {error}"),
    };

    client
        .register_local_memory()
        .expect("local memory should register");
    let runtime = client.runtime_id().clone();
    let segment = client.segment_name().expect("segment should exist");
    assert_eq!(
        metadata
            .list_segments(Some(&runtime))
            .expect("segment should be visible before outage")
            .len(),
        1
    );

    metadata.hide_runtime_metadata(&runtime);
    metadata.hide_route_policy();
    metadata.fail_next_lease_upserts(2);
    assert!(client.heartbeat(now_ms().saturating_add(30_000)).is_err());
    assert!(client.heartbeat(now_ms().saturating_add(30_000)).is_err());
    assert!(metadata
        .list_live_clients()
        .expect("live clients should list during outage")
        .is_empty());
    assert!(metadata
        .list_segments(Some(&runtime))
        .expect("segments should list during outage")
        .is_empty());

    let republish_calls_before_repair = transport.republish_local_metadata_calls();
    client
        .heartbeat(now_ms().saturating_add(30_000))
        .expect("heartbeat should repair local metadata after redis recovery");
    assert!(
        transport.republish_local_metadata_calls() > republish_calls_before_repair,
        "heartbeat recovery should republish local transport metadata"
    );
    let live = metadata
        .list_live_clients()
        .expect("live clients should list after repair");
    assert!(live.iter().any(|lease| lease.runtime == runtime));
    assert_eq!(
        metadata
            .list_segments(Some(&runtime))
            .expect("segments should list after repair")
            .into_iter()
            .map(|announcement| announcement.segment_name)
            .collect::<Vec<_>>(),
        vec![segment]
    );
    assert!(metadata
        .get_route_policy(&RoutePolicyDomain::Default)
        .expect("route policy should read after repair")
        .is_some());
}

#[test]
fn route_topk_from_tenant_spec_extracts_topk() {
    let spec_with_topk = TenantPolicySpec {
        routing: Some(TenantRoutePolicy {
            route_topk: Some(4),
        }),
        ..TenantPolicySpec::default()
    };
    assert_eq!(route_topk_from_tenant_spec(&spec_with_topk), Some(4));

    let spec_without_topk = TenantPolicySpec {
        routing: Some(TenantRoutePolicy { route_topk: None }),
        ..TenantPolicySpec::default()
    };
    assert_eq!(route_topk_from_tenant_spec(&spec_without_topk), None);

    let spec_no_routing = TenantPolicySpec::default();
    assert_eq!(route_topk_from_tenant_spec(&spec_no_routing), None);
}

#[test]
fn bootstrap_route_policy_falls_back_to_default_when_tenant_override_missing() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer = ClientLease {
        runtime: ClientRuntimeId::new("writer", ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: test_future_expiry_ms(),
    };

    bootstrap_route_policy(
        metadata.as_ref(),
        &writer,
        "tenant-a",
        RouteControlMode::EmbeddedWrh,
        3,
    )
    .expect("default bootstrap should succeed without tenant override");

    let effective = effective_route_policy(metadata.as_ref(), "tenant-a")
        .expect("effective route policy should fall back to default")
        .expect("effective policy should exist");
    assert_eq!(effective.route_control, RouteControlMode::EmbeddedWrh);
    assert_eq!(effective.route_topk, 3);
}

#[test]
fn builder_resolves_scoped_tenant_policy_without_listing_all_policies() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    routing: Some(TenantRoutePolicy { route_topk: None }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("root tenant policy should be stored");
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", Some("default"), Some("default")),
                spec: TenantPolicySpec {
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(4),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 20,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("object-set tenant policy should be stored");

    let metadata = Arc::new(NoHotPathMetadataBackend::with_tenant_policy_list_blocked(
        inner.clone(),
    ));
    let client = StoreClientBuilder::new(metadata, "tenant-policy-scanless")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .route_topk(4)
        .transport(Arc::new(TestTransport::new(
            "tenant-policy-scanless-segment",
        )))
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("builder should not need tenant policy list scans");

    assert_eq!(client.route_control, RouteControlMode::MetadataOnly);
    assert_eq!(client.route_topk, 4);

    let effective = effective_route_policy(inner.as_ref(), "tenant-a")
        .expect("effective route policy should resolve from exact scope lookups")
        .expect("effective policy should exist");
    assert_eq!(effective.route_control, RouteControlMode::MetadataOnly);
    assert_eq!(effective.route_topk, 4);
}

#[test]
fn namespace_quota_evicts_within_same_tenant_before_rejecting() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(5),
                        max_objects: Some(1),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client
        .put("small", b"1234")
        .expect("first put should fit quota");
    client
        .put("big", b"12345")
        .expect("second put should evict the older object in the same tenant");

    assert!(client
        .query_route_in_tenant("tenant-a", "small")
        .expect("small route lookup should succeed")
        .is_none());
    assert_eq!(
        client
            .get("big")
            .expect("big should remain readable after tenant-local eviction"),
        b"12345"
    );

    let metrics = snapshot_metrics();
    let tenant_local_evictions = metrics
        .tenant_local_eviction
        .iter()
        .find(|sample| sample.key.result == "ok")
        .map(|sample| sample.value)
        .unwrap_or(0);
    let quota_ok = metrics
        .tenant_quota_reservation
        .iter()
        .find(|sample| sample.key.result == "ok")
        .map(|sample| sample.value)
        .unwrap_or(0);
    assert!(
        tenant_local_evictions >= 1,
        "quota exhaustion path should record at least one successful tenant-local eviction"
    );
    assert!(
        quota_ok >= 2,
        "successful writes should still record successful quota reservations"
    );

    let quota_after_success = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load after successful eviction write")
        .expect("quota state should exist after successful eviction write");
    assert!(
        quota_after_success.used_bytes <= 5,
        "tenant usage must stay within byte quota after successful eviction write; used_bytes={}",
        quota_after_success.used_bytes
    );
    assert!(
        quota_after_success.used_objects <= 1,
        "tenant usage must stay within object quota after successful eviction write; used_objects={} ",
        quota_after_success.used_objects
    );
    assert_eq!(quota_after_success.pending_reserved_bytes, 0);
    assert_eq!(quota_after_success.pending_reserved_objects, 0);

    let objects_error = client
        .put("other", b"123456")
        .expect_err("oversized object should still be rejected when nothing can make room");
    assert!(matches!(
        objects_error,
        StoreError::Conflict(_) | StoreError::QuotaExceeded { .. } | StoreError::Metadata(_)
    ));
    assert!(objects_error
        .to_string()
        .contains("tenant quota bytes exceeded"));

    assert!(client
        .query_route_in_tenant("tenant-a", "big")
        .expect("big route lookup after oversized write should succeed")
        .is_some());
    assert!(client
        .query_route_in_tenant("tenant-a", "other")
        .expect("oversized route lookup should succeed")
        .is_none());

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert!(
        quota.used_bytes <= 5,
        "tenant usage must not exceed byte quota after failed oversized write; used_bytes={}",
        quota.used_bytes
    );
    assert!(
        quota.used_objects <= 1,
        "tenant usage must not exceed object quota after failed oversized write; used_objects={}",
        quota.used_objects
    );
    assert_eq!(quota.used_bytes, 5);
    assert_eq!(quota.used_objects, 1);
    assert_eq!(quota.pending_reserved_bytes, 0);
    assert_eq!(quota.pending_reserved_objects, 0);

    let metrics_after_failure = snapshot_metrics();
    let tenant_local_eviction_attempts = metrics_after_failure
        .tenant_local_eviction
        .iter()
        .filter(|sample| sample.key.result == "ok" || sample.key.result == "miss")
        .map(|sample| sample.value)
        .sum::<u64>();
    assert!(
        tenant_local_eviction_attempts >= 1,
        "oversized follow-up write should record a tenant-local eviction attempt"
    );
}

#[test]
fn dynamic_max_objects_shrink_evicts_until_tenant_fits_new_limit() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let scope = TenantPolicyScope::new("tenant-a", None::<String>, None::<String>);
    let initial_policy = metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(1_024),
                        max_objects: Some(32),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("initial tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("dynamic-shrink-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "dynamic-shrink-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .live_client_sync_interval(Duration::ZERO)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    for index in 0..20 {
        let key = format!("seed-{index:02}");
        client
            .put(key.as_str(), b"x")
            .expect("seed object should fit initial quota");
    }

    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(1_024),
                        max_objects: Some(10),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: initial_policy.version + 1,
                updated_at_ms: 20,
                updated_by: "admin".to_string(),
            },
            Some(initial_policy.version),
        )
        .expect("shrunk tenant quota policy should store");

    {
        let mut cache = client.live_client_cache.lock();
        cache.store_tenant_quota_policy(
            "tenant-a".to_string(),
            initial_policy
                .spec
                .quota
                .as_ref()
                .map(|_| initial_policy.version),
            initial_policy.spec.quota.clone(),
            0,
        );
    }

    client
        .put("after-shrink", b"x")
        .expect("write after shrinking max_objects should evict until the tenant fits");

    assert_eq!(
        client
            .get("after-shrink")
            .expect("replacement object should remain readable"),
        b"x"
    );

    let quota_after_shrink = metadata
        .get_tenant_quota_state(&scope)
        .expect("quota state should load after dynamic shrink write")
        .expect("quota state should exist after dynamic shrink write");
    assert_eq!(
        quota_after_shrink.used_objects, 10,
        "dynamic shrink should evict enough objects to fit the new max_objects limit"
    );
    assert_eq!(quota_after_shrink.pending_reserved_objects, 0);
    assert_eq!(quota_after_shrink.pending_reserved_bytes, 0);
}

#[test]
fn dynamic_max_objects_shrink_allows_non_worsening_overwrite() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let scope = TenantPolicyScope::new("tenant-a", None::<String>, None::<String>);
    let initial_policy = metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(1_024),
                        max_objects: Some(32),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("initial tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("dynamic-shrink-overwrite-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "dynamic-shrink-overwrite-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .live_client_sync_interval(Duration::ZERO)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    for index in 0..20 {
        let key = format!("seed-{index:02}");
        client
            .put(key.as_str(), b"x")
            .expect("seed object should fit initial quota");
    }

    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(1_024),
                        max_objects: Some(10),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: initial_policy.version + 1,
                updated_at_ms: 20,
                updated_by: "admin".to_string(),
            },
            Some(initial_policy.version),
        )
        .expect("shrunk tenant quota policy should store");

    {
        let mut cache = client.live_client_cache.lock();
        cache.store_tenant_quota_policy(
            "tenant-a".to_string(),
            initial_policy
                .spec
                .quota
                .as_ref()
                .map(|_| initial_policy.version),
            initial_policy.spec.quota.clone(),
            0,
        );
    }

    client
        .put_object_with_mode(&ObjectRef::new("seed-00"), b"x", None, false)
        .expect("overwriting an existing object should remain admissible after shrink");

    let quota_after_overwrite = metadata
        .get_tenant_quota_state(&scope)
        .expect("quota state should load after overwrite")
        .expect("quota state should exist after overwrite");
    assert_eq!(quota_after_overwrite.used_objects, 20);
    assert_eq!(quota_after_overwrite.used_bytes, 20);
    assert_eq!(quota_after_overwrite.pending_reserved_objects, 0);
    assert_eq!(quota_after_overwrite.pending_reserved_bytes, 0);
}

#[test]
fn non_default_tenant_without_policy_inherits_namespace_quota() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("inherited-namespace-quota-segment"));
    let client = StoreClientBuilder::new(metadata, "inherited-namespace-quota-client")
        .tenant("default-tenant")
        .namespace_quota(NamespaceQuota::new().max_bytes(4).max_objects(1))
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    let error = client
        .put_in_tenant("tenant-b", "overflow", b"12345")
        .expect_err("non-default tenant should not bypass inherited namespace quota");
    assert!(matches!(error, StoreError::QuotaExceeded { .. }));
    assert!(client
        .query_route_in_tenant("tenant-b", "overflow")
        .expect("tenant-b route lookup should succeed")
        .is_none());
}

#[test]
fn routing_only_tenant_policy_still_inherits_namespace_quota() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: None,
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("routing-only tenant policy should store");
    let transport = Arc::new(TestTransport::new("routing-only-policy-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "routing-only-policy-quota-client")
        .tenant("default-tenant")
        .namespace_quota(NamespaceQuota::new().max_bytes(4).max_objects(1))
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    let error = client
        .put_in_tenant("tenant-a", "overflow", b"12345")
        .expect_err("routing-only tenant policy should not disable inherited quota");
    assert!(matches!(error, StoreError::QuotaExceeded { .. }));
    assert!(client
        .query_route_in_tenant("tenant-a", "overflow")
        .expect("tenant-a route lookup should succeed")
        .is_none());
}

#[test]
fn namespace_quota_overwrite_uses_committed_delta() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(5),
                        max_objects: Some(1),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("overwrite-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "overwrite-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client
        .put("key", b"1234")
        .expect("initial put should succeed");
    client
        .put_object_with_mode(&ObjectRef::new("key"), b"12345", None, false)
        .expect("same object should grow by one byte within quota");
    let error = client
        .put_object_with_mode(&ObjectRef::new("key"), b"123456", None, false)
        .expect_err("same object should fail once growth exceeds remaining quota");
    assert!(matches!(
        error,
        StoreError::Conflict(_) | StoreError::QuotaExceeded { .. } | StoreError::Metadata(_)
    ));
    assert!(error.to_string().contains("tenant quota bytes exceeded"));

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert_eq!(quota.used_bytes, 5);
    assert_eq!(quota.used_objects, 1);

    let accounting = metadata
        .get_tenant_object_accounting(&ObjectKey::new("tenant-a::key"))
        .expect("object accounting should load")
        .expect("object accounting should exist");
    assert_eq!(accounting.committed_length, 5);
}

#[test]
fn remove_refunds_quota_when_delete_becomes_authoritative() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(8),
                        max_objects: Some(1),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("remove-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "remove-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client.put("key", b"12345678").expect("put should succeed");
    client.remove("key", true).expect("remove should succeed");
    client
        .put("other", b"12345678")
        .expect("quota should be refunded immediately on delete");

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert_eq!(quota.used_bytes, 8);
    assert_eq!(quota.used_objects, 1);
    assert_eq!(quota.pending_reserved_bytes, 0);
    assert_eq!(quota.pending_reserved_objects, 0);
    assert!(metadata
        .get_tenant_object_accounting(&ObjectKey::new("tenant-a::key"))
        .expect("deleted accounting lookup should succeed")
        .is_none());
}

#[test]
fn routed_batch_put_rejects_over_quota_all_or_nothing() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("batch-quota-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(7),
                        max_objects: Some(2),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let client = StoreClientBuilder::new(metadata.clone(), "batch-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(1024))
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let error = client
        .batch_put(&[
            PutRequest::new("key-a", b"1234")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().replica_count(1)),
            PutRequest::new("key-b", b"1234")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().replica_count(1)),
        ])
        .expect_err("batch admission should fail atomically when combined bytes exceed quota");
    assert!(matches!(
        error,
        StoreError::Conflict(_) | StoreError::QuotaExceeded { .. } | StoreError::Metadata(_)
    ));

    assert!(client
        .query_route_in_tenant("tenant-a", "key-a")
        .expect("route lookup should succeed")
        .is_none());
    assert!(client
        .query_route_in_tenant("tenant-a", "key-b")
        .expect("route lookup should succeed")
        .is_none());

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert_eq!(quota.used_bytes, 0);
    assert_eq!(quota.used_objects, 0);
    assert_eq!(quota.pending_reserved_bytes, 0);
    assert_eq!(quota.pending_reserved_objects, 0);
}

#[test]
fn tenant_local_quota_eviction_does_not_touch_other_tenants() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    for tenant in ["tenant-a", "tenant-b"] {
        metadata
            .put_tenant_policy(
                &TenantPolicy {
                    scope: TenantPolicyScope::new(tenant, None::<String>, None::<String>),
                    spec: TenantPolicySpec {
                        quota: Some(TenantQuotaPolicy {
                            max_bytes: Some(5),
                            max_objects: Some(1),
                        }),
                        routing: Some(TenantRoutePolicy {
                            route_topk: Some(2),
                        }),
                        ..TenantPolicySpec::default()
                    },
                    version: 1,
                    updated_at_ms: 10,
                    updated_by: "admin".to_string(),
                },
                None,
            )
            .expect("tenant quota policy should store");
    }
    let transport = Arc::new(TestTransport::new("tenant-local-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "tenant-local-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client
        .put_in_tenant("tenant-b", "stable", b"BBBB")
        .expect("tenant-b seed write should succeed");
    client
        .put("old", b"AAAA")
        .expect("tenant-a seed write should succeed");
    client
        .put("new", b"AAAAA")
        .expect("tenant-a replacement write should succeed by evicting tenant-a only");

    assert!(client
        .query_route_in_tenant("tenant-a", "old")
        .expect("tenant-a old route lookup should succeed")
        .is_none());
    assert_eq!(
        client
            .get("new")
            .expect("tenant-a new value should remain readable after eviction"),
        b"AAAAA"
    );
    assert!(client
        .query_route_in_tenant("tenant-b", "stable")
        .expect("tenant-b route lookup should succeed")
        .is_some());

    let metrics = snapshot_metrics();
    let tenant_local_evictions = metrics
        .tenant_local_eviction
        .iter()
        .find(|sample| sample.key.result == "ok")
        .map(|sample| sample.value)
        .unwrap_or(0);
    assert!(
        tenant_local_evictions >= 1,
        "tenant-a quota pressure should record at least one successful tenant-local eviction"
    );

    let quota_a = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-a quota state should load")
        .expect("tenant-a quota state should exist");
    let quota_b = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-b",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-b quota state should load")
        .expect("tenant-b quota state should exist");
    assert_eq!(quota_a.used_bytes, 5);
    assert_eq!(quota_a.used_objects, 1);
    assert!(
        quota_a.used_bytes <= 5,
        "tenant-a usage must stay within byte quota after successful eviction write; used_bytes={}",
        quota_a.used_bytes
    );
    assert!(
        quota_a.used_objects <= 1,
        "tenant-a usage must stay within object quota after successful eviction write; used_objects={}",
        quota_a.used_objects
    );
    assert_eq!(quota_b.used_bytes, 4);
    assert_eq!(quota_b.used_objects, 1);
    assert!(
        quota_b.used_bytes <= 5,
        "tenant-b usage must stay within byte quota; used_bytes={}",
        quota_b.used_bytes
    );
    assert!(
        quota_b.used_objects <= 1,
        "tenant-b usage must stay within object quota; used_objects={}",
        quota_b.used_objects
    );

    let tenant_b_value = client
        .get_in_tenant("tenant-b", "stable")
        .expect("tenant-b value should remain readable");
    assert_eq!(tenant_b_value, b"BBBB");
}

#[test]
fn tenant_local_quota_eviction_preserves_other_tenant_same_logical_key() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    for tenant in ["tenant-a", "tenant-b"] {
        metadata
            .put_tenant_policy(
                &TenantPolicy {
                    scope: TenantPolicyScope::new(tenant, None::<String>, None::<String>),
                    spec: TenantPolicySpec {
                        quota: Some(TenantQuotaPolicy {
                            max_bytes: Some(5),
                            max_objects: Some(1),
                        }),
                        routing: Some(TenantRoutePolicy {
                            route_topk: Some(2),
                        }),
                        ..TenantPolicySpec::default()
                    },
                    version: 1,
                    updated_at_ms: 10,
                    updated_by: "admin".to_string(),
                },
                None,
            )
            .expect("tenant quota policy should store");
    }
    let transport = Arc::new(TestTransport::new("tenant-local-quota-same-key-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "tenant-local-quota-same-key-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client
        .put_in_tenant("tenant-b", "shared-key", b"BBBB")
        .expect("tenant-b shared-key seed write should succeed");
    client
        .put("old", b"AAAA")
        .expect("tenant-a seed write should succeed");
    client
        .put("shared-key", b"AAAAA")
        .expect("tenant-a replacement write should succeed by evicting tenant-a only");

    assert!(client
        .query_route_in_tenant("tenant-a", "old")
        .expect("tenant-a old route lookup should succeed")
        .is_none());
    assert!(client
        .query_route_in_tenant("tenant-a", "shared-key")
        .expect("tenant-a shared-key route lookup should succeed")
        .is_some());
    assert!(client
        .query_route_in_tenant("tenant-b", "shared-key")
        .expect("tenant-b shared-key route lookup should succeed")
        .is_some());
    assert_eq!(
        client
            .get("shared-key")
            .expect("tenant-a shared-key should remain readable after eviction"),
        b"AAAAA"
    );
    assert_eq!(
        client
            .get_in_tenant("tenant-b", "shared-key")
            .expect("tenant-b shared-key should remain readable after tenant-a eviction"),
        b"BBBB"
    );

    let quota_a = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-a quota state should load")
        .expect("tenant-a quota state should exist");
    let quota_b = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-b",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-b quota state should load")
        .expect("tenant-b quota state should exist");
    assert_eq!(quota_a.used_bytes, 5);
    assert_eq!(quota_a.used_objects, 1);
    assert_eq!(quota_b.used_bytes, 4);
    assert_eq!(quota_b.used_objects, 1);
}

#[test]
fn routed_batch_put_preserves_cross_tenant_quota_isolation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("batch-cross-tenant-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");
    for tenant in ["tenant-a", "tenant-b"] {
        metadata
            .put_tenant_policy(
                &TenantPolicy {
                    scope: TenantPolicyScope::new(tenant, None::<String>, None::<String>),
                    spec: TenantPolicySpec {
                        quota: Some(TenantQuotaPolicy {
                            max_bytes: Some(4),
                            max_objects: Some(1),
                        }),
                        routing: Some(TenantRoutePolicy {
                            route_topk: Some(2),
                        }),
                        ..TenantPolicySpec::default()
                    },
                    version: 1,
                    updated_at_ms: 10,
                    updated_by: "admin".to_string(),
                },
                None,
            )
            .expect("tenant quota policy should store");
    }
    let client = StoreClientBuilder::new(metadata.clone(), "batch-cross-tenant-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(1024))
        .routed_writes(planner, 1)
        .build(10_000)
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let routes = client
        .batch_put(&[
            PutRequest::new("key-a", b"aaaa")
                .tenant("tenant-a")
                .replication(ReplicationPolicy::new().replica_count(1)),
            PutRequest::new("key-b", b"bbbb")
                .tenant("tenant-b")
                .replication(ReplicationPolicy::new().replica_count(1)),
        ])
        .expect("cross-tenant batch should succeed when each tenant stays within quota");
    assert_eq!(routes.len(), 2);

    let quota_a = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-a quota state should load")
        .expect("tenant-a quota state should exist");
    let quota_b = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-b",
            None::<String>,
            None::<String>,
        ))
        .expect("tenant-b quota state should load")
        .expect("tenant-b quota state should exist");
    assert_eq!(quota_a.used_bytes, 4);
    assert_eq!(quota_a.used_objects, 1);
    assert_eq!(quota_b.used_bytes, 4);
    assert_eq!(quota_b.used_objects, 1);
}

#[test]
fn put_returns_error_when_route_publish_succeeds_but_quota_finalize_fails() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(16),
                        max_objects: Some(2),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let metadata = Arc::new(FinalizeFailureMetadataBackend::new(
        inner.clone(),
        "quota-client:1:tenant-a:1",
    ));
    let transport = Arc::new(TestTransport::new("finalize-failure-segment"));
    let client = StoreClientBuilder::new(metadata, "quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    let error = client
        .put("key", b"1234")
        .expect_err("put should fail when quota finalization fails");
    assert!(matches!(error, StoreError::InvalidState(_)));
    assert!(error.to_string().contains("injected finalize failure"));

    let route = client
        .query_route_in_tenant("tenant-a", "key")
        .expect("route lookup should succeed")
        .expect("route should have been published before finalize failure");
    assert_eq!(route.replicas[0].length, 4);

    let quota = inner
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert_eq!(quota.used_bytes, 0);
    assert_eq!(quota.used_objects, 0);
    assert_eq!(quota.pending_reserved_bytes, 4);
    assert_eq!(quota.pending_reserved_objects, 1);
}

#[test]
fn remove_reclaims_legacy_allocation_when_quota_finalize_fails() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    inner
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(16),
                        max_objects: Some(2),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let metadata = Arc::new(FinalizeFailureMetadataBackend::new(
        inner.clone(),
        "quota-client:1:tenant-a:2",
    ));
    let transport = Arc::new(TestTransport::new("delete-finalize-reclaim-segment"));
    let mut compatibility = CompatibilityDescriptor::default();
    compatibility
        .capabilities
        .remove(mooncake_store_core::ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY);
    let client = StoreClientBuilder::new(metadata, "quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .compatibility(compatibility)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    let first = client.put("key", b"1234").expect("put should succeed");
    let first_offset = first.replicas[0].segment_offset;
    let error = client
        .remove("key", true)
        .expect_err("delete should fail when quota finalization fails");
    assert!(error.to_string().contains("injected finalize failure"));
    assert!(!client.is_exist("key").expect("is_exist should succeed"));
    client
        .remove("key", true)
        .expect("forced retry should be idempotent after route deletion");

    let second = client
        .put("other", b"1234")
        .expect("legacy allocation should have been reclaimed");
    assert_eq!(second.replicas[0].segment_offset, first_offset);
}

#[test]
fn runtime_uses_metadata_authored_fairness_shaping_and_placement_defaults() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("runtime-policy-client-segment"));
    let owner_a = publish_storage_node(&metadata, &transport, "owner-a", "seg-a", "pool-a");
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    fairness: Some(TenantExecutionFairnessPolicy {
                        max_remote_batch_items_per_tenant: Some(3),
                    }),
                    shaping: Some(TenantBandwidthShapingPolicy {
                        max_remote_batch_bytes: Some(64),
                        max_remote_batch_burst_items: Some(5),
                        max_inflight_bytes_per_batch: Some(17),
                    }),
                    placement: Some(TenantPlacementPolicy {
                        default_replica_count: Some(2),
                        prefer_local: Some(false),
                        prefer_alloc_in_same_node: Some(true),
                        preferred_storage_owners: Some(vec!["owner-a".to_string()]),
                        preferred_segments: Some(vec!["seg-a".to_string()]),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant runtime policy should store");
    let client = StoreClientBuilder::new(metadata, "runtime-policy-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("runtime policy client should build");

    wait_for_runtime_visibility(&client, &owner_a);

    assert_eq!(client.fairness_max_remote_batch_items_per_tenant(), Some(3));
    assert_eq!(client.shaping_max_remote_batch_bytes(), Some(64));
    assert_eq!(client.shaping_max_inflight_bytes_per_batch(), Some(17));
    assert_eq!(client.default_replica_count(), 2);

    let resolved = client
        .resolve_replication_policy(None)
        .expect("default replication policy should resolve");
    assert_eq!(resolved.replica_count, 2);
    assert!(resolved.required_preferred_segments.is_empty());
    assert!(resolved
        .hint_preferred_segments
        .contains(&SegmentName::new("seg-a")));
    assert_eq!(resolved.preferred_storage_runtimes, vec![owner_a]);
    assert!(resolved.prefer_local);
}

#[test]
fn tenant_policy_preferred_segments_missing_fall_back_for_put_and_batch_put() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("tenant-policy-fallback-writer-segment"));
    let owner = publish_storage_node(
        &metadata,
        &transport,
        "fallback-owner",
        "seg-live",
        "pool-a",
    );
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    placement: Some(TenantPlacementPolicy {
                        preferred_segments: Some(vec!["seg-missing".to_string()]),
                        ..TenantPlacementPolicy::default()
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant policy should store");
    let client = StoreClientBuilder::new(metadata.clone(), "tenant-policy-fallback-writer")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer should build");
    client
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_runtime_visibility(&client, &owner);

    let single = client
        .put("single-fallback", b"alpha")
        .expect("tenant-policy hint should fall back for put");
    assert_eq!(
        single.replicas[0].segment_name,
        SegmentName::new("seg-live")
    );

    let batch = client
        .batch_put(&[PutRequest::new("batch-fallback", b"bravo")])
        .expect("tenant-policy hint should fall back for batch_put");
    assert_eq!(
        batch[0].replicas[0].segment_name,
        SegmentName::new("seg-live")
    );

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains(
        "mooncake_store_preferred_segment_skip_total{tenant=\"tenant-a\",source=\"tenant_policy\",reason=\"not_found\"} 2"
    ));
}

#[test]
fn request_preferred_segments_preserve_hard_and_soft_pin_semantics() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("request-preferred-segment-writer"));
    let owner = publish_storage_node(&metadata, &transport, "request-owner", "seg-live", "pool-a");
    let client = StoreClientBuilder::new(metadata.clone(), "request-preferred-segment-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer should build");
    client
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_runtime_visibility(&client, &owner);

    let hard_error = client
        .put_with_policy(
            "hard-missing",
            b"alpha",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_segment("seg-missing"),
        )
        .expect_err("hard preferred segment should still fail");
    assert!(matches!(hard_error, StoreError::NotFound(_)));

    let soft_route = client
        .put_with_policy(
            "soft-missing",
            b"bravo",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .with_soft_pin(true)
                .preferred_segment("seg-missing"),
        )
        .expect("soft preferred segment should fall back");
    assert_eq!(
        soft_route.replicas[0].segment_name,
        SegmentName::new("seg-live")
    );
}

#[test]
fn tenant_policy_preferred_segments_still_prefer_live_segment() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("tenant-policy-preferred-live-writer"));
    let owner_a = publish_storage_node(&metadata, &transport, "prefer-owner-a", "seg-a", "pool-a");
    let _owner_b = publish_storage_node(&metadata, &transport, "prefer-owner-b", "seg-b", "pool-a");
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    placement: Some(TenantPlacementPolicy {
                        preferred_segments: Some(vec!["seg-a".to_string()]),
                        ..TenantPlacementPolicy::default()
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant policy should store");
    let client = StoreClientBuilder::new(metadata.clone(), "tenant-policy-preferred-live-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer should build");
    client
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_runtime_visibility(&client, &owner_a);

    let route = client
        .put("preferred-live", b"payload")
        .expect("live tenant-policy preferred segment should be used");
    assert_eq!(route.replicas[0].segment_name, SegmentName::new("seg-a"));
}

#[test]
fn compatibility_facade_surface_covers_aliases_and_buffers() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("facade-segment"));
    let mut client = StoreClientBuilder::new(metadata.clone(), "facade-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .rpc_address("127.0.0.1:7011")
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(512))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .register_local_memory()
        .expect("local memory should register");
    client
        .mount_segment(512, 0, vec!["dram".to_string()])
        .expect("mount_segment should refresh the primary announcement");
    assert_eq!(
        client.get_hostname().expect("hostname should exist"),
        "127.0.0.1:7011"
    );
    assert!(matches!(
        client.expand_local_memory(0),
        Err(StoreError::Allocator(_))
    ));

    client.heartbeat(20_000).expect("heartbeat should succeed");
    client.enter_standby().expect("standby should succeed");
    client.activate().expect("activate should succeed");
    let handoff = client
        .plan_handoff(ClientEpoch(2), HandoffKind::HotUpgrade, 9, 100, Some(200))
        .expect("handoff should be planned");
    assert_eq!(handoff.to.epoch, ClientEpoch(2));

    let primary = client.segment_name().expect("primary segment should exist");
    assert!(matches!(
        client.retire_segment(&primary),
        Err(StoreError::InvalidState(_))
    ));

    let expanded = client
        .expand_local_memory(128)
        .expect("local memory expansion should succeed");
    let listed = client.list_segments().expect("segment list should succeed");
    assert!(listed.iter().any(|segment| segment.segment_name == primary));
    assert!(listed
        .iter()
        .any(|segment| segment.segment_name == expanded.segment_name));
    client
        .drain_segment(&expanded.segment_name)
        .expect("drain should succeed");
    assert!(client
        .retire_segment(&expanded.segment_name)
        .expect("retire should succeed"));

    let plain = client.put("plain", b"hello").expect("put should succeed");
    assert_eq!(client.get("plain").expect("get should succeed"), b"hello");
    let tenant_plain = client
        .put_in_tenant("tenant-b", "plain", b"world")
        .expect("tenant put should succeed");
    assert_eq!(
        tenant_plain.namespace,
        Some(NamespaceScope::with_defaults(Some("tenant-b"), None, None))
    );
    assert_eq!(tenant_plain.logical_key.as_deref(), Some("plain"));
    assert_eq!(
        tenant_plain.canonical_key.as_deref(),
        Some("tenant-b/default/default/plain")
    );
    assert_eq!(tenant_plain.sharing_scope.as_deref(), Some("tenant-b"));
    assert_eq!(tenant_plain.qos_tier.as_deref(), Some("default"));
    assert_eq!(
        client
            .get_in_tenant("tenant-b", "plain")
            .expect("tenant get should succeed"),
        b"world"
    );

    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .with_soft_pin(true)
        .prefer_local(true);
    client
        .put_with_policy("policy", b"policy!", &policy)
        .expect("policy put should succeed");
    client
        .put_in_tenant_with_policy("tenant-b", "policy", b"tenant-policy", &policy)
        .expect("tenant policy put should succeed");

    let mut source = [0u8; 128];
    source[..5].copy_from_slice(b"from!");
    source[16..22].copy_from_slice(b"tenant");
    source[32..39].copy_from_slice(b"policy!");
    source[48..56].copy_from_slice(b"tpolicy!");
    source[64..69].copy_from_slice(b"batch");
    source[80..86].copy_from_slice(b"buffer");
    assert!(matches!(
        client.put_from("null", ptr::null(), 4),
        Err(StoreError::Allocator(_))
    ));
    let outside = [7u8; 4];
    assert!(matches!(
        client.put_from("outside", outside.as_ptr().cast(), outside.len()),
        Err(StoreError::Allocator(_))
    ));
    assert!(matches!(
        client.register_buffer(source.as_mut_ptr().cast(), 0),
        Err(StoreError::Allocator(_))
    ));
    client
        .register_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("buffer register should succeed");
    client
        .put_from("from", source.as_ptr().cast(), 5)
        .expect("put_from should succeed");
    client
        .put_from_in_tenant(
            "tenant-b",
            "from",
            unsafe { source.as_ptr().add(16).cast() },
            6,
        )
        .expect("tenant put_from should succeed");
    client
        .put_from_with_policy(
            "from-policy",
            unsafe { source.as_ptr().add(32).cast() },
            7,
            &policy,
        )
        .expect("policy put_from should succeed");
    client
        .put_from_in_tenant_with_policy(
            "tenant-b",
            "from-policy",
            unsafe { source.as_ptr().add(48).cast() },
            8,
            &policy,
        )
        .expect("tenant policy put_from should succeed");

    let batch_routes = client
        .batch_put(&[
            PutRequest::new("batch-a", b"alpha"),
            PutRequest::new("batch-b", b"bravo")
                .tenant("tenant-b")
                .replication(ReplicationPolicy::new().replica_count(1)),
        ])
        .expect("batch_put should succeed");
    assert_eq!(batch_routes.len(), 2);

    let batch_from_routes = client
        .batch_put_from(&[
            PutFromRequest::new("batch-from-a", unsafe { source.as_ptr().add(64).cast() }, 5),
            PutFromRequest::new("batch-from-b", unsafe { source.as_ptr().add(80).cast() }, 6)
                .tenant("tenant-b"),
        ])
        .expect("batch_put_from should succeed");
    assert_eq!(batch_from_routes.len(), 2);

    let slices_a = [b"multi".as_slice(), b"-a".as_slice()];
    let slices_b = [b"multi".as_slice(), b"-tenant".as_slice()];
    let multi_routes = client
        .batch_put_from_multi_buffers(&[
            MultiBufferPutRequest::new("multi-a", &slices_a),
            MultiBufferPutRequest::new("multi-b", &slices_b)
                .tenant("tenant-b")
                .replication(ReplicationPolicy::new().replica_count(1)),
        ])
        .expect("multi-buffer put should succeed");
    assert_eq!(multi_routes.len(), 2);

    assert_eq!(
        client.get_size("plain").expect("plain size should exist"),
        plain.replicas[0].length as usize
    );
    assert_eq!(
        client
            .get_size_in_tenant("tenant-b", "plain")
            .expect("tenant size should exist"),
        tenant_plain.replicas[0].length as usize
    );
    assert!(client.is_exist("plain").expect("plain should exist"));
    assert!(client
        .is_exist_in_tenant("tenant-b", "plain")
        .expect("tenant plain should exist"));
    assert_eq!(
        client
            .batch_is_exist(&[
                ObjectRef::new("plain"),
                ObjectRef::new("plain").tenant("tenant-b"),
                ObjectRef::new("missing"),
            ])
            .expect("batch exist should succeed"),
        vec![true, true, false]
    );

    let queried = client
        .query_route("plain")
        .expect("query should succeed")
        .expect("plain route should exist");
    assert_eq!(queried.key, client.scoped_key("tenant-a", "plain"));
    let queried_tenant = client
        .query_route_in_tenant("tenant-b", "plain")
        .expect("tenant query should succeed")
        .expect("tenant route should exist");
    assert_eq!(queried_tenant.key, client.scoped_key("tenant-b", "plain"));
    assert_eq!(queried_tenant.namespace, tenant_plain.namespace);
    assert_eq!(queried_tenant.logical_key, tenant_plain.logical_key);
    assert_eq!(queried_tenant.canonical_key, tenant_plain.canonical_key);
    assert_eq!(queried_tenant.sharing_scope, tenant_plain.sharing_scope);
    assert_eq!(queried_tenant.qos_tier, tenant_plain.qos_tier);

    let queried_scope = client
        .query_route_in_scope(
            &NamespaceScope::with_defaults(Some("tenant-b"), None, None),
            "plain",
        )
        .expect("scope query should succeed")
        .expect("scope route should exist");
    assert_eq!(queried_scope.key, queried_tenant.key);
    let queried_object = client
        .query_route_by_object_id(&LogicalObjectId::new(
            NamespaceScope::with_defaults(Some("tenant-b"), None, None),
            "plain",
        ))
        .expect("object query should succeed")
        .expect("object route should exist");
    assert_eq!(queried_object.key, queried_tenant.key);
    let tenant_b_scope = NamespaceScope::with_defaults(Some("tenant-b"), None, None);
    let scoped_routes = client
        .list_routes_in_scope(&tenant_b_scope)
        .expect("scope listing should succeed");
    assert!(scoped_routes
        .iter()
        .any(|route| route.key == queried_tenant.key));
    assert!(scoped_routes
        .iter()
        .all(|route| route.namespace.as_ref() == Some(&tenant_b_scope)));

    let tenant_b_reuse = mooncake_store_core::ReuseIdentity::new(
        "tenant-b",
        "default",
        "tenant-b",
        "tenant-b/default/default/plain",
    );
    let reuse_candidates = client
        .list_reuse_candidates(&tenant_b_reuse)
        .expect("reuse lookup should succeed");
    assert!(reuse_candidates
        .iter()
        .any(|route| route.key == queried_tenant.key));
    assert!(reuse_candidates
        .iter()
        .all(|route| route.namespace.as_ref() == Some(&tenant_b_scope)));

    let tenant_a_reuse = mooncake_store_core::ReuseIdentity::new(
        "tenant-a",
        "default",
        "tenant-a",
        "tenant-a/default/default/plain",
    );
    let tenant_a_candidates = client
        .list_reuse_candidates(&tenant_a_reuse)
        .expect("tenant-a reuse lookup should succeed");
    assert!(tenant_a_candidates
        .iter()
        .any(|route| route.key == queried.key));
    assert!(tenant_a_candidates
        .iter()
        .all(|route| route.namespace.as_ref()
            == Some(&NamespaceScope::with_defaults(Some("tenant-a"), None, None))));
    assert!(tenant_a_candidates
        .iter()
        .all(|route| route.key != queried_tenant.key));

    let mut direct_insert = queried.clone();
    direct_insert.key = client.scoped_key("tenant-a", "cas-direct");
    direct_insert.version = queried.version.next();
    assert!(
        client
            .cas_route("cas-direct", None, Some(&direct_insert))
            .expect("cas insert should succeed")
            .applied
    );
    assert!(
        client
            .cas_route("cas-direct", Some(direct_insert.version), None)
            .expect("cas delete should succeed")
            .applied
    );

    let mut tenant_insert = queried_tenant.clone();
    tenant_insert.key = client.scoped_key("tenant-b", "cas-tenant");
    tenant_insert.version = queried_tenant.version.next();
    assert!(
        client
            .cas_route_in_tenant("tenant-b", "cas-tenant", None, Some(&tenant_insert))
            .expect("tenant cas insert should succeed")
            .applied
    );

    let batch_get = client
        .batch_get(&[
            ObjectRef::new("plain"),
            ObjectRef::new("from"),
            ObjectRef::new("plain").tenant("tenant-b"),
        ])
        .expect("batch_get should succeed");
    assert_eq!(batch_get[0], b"hello");
    assert_eq!(batch_get[1], b"from!");
    assert_eq!(batch_get[2], b"world");

    let batch_get_buffer = client
        .batch_get_buffer(&[ObjectRef::new("policy"), ObjectRef::new("from-policy")])
        .expect("batch_get_buffer should succeed");
    assert_eq!(batch_get_buffer[0], b"policy!");
    assert_eq!(batch_get_buffer[1], b"policy!");

    let mut get_plain = [0u8; 8];
    let plain_size = client
        .get_into("plain", &mut get_plain)
        .expect("get_into should succeed");
    assert_eq!(plain_size, 5);
    assert_eq!(&get_plain[..plain_size], b"hello");

    let mut get_tenant = [0u8; 8];
    let tenant_size = client
        .get_into_in_tenant("tenant-b", "plain", &mut get_tenant)
        .expect("tenant get_into should succeed");
    assert_eq!(tenant_size, 5);
    assert_eq!(&get_tenant[..tenant_size], b"world");

    let mut batch_into_a = [0u8; 8];
    let mut batch_into_b = [0u8; 8];
    let batch_sizes = client
        .batch_get_into(&mut [
            GetRequest::new("from", &mut batch_into_a),
            GetRequest::new("from", &mut batch_into_b).tenant("tenant-b"),
        ])
        .expect("batch_get_into should succeed");
    assert_eq!(batch_sizes, vec![5, 6]);
    assert_eq!(&batch_into_a[..5], b"from!");
    assert_eq!(&batch_into_b[..6], b"tenant");

    let mut shard_left = [0u8; 3];
    let mut shard_right = [0u8; 4];
    let mut shard_refs: [&mut [u8]; 2] = [&mut shard_left, &mut shard_right];
    let multi_sizes = client
        .batch_get_into_multi_buffers(&mut [MultiBufferGetRequest::new("policy", &mut shard_refs)])
        .expect("multi-buffer get should succeed");
    assert_eq!(multi_sizes, vec![7]);
    assert_eq!(&shard_left, b"pol");
    assert_eq!(&shard_right, b"icy!");

    client
        .remove("plain", false)
        .expect("remove should succeed");
    client
        .remove_in_tenant("tenant-b", "plain", false)
        .expect("tenant remove should succeed");
    client
        .batch_remove(
            &[
                ObjectRef::new("batch-a"),
                ObjectRef::new("batch-b").tenant("tenant-b"),
                ObjectRef::new("batch-from-b").tenant("tenant-b"),
            ],
            false,
        )
        .expect("batch_remove should succeed");
    assert!(!client.is_exist("plain").expect("plain should be gone"));
    assert!(!client
        .is_exist_in_tenant("tenant-b", "plain")
        .expect("tenant plain should be gone"));

    client
        .unregister_buffer(source.as_mut_ptr().cast(), source.len())
        .expect("buffer unregister should succeed");
}

#[test]
fn local_control_plane_and_state_adapters_cover_single_and_batch_paths() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("adapter-segment"));
    let mut client = StoreClientBuilder::new(metadata.clone(), "adapter-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config_with_bytes(256))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .register_local_memory()
        .expect("local memory should register");
    let route = client
        .put_in_tenant("tenant-z", "alpha", b"payload")
        .expect("seed put should succeed");

    let namespace = metadata.route_namespace();
    let authority = client.runtime_id().stable_id.clone();
    let scoped_key = client.scoped_key("tenant-z", "alpha");

    let local_authority = LocalAuthorityAdapter {
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
        route_write_gate: test_route_write_gate(),
    };
    assert_eq!(
        local_authority
            .get_route(&namespace, &authority, &scoped_key)
            .expect("single authority get should succeed"),
        Some(route.clone())
    );
    assert_eq!(
        local_authority
            .batch_get_routes(
                &namespace,
                &authority,
                &[scoped_key.clone(), ObjectKey::new("tenant-z::missing")]
            )
            .len(),
        2
    );
    assert_eq!(
        local_authority
            .list_routes_by_replica_owner(&namespace, &authority, client.runtime_id())
            .expect("list by owner should succeed")
            .len(),
        1
    );

    let mut updated = route.clone();
    updated.version = route.version.next();
    assert!(
        local_authority
            .compare_and_swap_route(
                &namespace,
                &authority,
                &scoped_key,
                Some(route.version),
                Some(&updated),
            )
            .expect("single authority cas should succeed")
            .applied
    );
    let cas_many = local_authority.batch_compare_and_swap_routes(
        &namespace,
        &authority,
        &[
            RouteCasRequest {
                key: scoped_key.clone(),
                expected: Some(updated.version),
                next: Some(route.clone()),
            },
            RouteCasRequest {
                key: ObjectKey::new("tenant-z::ghost"),
                expected: Some(RouteVersion(999)),
                next: None,
            },
        ],
    );
    assert!(
        cas_many[0]
            .as_ref()
            .expect("first batch cas should decode")
            .applied
    );
    assert!(
        !cas_many[1]
            .as_ref()
            .expect("second batch cas should decode")
            .applied
    );

    let replace_key = ObjectKey::new("tenant-z::replaced");
    let mut replaced_route = route.clone();
    replaced_route.key = replace_key.clone();
    replaced_route.version = route.version.next();
    local_authority
        .replace_route(&namespace, &authority, &replace_key, Some(&replaced_route))
        .expect("single replace should succeed");
    let replaced = local_authority.batch_get_routes(
        &namespace,
        &authority,
        std::slice::from_ref(&replace_key),
    );
    assert!(replaced[0]
        .as_ref()
        .expect("replaced route should decode")
        .is_some());
    let replace_many = local_authority.batch_replace_routes(
        &namespace,
        &authority,
        &[RouteCasRequest {
            key: replace_key.clone(),
            expected: None,
            next: None,
        }],
    );
    assert!(replace_many[0].is_ok());

    let missing_authority = ClientStableId::new("missing-authority");
    let missing_get = local_authority.batch_get_routes(
        &namespace,
        &missing_authority,
        std::slice::from_ref(&scoped_key),
    );
    assert!(matches!(missing_get[0], Err(StoreError::NotFound(_))));
    let missing_cas = local_authority.batch_compare_and_swap_routes(
        &namespace,
        &missing_authority,
        &[RouteCasRequest {
            key: scoped_key.clone(),
            expected: None,
            next: Some(route.clone()),
        }],
    );
    assert!(matches!(missing_cas[0], Err(StoreError::NotFound(_))));
    let missing_replace = local_authority.batch_replace_routes(
        &namespace,
        &missing_authority,
        &[RouteCasRequest {
            key: scoped_key.clone(),
            expected: None,
            next: None,
        }],
    );
    assert!(matches!(missing_replace[0], Err(StoreError::NotFound(_))));

    let local_allocator = LocalAllocatorAdapter {
        runtime: client.runtime_id().clone(),
        allocator: client.allocator.clone(),
        storage_owner: client.storage_owner.clone(),
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
        transfer_stall_timeout: Duration::from_secs(1),
        request_timeout_override: None,
        allocation_lifecycle: AllocationLifecycleConfig::default(),
    };
    let primary = client.segment_name().expect("primary segment should exist");
    let single_reservation = local_allocator
        .reserve_specific(client.runtime_id(), &primary, 8)
        .expect("single reserve_specific should succeed");
    local_allocator
        .release(
            client.runtime_id(),
            &primary,
            single_reservation.offset_bytes,
            single_reservation.length_bytes,
            single_reservation.allocation_id,
        )
        .expect("single allocator release should succeed");
    let wrong_owner = ClientRuntimeId::new("wrong-owner", ClientEpoch(9));
    assert!(matches!(
        local_allocator.reserve_any(&wrong_owner, 8),
        Err(StoreError::InvalidState(_))
    ));
    assert!(matches!(
        local_allocator.reserve_specific(&wrong_owner, &primary, 8),
        Err(StoreError::InvalidState(_))
    ));
    assert!(matches!(
        local_allocator.release(&wrong_owner, &primary, 0, 8, 0),
        Err(StoreError::InvalidState(_))
    ));

    let draining_authority = LocalAuthorityAdapter {
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Draining),
        route_write_gate: test_route_write_gate(),
    };
    assert_eq!(
        draining_authority
            .get_route(&namespace, &authority, &scoped_key)
            .expect("draining authority should still serve reads"),
        Some(route.clone())
    );
    assert!(matches!(
        draining_authority.compare_and_swap_route(
            &namespace,
            &authority,
            &scoped_key,
            Some(route.version),
            Some(&updated),
        ),
        Err(StoreError::InvalidState(_))
    ));
    let draining_replace = draining_authority.batch_replace_routes(
        &namespace,
        &authority,
        &[RouteCasRequest {
            key: scoped_key.clone(),
            expected: None,
            next: Some(route.clone()),
        }],
    );
    assert!(matches!(
        draining_replace[0],
        Err(StoreError::InvalidState(_))
    ));

    let draining_allocator = LocalAllocatorAdapter {
        runtime: client.runtime_id().clone(),
        allocator: client.allocator.clone(),
        storage_owner: client.storage_owner.clone(),
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Draining),
        transfer_stall_timeout: Duration::from_secs(1),
        request_timeout_override: None,
        allocation_lifecycle: AllocationLifecycleConfig::default(),
    };
    assert!(matches!(
        draining_allocator.reserve_any(client.runtime_id(), 8),
        Err(StoreError::InvalidState(_))
    ));
    assert!(draining_allocator
        .batch_reserve_any(client.runtime_id(), &[8, 8])
        .into_iter()
        .all(|result| matches!(result, Err(StoreError::InvalidState(_)))));

    let lease = client.lease().clone();
    let control = client.control_client.clone();
    let rpc_get = control
        .batch_get_routes(
            &lease,
            &namespace,
            &authority,
            std::slice::from_ref(&scoped_key),
        )
        .expect("rpc batch get should succeed");
    assert!(rpc_get[0]
        .as_ref()
        .expect("rpc route should decode")
        .is_some());

    let mut rpc_updated = route.clone();
    rpc_updated.version = route.version.next();
    let rpc_cas = control
        .batch_compare_and_swap_routes(
            &lease,
            &namespace,
            &authority,
            &[RouteCasRequest {
                key: scoped_key.clone(),
                expected: Some(route.version),
                next: Some(rpc_updated.clone()),
            }],
        )
        .expect("rpc batch cas should succeed");
    assert!(rpc_cas[0].as_ref().expect("rpc cas should decode").applied);
    let rpc_list = control
        .list_routes_by_replica_owner(&lease, &namespace, &authority, client.runtime_id())
        .expect("rpc list should succeed");
    assert_eq!(rpc_list.len(), 1);
    let rpc_replace = control
        .batch_replace_routes(
            &lease,
            &namespace,
            &authority,
            &[RouteCasRequest {
                key: scoped_key.clone(),
                expected: None,
                next: Some(route.clone()),
            }],
        )
        .expect("rpc batch replace should succeed");
    assert!(rpc_replace[0].is_ok());

    let rpc_reservations = control
        .batch_reserve_any(&lease, client.runtime_id(), &[8, 16])
        .expect("rpc reserve_any should succeed");
    let rpc_reservations = rpc_reservations
        .into_iter()
        .map(|result| result.expect("reserve_any item should succeed"))
        .collect::<Vec<_>>();
    let rpc_specific = control
        .batch_reserve_specific(
            &lease,
            client.runtime_id(),
            &[crate::control_plane::ReserveSpecificOp {
                segment_name: primary.clone(),
                length_bytes: 8,
            }],
        )
        .expect("rpc reserve_specific should succeed");
    let rpc_specific = rpc_specific[0]
        .as_ref()
        .expect("reserve_specific item should succeed")
        .clone();
    let release_results = control
        .batch_release(
            &lease,
            client.runtime_id(),
            &[
                ReleaseOp {
                    segment_name: rpc_reservations[0].segment_name.clone(),
                    offset_bytes: rpc_reservations[0].offset_bytes,
                    length_bytes: rpc_reservations[0].length_bytes,
                    allocation_id: rpc_reservations[0].allocation_id,
                },
                ReleaseOp {
                    segment_name: rpc_reservations[1].segment_name.clone(),
                    offset_bytes: rpc_reservations[1].offset_bytes,
                    length_bytes: rpc_reservations[1].length_bytes,
                    allocation_id: rpc_reservations[1].allocation_id,
                },
                ReleaseOp {
                    segment_name: rpc_specific.segment_name.clone(),
                    offset_bytes: rpc_specific.offset_bytes,
                    length_bytes: rpc_specific.length_bytes,
                    allocation_id: rpc_specific.allocation_id,
                },
            ],
        )
        .expect("rpc release should succeed");
    assert!(release_results.iter().all(|result| result.is_ok()));

    let wrong_reserve = control
        .batch_reserve_any(&lease, &wrong_owner, &[8])
        .expect("wrong-owner reserve should still reply");
    assert!(matches!(wrong_reserve[0], Err(StoreError::InvalidState(_))));
    let wrong_release = control
        .batch_release(
            &lease,
            &wrong_owner,
            &[ReleaseOp {
                segment_name: primary.clone(),
                offset_bytes: 0,
                length_bytes: 8,
                allocation_id: 0,
            }],
        )
        .expect("wrong-owner release should still reply");
    assert!(matches!(wrong_release[0], Err(StoreError::InvalidState(_))));
    client
        .enter_draining()
        .expect("client should enter draining");
    let draining_rpc_get = control
        .batch_get_routes(
            &client.lease(),
            &namespace,
            &authority,
            std::slice::from_ref(&scoped_key),
        )
        .expect("draining rpc get should still reply");
    assert!(draining_rpc_get[0]
        .as_ref()
        .expect("draining route get should decode")
        .is_some());
    let draining_rpc_cas = control
        .batch_compare_and_swap_routes(
            &client.lease(),
            &namespace,
            &authority,
            &[RouteCasRequest {
                key: scoped_key.clone(),
                expected: None,
                next: Some(route.clone()),
            }],
        )
        .expect("draining rpc cas should still reply");
    assert!(matches!(
        draining_rpc_cas[0],
        Err(StoreError::InvalidState(_))
    ));
    let draining_rpc_reserve = control
        .batch_reserve_any(&client.lease(), client.runtime_id(), &[8])
        .expect("draining reserve should still reply");
    assert!(matches!(
        draining_rpc_reserve[0],
        Err(StoreError::InvalidState(_))
    ));
    let missing_rpc_get = control
        .batch_get_routes(
            &client.lease(),
            &namespace,
            &missing_authority,
            std::slice::from_ref(&scoped_key),
        )
        .expect("missing authority get should still reply");
    assert!(matches!(missing_rpc_get[0], Err(StoreError::NotFound(_))));
}

#[test]
fn runtime_alloc_helper_methods_cover_empty_batches_and_mismatch_paths() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("alloc-helper-segment"));
    let client = StoreClientBuilder::new(metadata, "alloc-helper-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport.clone())
        .transport_factory(transport.factory())
        .local_memory(storage_config_with_bytes(256))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    client
        .register_local_memory()
        .expect("local memory should register");

    assert_eq!(client.default_replica_count(), 1);
    let _planner = client.request_placement_planner();
    assert_eq!(
        client.scoped_key("tenant-a", "alpha"),
        ObjectKey::new("tenant-a::alpha")
    );
    assert_eq!(
        client
            .transport()
            .expect("transport should exist")
            .segment_name()
            .expect("transport segment should exist"),
        "alloc-helper-segment"
    );
    assert_eq!(
        client
            .transport_factory()
            .expect("transport factory should exist")
            .create("alloc-helper-factory")
            .expect("factory transport should build")
            .segment_name()
            .expect("factory segment should exist"),
        "alloc-helper-factory"
    );

    let empty_reservations = client
        .reserve_storage_runtime_segments_batch(&[])
        .expect("empty reserve batch should succeed");
    assert!(empty_reservations.is_empty());
    client
        .release_segment_allocations_batch(&[])
        .expect("empty release batch should succeed");
    client
        .flush_due_reclaims()
        .expect("flush_due_reclaims should accept empty queue");
    client
        .flush_all_reclaims()
        .expect("flush_all_reclaims should accept empty queue");

    let reclaim_reservation = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("reclaim reservation should succeed");
    {
        let mut state = client.state.lock();
        state.pending_reclaims.push_back(PendingReclaim {
            due_at_ms: 0,
            policy_rank: 1,
            tenant: "tenant-a".to_string(),
            qos_tier: "default".to_string(),
            storage_runtime: ClientRuntimeId::new("stale-owner", ClientEpoch(1)),
            segment_name: SegmentName::new("stale-segment"),
            offset_bytes: 0,
            length_bytes: 16,
            allocation_id: 0,
            route_key: ObjectKey(String::new()),
            cold_backing: None,
        });
        state.pending_reclaims.push_back(PendingReclaim {
            due_at_ms: 0,
            policy_rank: 1,
            tenant: "tenant-a".to_string(),
            qos_tier: "default".to_string(),
            storage_runtime: client.runtime_id().clone(),
            segment_name: reclaim_reservation.segment_name.clone(),
            offset_bytes: reclaim_reservation.offset_bytes,
            length_bytes: reclaim_reservation.length_bytes,
            allocation_id: 0,
            route_key: ObjectKey(String::new()),
            cold_backing: None,
        });
        state.pending_reclaims.push_back(PendingReclaim {
            due_at_ms: 0,
            policy_rank: 1,
            tenant: "tenant-a".to_string(),
            qos_tier: "default".to_string(),
            storage_runtime: client.runtime_id().clone(),
            segment_name: reclaim_reservation.segment_name.clone(),
            offset_bytes: reclaim_reservation.offset_bytes,
            length_bytes: reclaim_reservation.length_bytes,
            allocation_id: 0,
            route_key: ObjectKey(String::new()),
            cold_backing: None,
        });
    }
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    client
        .flush_due_reclaims()
        .expect("flush_due_reclaims should skip unavailable and duplicate cleanup releases");
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "local reclaim should still release reserved bytes"
    );
    assert!(
        client.state.lock().pending_reclaims.is_empty(),
        "due reclaim queue should be drained after flush"
    );

    let reclaim_all_reservation = client
        .reserve_segment_allocation(client.runtime_id(), None, 24, true)
        .expect("flush_all reclaim reservation should succeed");
    {
        let mut state = client.state.lock();
        for _ in 0..2 {
            state.pending_reclaims.push_back(PendingReclaim {
                due_at_ms: now_ms().saturating_add(60_000),
                policy_rank: 1,
                tenant: "tenant-a".to_string(),
                qos_tier: "default".to_string(),
                storage_runtime: client.runtime_id().clone(),
                segment_name: reclaim_all_reservation.segment_name.clone(),
                offset_bytes: reclaim_all_reservation.offset_bytes,
                length_bytes: reclaim_all_reservation.length_bytes,
                allocation_id: 0,
                route_key: ObjectKey(String::new()),
                cold_backing: None,
            });
        }
    }
    assert_eq!(client.allocator.lock().usage_bytes().0, 24);
    client
        .flush_all_reclaims()
        .expect("flush_all_reclaims should treat duplicate queue cleanup as idempotent");
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "flush_all_reclaims should reclaim the queued local reservation"
    );
    assert!(
        client.state.lock().pending_reclaims.is_empty(),
        "flush_all_reclaims should drain the entire queue"
    );
}

#[test]
fn pending_reclaims_split_cold_backing_from_hot_replica_releases() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("split-reclaim-segment"));
    let client = StoreClientBuilder::new(metadata, "split-reclaim-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config_with_bytes(256))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    let hot_owner = client.runtime_id().clone();
    let cold_owner = ClientRuntimeId::new("split-reclaim-cold-owner", ClientEpoch(7));
    let route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("tenant-a::cold-delete"),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some("default".to_string()),
        version: RouteVersion(3),
        state: mooncake_store_core::RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: hot_owner.clone(),
            segment_name: SegmentName::new("split-reclaim-hot-segment"),
            allocation_id: None,
            offset: Some(8),
            segment_offset: 8,
            length: 16,
            checksum: Some(11),
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: Some(mooncake_store_core::ColdBackingRoute {
            owner: cold_owner.clone(),
            cold_tier_id: "split-reclaim-ssd".to_string(),
            object_locator: "split-reclaim-object".to_string(),
            length: 16,
            checksum: Some(11),
            state: mooncake_store_core::ColdBackingState::Materialized,
            replicas: Vec::new(),
        }),
        nof_backing: None,
    };

    let pending = client
        .pending_reclaims_for_route(&route, 123)
        .expect("pending reclaims should build");
    assert_eq!(pending.len(), 2, "hot and cold cleanup should be separate");
    let hot = pending
        .iter()
        .find(|reclaim| reclaim.cold_backing.is_none())
        .expect("hot allocation reclaim should exist");
    assert_eq!(hot.storage_runtime, hot_owner);
    assert_eq!(
        hot.segment_name,
        SegmentName::new("split-reclaim-hot-segment")
    );
    assert_eq!(hot.offset_bytes, 8);
    assert_eq!(hot.length_bytes, 16);

    let cold = pending
        .iter()
        .find(|reclaim| reclaim.cold_backing.is_some())
        .expect("cold backing cleanup reclaim should exist");
    assert_eq!(cold.storage_runtime, cold_owner);
    assert_eq!(
        cold.segment_name,
        SegmentName::new("__cold_backing_cleanup__")
    );
    assert_eq!(cold.offset_bytes, 0);
    assert_eq!(cold.length_bytes, 16);
    assert_eq!(
        cold.cold_backing
            .as_ref()
            .expect("cold reclaim should carry backing")
            .object_locator,
        "split-reclaim-object"
    );
}

#[test]
fn flush_due_reclaims_skips_duplicate_remote_release() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("remote-reclaim-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("remote-reclaim-writer-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "remote-reclaim-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let writer = StoreClientBuilder::new(metadata, "remote-reclaim-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(storage_config_with_bytes(0))
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    storage
        .register_local_memory()
        .expect("storage registration should succeed");
    writer
        .register_local_memory()
        .expect("writer registration should succeed");
    wait_for_membership_convergence(&[&storage, &writer]);

    let reservation = storage
        .reserve_segment_allocation(storage.runtime_id(), None, 16, true)
        .expect("storage reservation should succeed");
    let usage_before_reclaim = storage.allocator.lock().usage_bytes().0;
    assert!(
        usage_before_reclaim > 0,
        "remote storage reservation should consume allocator bytes"
    );

    {
        let mut state = writer.state.lock();
        for _ in 0..2 {
            state.pending_reclaims.push_back(PendingReclaim {
                due_at_ms: 0,
                policy_rank: 1,
                tenant: "tenant-a".to_string(),
                qos_tier: "default".to_string(),
                storage_runtime: storage.runtime_id().clone(),
                segment_name: reservation.segment_name.clone(),
                offset_bytes: reservation.offset_bytes,
                length_bytes: reservation.length_bytes,
                allocation_id: 0,
                route_key: ObjectKey(String::new()),
                cold_backing: None,
            });
        }
    }

    writer
        .flush_due_reclaims()
        .expect("flush_due_reclaims should treat duplicate remote cleanup as idempotent");
    assert_eq!(
        storage.allocator.lock().usage_bytes().0,
        0,
        "remote duplicate reclaim should still free the reserved bytes"
    );
    assert!(
        writer.state.lock().pending_reclaims.is_empty(),
        "writer reclaim queue should be drained after duplicate remote cleanup"
    );
}

#[test]
fn reservation_target_metadata_failure_releases_all_reserve_paths() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let metadata = Arc::new(RecoverableMetadataBackend::new(inner));
    let storage_transport = Arc::new(TestTransport::new("reservation-target-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("reservation-target-writer-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "reservation-target-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(256))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "reservation-target-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    storage
        .register_local_memory()
        .expect("storage memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&storage, &writer]);

    let segment = storage
        .segment_name()
        .expect("storage segment should exist");
    metadata
        .unpublish_segment(storage.runtime_id(), &segment)
        .expect("segment metadata should be removed after the storage allocator is live");

    let assert_released = |result: Result<ReplicaWriteTarget>| {
        assert!(matches!(result, Err(StoreError::NotFound(_))));
        assert_eq!(
            storage.allocator.lock().usage_bytes().0,
            0,
            "a reservation whose target metadata cannot be resolved must be released"
        );
    };

    assert_released(
        writer
            .reserve_storage_runtime_segment(storage.runtime_id(), 16, false)
            .map(|(target, _)| target),
    );
    assert_released(
        writer
            .reserve_specific_segment(storage.runtime_id(), &segment, 16, false)
            .map(|(target, _)| target),
    );
    let any_batch = writer
        .reserve_storage_runtime_segments_batch(&[StorageRuntimeReservationRequest {
            storage_runtime: storage.runtime_id().clone(),
            segment_name: None,
            length_bytes: 16,
            require_local_memory: false,
        }])
        .expect("remote reserve_any batch should return per-item results");
    assert_released(
        any_batch
            .into_iter()
            .next()
            .expect("one any batch result")
            .map(|(target, _)| target),
    );
    let specific_batch = writer
        .reserve_storage_runtime_segments_batch(&[StorageRuntimeReservationRequest {
            storage_runtime: storage.runtime_id().clone(),
            segment_name: Some(segment.clone()),
            length_bytes: 16,
            require_local_memory: false,
        }])
        .expect("remote reserve_specific batch should return per-item results");
    assert_released(
        specific_batch
            .into_iter()
            .next()
            .expect("one specific batch result")
            .map(|(target, _)| target),
    );

    {
        let mut allocator = storage.allocator.lock();
        allocator
            .segments
            .get_mut(&segment)
            .expect("local segment allocator should exist")
            .announcement
            .owner = ClientRuntimeId::new("stale-target-owner", ClientEpoch(1));
    }
    let local_batch = storage
        .reserve_storage_runtime_segments_batch(&[StorageRuntimeReservationRequest {
            storage_runtime: storage.runtime_id().clone(),
            segment_name: None,
            length_bytes: 16,
            require_local_memory: true,
        }])
        .expect("local reserve batch should return a per-item result");
    assert!(matches!(
        local_batch
            .into_iter()
            .next()
            .expect("one local batch result"),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        storage.allocator.lock().usage_bytes().0,
        0,
        "local batch cleanup must release the reservation after target lookup fails"
    );
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(&metrics, "reservation_rollback", "released", 5);
}

#[test]
fn partial_replica_reservation_is_released_when_required_segment_lookup_fails() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("partial-reserve-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("partial-reserve-writer-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "partial-reserve-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let writer = StoreClientBuilder::new(metadata, "partial-reserve-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    storage
        .register_local_memory()
        .expect("storage memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&storage, &writer]);

    let segment = storage
        .segment_name()
        .expect("storage segment should exist");
    let policy = writer
        .resolve_replication_policy(Some(
            &ReplicationPolicy::new()
                .replica_count(2)
                .preferred_segments([segment.0.as_str(), "missing-required-segment"]),
        ))
        .expect("replication policy should resolve");
    let result =
        writer.reserve_replica_targets(&ObjectRef::new("partial-reserve-key"), 16, &policy);

    assert!(matches!(result, Err(StoreError::NotFound(_))));
    assert_eq!(
        storage.allocator.lock().usage_bytes().0,
        0,
        "a later required-segment lookup failure must roll back earlier reservations"
    );
}

#[test]
fn failed_unresolved_reservation_reclaim_is_retried_until_release_succeeds() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("retry-pending-reclaim-segment"));
    let client = StoreClientBuilder::new(metadata, "retry-pending-reclaim-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let reservation = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("local reservation should succeed");
    let detached_segment = client
        .allocator
        .lock()
        .segments
        .remove(&reservation.segment_name)
        .expect("reserved segment should be removable for fault injection");
    client.release_unresolved_reservation(&reservation);
    assert_eq!(
        client.state.lock().pending_reclaims.len(),
        1,
        "a failed immediate cleanup must enter the retryable reclaim queue"
    );
    assert!(client.flush_due_reclaims().is_err());
    assert_eq!(
        client.state.lock().pending_reclaims.len(),
        1,
        "a retry failure must keep the unresolved reservation queued"
    );
    client
        .allocator
        .lock()
        .segments
        .insert(reservation.segment_name.clone(), detached_segment);

    client
        .flush_due_reclaims()
        .expect("reclaim should retry after the owner is reachable again");
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    assert!(
        client.state.lock().pending_reclaims.is_empty(),
        "successful retry should drain the queued reservation cleanup"
    );
}

#[test]
fn failed_reclaim_retry_does_not_release_reused_allocation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("partial-reclaim-retry-segment"));
    let client = StoreClientBuilder::new(metadata, "partial-reclaim-retry-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let released = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("initial reservation should succeed");
    {
        let mut state = client.state.lock();
        state.enqueue_pending_reclaim(PendingReclaim {
            due_at_ms: 0,
            policy_rank: 1,
            tenant: client.default_tenant().to_string(),
            qos_tier: mooncake_store_core::DEFAULT_QOS_TIER.to_string(),
            storage_runtime: client.runtime_id().clone(),
            segment_name: released.segment_name.clone(),
            offset_bytes: released.offset_bytes,
            length_bytes: released.length_bytes,
            allocation_id: released.allocation_id,
            route_key: ObjectKey(String::new()),
            cold_backing: None,
        });
        state.enqueue_pending_reclaim(PendingReclaim {
            due_at_ms: 0,
            policy_rank: 1,
            tenant: client.default_tenant().to_string(),
            qos_tier: mooncake_store_core::DEFAULT_QOS_TIER.to_string(),
            storage_runtime: client.runtime_id().clone(),
            segment_name: SegmentName::new("missing-partial-reclaim-segment"),
            offset_bytes: 0,
            length_bytes: 16,
            allocation_id: 0,
            route_key: ObjectKey(String::new()),
            cold_backing: None,
        });
    }

    assert!(client.flush_due_reclaims().is_err());
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    {
        let pending = client.state.lock();
        assert_eq!(
            pending.pending_reclaims.len(),
            1,
            "only the failed reclaim should remain queued"
        );
        assert_eq!(
            pending.pending_reclaims[0].segment_name,
            SegmentName::new("missing-partial-reclaim-segment")
        );
    }

    let replacement = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("released span should be reusable");
    assert_eq!(replacement.offset_bytes, released.offset_bytes);
    assert!(client.flush_due_reclaims().is_err());
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "retrying a failed reclaim must not release a newer allocation that reused the offset"
    );
}

#[test]
fn ambiguous_reclaim_retry_does_not_release_reused_allocation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("ambiguous-reclaim-retry-segment"));
    let client = StoreClientBuilder::new(metadata, "ambiguous-reclaim-retry-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let released = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("initial reservation should succeed");
    let stale_release = AllocationReleaseRequest {
        storage_runtime: client.runtime_id().clone(),
        segment_name: released.segment_name.clone(),
        offset_bytes: released.offset_bytes,
        length_bytes: released.length_bytes,
        allocation_id: released.allocation_id,
    };
    client
        .release_segment_allocations_batch(std::slice::from_ref(&stale_release))
        .expect("simulate a release that completed before its reply was lost");

    let replacement = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("released span should be reusable");
    assert_eq!(replacement.offset_bytes, released.offset_bytes);
    client.enqueue_unresolved_reservation_reclaim(stale_release);

    client
        .flush_due_reclaims()
        .expect("a stale retry should be treated as already resolved");
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "an ambiguous retry must not release a newer allocation that reused the offset"
    );
}

#[test]
fn partial_reservation_rollback_queues_only_failed_releases() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("partial-rollback-segment"));
    let client = StoreClientBuilder::new(metadata, "partial-rollback-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let released = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("initial reservation should succeed");
    client.release_allocation_requests_or_enqueue(
        &[
            AllocationReleaseRequest {
                storage_runtime: client.runtime_id().clone(),
                segment_name: released.segment_name.clone(),
                offset_bytes: released.offset_bytes,
                length_bytes: released.length_bytes,
                allocation_id: released.allocation_id,
            },
            AllocationReleaseRequest {
                storage_runtime: client.runtime_id().clone(),
                segment_name: SegmentName::new("missing-partial-rollback-segment"),
                offset_bytes: 0,
                length_bytes: 16,
                allocation_id: 0,
            },
        ],
        "test_partial_reservation_rollback",
    );

    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    let pending = client.state.lock();
    assert_eq!(
        pending.pending_reclaims.len(),
        1,
        "a successful rollback must not be queued again"
    );
    assert_eq!(
        pending.pending_reclaims[0].segment_name,
        SegmentName::new("missing-partial-rollback-segment")
    );
}

#[test]
fn queued_reclaim_failure_does_not_fail_unrelated_put() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("reclaim-availability-segment"));
    let client = StoreClientBuilder::new(metadata, "reclaim-availability-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    client.enqueue_unresolved_reservation_reclaim(AllocationReleaseRequest {
        storage_runtime: client.runtime_id().clone(),
        segment_name: SegmentName::new("missing-reclaim-segment"),
        offset_bytes: 0,
        length_bytes: 16,
        allocation_id: 0,
    });

    client
        .put("unrelated-key", b"value")
        .expect("background reclaim failure must not fail an unrelated put");
    assert_eq!(
        client.state.lock().pending_reclaims.len(),
        1,
        "the failed cleanup must remain queued without blocking foreground I/O"
    );
}

#[test]
fn failed_cold_reclaim_is_requeued_for_retry() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("cold-reclaim-retry-segment"));
    let client = StoreClientBuilder::new(metadata, "cold-reclaim-retry-client")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    let cold_backing = mooncake_store_core::ColdBackingRoute {
        owner: client.runtime_id().clone(),
        cold_tier_id: "missing-cold-tier-device".to_string(),
        object_locator: "missing-cold-payload".to_string(),
        length: 16,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: Vec::new(),
    };
    client.state.lock().enqueue_pending_reclaim(PendingReclaim {
        due_at_ms: 0,
        policy_rank: 1,
        tenant: client.default_tenant().to_string(),
        qos_tier: mooncake_store_core::DEFAULT_QOS_TIER.to_string(),
        storage_runtime: client.runtime_id().clone(),
        segment_name: SegmentName::new("__cold_backing_cleanup__"),
        offset_bytes: 0,
        length_bytes: cold_backing.length,
        allocation_id: 0,
        route_key: ObjectKey::new("cold-reclaim-retry-key"),
        cold_backing: Some(cold_backing),
    });

    assert!(client.flush_due_reclaims().is_err());
    let pending = client.state.lock();
    assert_eq!(pending.pending_reclaims.len(), 1);
    assert!(
        pending.pending_reclaims[0].cold_backing.is_some(),
        "a transient cold-tier cleanup failure must remain queued for retry"
    );
}

#[test]
fn unresolved_reservation_reclaim_does_not_treat_suspect_owner_as_unavailable() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("suspect-reclaim-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("suspect-reclaim-writer-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "suspect-reclaim-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let writer = StoreClientBuilder::new(metadata, "suspect-reclaim-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    storage
        .register_local_memory()
        .expect("storage memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&storage, &writer]);

    let reservation = writer
        .reserve_segment_allocation(storage.runtime_id(), None, 16, false)
        .expect("remote reservation should succeed");
    assert_eq!(storage.allocator.lock().usage_bytes().0, 16);

    writer.mark_runtime_suspect(storage.runtime_id(), "test_release_transport_failure");
    writer.enqueue_unresolved_reservation_reclaim(AllocationReleaseRequest {
        storage_runtime: reservation.owner,
        segment_name: reservation.segment_name,
        offset_bytes: reservation.offset_bytes,
        length_bytes: reservation.length_bytes,
        allocation_id: reservation.allocation_id,
    });
    writer
        .flush_due_reclaims()
        .expect("reclaim should still contact a live owner while placement quarantines it");

    assert_eq!(
        storage.allocator.lock().usage_bytes().0,
        0,
        "placement quarantine must not masquerade as authoritative owner removal"
    );
    assert!(writer.state.lock().pending_reclaims.is_empty());
}

#[test]
fn unresolved_reservation_reclaim_drops_after_owner_is_confirmed_unavailable() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let metadata = Arc::new(RecoverableMetadataBackend::new(inner));
    let transport = Arc::new(TestTransport::new("unavailable-owner-writer-segment"));
    let writer = StoreClientBuilder::new(metadata, "unavailable-owner-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");

    let owner = ClientRuntimeId::new("unavailable-owner", ClientEpoch(1));
    let mut unreachable_owner = writer.lease.clone();
    unreachable_owner.runtime = owner.clone();
    unreachable_owner.endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:1".to_string(),
    );
    writer
        .live_client_cache
        .lock()
        .store(vec![unreachable_owner]);
    let reservation = SegmentReservation {
        owner: owner.clone(),
        segment_name: SegmentName::new("unavailable-owner-segment"),
        offset_bytes: 0,
        length_bytes: 16,
        allocation_id: 0,
    };

    writer.release_unresolved_reservation(&reservation);
    assert_eq!(
        writer.state.lock().pending_reclaims.len(),
        1,
        "an unreachable owner must retain the unresolved reservation cleanup"
    );

    writer.live_client_cache.lock().store(Vec::new());
    writer
        .flush_due_reclaims()
        .expect("a confirmed-unavailable owner should drain its reclaim entry");
    assert!(
        writer.state.lock().pending_reclaims.is_empty(),
        "the reclaim queue should stop retrying after the owner lease disappears"
    );
}

#[test]
fn failed_best_effort_reservation_release_is_queued_for_retry() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("best-effort-release-segment"));
    let client = StoreClientBuilder::new(metadata, "best-effort-release-client")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("client memory should register");

    let reservation = client
        .reserve_segment_allocation(client.runtime_id(), None, 16, true)
        .expect("local reservation should succeed");
    let target = client
        .replica_write_target(client.runtime_id(), &reservation.segment_name)
        .expect("local target should resolve");
    let detached_segment = client
        .allocator
        .lock()
        .segments
        .remove(&reservation.segment_name)
        .expect("reserved segment should be removable for fault injection");

    client.best_effort_release_reserved_allocations(
        std::slice::from_ref(&target),
        std::slice::from_ref(&reservation),
        "test_best_effort_release_failure",
    );
    assert_eq!(
        client.state.lock().pending_reclaims.len(),
        1,
        "a failed best-effort release must retain the reservation for retry"
    );

    client
        .allocator
        .lock()
        .segments
        .insert(reservation.segment_name.clone(), detached_segment);
    client
        .flush_due_reclaims()
        .expect("queued reservation cleanup should retry successfully");
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
}

#[test]
fn bounded_parallel_jobs_parallelize_and_preserve_order() {
    let inflight = Arc::new(AtomicUsize::new(0));
    let max_inflight = Arc::new(AtomicUsize::new(0));
    let jobs = vec![0usize, 1, 2, 3];
    let parallelism = std::thread::available_parallelism()
        .map(|value| value.get())
        .unwrap_or(1);

    let results = run_bounded_parallel_jobs(jobs, 2, {
        let inflight = inflight.clone();
        let max_inflight = max_inflight.clone();
        move |job| {
            let current = inflight.fetch_add(1, Ordering::SeqCst) + 1;
            max_inflight.fetch_max(current, Ordering::SeqCst);
            sleep(Duration::from_millis(20));
            inflight.fetch_sub(1, Ordering::SeqCst);
            job * 10
        }
    });

    assert_eq!(results, vec![0, 10, 20, 30]);
    if parallelism < 2 {
        assert_eq!(
            max_inflight.load(Ordering::SeqCst),
            1,
            "single-core fallback should stay on the serial path"
        );
        return;
    }
    assert!(
        max_inflight.load(Ordering::SeqCst) >= 2,
        "jobs should overlap when parallelism is greater than one"
    );
}

#[test]
fn bounded_parallel_jobs_handles_empty_and_single_job_inputs() {
    let empty_results = run_bounded_parallel_jobs::<usize, usize, _>(Vec::new(), 8, |job| job * 10);
    assert!(empty_results.is_empty());

    let single_results = run_bounded_parallel_jobs(vec![7usize], 8, |job| job * 10);
    assert_eq!(single_results, vec![70]);
}

#[test]
fn true_client_shrink_evacuates_live_routes_and_retires_segments() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("shrink-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("shrink-b-segment"));
    let router_transport = Arc::new(store_a_transport.peer("shrink-router-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("shrink-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "shrink-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "shrink-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "shrink-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata, "shrink-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&store_a, &store_b, &router, &reader]);

    let mut expected = BTreeMap::new();
    let mut owned_keys = Vec::new();
    for index in 0..32 {
        let key = format!("shrink-key-{index}");
        let value = format!("value-{index:02}").into_bytes();
        router
            .put_with_policy(&key, &value, &ReplicationPolicy::new().prefer_local(false))
            .expect("seed routed put should succeed");
        let route = router
            .query_route(&key)
            .expect("route query should succeed")
            .expect("seed route should exist");
        if route.replicas[0].owner == *store_a.runtime_id() {
            expected.insert(key.clone(), value);
            owned_keys.push(key);
        }
    }
    assert!(
        !owned_keys.is_empty(),
        "expected at least one object to land on store-a"
    );

    let migrated = store_a
        .evacuate_owned_replicas()
        .expect("true client shrink should succeed");
    assert_eq!(migrated, owned_keys.len());
    assert_eq!(store_a.lease().state, ClientLifecycleState::Draining);
    let remaining_segments = store_a
        .list_segments()
        .expect("segment listing should succeed");
    assert!(
        remaining_segments.is_empty(),
        "all drained local segments should retire after shrink: {remaining_segments:?}"
    );

    for key in owned_keys {
        let route = router
            .query_route(&key)
            .expect("post-shrink route query should succeed")
            .expect("post-shrink route should exist");
        assert!(
            route
                .replicas
                .iter()
                .all(|replica| replica.owner != *store_a.runtime_id()),
            "post-shrink route still references evacuated runtime"
        );
        assert_eq!(
            reader.get(&key).expect("reader get should succeed"),
            expected[&key]
        );
    }
}

#[test]
fn true_client_shrink_blocks_on_unreachable_route_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("shrink-dead-auth-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("shrink-dead-auth-b-segment"));
    let router_transport = Arc::new(store_a_transport.peer("shrink-dead-auth-router-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("shrink-dead-auth-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "shrink-dead-auth-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "shrink-dead-auth-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "shrink-dead-auth-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "shrink-dead-auth-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "shrink-dead-auth-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route_scope", "shrink-dead-auth-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "shrink-dead-auth-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route_scope", "shrink-dead-auth-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&store_a, &store_b, &router, &reader]);

    let mut expected = BTreeMap::new();
    let mut owned_keys = Vec::new();
    for index in 0..32 {
        let key = format!("shrink-dead-auth-key-{index}");
        let value = format!("value-{index:02}").into_bytes();
        router
            .put_with_policy(&key, &value, &ReplicationPolicy::new().prefer_local(false))
            .expect("seed routed put should succeed");
        let route = router
            .query_route(&key)
            .expect("route query should succeed")
            .expect("seed route should exist");
        if route.replicas[0].owner == *store_a.runtime_id() {
            expected.insert(key.clone(), value);
            owned_keys.push(key);
        }
    }
    assert!(
        !owned_keys.is_empty(),
        "expected at least one object to land on store-a"
    );

    let mut endpoints = ClientEndpointSet {
        rpc_address: "127.0.0.1:1".to_string(),
        segment_name: Some(SegmentName::new("shrink-dead-auth-dead-segment")),
        labels: BTreeMap::new(),
    };
    endpoints
        .labels
        .insert("pool".to_string(), "pool-a".to_string());
    endpoints
        .labels
        .insert("storage".to_string(), "false".to_string());
    endpoints
        .labels
        .insert("route".to_string(), "true".to_string());
    endpoints.labels.insert(
        "route_scope".to_string(),
        "shrink-dead-auth-scope".to_string(),
    );
    endpoints.labels.insert(
        control_address_label().to_string(),
        "127.0.0.1:1".to_string(),
    );
    metadata
        .upsert_client_lease(&ClientLease {
            runtime: ClientRuntimeId::new("shrink-dead-auth-dead", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: router.lease().compatibility.clone(),
            endpoints,
            expires_at_ms: test_future_expiry_ms(),
        })
        .expect("dead authority lease should publish");

    let result = store_a.evacuate_owned_replicas();
    assert!(
        result.is_err(),
        "true client shrink must stop when owner-route coverage is incomplete"
    );
    for key in owned_keys {
        let route = router
            .query_route(&key)
            .expect("route query should succeed")
            .expect("route should exist");
        assert!(
            route
                .replicas
                .iter()
                .all(|replica| replica.owner != *store_a.runtime_id()),
            "known routes should still migrate before incomplete coverage blocks completion"
        );
        assert_eq!(
            reader.get(&key).expect("reader get should succeed"),
            expected[&key]
        );
    }
}

#[test]
fn evacuation_blocks_stale_release_after_incomplete_owner_scan() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("incomplete-owner-scan-segment"));
    let mut client = StoreClientBuilder::new(metadata.clone(), "incomplete-owner-scan")
        .state(ClientLifecycleState::Active)
        .rpc_address("127.0.0.1:0")
        .segment_name("incomplete-owner-scan-segment")
        .transport(transport)
        .local_memory(storage_config_with_bytes(128))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");
    let payload = vec![7u8; 64];
    let object_key = ObjectKey::new("default::incomplete-owner-scan-key");
    client
        .put("incomplete-owner-scan-key", &payload)
        .expect("seed put should succeed");
    let route = client
        .route_directory
        .get_object_route(&client.lease, &object_key)
        .expect("seed route lookup should succeed")
        .expect("seed route should exist");
    let used_before = client
        .list_segments()
        .expect("segment listing should succeed")
        .into_iter()
        .map(|segment| segment.used_bytes)
        .sum::<u64>();
    assert_eq!(used_before, payload.len() as u64);

    let route_scope = "incomplete-owner-scan-scope";
    let make_authority_lease = |stable_id: &str, address: &str| {
        let mut labels = BTreeMap::new();
        labels.insert("route".to_string(), "true".to_string());
        labels.insert("route_scope".to_string(), route_scope.to_string());
        labels.insert(control_address_label().to_string(), address.to_string());
        ClientLease {
            runtime: ClientRuntimeId::new(stable_id, ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: client.lease.compatibility.clone(),
            endpoints: ClientEndpointSet {
                rpc_address: address.to_string(),
                labels,
                ..ClientEndpointSet::default()
            },
            expires_at_ms: test_future_expiry_ms(),
        }
    };
    let empty_authority = make_authority_lease("incomplete-owner-scan-empty", "127.0.0.1:0");
    let failed_authority_a = make_authority_lease("incomplete-owner-scan-failed-a", "127.0.0.1:1");
    let failed_authority_b = make_authority_lease("incomplete-owner-scan-failed-b", "127.0.0.1:1");
    for lease in [&empty_authority, &failed_authority_a, &failed_authority_b] {
        metadata
            .upsert_client_lease(lease)
            .expect("authority lease should publish");
    }
    client
        .lease
        .endpoints
        .labels
        .insert("route_scope".to_string(), route_scope.to_string());
    let live_client_cache = Arc::new(Mutex::new(LiveClientCache::default()));
    refresh_live_client_cache(
        metadata.as_ref(),
        &live_client_cache,
        "incomplete_owner_scan_test_membership",
    )
    .expect("authority membership should refresh");
    let route_directory = build_route_directory(
        crate::route_directory::RouteDirectoryBuildConfig {
            mode: RouteControlMode::EmbeddedWrh,
            route_topk: 3,
            delete_marker_budget_bytes: 0,
        },
        metadata.clone(),
        &empty_authority,
        Arc::new(
            ControlPlaneClient::with_request_timeout(Duration::from_millis(20))
                .expect("control client should build"),
        ),
        live_client_cache,
        SharedSuspectRuntimeCache::default(),
    );
    client.route_directory = route_directory;

    let route_ops = mooncake_store_route::RouteOperations::new(
        client.route_directory.clone(),
        client.lease.clone(),
    );
    let mut partial_routes = Vec::new();
    let status = route_ops
        .visit_routes_by_replica_owner_with_status(&client.lease.runtime, &mut |route| {
            partial_routes.push(route);
            Ok(())
        })
        .expect("owner status scan should return partial coverage");
    assert_eq!(
        status,
        mooncake_store_core::RouteOwnerScanStatus::Incomplete
    );
    assert!(partial_routes.is_empty());

    authority_replace(
        &metadata.route_namespace(),
        &empty_authority.runtime.stable_id,
        &object_key,
        Some(&route),
    )
    .expect("healthy authority route should publish");
    let mut healthy_partial_routes = Vec::new();
    let partial_status = route_ops
        .visit_routes_by_replica_owner_with_status(&client.lease.runtime, &mut |route| {
            healthy_partial_routes.push(route);
            Ok(())
        })
        .expect("partial owner scan should return status");
    assert_eq!(
        partial_status,
        mooncake_store_core::RouteOwnerScanStatus::Incomplete
    );
    assert_eq!(healthy_partial_routes, vec![route]);
    authority_replace(
        &metadata.route_namespace(),
        &empty_authority.runtime.stable_id,
        &object_key,
        None,
    )
    .expect("healthy authority route should be removed");

    let mut legacy_routes = Vec::new();
    assert!(
        route_ops
            .visit_routes_by_replica_owner(&client.lease.runtime, &mut |route| {
                legacy_routes.push(route);
                Ok(())
            })
            .is_err(),
        "legacy owner visitor must reject incomplete coverage"
    );
    assert!(
        route_ops
            .list_routes_by_replica_owner(&client.lease.runtime)
            .is_err(),
        "legacy owner list must reject incomplete coverage"
    );

    for attempt in 0..2 {
        let result = client.evacuate_owned_replicas();
        assert!(
            result.is_err(),
            "evacuation attempt {attempt} must stop when owner-route coverage is incomplete"
        );
        let used_after = client
            .list_segments()
            .expect("segment listing should succeed")
            .into_iter()
            .map(|segment| segment.used_bytes)
            .sum::<u64>();
        assert_eq!(used_after, used_before);
    }
}

#[test]
fn true_client_shrink_skips_unavailable_old_replica_owner_during_reclaim() {
    let metadata = Arc::new(RecoverableMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let store_a_transport = Arc::new(TestTransport::new("shrink-dead-reclaim-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("shrink-dead-reclaim-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("shrink-dead-reclaim-c-segment"));
    let store_d_transport = Arc::new(store_a_transport.peer("shrink-dead-reclaim-d-segment"));
    let router_transport = Arc::new(store_a_transport.peer("shrink-dead-reclaim-router-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("shrink-dead-reclaim-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    // B ranks as primary, A as mirror, and the other authorities rank afterward.
    // Disabled background sync keeps the pre-drain membership until shrink refreshes it.
    let mut store_a = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::ZERO)
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-store-b")
        .state(ClientLifecycleState::Active)
        .label("route_ephemeral", "false")
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::ZERO)
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-store-c")
        .state(ClientLifecycleState::Active)
        .label("route_ephemeral", "true")
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::ZERO)
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");
    let store_d = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-store-d")
        .state(ClientLifecycleState::Active)
        .label("route_ephemeral", "true")
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::ZERO)
        .transport(store_d_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-d build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-router")
        .state(ClientLifecycleState::Active)
        .label("route_ephemeral", "true")
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::ZERO)
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 2)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "shrink-dead-reclaim-reader")
        .state(ClientLifecycleState::Active)
        .label("route_ephemeral", "true")
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::ZERO)
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    store_d
        .register_local_memory()
        .expect("store-d memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &store_d, &router, &reader]);

    let key = "shrink-dead-reclaim-key";
    let value = b"shrink-dead-reclaim-payload";
    let initial = router
        .put_with_policy(
            key,
            value,
            &ReplicationPolicy::new()
                .replica_count(2)
                .prefer_local(false)
                .preferred_storage_owners([
                    store_a.runtime_id().storage_key(),
                    store_b.runtime_id().storage_key(),
                ]),
        )
        .expect("seed route should succeed");
    let initial_owners = initial
        .replicas
        .iter()
        .map(|replica| replica.owner.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(initial.replicas.len(), 2);
    assert!(
        initial_owners.contains(store_a.runtime_id()),
        "seed route should include the draining owner"
    );
    assert!(
        initial_owners.contains(store_b.runtime_id()),
        "seed route should include the later-unavailable replica owner"
    );

    metadata.hide_runtime_metadata(store_b.runtime_id());
    store_a
        .enter_draining()
        .expect("store-a should publish its draining state");

    let migrated = store_a
        .evacuate_owned_replicas()
        .expect("true client shrink should skip reclaim for unavailable old replica owners");
    assert_eq!(migrated, 1);

    let active_runtimes = store_a
        .active_compatible_runtimes(true)
        .expect("post-shrink membership refresh should succeed");
    assert!(!active_runtimes.contains(store_a.runtime_id()));
    assert!(!active_runtimes.contains(store_b.runtime_id()));

    let route = router
        .query_route(key)
        .expect("post-shrink route query should succeed")
        .expect("post-shrink route should exist");
    let owners = route
        .replicas
        .iter()
        .map(|replica| replica.owner.clone())
        .collect::<BTreeSet<_>>();
    assert!(
        !owners.contains(store_a.runtime_id()),
        "post-shrink route should not keep the draining runtime"
    );
    assert!(
        !owners.contains(store_b.runtime_id()),
        "post-shrink route should not keep the unavailable runtime"
    );
    assert_eq!(
        reader
            .get(key)
            .expect("reader get should succeed after shrink"),
        value
    );
}

#[test]
fn remote_get_recomputes_segment_base_after_restart() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("restart-read-store-segment"));
    let reader_transport = Arc::new(store_transport.peer("restart-read-reader-segment"));

    let store = StoreClientBuilder::new(metadata.clone(), "restart-read-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let reader = StoreClientBuilder::new(metadata, "restart-read-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &reader]);

    let key = "restart-read-key";
    let value = b"restart-read-value";
    store.put(key, value).expect("seed put should succeed");
    assert_eq!(
        reader.get(key).expect("initial reader get should succeed"),
        value
    );

    let segment = store.segment_name().expect("store segment should exist");
    store_transport.restart_external_segment(&segment.0);

    assert_eq!(
        reader
            .get(key)
            .expect("reader get after restart should succeed"),
        value
    );
}

#[test]
fn remote_put_refreshes_cached_segment_handle_after_restart() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("restart-write-store-segment"));
    let router_transport = Arc::new(store_transport.peer("restart-write-router-segment"));
    let reader_transport = Arc::new(store_transport.peer("restart-write-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "restart-write-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "restart-write-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata, "restart-write-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &router, &reader]);

    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owners([store.runtime_id().storage_key()]);

    router
        .put_with_policy("restart-write-key-1", b"warmup", &policy)
        .expect("warmup put should succeed");
    assert_eq!(
        reader
            .get("restart-write-key-1")
            .expect("warmup reader get should succeed"),
        b"warmup"
    );

    let segment = store.segment_name().expect("store segment should exist");
    store_transport.restart_external_segment(&segment.0);

    router
        .put_with_policy("restart-write-key-2", b"after-restart", &policy)
        .expect("put after restart should succeed");

    assert_eq!(
        reader
            .get("restart-write-key-1")
            .expect("reader should still see preserved warmup data"),
        b"warmup"
    );
    assert_eq!(
        reader
            .get("restart-write-key-2")
            .expect("reader should see post-restart data"),
        b"after-restart"
    );
}

#[test]
fn local_read_prefers_replica_target_offset_over_segment_offset() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("local-target-offset-segment"));
    let store = StoreClientBuilder::new(metadata, "local-target-offset-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(256))
        .build(test_future_expiry_ms())
        .expect("store build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    let segment = store.segment_name().expect("store segment should exist");
    let key = "local-target-offset-key";
    let payload = b"target-offset-payload";
    let distractor = b"wrong-offset-payload!";
    assert_eq!(payload.len(), distractor.len());

    let base = {
        let state = store.state.lock();
        state
            .memory_ref()
            .expect("memory should exist")
            .storage_address(&segment, 0)
            .expect("segment base should resolve")
    };
    let target_offset = 64usize;
    unsafe {
        ptr::copy_nonoverlapping(distractor.as_ptr(), base.cast::<u8>(), distractor.len());
        ptr::copy_nonoverlapping(
            payload.as_ptr(),
            base.cast::<u8>().add(target_offset),
            payload.len(),
        );
    }

    let object_id = LogicalObjectId::new(NamespaceScope::default(), key);
    let mut route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::from_logical_id(&object_id),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some(mooncake_store_core::DEFAULT_QOS_TIER.to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: store.lease.compatibility.clone(),
        replicas: vec![ReplicaRoute {
            owner: store.runtime_id().clone(),
            segment_name: segment,
            allocation_id: None,
            offset: Some(base as u64 + target_offset as u64),
            segment_offset: 0,
            length: payload.len() as u64,
            checksum: Some(payload_checksum(payload)),
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    mooncake_store_core::apply_route_identity(&mut route, &object_id);
    store
        .route_directory
        .compare_and_swap_object_route(&store.lease, &route.key, None, Some(&route))
        .expect("route publish should succeed");

    assert_eq!(
        store.get(key).expect("local get should use target offset"),
        payload
    );
    assert_eq!(
        store
            .batch_get(&[ObjectRef::new(key)])
            .expect("local batch get should use target offset"),
        vec![payload.to_vec()]
    );
}

#[test]
fn stale_route_checksum_mismatch_refreshes_to_latest_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("overwrite-refresh-store-segment"));
    let reader_transport = Arc::new(store_transport.peer("overwrite-refresh-reader-segment"));

    let store = StoreClientBuilder::new(metadata.clone(), "overwrite-refresh-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let reader = StoreClientBuilder::new(metadata, "overwrite-refresh-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &reader]);

    let key = "overwrite-refresh-key";
    let route_v1 = store
        .put(key, b"aaaaaaaa")
        .expect("first overwrite put should succeed");
    let _route_v2 = store
        .put_object_with_mode(&ObjectRef::new(key), b"bbbbbbbb", None, false)
        .expect("second overwrite put should succeed");
    let route_v3 = store
        .put_object_with_mode(&ObjectRef::new(key), b"cccccccc", None, false)
        .expect("third overwrite put should succeed");
    assert_eq!(
        route_v3.replicas[0].segment_offset, route_v1.replicas[0].segment_offset,
        "third overwrite should reuse the reclaimed v1 slot"
    );

    let transport = reader.transport().expect("reader transport should exist");
    let mut resolved = resolved_object_for_route(&reader, "default", key, route_v1.clone());
    let mut buffer = vec![0u8; route_v1.replicas[0].length as usize];
    let mut checked_runtimes = BTreeSet::new();
    let local_segments = reader.local_storage_segments();
    let request_deadline = reader.request_deadline_for_transfer(buffer.len() as u64, 1);
    reader
        .read_single_object_with_failover(
            transport,
            &mut resolved,
            &mut buffer,
            &mut checked_runtimes,
            &local_segments,
            request_deadline,
        )
        .expect("stale checksum should refresh to the latest route");

    assert_eq!(buffer, b"cccccccc");
    assert_eq!(resolved.route.version, route_v3.version);
    assert_eq!(
        resolved.replica.segment_name,
        route_v3.replicas[0].segment_name
    );
    assert_eq!(
        resolved.replica.segment_offset,
        route_v3.replicas[0].segment_offset
    );
}

#[test]
fn stale_route_transport_failure_refreshes_to_republished_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("refresh-route-store-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("refresh-route-store-b-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("refresh-route-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("refresh-route-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "refresh-route-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "refresh-route-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "refresh-route-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "refresh-route-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &writer, &reader]);

    let route_v1 = writer
        .put_with_policy(
            "refresh-route-key",
            b"route-a",
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([store_a.runtime_id().storage_key()]),
        )
        .expect("initial route should land on store-a");
    assert_eq!(route_v1.replicas[0].owner, *store_a.runtime_id());

    let route_v2 = writer
        .put_object_with_mode(
            &ObjectRef::new("refresh-route-key"),
            b"route-b",
            Some(
                &ReplicationPolicy::new()
                    .replica_count(1)
                    .prefer_local(false)
                    .preferred_storage_owners([store_b.runtime_id().storage_key()]),
            ),
            false,
        )
        .expect("overwrite route should land on store-b");
    assert_eq!(route_v2.replicas[0].owner, *store_b.runtime_id());

    {
        let mut state = store_a_transport.state.lock();
        let handle = state
            .segments_by_name
            .remove("refresh-route-store-a-segment")
            .expect("store-a segment handle should exist");
        state
            .segments_by_handle
            .remove(&handle)
            .expect("store-a segment body should exist");
    }

    let transport = reader.transport().expect("reader transport should exist");
    let mut resolved =
        resolved_object_for_route(&reader, "default", "refresh-route-key", route_v1.clone());
    let mut buffer = vec![0u8; route_v1.replicas[0].length as usize];
    let mut checked_runtimes = BTreeSet::new();
    let local_segments = reader.local_storage_segments();
    let request_deadline = reader.request_deadline_for_transfer(buffer.len() as u64, 1);
    reader
        .read_single_object_with_failover(
            transport,
            &mut resolved,
            &mut buffer,
            &mut checked_runtimes,
            &local_segments,
            request_deadline,
        )
        .expect("stale transport failure should refresh to the republished route");

    assert_eq!(buffer, b"route-b");
    assert_eq!(resolved.route.version, route_v2.version);
    assert_eq!(resolved.replica.owner, *store_b.runtime_id());
}

#[test]
fn draining_route_authority_does_not_special_mirror_local_routes_before_restart() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("authority-drain-store-segment"));
    let authority_transport = Arc::new(store_transport.peer("authority-drain-victim-segment"));
    let writer_transport = Arc::new(store_transport.peer("authority-drain-writer-segment"));
    let reader_transport = Arc::new(store_transport.peer("authority-drain-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "authority-drain-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "authority-drain-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let mut authority = StoreClientBuilder::new(metadata.clone(), "authority-drain-victim")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "authority-drain-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(authority_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("authority build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "authority-drain-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route_scope", "authority-drain-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "authority-drain-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route_scope", "authority-drain-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    authority
        .register_local_memory()
        .expect("authority memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store, &authority, &writer, &reader]);

    let key = "authority-drain-key";
    let value = b"authority-drain-value";
    let route = writer
        .put_with_policy(
            key,
            value,
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([store.runtime_id().storage_key()]),
        )
        .expect("seed route should write to store");
    assert_eq!(route.replicas[0].owner, *store.runtime_id());

    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new(format!("default::{key}"));
    let mirror_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if authority_get(&namespace, &store.runtime_id().stable_id, &scoped_key)
            .expect("store authority mirror should be readable")
            .is_some()
        {
            break;
        }
        assert!(
            Instant::now() < mirror_deadline,
            "store authority mirror was not published before test rewired authorities"
        );
        sleep(Duration::from_millis(10));
    }
    authority_replace(&namespace, &store.runtime_id().stable_id, &scoped_key, None)
        .expect("test should remove store mirror");
    authority_replace(
        &namespace,
        &authority.runtime_id().stable_id,
        &scoped_key,
        Some(&route),
    )
    .expect("test should leave route only on draining authority");
    // Simulate graceful shutdown with a stale membership snapshot.
    authority
        .live_client_cache
        .lock()
        .store(vec![authority.lease().clone()]);

    let migrated = authority
        .evacuate_owned_replicas()
        .expect("authority drain should not special-mirror local routes");
    assert_eq!(migrated, 0);
    authority_replace(
        &namespace,
        &authority.runtime_id().stable_id,
        &scoped_key,
        None,
    )
    .expect("test should simulate authority process restart");

    assert!(matches!(reader.get(key), Err(StoreError::NotFound(_))));
}

#[test]
fn drain_migration_updates_object_route_without_refreshing_draining_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let victim_transport = Arc::new(TestTransport::new("drain-sync-victim-segment"));
    let survivor_transport = Arc::new(victim_transport.peer("drain-sync-survivor-segment"));
    let writer_transport = Arc::new(victim_transport.peer("drain-sync-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut victim = StoreClientBuilder::new(metadata.clone(), "drain-sync-victim")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .label("route_scope", "drain-sync-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(victim_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("victim build should succeed");
    let survivor = StoreClientBuilder::new(metadata.clone(), "drain-sync-survivor")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .label("route_scope", "drain-sync-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(survivor_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("survivor build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "drain-sync-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "drain-sync-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    victim
        .register_local_memory()
        .expect("victim memory should register");
    survivor
        .register_local_memory()
        .expect("survivor memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&victim, &survivor, &writer]);

    let key = "drain-sync-key";
    let value = b"drain-sync-value";
    let route = writer
        .put_with_policy(
            key,
            value,
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([victim.runtime_id().storage_key()]),
        )
        .expect("seed route should write to victim");
    assert_eq!(route.replicas[0].owner, *victim.runtime_id());

    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new(format!("default::{key}"));
    authority_replace(
        &namespace,
        &victim.runtime_id().stable_id,
        &scoped_key,
        Some(&route),
    )
    .expect("test should leave a stale local authority route on victim");

    let migrated = victim
        .evacuate_owned_replicas()
        .expect("victim drain should migrate owned route");
    assert_eq!(migrated, 1);

    let refreshed = writer
        .query_route(key)
        .expect("object route lookup should succeed")
        .expect("migrated object route should exist");
    assert!(
        refreshed
            .replicas
            .iter()
            .all(|replica| replica.owner != *victim.runtime_id()),
        "object route facade must stop advertising the evacuated replica"
    );
    assert_eq!(writer.get(key).expect("migrated value should read"), value);
}

#[derive(Clone, Copy, Debug)]
enum MembershipReadPath {
    Single,
    Batch,
    Readable,
    Ranges,
}

struct MembershipReadFixture {
    metadata: Arc<CountingMetadataBackend>,
    stores: [StoreClient; 2],
    reader: StoreClient,
    stale_membership: Vec<ClientLease>,
    keys: Vec<String>,
}

impl MembershipReadFixture {
    const PAYLOAD: &'static [u8] = b"membership-read-payload";

    fn new() -> Self {
        let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
            InMemoryMetadataBackend::new(),
        )));
        let transport = TestTransport::new("membership-read-segment");
        let build = |name: &str, storage: bool, state| {
            StoreClientBuilder::new(metadata.clone(), name)
                .state(state)
                .label("pool", "pool-a")
                .label("storage", if storage { "true" } else { "false" })
                .route_control(RouteControlMode::MetadataOnly)
                .live_client_sync_interval(Duration::ZERO)
                .transport(Arc::new(transport.peer(&format!("{name}-segment"))))
                .local_memory(if storage {
                    storage_config_with_bytes(65536)
                } else {
                    rw_only_config()
                })
                .build(test_future_expiry_ms())
                .unwrap()
        };
        let mut store_a = build("membership-read-a", true, ClientLifecycleState::Standby);
        let store_b = build("membership-read-b", true, ClientLifecycleState::Active);
        let mut reader = build(
            "membership-read-reader",
            false,
            ClientLifecycleState::Active,
        );
        for client in [&store_a, &store_b, &reader] {
            client.register_local_memory().unwrap();
            client.live_clients_snapshot(true).unwrap();
        }
        let stale_membership = reader.live_clients_snapshot(true).unwrap();
        store_a.activate().unwrap();
        reader.live_clients_snapshot(true).unwrap();
        let policy = ReplicationPolicy::new()
            .replica_count(2)
            .prefer_local(false)
            .preferred_storage_owners([
                store_a.runtime_id().storage_key(),
                store_b.runtime_id().storage_key(),
            ]);
        // Guarantee that healthy reads exercise non-primary load balancing.
        let keys = (0..256)
            .map(|i| format!("membership-read-key-{i}"))
            .filter(|key| {
                super::replica_balance_hash(
                    &reader.runtime_id().stable_id.0,
                    &format!("default::{key}"),
                ) % 2
                    == 1
            })
            .take(8)
            .collect::<Vec<_>>();
        assert_eq!(keys.len(), 8);
        for key in &keys {
            let route = reader.put_with_policy(key, Self::PAYLOAD, &policy).unwrap();
            assert_eq!(route.replicas[0].owner, *store_a.runtime_id());
            assert_eq!(route.replicas[1].owner, *store_b.runtime_id());
        }
        // Isolate foreground read counts from queued writes and hit-report callbacks.
        reader.async_replica_tracking.shutdown();
        reader.async_route_hit_reporting.shutdown();
        Self {
            metadata,
            stores: [store_a, store_b],
            reader,
            stale_membership,
            keys,
        }
    }

    fn read(&self, path: MembershipReadPath) {
        let objects = self
            .keys
            .iter()
            .map(|key| ObjectRef::new(key))
            .collect::<Vec<_>>();
        match path {
            MembershipReadPath::Single => {
                for key in &self.keys {
                    assert_eq!(self.reader.get(key).unwrap(), Self::PAYLOAD);
                }
            }
            MembershipReadPath::Batch => {
                assert_eq!(
                    self.reader.batch_get(&objects).unwrap(),
                    vec![Self::PAYLOAD.to_vec(); self.keys.len()]
                );
            }
            MembershipReadPath::Readable => {
                assert_eq!(
                    self.reader.batch_is_readable(&objects).unwrap(),
                    vec![true; self.keys.len()]
                );
            }
            MembershipReadPath::Ranges => {
                let len = Self::PAYLOAD.len();
                let mut buffer = vec![0u8; len * self.keys.len()];
                let pointer = buffer.as_mut_ptr();
                self.reader
                    .register_buffer(pointer.cast(), buffer.len())
                    .unwrap();
                let keys = self.keys.iter().map(String::as_str).collect::<Vec<_>>();
                let offsets = (0..keys.len()).map(|i| [i * len]).collect::<Vec<_>>();
                let offsets = offsets
                    .iter()
                    .map(|offset| offset.as_slice())
                    .collect::<Vec<_>>();
                let zeros = [0];
                let sizes = [len];
                let sources = vec![zeros.as_slice(); keys.len()];
                let lengths = vec![sizes.as_slice(); keys.len()];
                let result = unsafe {
                    self.reader.get_into_ranges(
                        "default",
                        &[pointer],
                        &[buffer.len()],
                        &[keys.as_slice()],
                        &[offsets.as_slice()],
                        &[sources.as_slice()],
                        &[lengths.as_slice()],
                    )
                };
                self.reader
                    .unregister_buffer(pointer.cast(), buffer.len())
                    .unwrap();
                assert_eq!(result, vec![vec![vec![len as i64]; keys.len()]]);
                assert_eq!(buffer, Self::PAYLOAD.repeat(keys.len()));
            }
        }
    }

    fn assert_replicas(&self, count: usize) {
        for key in &self.keys {
            let route = self.reader.query_route(key).unwrap().unwrap();
            assert_eq!(route.replicas.len(), count, "route for {key}");
            if count == 1 {
                assert_eq!(route.replicas[0].owner, *self.stores[1].runtime_id());
            }
        }
    }
}

#[test]
fn ranged_read_preserves_routes_published_after_membership_refresh() {
    let mut fixture = MembershipReadFixture::new();
    fixture.keys.truncate(2);
    let mut published = fixture
        .reader
        .query_route(&fixture.keys[1])
        .unwrap()
        .unwrap();
    assert!(
        fixture
            .metadata
            .compare_and_swap_object_route(&published.key, Some(published.version), None)
            .unwrap()
            .applied
    );
    published.version = published.version.next();
    fixture
        .metadata
        .update_client_state(
            fixture.stores[0].runtime_id(),
            ClientLifecycleState::Standby,
        )
        .unwrap();
    fixture.reader.live_clients_snapshot(true).unwrap();
    let before = fixture.metadata.list_live_clients_calls();
    let metadata = fixture.metadata.clone();
    let new_route = published.clone();
    *fixture.metadata.before_route_read.lock() = Some((
        published.key.clone(),
        Box::new(move || {
            // A has already refreshed membership; B becomes visible afterward.
            assert_eq!(metadata.list_live_clients_calls() - before, 1);
            metadata
                .update_client_state(&new_route.replicas[0].owner, ClientLifecycleState::Active)
                .unwrap();
            assert!(
                metadata
                    .compare_and_swap_object_route(&new_route.key, None, Some(&new_route))
                    .unwrap()
                    .applied
            );
        }),
    ));

    fixture.read(MembershipReadPath::Ranges);

    assert!(fixture.metadata.before_route_read.lock().is_none());
    assert_eq!(fixture.metadata.list_live_clients_calls() - before, 1);
    assert_eq!(
        fixture
            .reader
            .query_route(&fixture.keys[1])
            .unwrap()
            .unwrap(),
        published,
        "the shared snapshot predates B and must not remove its healthy primary"
    );
    assert_eq!(
        fixture
            .reader
            .query_route(&fixture.keys[0])
            .unwrap()
            .unwrap()
            .replicas
            .len(),
        1,
        "A can still be pruned using its later membership refresh"
    );
}

#[test]
fn read_failure_refresh_preserves_replicas_published_during_route_lookup() {
    let fixture = MembershipReadFixture::new();
    let key = &fixture.keys[0];
    let (mut resolved, _) = fixture
        .reader
        .resolve_objects(&[ObjectRef::new(key)])
        .unwrap();
    let entry = &mut resolved[0];
    let mut published = entry.route.clone();
    published.version = published.version.next();
    fixture
        .metadata
        .update_client_state(
            fixture.stores[0].runtime_id(),
            ClientLifecycleState::Standby,
        )
        .unwrap();
    let metadata = fixture.metadata.clone();
    let new_route = published.clone();
    let expected = entry.route.version;
    *fixture.metadata.before_route_read.lock() = Some((
        published.key.clone(),
        Box::new(move || {
            metadata
                .update_client_state(&new_route.replicas[0].owner, ClientLifecycleState::Active)
                .unwrap();
            assert!(
                metadata
                    .compare_and_swap_object_route(&new_route.key, Some(expected), Some(&new_route))
                    .unwrap()
                    .applied
            );
        }),
    ));
    let before = fixture.metadata.list_live_clients_calls();

    assert!(fixture
        .reader
        .refresh_resolved_route_after_read_failure(entry)
        .unwrap());

    assert!(fixture.metadata.before_route_read.lock().is_none());
    assert_eq!(fixture.metadata.list_live_clients_calls() - before, 1);
    assert_eq!(entry.route, published);
    assert_eq!(fixture.reader.query_route(key).unwrap().unwrap(), published);
}

#[test]
fn put_reservation_retry_stops_when_quota_abort_fails_before_applying() {
    let fixture = MembershipReadFixture::new();
    let scope = TenantPolicyScope::new("default", None::<String>, None::<String>);
    let quota = TenantQuotaPolicy {
        max_bytes: Some(1024),
        max_objects: Some(16),
    };
    let policy = fixture
        .metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: scope.clone(),
                spec: TenantPolicySpec {
                    quota: Some(quota.clone()),
                    ..Default::default()
                },
                version: 1,
                updated_at_ms: now_ms(),
                updated_by: "test".into(),
            },
            None,
        )
        .unwrap();
    fixture
        .reader
        .live_client_cache
        .lock()
        .store_tenant_quota_policy(
            "default".into(),
            Some(policy.version),
            Some(quota),
            now_ms(),
        );
    fixture
        .metadata
        .update_client_state(
            fixture.stores[0].runtime_id(),
            ClientLifecycleState::Standby,
        )
        .unwrap();
    fixture.reader.live_clients_snapshot(true).unwrap();
    // A refresh would discover enough owners to retry successfully.
    fixture
        .metadata
        .update_client_state(fixture.stores[0].runtime_id(), ClientLifecycleState::Active)
        .unwrap();
    fixture
        .metadata
        .fail_next_quota_abort
        .store(true, Ordering::Relaxed);
    let before = fixture.metadata.list_live_clients_calls();
    let policy = ReplicationPolicy::new()
        .replica_count(2)
        .prefer_local(false);
    let value = b"single-put-refresh-payload";
    let key = "quota-abort-before-retry";

    let error = fixture
        .reader
        .put_with_policy(key, value, &policy)
        .unwrap_err();

    assert!(
        matches!(error, StoreError::InvalidState(ref message)
        if message.contains("injected quota abort failure")),
        "{error}"
    );
    assert_eq!(
        fixture.metadata.quota_abort_calls.load(Ordering::Relaxed),
        1
    );
    assert_eq!(fixture.metadata.list_live_clients_calls() - before, 0);
    assert!(fixture.reader.query_route(key).unwrap().is_none());
    let object_key = fixture.reader.scoped_object_key_for_tenant("default", key);
    assert!(fixture
        .metadata
        .get_tenant_object_accounting(&object_key)
        .unwrap()
        .is_none());
    let reservations = fixture
        .metadata
        .list_tenant_quota_reservations(&scope)
        .unwrap();
    assert_eq!(
        reservations.len(),
        1,
        "the failed abort must not create a second reservation"
    );
    let state = fixture
        .metadata
        .get_tenant_quota_state(&scope)
        .unwrap()
        .unwrap();
    assert_eq!((state.used_bytes, state.used_objects), (0, 0));
    assert_eq!(state.pending_reserved_bytes, value.len() as u64);
    assert_eq!(state.pending_reserved_objects, 1);

    // Clean up the original reservation, then prove refresh/retry would otherwise succeed.
    fixture
        .metadata
        .abort_tenant_quota(&reservations[0].reservation_id)
        .unwrap();
    fixture.reader.put_with_policy(key, value, &policy).unwrap();
    assert_eq!(fixture.reader.get(key).unwrap(), value);
    let state = fixture
        .metadata
        .get_tenant_quota_state(&scope)
        .unwrap()
        .unwrap();
    assert_eq!(
        (state.used_bytes, state.used_objects),
        (value.len() as u64, 1)
    );
    assert_eq!(
        (state.pending_reserved_bytes, state.pending_reserved_objects),
        (0, 0)
    );
}

#[test]
fn healthy_replicated_reads_do_not_refresh_membership() {
    let fixture = MembershipReadFixture::new();
    for path in [
        MembershipReadPath::Single,
        MembershipReadPath::Batch,
        MembershipReadPath::Readable,
        MembershipReadPath::Ranges,
    ] {
        let before = fixture.metadata.list_live_clients_calls();
        fixture.read(path);
        assert_eq!(
            fixture.metadata.list_live_clients_calls() - before,
            0,
            "{path:?}"
        );
        fixture.assert_replicas(2);
    }
}

#[test]
fn batch_read_pruning_refreshes_membership_once() {
    for path in [
        MembershipReadPath::Batch,
        MembershipReadPath::Readable,
        MembershipReadPath::Ranges,
    ] {
        let fixture = MembershipReadFixture::new();
        fixture
            .metadata
            .update_client_state(
                fixture.stores[0].runtime_id(),
                ClientLifecycleState::Offline,
            )
            .unwrap();
        fixture.reader.live_clients_snapshot(true).unwrap();
        let before = fixture.metadata.list_live_clients_calls();
        fixture.read(path);
        assert_eq!(
            fixture.metadata.list_live_clients_calls() - before,
            1,
            "{path:?}"
        );
        if matches!(path, MembershipReadPath::Ranges) {
            // Later routes were loaded after the shared snapshot and retain their replicas.
            for (index, key) in fixture.keys.iter().enumerate() {
                let route = fixture.reader.query_route(key).unwrap().unwrap();
                assert_eq!(route.replicas.len(), if index == 0 { 1 } else { 2 });
            }
        } else {
            fixture.assert_replicas(1);
        }
    }
}

#[test]
fn batch_read_pruning_preserves_routes_when_membership_refresh_fails() {
    for path in [
        MembershipReadPath::Batch,
        MembershipReadPath::Readable,
        MembershipReadPath::Ranges,
    ] {
        let fixture = MembershipReadFixture::new();
        fixture
            .reader
            .live_client_cache
            .lock()
            .store(fixture.stale_membership.clone());
        fixture
            .metadata
            .fail_live_client_list
            .store(true, Ordering::Relaxed);
        let before = fixture.metadata.list_live_clients_calls();
        fixture.read(path);
        assert_eq!(
            fixture.metadata.list_live_clients_calls() - before,
            1,
            "{path:?}"
        );
        fixture.assert_replicas(2);
        fixture
            .metadata
            .fail_live_client_list
            .store(false, Ordering::Relaxed);
    }
}

#[test]
fn batch_reads_refresh_missing_membership_once() {
    for path in [
        MembershipReadPath::Batch,
        MembershipReadPath::Readable,
        MembershipReadPath::Ranges,
    ] {
        let fixture = MembershipReadFixture::new();
        fixture
            .reader
            .live_client_cache
            .lock()
            .store(vec![fixture.reader.lease().clone()]);
        let before = fixture.metadata.list_live_clients_calls();
        fixture.read(path);
        assert_eq!(
            fixture.metadata.list_live_clients_calls() - before,
            1,
            "{path:?}"
        );
        fixture.assert_replicas(2);
    }
}

#[test]
fn stale_membership_does_not_prune_active_replicas_on_single_or_batch_read() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("stale-read-prune-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("stale-read-prune-b-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("stale-read-prune-reader-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("stale-read-prune-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "stale-read-prune-a")
        .state(ClientLifecycleState::Standby)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "stale-read-prune-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "stale-read-prune-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &reader]);
    let stale_membership = reader
        .live_clients_snapshot(true)
        .expect("standby membership should refresh");
    assert!(stale_membership.iter().any(|lease| {
        lease.runtime == *store_a.runtime_id() && lease.state == ClientLifecycleState::Standby
    }));
    store_a.activate().expect("store-a should activate");

    let writer = StoreClientBuilder::new(metadata.clone(), "stale-read-prune-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .live_client_cache
        .lock()
        .store(stale_membership.clone());

    let policy = ReplicationPolicy::new()
        .replica_count(2)
        .prefer_local(false)
        .preferred_storage_owners([
            store_a.runtime_id().storage_key(),
            store_b.runtime_id().storage_key(),
        ]);
    let single_value = b"stale-read-single-payload";
    let single_route = writer
        .put_with_policy("stale-read-single-key", single_value, &policy)
        .expect("two-replica seed put should succeed");
    assert_eq!(single_route.replicas[0].owner, *store_a.runtime_id());
    assert_eq!(single_route.replicas.len(), 2);

    assert_eq!(reader.get("stale-read-single-key").unwrap(), single_value);
    let after_single = writer
        .query_route("stale-read-single-key")
        .unwrap()
        .unwrap();
    assert_eq!(
        after_single.replicas.len(),
        2,
        "single get must retain both active replicas"
    );

    // Restore the pre-activation snapshot so batch read exercises the same stale window.
    reader.live_client_cache.lock().store(stale_membership);
    let batch_value = b"stale-read-batch-payload";
    writer
        .put_with_policy("stale-read-batch-key", batch_value, &policy)
        .expect("second two-replica seed put should succeed");
    let batch_result = reader
        .batch_get(&[ObjectRef::new("stale-read-batch-key")])
        .expect("batch get should read through the active backup");
    assert_eq!(batch_result, vec![batch_value.to_vec()]);
    let after_batch = writer.query_route("stale-read-batch-key").unwrap().unwrap();
    assert_eq!(
        after_batch.replicas.len(),
        2,
        "batch get must retain both active replicas"
    );
}

#[test]
fn readable_replica_selection_prefers_local_survivor() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let remote_transport = Arc::new(TestTransport::new("local-survivor-remote-segment"));
    let local_transport = Arc::new(remote_transport.peer("local-survivor-local-segment"));

    let remote = StoreClientBuilder::new(metadata.clone(), "local-survivor-remote")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "local-survivor-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(remote_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("remote build should succeed");
    let local = StoreClientBuilder::new(metadata, "local-survivor-local")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route_scope", "local-survivor-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(local_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("local build should succeed");

    remote
        .register_local_memory()
        .expect("remote memory should register");
    local
        .register_local_memory()
        .expect("local memory should register");
    wait_for_membership_convergence(&[&remote, &local]);

    let remote_segment = remote.segment_name().expect("remote segment should exist");
    let local_segment = local.segment_name().expect("local segment should exist");
    let route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("default::local-survivor-key"),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some(mooncake_store_core::DEFAULT_QOS_TIER.to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: local.lease().compatibility,
        replicas: vec![
            ReplicaRoute {
                owner: remote.runtime_id().clone(),
                segment_name: remote_segment,
                allocation_id: None,
                offset: Some(0),
                segment_offset: 0,
                length: 8,
                checksum: None,
                tier: mooncake_store_core::ReplicaTier::Dram,
                priority: 0,
            },
            ReplicaRoute {
                owner: local.runtime_id().clone(),
                segment_name: local_segment.clone(),
                allocation_id: None,
                offset: Some(0),
                segment_offset: 0,
                length: 8,
                checksum: None,
                tier: mooncake_store_core::ReplicaTier::Dram,
                priority: 1,
            },
        ],
        cold_backing: None,
        nof_backing: None,
    };

    let local_segments = local.local_storage_segments();
    let readable = local
        .readable_runtime_set(true)
        .expect("readable runtimes should resolve");
    let selected = StoreClient::select_readable_replica(
        &route,
        local.runtime_id(),
        &local_segments,
        &readable,
    )
    .expect("route should expose a readable replica");
    assert_eq!(selected.segment_name, local_segment);
    assert_eq!(selected.owner, *local.runtime_id());
}

#[test]
fn routed_put_skips_draining_storage_and_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let victim_transport = Arc::new(TestTransport::new("drain-fallback-victim-segment"));
    let survivor_transport = Arc::new(victim_transport.peer("drain-fallback-survivor-segment"));
    let writer_transport = Arc::new(victim_transport.peer("drain-fallback-writer-segment"));
    let reader_transport = Arc::new(victim_transport.peer("drain-fallback-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut victim = StoreClientBuilder::new(metadata.clone(), "drain-fallback-victim")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .label("route_scope", "drain-fallback-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(victim_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("victim build should succeed");
    let survivor = StoreClientBuilder::new(metadata.clone(), "drain-fallback-survivor")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "true")
        .label("route_scope", "drain-fallback-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(survivor_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("survivor build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "drain-fallback-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "drain-fallback-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "drain-fallback-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .label("route_scope", "drain-fallback-scope")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    victim
        .register_local_memory()
        .expect("victim memory should register");
    survivor
        .register_local_memory()
        .expect("survivor memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&victim, &survivor, &writer, &reader]);

    victim
        .enter_draining()
        .expect("victim should enter draining");

    let key = "drain-fallback-key";
    let value = b"drain-fallback-value";
    let route = writer
        .put_with_policy(
            key,
            value,
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .with_soft_pin(true)
                .preferred_storage_owners([
                    victim.runtime_id().storage_key(),
                    survivor.runtime_id().storage_key(),
                ]),
        )
        .expect("writer should skip draining victim and write survivor");

    assert_eq!(route.replicas[0].owner, *survivor.runtime_id());
    let namespace = metadata.route_namespace();
    let scoped_key = ObjectKey::new(format!("default::{key}"));
    assert!(
        authority_get(&namespace, &survivor.runtime_id().stable_id, &scoped_key)
            .expect("survivor authority should be readable")
            .is_some()
    );
    assert_eq!(
        reader.get(key).expect("reader should read survivor copy"),
        value
    );
}

#[test]
#[should_panic(expected = "cannot arm blocked CAS while a previous CAS is still blocked")]
fn blocking_cas_gate_rejects_rearm_while_previous_wait_is_active() {
    let blocking = BlockingCasMetadataBackend::new(
        Arc::new(InMemoryMetadataBackend::new()),
        "default::blocked-cas-rearm-key",
    );
    let (lock, _) = &*blocking.gate;
    let mut state = lock.lock().expect("blocking CAS gate lock should succeed");
    state.entered = true;
    state.released = false;
    drop(state);

    blocking.arm_blocked_cas();
}

#[test]
fn true_client_shrink_waits_for_inflight_route_publish() {
    let inner = Arc::new(InMemoryMetadataBackend::new());
    let blocking = Arc::new(BlockingCasMetadataBackend::new(
        inner,
        "default::shrink-inflight-key",
    ));
    let metadata: Arc<dyn MetadataBackend> = blocking.clone();
    let store_a_transport = Arc::new(TestTransport::new("shrink-inflight-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("shrink-inflight-b-segment"));
    let router_transport = Arc::new(store_a_transport.peer("shrink-inflight-router-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("shrink-inflight-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store_a = StoreClientBuilder::new(metadata.clone(), "shrink-inflight-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport.clone())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "shrink-inflight-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .label("route", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "shrink-inflight-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata, "shrink-inflight-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .label("route", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &router, &reader]);

    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owners([store_a.runtime_id().storage_key()]);
    let store_a_runtime = store_a.runtime_id().clone();
    let key = "shrink-inflight-key";
    let value = b"shrink-inflight-value".to_vec();
    let writer_value = value.clone();
    blocking.arm_blocked_cas();
    let writer = std::thread::spawn(move || router.put_with_policy(key, &writer_value, &policy));

    assert!(
        blocking.wait_until_blocked(Duration::from_secs(1)),
        "writer should reach the blocked route publish point"
    );

    let release_blocker = blocking.clone();
    let releaser = std::thread::spawn(move || {
        sleep(Duration::from_millis(100));
        release_blocker.release_blocked_cas();
    });

    let started = Instant::now();
    let migrated = {
        let mut shrink_store = store_a;
        shrink_store
            .evacuate_owned_replicas()
            .expect("shrink should converge after the pending publish is released")
    };
    writer
        .join()
        .expect("writer thread should join")
        .expect("writer put should succeed");
    releaser.join().expect("release thread should join");
    assert!(
        started.elapsed() >= Duration::from_millis(80),
        "shrink should wait for the in-flight publish instead of returning immediately"
    );
    assert_eq!(migrated, 1);

    assert_eq!(
        reader
            .get(key)
            .expect("reader get after shrink should succeed"),
        value
    );
    let route = reader
        .query_route(key)
        .expect("route query should succeed after shrink")
        .expect("route should still exist after shrink");
    assert!(
        route
            .replicas
            .iter()
            .all(|replica| replica.owner != store_a_runtime),
        "route should migrate away from the drained runtime"
    );
}

#[test]
fn evacuate_owned_replicas_reads_the_draining_replica_source() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("drain-source-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("drain-source-b-segment"));
    let store_c_transport = Arc::new(store_a_transport.peer("drain-source-c-segment"));
    let writer_transport = Arc::new(store_a_transport.peer("drain-source-writer-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("drain-source-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "drain-source-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let mut store_b = StoreClientBuilder::new(metadata.clone(), "drain-source-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let store_c = StoreClientBuilder::new(metadata.clone(), "drain-source-store-c")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_c_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-c build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "drain-source-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");
    let reader = StoreClientBuilder::new(metadata, "drain-source-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    store_c
        .register_local_memory()
        .expect("store-c memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&store_a, &store_b, &store_c, &writer, &reader]);

    let store_a_payload: &[u8] = b"drain-source-store-a";
    let store_b_payload: &[u8] = b"drain-source-store-b";
    let store_a_route = writer
        .put_with_policy(
            "drain-source-store-a-key",
            store_a_payload,
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([store_a.runtime_id().storage_key()]),
        )
        .expect("store-a source write should land on store-a");
    let store_b_route = writer
        .put_with_policy(
            "drain-source-store-b-key",
            store_b_payload,
            &ReplicationPolicy::new()
                .replica_count(1)
                .prefer_local(false)
                .preferred_storage_owners([store_b.runtime_id().storage_key()]),
        )
        .expect("store-b source write should land on store-b");

    store_a
        .route_directory
        .compare_and_swap_object_route(
            &store_a.lease,
            &store_a_route.key,
            Some(store_a_route.version),
            None,
        )
        .expect("store-a source route delete should succeed");
    store_a
        .route_directory
        .compare_and_swap_object_route(
            &store_a.lease,
            &store_b_route.key,
            Some(store_b_route.version),
            None,
        )
        .expect("store-b source route delete should succeed");

    let target_key = "drain-source-target";
    let target_id = LogicalObjectId::new(NamespaceScope::default(), target_key);
    let mut store_b_replica = store_b_route.replicas[0].clone();
    store_b_replica.priority = 0;
    store_b_replica.checksum = None;
    let mut store_a_replica = store_a_route.replicas[0].clone();
    store_a_replica.priority = 1;
    store_a_replica.checksum = None;
    let mut route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::from_logical_id(&target_id),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: Some(mooncake_store_core::DEFAULT_QOS_TIER.to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: store_a.lease.compatibility.clone(),
        replicas: vec![store_b_replica, store_a_replica],
        cold_backing: None,
        nof_backing: None,
    };
    mooncake_store_core::apply_route_identity(&mut route, &target_id);
    store_a
        .route_directory
        .compare_and_swap_object_route(&store_a.lease, &route.key, None, Some(&route))
        .expect("target route publish should succeed");
    store_a.storage_owner.track_route(&route);
    store_b.storage_owner.track_route(&route);

    let selected_before = reader
        .get(target_key)
        .expect("precondition should read one routed replica");
    let (migrated, drained_runtime, expected_after): (_, _, &[u8]) =
        if selected_before.as_slice() == store_a_payload {
            let store_b_runtime = store_b.runtime_id().clone();
            let migrated = store_b
                .evacuate_owned_replicas()
                .expect("draining store-b should migrate from its own source replica");
            (migrated, store_b_runtime, store_b_payload)
        } else if selected_before.as_slice() == store_b_payload {
            let store_a_runtime = store_a.runtime_id().clone();
            let migrated = store_a
                .evacuate_owned_replicas()
                .expect("draining store-a should migrate from its own source replica");
            (migrated, store_a_runtime, store_a_payload)
        } else {
            panic!("precondition should read one of the seeded source payloads");
        };
    assert_eq!(migrated, 1);

    assert_eq!(
        reader
            .get(target_key)
            .expect("reader should see the draining replica payload after migration"),
        expected_after
    );
    let migrated_route = reader
        .query_route(target_key)
        .expect("route query should succeed")
        .expect("route should exist");
    assert!(
        migrated_route
            .replicas
            .iter()
            .all(|replica| replica.owner != drained_runtime),
        "drained owner should be removed from the migrated route"
    );
}

#[test]
fn evacuate_owned_replicas_via_explicit_writer_preserves_readability() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_a_transport = Arc::new(TestTransport::new("writer-via-a-segment"));
    let store_b_transport = Arc::new(store_a_transport.peer("writer-via-b-segment"));
    let router_transport = Arc::new(store_a_transport.peer("writer-via-router-segment"));
    let reader_transport = Arc::new(store_a_transport.peer("writer-via-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut store_a = StoreClientBuilder::new(metadata.clone(), "writer-via-store-a")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_a_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-a build should succeed");
    let store_b = StoreClientBuilder::new(metadata.clone(), "writer-via-store-b")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(store_b_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store-b build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "writer-via-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    let reader = StoreClientBuilder::new(metadata, "writer-via-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    store_a
        .register_local_memory()
        .expect("store-a memory should register");
    store_b
        .register_local_memory()
        .expect("store-b memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    store_a
        .mount_segment(4096, 0, vec!["dram".to_string()])
        .expect("admin mount should succeed");

    wait_for_membership_convergence(&[&store_a, &store_b, &router, &reader]);

    let mut expected = BTreeMap::new();
    let mut owned_keys = Vec::new();
    for index in 0..24 {
        let key = format!("writer-via-key-{index}");
        let value = format!("value-{index:02}").into_bytes();
        router
            .put_with_policy(&key, &value, &ReplicationPolicy::new().prefer_local(false))
            .expect("seed routed put should succeed");
        let route = router
            .query_route(&key)
            .expect("route query should succeed")
            .expect("route should exist");
        if route.replicas[0].owner == *store_a.runtime_id() {
            expected.insert(key.clone(), value);
            owned_keys.push(key);
        }
    }
    assert!(
        !owned_keys.is_empty(),
        "expected at least one object to land on store-a"
    );

    let migrated = store_a
        .evacuate_owned_replicas_via(&router)
        .expect("explicit writer evacuation should succeed");
    assert_eq!(migrated, owned_keys.len());
    assert_eq!(store_a.lease().state, ClientLifecycleState::Draining);
    assert!(
        store_a
            .list_segments()
            .expect("segment listing should succeed")
            .is_empty(),
        "all local segments should retire after explicit writer evacuation"
    );

    for key in owned_keys {
        let route = router
            .query_route(&key)
            .expect("post-evacuation route query should succeed")
            .expect("post-evacuation route should exist");
        assert!(
            route
                .replicas
                .iter()
                .all(|replica| replica.owner != *store_a.runtime_id()),
            "evacuated route still references store-a"
        );
        assert_eq!(
            reader.get(&key).expect("reader get should succeed"),
            expected[&key]
        );
    }

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains(
        "mooncake_store_segment_lifecycle_total{tenant=\"default\",action=\"mount_segment\",result=\"ok\"}"
    ));
    assert!(metrics.contains(
        "mooncake_store_segment_lifecycle_total{tenant=\"default\",action=\"retire_segment\",result=\"ok\"}"
    ));
    assert!(metrics.contains(
        "mooncake_store_rebalance_routes_total{tenant=\"default\",phase=\"migrate\",result=\"ok\"}"
    ));
    assert!(metrics
        .contains("mooncake_store_rebalance_bytes_total{tenant=\"default\",phase=\"migrate\"}"));
}

#[test]
fn hot_upgrade_evacuation_pins_owned_routes_to_successor() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let predecessor_transport = Arc::new(TestTransport::new("pin-upgrade-old-segment"));
    let predecessor_factory = predecessor_transport.factory();
    let successor_transport = Arc::new(predecessor_transport.peer("pin-upgrade-new-segment"));
    let spare_transport = Arc::new(predecessor_transport.peer("pin-upgrade-spare-segment"));
    let reader_transport = Arc::new(predecessor_transport.peer("pin-upgrade-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let mut predecessor = StoreClientBuilder::new(metadata.clone(), "pin-upgrade-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(predecessor_transport)
        .transport_factory(predecessor_factory)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("predecessor build should succeed");
    let mut successor = StoreClientBuilder::new(metadata.clone(), "pin-upgrade-store")
        .state(ClientLifecycleState::Standby)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(successor_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("successor build should succeed");
    let spare = StoreClientBuilder::new(metadata.clone(), "pin-upgrade-spare")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(spare_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("spare build should succeed");
    let reader = StoreClientBuilder::new(metadata, "pin-upgrade-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(reader_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    predecessor
        .register_local_memory()
        .expect("predecessor memory should register");
    successor
        .register_local_memory()
        .expect("successor memory should register");
    spare
        .register_local_memory()
        .expect("spare memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    // Own the seeded replica so the handoff has an owned route to pin.
    predecessor
        .put_with_policy(
            "pin-upgrade-key",
            b"pin-upgrade-payload",
            &ReplicationPolicy::new().prefer_local(true),
        )
        .expect("seed put should succeed");
    let initial = predecessor
        .query_route("pin-upgrade-key")
        .expect("initial route query should succeed")
        .expect("initial route should exist");
    assert!(initial
        .replicas
        .iter()
        .any(|replica| replica.owner == *predecessor.runtime_id()));

    predecessor
        .enter_draining()
        .expect("predecessor should drain");
    predecessor
        .plan_handoff(
            ClientEpoch(2),
            HandoffKind::HotUpgrade,
            1,
            100,
            Some(u64::MAX),
        )
        .expect("handoff planning should succeed");
    successor
        .activate_if_targeted_handoff()
        .expect("successor activation should succeed")
        .expect("targeted handoff should be visible");

    let successor_runtime = successor.runtime_id().clone();
    let migrated = predecessor
        .evacuate_owned_replicas_to_runtime(&successor_runtime)
        .expect("targeted hot-upgrade evacuation should succeed");
    assert_eq!(migrated, 1);
    assert!(
        predecessor
            .list_segments()
            .expect("segment listing should succeed")
            .is_empty(),
        "predecessor segments should retire after migration"
    );

    let route = reader
        .query_route("pin-upgrade-key")
        .expect("post-upgrade route query should succeed")
        .expect("post-upgrade route should exist");
    assert!(route
        .replicas
        .iter()
        .all(|replica| replica.owner != *predecessor.runtime_id()));
    assert!(route
        .replicas
        .iter()
        .any(|replica| replica.owner == successor_runtime));
    assert_eq!(
        reader
            .get("pin-upgrade-key")
            .expect("reader get should succeed"),
        b"pin-upgrade-payload"
    );
}

#[test]
fn hot_upgrade_evacuation_refreshes_expired_predecessor_lease() {
    let metadata = Arc::new(CountingMetadataBackend::with_expiring_live_clients(
        Arc::new(InMemoryMetadataBackend::new()),
    ));
    let predecessor_transport = Arc::new(TestTransport::new("expiring-upgrade-old-segment"));
    let predecessor_factory = predecessor_transport.factory();
    let successor_transport = Arc::new(predecessor_transport.peer("expiring-upgrade-new-segment"));
    let reader_transport = Arc::new(predecessor_transport.peer("expiring-upgrade-reader-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let predecessor_expiry = now_ms().saturating_add(60);
    let long_expiry = now_ms().saturating_add(10_000);
    let mut predecessor = StoreClientBuilder::new(metadata.clone(), "expiring-upgrade-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(predecessor_transport)
        .transport_factory(predecessor_factory)
        .local_memory(storage_config())
        .build(predecessor_expiry)
        .expect("predecessor build should succeed");
    let mut successor = StoreClientBuilder::new(metadata.clone(), "expiring-upgrade-store")
        .state(ClientLifecycleState::Standby)
        .label("pool", "pool-a")
        .label("storage", "true")
        .transport(successor_transport)
        .local_memory(storage_config())
        .build(long_expiry)
        .expect("successor build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "expiring-upgrade-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(reader_transport)
        .local_memory(storage_config())
        .routed_writes(planner, 1)
        .build(long_expiry)
        .expect("reader build should succeed");

    predecessor
        .register_local_memory()
        .expect("predecessor memory should register");
    successor
        .register_local_memory()
        .expect("successor memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");

    predecessor
        .put("expiring-upgrade-key", b"expiring-upgrade-payload")
        .expect("seed put should succeed");
    predecessor
        .enter_draining()
        .expect("predecessor should drain");
    predecessor
        .plan_handoff(
            ClientEpoch(2),
            HandoffKind::HotUpgrade,
            1,
            100,
            Some(u64::MAX),
        )
        .expect("handoff planning should succeed");
    successor
        .activate_if_targeted_handoff()
        .expect("successor activation should succeed")
        .expect("targeted handoff should be visible");

    sleep(Duration::from_millis(80));
    assert!(
        metadata
            .list_live_clients()
            .expect("live clients should list")
            .into_iter()
            .all(|lease| lease.runtime != *predecessor.runtime_id()),
        "predecessor lease should age out before evacuation begins"
    );

    let successor_runtime = successor.runtime_id().clone();
    let migrated = predecessor
        .evacuate_owned_replicas_to_runtime(&successor_runtime)
        .expect("evacuation should refresh the predecessor lease before migrating");
    assert_eq!(migrated, 1);

    let route = reader
        .query_route("expiring-upgrade-key")
        .expect("post-upgrade route query should succeed")
        .expect("post-upgrade route should exist");
    assert!(route
        .replicas
        .iter()
        .all(|replica| replica.owner != *predecessor.runtime_id()));
    assert!(route
        .replicas
        .iter()
        .any(|replica| replica.owner == successor_runtime));
    assert_eq!(
        reader
            .get("expiring-upgrade-key")
            .expect("reader get should succeed"),
        b"expiring-upgrade-payload"
    );
}

#[test]
fn internal_allocator_and_store_state_cover_edge_cases() {
    let owner = ClientRuntimeId::new("writer", ClientEpoch(7));
    let primary = SegmentAnnouncement {
        owner: owner.clone(),
        segment_name: SegmentName::new("alloc-primary"),
        transport_endpoint: None,
        transport_segment_descriptor: None,
        capacity_bytes: 128,
        used_bytes: 0,
        target_chunks: Vec::new(),
        state: SegmentLifecycleState::Active,
        alignment_bytes: 16,
        tags: vec!["dram".to_string()],
    };
    let secondary = SegmentAnnouncement {
        segment_name: SegmentName::new("alloc-secondary"),
        transport_endpoint: None,
        transport_segment_descriptor: None,
        capacity_bytes: 64,
        ..primary.clone()
    };
    let draining = SegmentAnnouncement {
        segment_name: SegmentName::new("alloc-draining"),
        transport_endpoint: None,
        transport_segment_descriptor: None,
        state: SegmentLifecycleState::Draining,
        ..primary.clone()
    };

    let mut allocator = LocalAllocatorState::default();
    allocator.upsert(&primary);
    allocator.upsert(&secondary);
    allocator.upsert(&draining);
    assert!(allocator.can_fit_after_eviction(None, 128));
    assert!(!allocator.can_fit_after_eviction(None, 129));
    assert!(allocator.can_fit_after_eviction(Some(&primary.segment_name), 128));
    assert!(!allocator.can_fit_after_eviction(Some(&primary.segment_name), 129));
    assert!(!allocator.can_fit_after_eviction(Some(&primary.segment_name), 0));
    assert!(allocator.can_fit_after_eviction(Some(&secondary.segment_name), 63));
    assert!(!allocator.can_fit_after_eviction(Some(&secondary.segment_name), 65));
    assert!(!allocator.can_fit_after_eviction(Some(&draining.segment_name), 1));
    assert_eq!(allocator.announcements().len(), 3);
    assert!(allocator.announcement(&primary.segment_name).is_some());
    assert!(matches!(
        allocator.update_state(&SegmentName::new("missing"), SegmentLifecycleState::Active),
        Err(StoreError::NotFound(_))
    ));

    let first = allocator
        .reserve_any(&owner, 17)
        .expect("allocator should reserve from the largest segment");
    assert_eq!(first.segment_name, primary.segment_name);
    allocator
        .release(
            &owner,
            &first.segment_name,
            first.offset_bytes,
            first.length_bytes,
            first.allocation_id,
        )
        .expect("release should succeed");
    let reused = allocator
        .reserve_specific(&owner, &first.segment_name, 17)
        .expect("free span should be reusable");
    assert_eq!(reused.offset_bytes, first.offset_bytes);
    allocator.remove(&draining.segment_name);
    assert!(allocator.announcement(&draining.segment_name).is_none());

    let mut mismatch = SegmentAllocator::new(primary.clone());
    let reserved = mismatch
        .reserve(&owner, &primary.segment_name, 15)
        .expect("reservation should succeed");
    assert!(matches!(
        mismatch.release(
            &owner,
            &primary.segment_name,
            reserved.offset_bytes,
            14,
            reserved.allocation_id,
        ),
        Err(StoreError::Allocator(_))
    ));

    let mut missing = SegmentAllocator::new(primary.clone());
    assert!(matches!(
        missing.release(&owner, &primary.segment_name, 0, 1, 0),
        Err(StoreError::Allocator(_))
    ));

    let mut merged = SegmentAllocator::new(primary.clone());
    let recycled = merged
        .reserve(&owner, &primary.segment_name, 15)
        .expect("reservation should succeed");
    merged
        .release(
            &owner,
            &primary.segment_name,
            recycled.offset_bytes,
            recycled.length_bytes,
            recycled.allocation_id,
        )
        .expect("release should succeed");
    let next_announcement = SegmentAnnouncement {
        transport_endpoint: None,
        transport_segment_descriptor: None,
        used_bytes: 64,
        target_chunks: Vec::new(),
        alignment_bytes: 1,
        state: SegmentLifecycleState::Active,
        tags: vec!["nvme".to_string()],
        ..primary.clone()
    };
    merged.merge_announcement(&next_announcement);
    assert_eq!(merged.announcement.state, SegmentLifecycleState::Active);
    assert_eq!(merged.cursor_bytes, 64);
    assert!(matches!(
        merged.reserve(&owner, &primary.segment_name, 0),
        Err(StoreError::Allocator(_))
    ));

    let pending_deadline = now_ms().saturating_add(1_000);
    allocator.mark_pending_allocation(
        &primary.segment_name,
        reused.offset_bytes,
        reused.length_bytes,
        pending_deadline,
    );
    assert!(allocator
        .pending_allocations(now_ms())
        .contains(&AllocationSpan {
            segment_name: primary.segment_name.clone(),
            offset_bytes: reused.offset_bytes,
            length_bytes: reused.length_bytes,
        }));
    let pending_route = mooncake_store_core::ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("default::allocator-pending"),
        namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
        logical_key: Some("allocator-pending".to_string()),
        canonical_key: None,
        sharing_scope: Some("default".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: owner.clone(),
            segment_name: primary.segment_name.clone(),
            allocation_id: None,
            offset: Some(0),
            segment_offset: reused.offset_bytes,
            length: reused.length_bytes,
            checksum: None,
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    allocator.clear_pending_route(&pending_route, &owner);
    assert!(allocator.pending_allocations(now_ms()).is_empty());

    let shared_allocator = Arc::new(Mutex::new(LocalAllocatorState::default()));
    shared_allocator.lock().upsert(&primary);
    let adapter = LocalAllocatorAdapter {
        runtime: owner.clone(),
        allocator: shared_allocator.clone(),
        storage_owner: test_storage_owner_state(&owner, shared_allocator.clone()),
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
        transfer_stall_timeout: Duration::from_secs(1),
        request_timeout_override: None,
        allocation_lifecycle: AllocationLifecycleConfig::default(),
    };
    let wrong_owner = ClientRuntimeId::new("other", ClientEpoch(9));
    assert!(matches!(
        adapter.reserve_any(&wrong_owner, 8),
        Err(StoreError::InvalidState(_))
    ));
    assert!(adapter
        .batch_reserve_any(&wrong_owner, &[8, 8])
        .into_iter()
        .all(|result| matches!(result, Err(StoreError::InvalidState(_)))));

    let batch = adapter.batch_reserve_any(&owner, &[8, 8]);
    assert_eq!(batch.len(), 2);
    let specific = adapter.batch_reserve_specific(
        &owner,
        &[crate::control_plane::ReserveSpecificOp {
            segment_name: primary.segment_name.clone(),
            length_bytes: 8,
        }],
    );
    assert!(specific[0].is_ok());

    let transport = TestTransport::new("state-primary");
    let remote_handle = transport.add_external_segment("remote-segment", 128);
    let mut state = StoreState::default();
    assert!(matches!(
        state.memory_ref(),
        Err(StoreError::InvalidState(_))
    ));
    state.memory = Some(
        crate::memory::LocalMemoryState::register(
            &transport,
            &SegmentName::new("state-primary"),
            &storage_config(),
        )
        .expect("local memory should register"),
    );
    assert!(state.memory_mut().is_ok());
    let next_a = state.next_segment_name(&SegmentName::new("state-primary"));
    let next_b = state.next_segment_name(&SegmentName::new("state-primary"));
    assert_ne!(next_a, next_b);
    assert_eq!(
        state
            .open_segment(&transport, "remote-segment")
            .expect("remote segment should open"),
        remote_handle
    );
    assert_eq!(
        state
            .open_segment(&transport, "remote-segment")
            .expect("remote segment should be cached"),
        remote_handle
    );

    let mut buffer = [0u8; 64];
    let buffer_ptr = buffer.as_mut_ptr().cast::<c_void>();
    state
        .register_external_buffer(&transport, buffer_ptr, buffer.len())
        .expect("buffer registration should succeed");
    assert!(state.buffer_is_registered(buffer_ptr, 16));
    assert!(matches!(
        state.register_external_buffer(&transport, unsafe { buffer.as_mut_ptr().add(8).cast() }, 8),
        Err(StoreError::Allocator(_))
    ));
    assert!(matches!(
        state.unregister_external_buffer(&transport, buffer_ptr, 8),
        Err(StoreError::Allocator(_))
    ));
    assert!(state.buffer_is_registered(buffer_ptr, 16));
    state
        .unregister_external_buffer(&transport, buffer_ptr, buffer.len())
        .expect("buffer unregister should succeed");
    assert!(!state.buffer_is_registered(buffer_ptr, 1));

    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 1,
        tenant: "tenant-a".to_string(),
        qos_tier: "default".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-a"),
        offset_bytes: 0,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 50,
        policy_rank: 0,
        tenant: "tenant-b".to_string(),
        qos_tier: "bronze".to_string(),
        storage_runtime: owner,
        segment_name: SegmentName::new("seg-b"),
        offset_bytes: 16,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    assert_eq!(state.take_due_reclaims(10).len(), 1);
    assert_eq!(state.pending_reclaims.len(), 1);
}

#[test]
fn drain_stale_release_waits_for_pending_publish_deadline() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pending-deadline-store"));
    let client = StoreClientBuilder::new(metadata, "pending-deadline-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .request_timeout(Duration::from_millis(25))
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("memory registration should succeed");

    let reservation = client
        .reserve_segment_allocation(client.runtime_id(), None, 32, true)
        .expect("reservation should succeed");
    let primary = client.segment_name().expect("primary segment should exist");
    client
        .drain_segment_internal(&primary, true)
        .expect("segment drain should succeed");
    assert_eq!(
        client
            .release_stale_local_allocations(&BTreeSet::new())
            .expect("fresh pending reservation should not be released"),
        0
    );

    sleep(Duration::from_millis(400));
    assert_eq!(
        client
            .release_stale_local_allocations(&BTreeSet::new())
            .expect("expired pending reservation should be released"),
        1
    );
    assert!(
        client
            .allocator
            .lock()
            .pending_allocations(now_ms())
            .is_empty(),
        "expired pending reservation should no longer block drain"
    );
    assert_eq!(reservation.length_bytes, 32);
}

#[test]
fn local_allocator_pending_window_respects_publish_and_timeout() {
    let owner = ClientRuntimeId::new("pending-owner", ClientEpoch(11));
    let primary = SegmentAnnouncement {
        owner: owner.clone(),
        segment_name: SegmentName::new("pending-primary"),
        transport_endpoint: None,
        transport_segment_descriptor: None,
        capacity_bytes: 128,
        used_bytes: 0,
        target_chunks: Vec::new(),
        state: SegmentLifecycleState::Active,
        alignment_bytes: 16,
        tags: vec!["dram".to_string()],
    };
    let mut allocator = LocalAllocatorState::default();
    allocator.upsert(&primary);

    let published = allocator
        .reserve_any(&owner, 17)
        .expect("reservation should succeed");
    allocator.mark_pending_reservation(&published, now_ms().saturating_add(200));
    assert!(
        allocator
            .stale_allocations(&BTreeSet::new(), now_ms())
            .is_empty(),
        "fresh pending allocation should not be stale"
    );
    let route = mooncake_store_core::ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("default::pending-route"),
        namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
        logical_key: Some("pending-route".to_string()),
        canonical_key: None,
        sharing_scope: Some("default".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(1),
        state: mooncake_store_core::RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: owner.clone(),
            segment_name: published.segment_name.clone(),
            allocation_id: None,
            offset: Some(0),
            segment_offset: published.offset_bytes,
            length: published.length_bytes,
            checksum: None,
            tier: mooncake_store_core::ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    allocator.clear_pending_route(&route, &owner);
    assert!(
        allocator.pending_allocations(now_ms()).is_empty(),
        "published route should clear the pending allocation window"
    );

    let orphaned = allocator
        .reserve_any(&owner, 17)
        .expect("second reservation should succeed");
    allocator.mark_pending_reservation(&orphaned, now_ms().saturating_add(50));
    assert!(
        !allocator
            .stale_allocations(&BTreeSet::new(), now_ms())
            .contains(&AllocationSpan {
                segment_name: orphaned.segment_name.clone(),
                offset_bytes: orphaned.offset_bytes,
                length_bytes: orphaned.length_bytes,
            }),
        "fresh orphan should still be protected by the pending window"
    );
    sleep(Duration::from_millis(80));
    assert!(allocator
        .stale_allocations(&BTreeSet::new(), now_ms())
        .contains(&AllocationSpan {
            segment_name: orphaned.segment_name,
            offset_bytes: orphaned.offset_bytes,
            length_bytes: orphaned.length_bytes,
        }));
}

#[test]
fn qos_tier_reclaims_low_priority_before_high_priority() {
    let mut state = StoreState::default();
    let owner = ClientRuntimeId::new("owner-a", ClientEpoch(1));
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 3,
        tenant: "tenant-a".to_string(),
        qos_tier: "critical".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-critical"),
        offset_bytes: 0,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 2,
        tenant: "tenant-a".to_string(),
        qos_tier: "gold".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-gold"),
        offset_bytes: 8,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 0,
        tenant: "tenant-a".to_string(),
        qos_tier: "bronze".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-bronze"),
        offset_bytes: 16,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 1,
        tenant: "tenant-a".to_string(),
        qos_tier: "default".to_string(),
        storage_runtime: owner,
        segment_name: SegmentName::new("seg-default"),
        offset_bytes: 24,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });

    let due = state.take_due_reclaims(10);
    assert_eq!(due.len(), 4);
    assert_eq!(due[0].segment_name, SegmentName::new("seg-bronze"));
    assert_eq!(due[1].segment_name, SegmentName::new("seg-default"));
    assert_eq!(due[2].segment_name, SegmentName::new("seg-gold"));
    assert_eq!(due[3].segment_name, SegmentName::new("seg-critical"));
}

#[test]
fn due_reclaims_are_sorted_by_policy_rank_then_due_time() {
    let mut state = StoreState::default();
    let owner = ClientRuntimeId::new("owner-a", ClientEpoch(1));
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 2,
        tenant: "tenant-a".to_string(),
        qos_tier: "gold".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-a"),
        offset_bytes: 0,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 0,
        tenant: "tenant-b".to_string(),
        qos_tier: "bronze".to_string(),
        storage_runtime: owner.clone(),
        segment_name: SegmentName::new("seg-b"),
        offset_bytes: 8,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });
    state.pending_reclaims.push_back(PendingReclaim {
        due_at_ms: 5,
        policy_rank: 0,
        tenant: "tenant-b".to_string(),
        qos_tier: "default".to_string(),
        storage_runtime: owner,
        segment_name: SegmentName::new("seg-c"),
        offset_bytes: 16,
        length_bytes: 8,
        allocation_id: 0,
        route_key: ObjectKey(String::new()),
        cold_backing: None,
    });

    let due = state.take_due_reclaims(10);
    assert_eq!(due.len(), 3);
    assert_eq!(due[0].segment_name, SegmentName::new("seg-b"));
    assert_eq!(due[1].segment_name, SegmentName::new("seg-c"));
    assert_eq!(due[2].segment_name, SegmentName::new("seg-a"));
}

#[test]
fn batch_get_into_returns_partial_results_when_some_keys_miss() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("partial-resolve-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("partial-resolve-router-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "partial-resolve-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "partial-resolve-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    wait_for_membership_convergence(&[&storage, &router]);

    let payload = b"partial-resolve-payload";
    router
        .put("existing-key", payload)
        .expect("put should succeed");

    let mut buf_a = vec![0u8; 64];
    let mut buf_b = vec![0u8; 64];
    let mut requests = vec![
        GetRequest::new("existing-key", &mut buf_a),
        GetRequest::new("missing-key", &mut buf_b),
    ];
    let sizes = router
        .batch_get_into(&mut requests)
        .expect("batch_get_into should return Ok even when some keys are missing");
    assert_eq!(sizes[0], payload.len(), "existing key should return data");
    assert_eq!(sizes[1], 0, "missing key should return zero bytes");
    assert_eq!(&buf_a[..sizes[0]], payload);
}

#[test]
fn batch_get_returns_empty_for_missing_keys_in_partial_batch() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("partial-batch-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("partial-batch-router-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "partial-batch-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "partial-batch-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    wait_for_membership_convergence(&[&storage, &router]);

    let payload = b"partial-batch-payload";
    router
        .put("batch-existing", payload)
        .expect("put should succeed");

    let result = router
        .batch_get(&[
            ObjectRef::new("batch-existing"),
            ObjectRef::new("batch-missing"),
        ])
        .expect("batch_get should return Ok for partial results");
    assert_eq!(result[0], payload, "existing key should return data");
    assert!(result[1].is_empty(), "missing key should return empty vec");
}

#[test]
fn single_get_still_returns_not_found_for_missing_key() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("single-miss-storage-segment"));
    let router_transport = Arc::new(storage_transport.peer("single-miss-router-segment"));

    let storage = StoreClientBuilder::new(metadata.clone(), "single-miss-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    let router = StoreClientBuilder::new(metadata.clone(), "single-miss-router")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(router_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("router build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");
    router
        .register_local_memory()
        .expect("router memory should register");
    wait_for_membership_convergence(&[&storage, &router]);

    let error = router.get("nonexistent-key").unwrap_err();
    assert!(
        matches!(error, StoreError::NotFound(_)),
        "single get of missing key should return NotFound, got {error}"
    );
}

#[test]
fn batch_put_from_rejects_stale_route_when_readable_filter_excludes_replica_owner() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let dead_transport = Arc::new(TestTransport::new("stale-overwrite-dead-segment"));
    let writer_transport = Arc::new(dead_transport.peer("stale-overwrite-writer-segment"));

    let dead_store = StoreClientBuilder::new(metadata.clone(), "stale-overwrite-dead")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(dead_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("dead store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "stale-overwrite-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .route_control(RouteControlMode::MetadataOnly)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    dead_store
        .register_local_memory()
        .expect("dead store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&dead_store, &writer]);

    let source = b"stale-overwrite-initial-data-pad";
    writer
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(dead_store.runtime_id().storage_key());
    let initial_routes = writer
        .batch_put_from(&[PutFromRequest::new(
            "stale-overwrite-key",
            source.as_ptr().cast(),
            source.len(),
        )
        .replication(policy)])
        .expect("initial put should succeed");
    assert_eq!(initial_routes.len(), 1);
    assert_eq!(
        initial_routes[0].replicas[0].owner,
        *dead_store.runtime_id(),
        "initial route should point to dead_store"
    );

    let namespace = metadata.route_namespace();
    mooncake_store_route::update_readable_filter(
        &namespace,
        Some(BTreeSet::from([writer.runtime_id().clone()])),
    );

    let new_source = b"stale-overwrite-replaced-data!!";
    writer
        .register_buffer(new_source.as_ptr() as *mut c_void, new_source.len())
        .expect("new source buffer should register");

    let local_policy = ReplicationPolicy::new().prefer_local(true);
    let error = writer
        .batch_put_from(&[PutFromRequest::new(
            "stale-overwrite-key",
            new_source.as_ptr().cast(),
            new_source.len(),
        )
        .replication(local_policy)])
        .expect_err("stale unreadable route must still reject duplicate put");
    assert!(matches!(error, StoreError::Conflict(_)));
    let current = metadata
        .get_object_route(&initial_routes[0].key)
        .expect("raw route lookup should succeed")
        .expect("stale route should remain present");
    assert_eq!(
        current.replicas[0].owner,
        *dead_store.runtime_id(),
        "duplicate put must preserve the stale route owner"
    );
    assert_eq!(current.version, initial_routes[0].version);
    mooncake_store_route::update_readable_filter(&namespace, None);
}

#[test]
fn embedded_wrh_is_exist_preserves_suspect_route_until_explicit_remove() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let dead_transport = Arc::new(TestTransport::new("embedded-evict-dead-segment"));
    let writer_transport = Arc::new(dead_transport.peer("embedded-evict-writer-segment"));

    let dead_store = StoreClientBuilder::new(metadata.clone(), "embedded-evict-dead")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .route_control(RouteControlMode::EmbeddedWrh)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(dead_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("dead store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "embedded-evict-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .route_control(RouteControlMode::EmbeddedWrh)
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    dead_store
        .register_local_memory()
        .expect("dead store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&dead_store, &writer]);

    let key = "embedded-evict-key";
    let initial_data = b"embedded-evict-initial-data";
    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(dead_store.runtime_id().storage_key());
    dead_store
        .put_with_policy(key, initial_data, &policy)
        .expect("initial put should succeed");
    let initial_route = writer
        .query_route(key)
        .expect("initial route lookup should succeed")
        .expect("initial route should exist");

    let namespace = metadata.route_namespace();
    mooncake_store_route::update_readable_filter(
        &namespace,
        Some(BTreeSet::from([writer.runtime_id().clone()])),
    );

    let replacement = b"embedded-evict-replacement-data";
    writer
        .register_buffer(replacement.as_ptr() as *mut c_void, replacement.len())
        .expect("replacement source should register");
    let requests = [PutFromRequest::new(
        key,
        replacement.as_ptr().cast(),
        replacement.len(),
    )];
    assert!(matches!(
        writer.batch_put_from(&requests),
        Err(StoreError::Conflict(_))
    ));

    assert!(!writer.is_exist(key).expect("is_exist should succeed"));
    mooncake_store_route::update_readable_filter(&namespace, None);

    // A stale membership snapshot must not turn a read miss into permission to overwrite.
    assert!(writer
        .is_exist(key)
        .expect("route should be readable again"));
    assert!(matches!(
        writer.batch_put_from(&requests),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        writer.query_route(key).unwrap().as_ref(),
        Some(&initial_route)
    );
    assert_eq!(writer.get(key).unwrap(), initial_data);

    writer
        .remove(key, true)
        .expect("explicit remove should succeed");
    assert!(!writer.is_exist(key).unwrap());
    let recreated = writer
        .batch_put_from(&requests)
        .expect("batch put should recreate the explicitly removed route");
    assert_eq!(recreated.len(), 1);
    assert!(recreated[0].version > initial_route.version);
    assert_eq!(
        writer.get(key).expect("recreated value should be readable"),
        replacement
    );
    writer
        .unregister_buffer(replacement.as_ptr() as *mut c_void, replacement.len())
        .expect("replacement source should unregister");
}

#[test]
fn batch_put_from_succeeds_when_authority_has_version_floor_but_no_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("floor-test-segment"));

    let store = StoreClientBuilder::new(metadata.clone(), "floor-test-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");

    store
        .register_local_memory()
        .expect("memory should register");
    wait_for_membership_convergence(&[&store]);

    let source = b"floor-test-initial-data-padding";
    store
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    let initial_routes = store
        .batch_put_from(&[PutFromRequest::new(
            "floor-test-key",
            source.as_ptr().cast(),
            source.len(),
        )])
        .expect("initial put should succeed");
    assert_eq!(initial_routes.len(), 1);
    let initial_version = initial_routes[0].version;

    store
        .remove("floor-test-key", false)
        .expect("remove should succeed");
    let exists_after_remove = store
        .is_exist("floor-test-key")
        .expect("is_exist should succeed");
    assert!(!exists_after_remove, "route should be gone after remove");

    let namespace = metadata.route_namespace();
    mooncake_store_route::update_readable_filter(
        &namespace,
        Some(BTreeSet::from([store.runtime_id().clone()])),
    );

    let new_source = b"floor-test-new-data-after-floor";
    store
        .register_buffer(new_source.as_ptr() as *mut c_void, new_source.len())
        .expect("new source buffer should register");

    let new_routes = store
        .batch_put_from(&[PutFromRequest::new(
            "floor-test-key",
            new_source.as_ptr().cast(),
            new_source.len(),
        )])
        .expect("put after remove should succeed via version_floor in CAS response");
    assert_eq!(new_routes.len(), 1);
    assert!(
        new_routes[0].version > initial_version,
        "new route version ({:?}) should exceed initial version ({:?}) due to floor",
        new_routes[0].version,
        initial_version,
    );
}

#[test]
fn put_succeeds_when_authority_has_version_floor_but_no_route() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("put-floor-segment"));

    let store = StoreClientBuilder::new(metadata.clone(), "put-floor-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");

    store
        .register_local_memory()
        .expect("memory should register");
    wait_for_membership_convergence(&[&store]);

    let initial_data = b"put-floor-initial-data-padding";
    let initial_route = store
        .put("put-floor-key", initial_data)
        .expect("initial put should succeed");
    let initial_version = initial_route.version;

    store
        .remove("put-floor-key", false)
        .expect("remove should succeed");
    assert!(
        !store
            .is_exist("put-floor-key")
            .expect("is_exist should succeed"),
        "route should be gone after remove"
    );

    let new_data = b"put-floor-new-data-after-floor-";
    let new_route = store
        .put("put-floor-key", new_data)
        .expect("put after remove should succeed via version_floor in CAS response");
    assert!(
        new_route.version > initial_version,
        "new route version ({:?}) should exceed initial version ({:?}) due to floor",
        new_route.version,
        initial_version,
    );
}

#[test]
fn batch_put_from_version_floor_works_with_remote_storage_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("floor-remote-store-segment"));
    let writer_transport = Arc::new(store_transport.peer("floor-remote-writer-segment"));
    let planner = PlacementPlanner::new(metadata.clone()).require_label("storage", "true");

    let store = StoreClientBuilder::new(metadata.clone(), "floor-remote-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "floor-remote-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(planner, 1)
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store, &writer]);

    let source = b"floor-remote-initial-data-pad!!";
    writer
        .register_buffer(source.as_ptr() as *mut c_void, source.len())
        .expect("source buffer should register");

    let initial_routes = writer
        .batch_put_from(&[PutFromRequest::new(
            "floor-remote-key",
            source.as_ptr().cast(),
            source.len(),
        )])
        .expect("initial put should succeed");
    assert_eq!(initial_routes.len(), 1);
    let initial_version = initial_routes[0].version;
    assert_eq!(
        initial_routes[0].replicas[0].owner,
        *store.runtime_id(),
        "initial route should point to the remote storage store"
    );

    writer
        .remove("floor-remote-key", false)
        .expect("remove should succeed");

    let new_source = b"floor-remote-new-data-after-fl!";
    writer
        .register_buffer(new_source.as_ptr() as *mut c_void, new_source.len())
        .expect("new source buffer should register");

    let new_routes = writer
        .batch_put_from(&[PutFromRequest::new(
            "floor-remote-key",
            new_source.as_ptr().cast(),
            new_source.len(),
        )])
        .expect("put after remove should succeed via version_floor in CAS response");
    assert_eq!(new_routes.len(), 1);
    assert!(
        new_routes[0].version > initial_version,
        "new route version ({:?}) should exceed initial version ({:?}) due to floor",
        new_routes[0].version,
        initial_version,
    );
}

#[test]
fn put_version_floor_works_with_remote_storage_authority() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let store_transport = Arc::new(TestTransport::new("put-floor-remote-store-seg"));
    let writer_transport = Arc::new(store_transport.peer("put-floor-remote-writer-seg"));

    let store = StoreClientBuilder::new(metadata.clone(), "put-floor-remote-store")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(store_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "put-floor-remote-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    store
        .register_local_memory()
        .expect("store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&store, &writer]);

    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(store.runtime_id().storage_key());
    let initial_data = b"put-floor-remote-initial-data!";
    let initial_route = writer
        .put_with_policy("put-floor-remote-key", initial_data, &policy)
        .expect("initial put should succeed");
    let initial_version = initial_route.version;

    writer
        .remove("put-floor-remote-key", false)
        .expect("remove should succeed");

    let new_data = b"put-floor-remote-new-data-pad!";
    let new_route = writer
        .put_with_policy("put-floor-remote-key", new_data, &policy)
        .expect("put after remove should succeed via version_floor in CAS response");
    assert!(
        new_route.version > initial_version,
        "new route version ({:?}) should exceed initial version ({:?}) due to floor",
        new_route.version,
        initial_version,
    );
}

#[test]
fn readable_filter_miss_retains_route_until_snapshot_recovers() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let dead_transport = Arc::new(TestTransport::new("is-exist-filter-dead-segment"));
    let reader_transport = Arc::new(dead_transport.peer("is-exist-filter-reader-seg"));

    let dead_store = StoreClientBuilder::new(metadata.clone(), "is-exist-filter-dead")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(dead_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("dead store build should succeed");
    let reader = StoreClientBuilder::new(metadata.clone(), "is-exist-filter-reader")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(reader_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("reader build should succeed");

    dead_store
        .register_local_memory()
        .expect("dead store memory should register");
    reader
        .register_local_memory()
        .expect("reader memory should register");
    wait_for_membership_convergence(&[&dead_store, &reader]);

    let data = b"is-exist-filter-test-data-pad!";
    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(dead_store.runtime_id().storage_key());
    dead_store
        .put_with_policy("is-exist-filter-key", data, &policy)
        .expect("initial put should succeed");

    assert!(
        reader
            .is_exist("is-exist-filter-key")
            .expect("is_exist should succeed"),
        "route should be visible before readable filter activation"
    );

    let namespace = metadata.route_namespace();
    mooncake_store_route::update_readable_filter(
        &namespace,
        Some(BTreeSet::from([reader.runtime_id().clone()])),
    );

    assert!(
        !reader
            .is_exist("is-exist-filter-key")
            .expect("is_exist should succeed"),
        "route should be invisible when readable filter excludes all replica owners"
    );

    mooncake_store_route::update_readable_filter(&namespace, None);

    assert!(
        reader
            .is_exist("is-exist-filter-key")
            .expect("is_exist should succeed"),
        "a suspect route should recover when the readable filter is deactivated"
    );
    assert_eq!(reader.get("is-exist-filter-key").unwrap(), data);
}

#[test]
fn readable_filter_suspect_preserves_create_conflict_and_explicit_delete() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let dead_transport = Arc::new(TestTransport::new("evict-floor-dead-seg"));
    let writer_transport = Arc::new(dead_transport.peer("evict-floor-writer-seg"));

    let dead_store = StoreClientBuilder::new(metadata.clone(), "evict-floor-dead")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(dead_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("dead store build should succeed");
    let writer = StoreClientBuilder::new(metadata.clone(), "evict-floor-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .live_client_sync_interval(Duration::from_secs(60))
        .transport(writer_transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    dead_store
        .register_local_memory()
        .expect("dead store memory should register");
    writer
        .register_local_memory()
        .expect("writer memory should register");
    wait_for_membership_convergence(&[&dead_store, &writer]);

    let data = b"evict-floor-test-data-payload!";
    let policy = ReplicationPolicy::new()
        .prefer_local(false)
        .preferred_storage_owner(dead_store.runtime_id().storage_key());
    dead_store
        .put_with_policy("evict-floor-key", data, &policy)
        .expect("initial put should succeed");

    let initial_route = writer
        .query_route("evict-floor-key")
        .expect("get route should succeed")
        .expect("route should exist after put");
    let initial_version = initial_route.version;

    let namespace = metadata.route_namespace();
    mooncake_store_route::update_readable_filter(
        &namespace,
        Some(BTreeSet::from([writer.runtime_id().clone()])),
    );

    assert!(
        !writer
            .is_exist("evict-floor-key")
            .expect("is_exist should succeed"),
        "is_exist should return false when all replicas are unreadable"
    );

    mooncake_store_route::update_readable_filter(&namespace, None);

    let new_data = b"evict-floor-test-data-updated";
    assert!(
        !writer
            .cas_route("evict-floor-key", None, Some(&initial_route))
            .unwrap()
            .applied
    );
    assert_eq!(writer.get("evict-floor-key").unwrap(), data);
    assert_eq!(
        writer
            .query_route("evict-floor-key")
            .unwrap()
            .unwrap()
            .version,
        initial_version
    );

    // Explicit deletion still fences the retained suspect version.
    mooncake_store_route::update_readable_filter(&namespace, Some(BTreeSet::new()));
    assert!(!writer.is_exist("evict-floor-key").unwrap());
    writer.remove("evict-floor-key", true).unwrap();
    mooncake_store_route::update_readable_filter(&namespace, None);
    assert!(!writer.is_exist("evict-floor-key").unwrap());
    writer
        .put("evict-floor-key", new_data)
        .expect("re-put after explicit deletion should succeed");

    let new_route = writer
        .query_route("evict-floor-key")
        .expect("get route should succeed")
        .expect("route should exist after re-put");
    assert!(
        new_route.version > initial_version,
        "re-put version {:?} must exceed explicitly deleted version {:?}",
        new_route.version,
        initial_version
    );
}

mod adversarial;
mod cold_tier_restore_tests;
mod fault_injection_prop;
mod lifecycle_tests;
mod namespace_adversarial;
mod namespace_isolation_tests;
mod perf_invariant_tests;
mod quota_prop;
mod review_gc_starvation;
mod route_migration_tests;
mod routing_prop;
mod routing_tests;
mod snapshot_cold_retention_tests;
mod snapshot_routed_retention_tests;
mod store_client_tests;
mod transport_prop;
mod unit_tests;

struct ApplyThenFailRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    fail_once: AtomicBool,
    confirmation_fails: AtomicBool,
}

struct ApplyBatchThenFailRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    fail_once: AtomicBool,
}

struct FailBeforeApplyRouteDirectory {
    inner: Arc<dyn RouteDirectory>,
    fail_once: AtomicBool,
}

impl RouteDirectory for ApplyThenFailRouteDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        self.inner.get_object_route(observer, key)
    }

    fn confirm_replica_reference(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> mooncake_store_core::Result<RouteReplicaReference> {
        if self.confirmation_fails.load(Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected exact confirmation transport failure".to_string(),
            ));
        }
        self.inner.confirm_replica_reference(observer, key, replica)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        let result = self
            .inner
            .compare_and_swap_object_route(observer, key, expected, next)?;
        if result.applied && self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected route CAS reply loss after apply".to_string(),
            ));
        }
        Ok(result)
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

impl RouteDirectory for ApplyBatchThenFailRouteDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        self.inner.get_object_route(observer, key)
    }

    fn confirm_replica_reference(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> mooncake_store_core::Result<RouteReplicaReference> {
        self.inner.confirm_replica_reference(observer, key, replica)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        self.inner
            .compare_and_swap_object_route(observer, key, expected, next)
    }

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteCasRequest],
    ) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<mooncake_store_core::CasResult>>>
    {
        let results = self
            .inner
            .compare_and_swap_object_routes(observer, requests)?;
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected batched route CAS reply loss after apply".to_string(),
            ));
        }
        Ok(results)
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

impl RouteDirectory for FailBeforeApplyRouteDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        self.inner.get_object_route(observer, key)
    }

    fn confirm_replica_reference(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> mooncake_store_core::Result<RouteReplicaReference> {
        self.inner.confirm_replica_reference(observer, key, replica)
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<mooncake_store_core::CasResult> {
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected route CAS failure before apply".to_string(),
            ));
        }
        self.inner
            .compare_and_swap_object_route(observer, key, expected, next)
    }

    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

#[test]
fn batch_buffer_delete_reclaims_untracked_remote_allocations() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let storage_transport = Arc::new(TestTransport::new("batch-delete-reuse-storage-segment"));
    let writer_transport = Arc::new(storage_transport.peer("batch-delete-reuse-writer-segment"));
    let next_writer_transport =
        Arc::new(storage_transport.peer("batch-delete-reuse-next-writer-segment"));
    let storage = StoreClientBuilder::new(metadata.clone(), "batch-delete-reuse-storage")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(storage_transport)
        .local_memory(storage_config_with_bytes(16))
        .build(test_future_expiry_ms())
        .expect("storage build should succeed");
    storage
        .register_local_memory()
        .expect("storage memory should register");

    let routes = {
        let writer = StoreClientBuilder::new(metadata.clone(), "batch-delete-reuse-writer")
            .state(ClientLifecycleState::Active)
            .label("pool", "pool-a")
            .label("storage", "false")
            .route_control(RouteControlMode::EmbeddedWrh)
            .live_client_sync_interval(fast_live_client_sync_interval())
            .transport(writer_transport)
            .local_memory(rw_only_config())
            .routed_writes(
                PlacementPlanner::new(metadata.clone()).require_label("storage", "true"),
                1,
            )
            .build(test_future_expiry_ms())
            .expect("writer build should succeed");
        writer
            .register_local_memory()
            .expect("writer memory should register");
        wait_for_membership_convergence(&[&storage, &writer]);

        let mut source = *b"abcdefghijklmnop";
        writer
            .register_buffer(source.as_mut_ptr().cast(), source.len())
            .expect("source buffer should register");
        let policy = ReplicationPolicy::new()
            .replica_count(1)
            .prefer_local(false)
            .preferred_storage_owner(storage.runtime_id().storage_key());
        let routes = writer
            .batch_put_from(&[
                PutFromRequest::new("batch-deleted-a", source.as_ptr().cast(), 8)
                    .replication(policy.clone()),
                PutFromRequest::new(
                    "batch-deleted-b",
                    unsafe { source.as_ptr().add(8).cast() },
                    8,
                )
                .replication(policy),
            ])
            .expect("batch_put_from should fill remote storage");

        let mut target = [0u8; 16];
        writer
            .register_buffer(target.as_mut_ptr().cast(), target.len())
            .expect("target buffer should register");
        let (target_a, target_b) = target.split_at_mut(8);
        let sizes = writer
            .batch_get_into(&mut [
                GetRequest::new("batch-deleted-a", target_a),
                GetRequest::new("batch-deleted-b", target_b),
            ])
            .expect("batch_get_into should read the remote payloads");
        assert_eq!(sizes, vec![8, 8]);
        assert_eq!(&target, b"abcdefghijklmnop");
        routes
    };

    // This test exercises recovery after local CLOCK tracking is lost. Route
    // hit report delivery is covered separately, so establish the local entry
    // directly instead of making the reclaim invariant depend on its timing.
    for route in &routes {
        storage.storage_owner.track_route(route);
    }
    let mark_expired_pending = |route: &ObjectRoute| {
        let replica = route
            .replicas
            .iter()
            .find(|replica| replica.owner == *storage.runtime_id())
            .expect("route should contain the storage replica");
        storage.allocator.lock().mark_pending_allocation(
            &replica.segment_name,
            replica.segment_offset,
            replica.length,
            0,
        );
    };
    for route in &routes {
        wait_for_storage_clock_route(&storage, route, false);
        storage.storage_owner.hot_replicas.remove_key(&route.key);
        mark_expired_pending(route);
    }
    storage
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert_eq!(
        storage
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("live route reconciliation should succeed"),
        0,
        "authoritative live routes must protect untracked allocations"
    );
    assert_eq!(storage.allocator.lock().usage_bytes().0, 16);

    for route in &routes {
        let cas = storage
            .route_directory
            .compare_and_swap_object_route(&storage.lease, &route.key, Some(route.version), None)
            .expect("route delete CAS should succeed");
        assert!(cas.applied, "route delete CAS should apply");
        mark_expired_pending(route);
    }
    storage
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert!(
        storage
            .storage_owner
            .hot_replicas
            .clock
            .lock()
            .tracked_allocation_spans()
            .is_empty(),
        "test setup must model route tracking lost before delete cleanup"
    );

    let next_writer = StoreClientBuilder::new(metadata.clone(), "batch-delete-reuse-next-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .route_control(RouteControlMode::EmbeddedWrh)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .transport(next_writer_transport)
        .local_memory(rw_only_config())
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("next writer build should succeed");
    next_writer
        .register_local_memory()
        .expect("next writer memory should register");
    wait_for_membership_convergence(&[&storage, &next_writer]);

    let mut fresh = *b"ABCDEFGHIJKLMNOP";
    next_writer
        .register_buffer(fresh.as_mut_ptr().cast(), fresh.len())
        .expect("fresh source buffer should register");
    let policy = ReplicationPolicy::new()
        .replica_count(1)
        .prefer_local(false)
        .preferred_storage_owner(storage.runtime_id().storage_key());
    let fresh_routes = next_writer
        .batch_put_from(&[
            PutFromRequest::new("batch-fresh-a", fresh.as_ptr().cast(), 8)
                .replication(policy.clone()),
            PutFromRequest::new("batch-fresh-b", unsafe { fresh.as_ptr().add(8).cast() }, 8)
                .replication(policy),
        ])
        .expect("batch_put_from should reuse deleted remote allocations");

    assert_eq!(fresh_routes.len(), 2);
    assert_eq!(storage.allocator.lock().usage_bytes().0, 16);
    for route in fresh_routes {
        assert_eq!(route.replicas[0].owner, *storage.runtime_id());
    }
}

#[test]
fn orphaned_pending_allocation_reclaims_after_publication_deadline() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("orphan-pending-owner-segment"));
    let client = StoreClientBuilder::new(metadata, "orphan-pending-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let reservation = {
        let mut allocator = client.allocator.lock();
        let reservation = allocator
            .reserve_any(client.runtime_id(), 16)
            .expect("local reservation should succeed");
        allocator.mark_pending_reservation(&reservation, now_ms().saturating_add(40));
        reservation
    };
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("fresh pending orphan reconciliation should succeed"),
        0,
        "fresh pending allocation should keep its publication fence"
    );

    sleep(Duration::from_millis(60));
    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("expired pending orphan reconciliation should succeed"),
        1,
        "orphaned pending allocation should be reclaimable after publication deadline"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "orphaned allocation should release physical bytes"
    );
    assert!(
        client
            .allocator
            .lock()
            .pending_allocations(now_ms())
            .is_empty(),
        "released orphan should leave no pending allocation"
    );
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(
        &metrics,
        "allocator_candidate",
        "pending_confirmation",
        1,
    );
    assert_eviction_guard_event_at_least(&metrics, "allocation_confirmation", "absent", 1);
    assert_eviction_guard_event_at_least(&metrics, "local_commit", "released", 1);
    assert_eq!(reservation.length_bytes, 16);
}

#[test]
fn pending_publication_recovery_releases_absent_identity_without_candidate_scan() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pending-publication-absent-segment"));
    let client = StoreClientBuilder::new(metadata, "pending-publication-absent")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should create a tracked pending publication");

    assert_eq!(
        owner
            .recover_due_pending_publications()
            .expect("absent pending publication recovery should succeed"),
        1,
        "only the exact confirmed-absent allocation should release"
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    assert!(client
        .allocator
        .lock()
        .pending_allocations(now_ms())
        .is_empty());
    assert_eq!(reservation.length_bytes, 16);

    assert_eq!(
        directory.bounded_reads(),
        0,
        "recovery must query the exact allocation ledger, not scan CLOCK candidates"
    );
    assert_eq!(directory.full_reads(), 0);
}

#[test]
fn pending_publication_authority_failures_are_shared_backed_off() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pending-publication-backoff-segment"));
    let client = StoreClientBuilder::new(metadata, "pending-publication-backoff")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should create a due pending publication");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    directory
        .fail_allocation_reference_key_queries
        .store(true, Ordering::Relaxed);
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );

    assert_eq!(
        owner
            .recover_due_pending_publications()
            .expect("an indeterminate authority result must retain the publication"),
        0
    );
    assert_eq!(directory.allocation_reference_key_queries(), 1);
    assert_eq!(
        owner
            .recover_due_pending_publications()
            .expect("the shared backoff must skip an immediate retry"),
        0
    );
    assert_eq!(
        directory.allocation_reference_key_queries(),
        1,
        "one authority failure must back off all due publications for this owner"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "backoff must retain bytes until an authority can prove the allocation is absent"
    );
}

#[test]
fn pending_publication_recovery_finalizes_exact_identity_without_candidate_scan() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pending-publication-exact-segment"));
    let client = StoreClientBuilder::new(metadata, "pending-publication-exact")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route_key = ObjectKey::new("default::pending-publication-exact");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should create a tracked pending publication");
    let route = ObjectRoute {
        storage_policy: None,
        key: route_key,
        namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
        logical_key: Some("pending-publication-exact".to_string()),
        canonical_key: None,
        sharing_scope: Some("default".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            allocation_id: Some(reservation.allocation_id),
            offset: Some(reservation.offset_bytes),
            segment_offset: reservation.offset_bytes,
            length: reservation.length_bytes,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    let cas = client
        .route_ops()
        .publish_route(&route.key, None, &route)
        .expect("route publication should succeed");
    assert!(cas.applied);

    assert_eq!(
        owner
            .recover_due_pending_publications()
            .expect("exact pending publication recovery should succeed"),
        0,
        "a live route must finalize CLOCK rather than release its allocation"
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    assert!(client
        .allocator
        .lock()
        .pending_allocations(now_ms())
        .is_empty());
    assert!(!owner
        .hot_replicas
        .clock
        .lock()
        .allocation_spans_for_key(&route.key)
        .is_empty());

    assert_eq!(
        directory.bounded_reads(),
        0,
        "recovery must query the exact allocation ledger, not scan CLOCK candidates"
    );
    assert_eq!(directory.full_reads(), 0);
}

#[test]
fn pending_publication_recovery_prepares_cold_backing_before_releasing_fence() {
    let _cold_guard = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("pending-publication-cold-segment"));
    let client = StoreClientBuilder::new(metadata, "pending-publication-cold")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .cold_tier_target(cold_tier_test_config("pending-publication-cold"))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route_key = ObjectKey::new("default::pending-publication-cold");
    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should create a tracked pending publication");
    let route = ObjectRoute {
        storage_policy: None,
        key: route_key.clone(),
        namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
        logical_key: Some("pending-publication-cold".to_string()),
        canonical_key: None,
        sharing_scope: Some("default".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            allocation_id: Some(reservation.allocation_id),
            offset: Some(reservation.offset_bytes),
            segment_offset: reservation.offset_bytes,
            length: reservation.length_bytes,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    assert!(
        client
            .route_ops()
            .publish_route(&route.key, None, &route)
            .expect("route publication should succeed")
            .applied
    );

    client
        .storage_owner
        .recover_due_pending_publications()
        .expect("recovery should prepare cold backing while the allocation is fenced");

    let current = client
        .route_ops()
        .load_route(&route_key)
        .expect("route lookup should succeed")
        .expect("route should remain published");
    let cold_backing = current
        .cold_backing
        .expect("recovery must publish cold backing before releasing the allocation fence");
    assert_eq!(cold_backing.length, 16);
    assert!(client
        .allocator
        .lock()
        .pending_allocations(now_ms())
        .is_empty());

    let _ = std::fs::remove_dir_all(cold_tier_existing_test_root("pending-publication-cold"));
}

#[test]
fn delete_pending_releases_absent_exact_identity() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-pending-absent-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-pending-absent")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should succeed");
    let entry = DeletePendingEntry {
        route_key: ObjectKey::new("default::delete-pending-absent"),
        identity: Some(AllocationRouteIdentity {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
            allocation_id: reservation.allocation_id,
        }),
        cold_backing: None,
        reclaim_grace_ms: 0,
        prepare_only: false,
        expected_route_version: None,
    };

    assert_eq!(
        client
            .storage_owner
            .enqueue_delete_pending(std::slice::from_ref(&entry))
            .expect("delete pending should be accepted"),
        1
    );
    assert_eq!(client.storage_owner.pending_deletes.lock().entries.len(), 1);
    assert_eq!(
        client
            .storage_owner
            .process_pending_deletes(1)
            .expect("absent delete pending should release"),
        1
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
    assert!(client
        .storage_owner
        .pending_deletes
        .lock()
        .entries
        .is_empty());
}

#[test]
fn delete_pending_queue_backpressure_preserves_pending_publication_recovery() {
    let _metrics_guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-pending-queue-full-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-pending-queue-full")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should create a pending publication");
    let identity = AllocationIdentity {
        segment_name: reservation.segment_name.clone(),
        offset_bytes: reservation.offset_bytes,
        length_bytes: reservation.length_bytes,
        allocation_id: reservation.allocation_id,
    };
    let entry = DeletePendingEntry {
        route_key: ObjectKey::new("default::delete-pending-queue-full"),
        identity: Some(AllocationRouteIdentity {
            owner: client.runtime_id().clone(),
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
            allocation_id: identity.allocation_id,
        }),
        cold_backing: None,
        reclaim_grace_ms: 0,
        prepare_only: false,
        expected_route_version: None,
    };

    {
        let mut pending = client.storage_owner.pending_deletes.lock();
        for index in 0..PENDING_DELETE_MAX_ENTRIES {
            let queued_identity = AllocationIdentity {
                segment_name: SegmentName::new(format!("queue-fill-{index}")),
                offset_bytes: 0,
                length_bytes: 1,
                allocation_id: index as u64 + 1,
            };
            pending.entries.insert(
                queued_identity.clone(),
                PendingDelete {
                    route_key: ObjectKey::new(format!("default::queue-fill-{index}")),
                    identity: queued_identity,
                    grace_ms: 0,
                    expected_route_version: None,
                    prepared_at_ms: 0,
                    confirmed_absent_at_ms: None,
                    confirmation_attempts: 0,
                    next_attempt_at_ms: u64::MAX,
                    confirmation_in_progress: false,
                    deferred: false,
                    prepare_only: false,
                },
            );
        }
    }

    assert_eq!(
        client
            .storage_owner
            .enqueue_delete_pending(std::slice::from_ref(&entry))
            .expect("queue-full notification should be handled"),
        0,
        "backpressure deliberately drops the best-effort delete notification"
    );
    let allocation = AllocationSpan {
        segment_name: identity.segment_name.clone(),
        offset_bytes: identity.offset_bytes,
        length_bytes: identity.length_bytes,
    };
    assert!(
        matches!(
            client.allocator.lock().pending_allocations.get(&allocation),
            Some(PendingAllocation::Publication { allocation_id, .. })
                if *allocation_id == identity.allocation_id
        ),
        "a dropped notification must retain PendingPublish as the exact recovery fence"
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    assert_eq!(
        client
            .storage_owner
            .recover_due_pending_publications()
            .expect("the retained fence must remain recoverable"),
        1
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
}

#[test]
fn delete_pending_force_notification_overrides_grace_without_blind_release() {
    let _metrics_guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-pending-force-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-pending-force")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should succeed");
    let entry = DeletePendingEntry {
        route_key: ObjectKey::new("default::delete-pending-force"),
        identity: Some(AllocationRouteIdentity {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
            allocation_id: reservation.allocation_id,
        }),
        cold_backing: None,
        reclaim_grace_ms: 60_000,
        prepare_only: false,
        expected_route_version: None,
    };

    client
        .storage_owner
        .enqueue_delete_pending(std::slice::from_ref(&entry))
        .expect("graceful delete notification should be accepted");
    assert_eq!(
        client
            .storage_owner
            .process_due_delete_pending_for_reserve()
            .expect("future delete notification should not be queried"),
        0
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);

    let mut forced = entry;
    forced.reclaim_grace_ms = 0;
    client
        .storage_owner
        .enqueue_delete_pending(std::slice::from_ref(&forced))
        .expect("shutdown force notification should be accepted");
    client
        .storage_owner
        .read_pin_registry
        .pin(&reservation.segment_name, reservation.offset_bytes);
    assert_eq!(
        client
            .storage_owner
            .process_due_delete_pending_for_reserve()
            .expect("a force notification must still respect active readers"),
        0
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    client
        .storage_owner
        .read_pin_registry
        .unpin(&reservation.segment_name, reservation.offset_bytes);
    client
        .storage_owner
        .enqueue_delete_pending(std::slice::from_ref(&forced))
        .expect("the unpinned notification should be retried");
    assert_eq!(
        client
            .storage_owner
            .process_due_delete_pending_for_reserve()
            .expect("force notification should confirm an absent identity"),
        1
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 0);
}

#[test]
fn delete_pending_retains_republished_exact_identity() {
    let _metrics_guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-pending-referenced-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-pending-referenced")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let reservation = client
        .allocator
        .lock()
        .reserve_any_with_pending_publication(client.runtime_id(), 16, 0)
        .expect("reservation should succeed");
    let route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("default::delete-pending-referenced"),
        namespace: Some(NamespaceScope::with_defaults(Some("default"), None, None)),
        logical_key: Some("delete-pending-referenced".to_string()),
        canonical_key: None,
        sharing_scope: Some("default".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            allocation_id: Some(reservation.allocation_id),
            offset: Some(reservation.offset_bytes),
            segment_offset: reservation.offset_bytes,
            length: reservation.length_bytes,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };
    assert!(
        client
            .route_ops()
            .publish_route(&route.key, None, &route)
            .expect("route publication should succeed")
            .applied
    );
    let entry = DeletePendingEntry {
        route_key: route.key.clone(),
        identity: Some(AllocationRouteIdentity {
            owner: client.runtime_id().clone(),
            segment_name: reservation.segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
            allocation_id: reservation.allocation_id,
        }),
        cold_backing: None,
        reclaim_grace_ms: 0,
        prepare_only: false,
        expected_route_version: None,
    };

    client
        .storage_owner
        .enqueue_delete_pending(std::slice::from_ref(&entry))
        .expect("delete pending should be accepted");
    assert!(
        client
            .route_directory
            .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None,)
            .expect("the original publication must be removed")
            .applied
    );
    let mut republished = route.clone();
    republished.version = RouteVersion(2);
    assert!(
        client
            .route_ops()
            .publish_route(&republished.key, None, &republished)
            .expect("the same allocation generation must be republished")
            .applied
    );
    assert_eq!(
        client
            .storage_owner
            .process_pending_deletes(1)
            .expect("referenced identity must be retained"),
        0
    );
    assert_eq!(client.allocator.lock().usage_bytes().0, 16);
    assert!(client
        .storage_owner
        .pending_deletes
        .lock()
        .entries
        .is_empty());
    wait_for_storage_clock_route(&client, &republished, false);
}

#[test]
fn delete_reclaim_does_not_downgrade_unknown_owner_to_legacy_release() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-unknown-owner-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-unknown-owner")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("client should build");
    let owner = ClientRuntimeId::new("delete-unknown-remote-owner", ClientEpoch(1));
    let route = ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("default::delete-unknown-owner"),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: owner.clone(),
            segment_name: SegmentName::new("delete-unknown-owner-segment"),
            allocation_id: Some(7),
            offset: None,
            segment_offset: 0,
            length: 16,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };

    client.live_client_cache.lock().store(Vec::new());
    assert_eq!(
        client.allocation_lifecycle_owner_mode(&owner),
        AllocationLifecycleOwnerMode::Unknown
    );

    client.schedule_reclaim_after_logical_remove(&route);

    assert!(
        client.state.lock().pending_reclaims.is_empty(),
        "unknown owner capability must not use the destructive legacy reclaim path"
    );
}

#[test]
fn metadata_only_directory_forwards_multi_key_lookup_once() {
    let metadata = Arc::new(CountingMetadataBackend::new(Arc::new(
        InMemoryMetadataBackend::new(),
    )));
    let client = StoreClientBuilder::new(metadata.clone(), "batch-forwarding")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new("batch-forwarding-segment")))
        .build(test_future_expiry_ms())
        .expect("metadata-only client should build");

    let keys = [ObjectKey::new("first"), ObjectKey::new("second")];
    let routes = client
        .route_directory
        .get_object_routes(&client.lease(), &keys)
        .expect("batch lookup should succeed");

    assert_eq!(routes, vec![None, None]);
    assert_eq!(metadata.get_object_routes_calls.load(Ordering::Relaxed), 1);
    assert_eq!(metadata.get_object_route_calls(), 0);
}

#[test]
fn metadata_only_client_does_not_advertise_allocation_lifecycle_capability() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("metadata-only-lifecycle-segment"));
    let client = StoreClientBuilder::new(metadata, "metadata-only-lifecycle")
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("metadata-only client should build");

    assert!(
        !client
            .lease()
            .compatibility
            .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY),
        "metadata-only route control cannot safely recover exact pending publications"
    );
}

#[test]
fn put_retains_lifecycle_reservation_when_route_cas_reply_is_lost() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("put-cas-reply-loss-segment"));
    let mut client = StoreClientBuilder::new(metadata, "put-cas-reply-loss")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config_with_bytes(64))
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("client memory should register");
    client.route_directory = Arc::new(ApplyThenFailRouteDirectory {
        inner: client.route_directory.clone(),
        fail_once: AtomicBool::new(true),
        confirmation_fails: AtomicBool::new(false),
    });

    let error = client
        .put("put-cas-reply-loss", b"0123456789abcdef")
        .expect_err("applied route CAS reply loss must reach the caller as an unknown outcome");
    assert!(matches!(error, StoreError::Transport(_)));

    let route = client
        .query_route("put-cas-reply-loss")
        .expect("route lookup should succeed after reply loss")
        .expect("route CAS should have applied before the injected reply loss");
    let replica = route
        .replicas
        .first()
        .expect("published route should retain its replica");
    let identity = AllocationIdentity {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
        allocation_id: replica
            .allocation_id
            .expect("lifecycle route needs allocation id"),
    };
    let allocation = AllocationSpan {
        segment_name: identity.segment_name.clone(),
        offset_bytes: identity.offset_bytes,
        length_bytes: identity.length_bytes,
    };
    assert_eq!(
        client.allocator.lock().allocation_identity(&allocation),
        Some(identity.clone()),
        "unknown route CAS outcome must retain the exact allocation until owner recovery"
    );

    let pending = PendingPublication {
        identity: identity.clone(),
    };
    let references = client
        .storage_owner
        .route_ops
        .get_allocation_route_reference_keys_consistent(&[
            mooncake_store_core::AllocationRouteIdentity {
                owner: client.runtime_id().clone(),
                segment_name: identity.segment_name.clone(),
                offset_bytes: identity.offset_bytes,
                length_bytes: identity.length_bytes,
                allocation_id: identity.allocation_id,
            },
        ])
        .expect("exact route reference query should succeed after the applied CAS");
    assert_eq!(
        references[0].state,
        mooncake_store_core::AllocationRouteReferenceState::Exact,
        "owner recovery must observe the exact route published before the reply was lost"
    );
    {
        let mut allocator = client.allocator.lock();
        let pending_allocation = allocator
            .pending_allocations
            .get_mut(&allocation)
            .expect("retained allocation must keep its pending publication token");
        let PendingAllocation::Publication { deadline_ms, .. } = pending_allocation else {
            panic!("lifecycle reserve must create a publication token");
        };
        *deadline_ms = 0;
        allocator.retry_pending_publication(&pending, 0);
    }
    assert_eq!(
        client
            .storage_owner
            .recover_due_pending_publications()
            .expect("owner recovery should confirm the applied route"),
        0,
        "an exact route reference finalizes tracking instead of releasing"
    );
    assert_eq!(
        client.allocator.lock().allocation_identity(&allocation),
        Some(identity),
        "recovery must retain the allocation referenced by the applied route"
    );
    wait_for_storage_clock_route(&client, &route, false);
}

#[test]
fn overwrite_uses_delete_pending_before_releasing_replaced_allocation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("overwrite-delete-pending-segment"));
    let mut local_memory = storage_config_with_bytes(64);
    local_memory.eviction_poll_interval = Duration::ZERO;
    let client = StoreClientBuilder::new(metadata, "overwrite-delete-pending")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(local_memory)
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("client memory should register");

    let original = client
        .put("overwrite-delete-pending", b"0123456789abcdef")
        .expect("original put should succeed");
    let original_replica = original
        .replicas
        .first()
        .expect("original route should contain one replica");
    let original_identity = AllocationIdentity {
        segment_name: original_replica.segment_name.clone(),
        offset_bytes: original_replica.segment_offset,
        length_bytes: original_replica.length,
        allocation_id: original_replica
            .allocation_id
            .expect("lifecycle route needs allocation id"),
    };
    let original_allocation = AllocationSpan {
        segment_name: original_identity.segment_name.clone(),
        offset_bytes: original_identity.offset_bytes,
        length_bytes: original_identity.length_bytes,
    };

    let replacement = client
        .put_object_with_mode(
            &ObjectRef::new("overwrite-delete-pending"),
            b"fedcba9876543210",
            None,
            false,
        )
        .expect("replacement put should succeed");
    let replacement_replica = replacement
        .replicas
        .first()
        .expect("replacement route should contain one replica");
    assert_ne!(
        replacement_replica.allocation_id,
        Some(original_identity.allocation_id),
        "a same-key rewrite must use a new allocation generation"
    );
    assert!(
        client
            .storage_owner
            .pending_deletes
            .lock()
            .entries
            .contains_key(&original_identity),
        "authoritative overwrite must hand the replaced allocation to DeletePending"
    );
    assert_eq!(
        client
            .allocator
            .lock()
            .allocation_identity(&original_allocation),
        Some(original_identity.clone()),
        "old allocation must remain live until exact confirmation observes replacement"
    );

    assert_eq!(
        client
            .storage_owner
            .process_pending_deletes(1)
            .expect("replaced allocation should confirm absent and release"),
        1
    );
    assert!(
        client
            .allocator
            .lock()
            .allocation_identity(&original_allocation)
            .is_none(),
        "old allocation should release only after exact confirmation"
    );
}

#[test]
fn deleted_untracked_route_reclaims_non_pending_owner_allocation() {
    let _metrics_guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-non-pending-owner-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-non-pending-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("delete-non-pending-stale", b"0123456789abcdef")
        .expect("put should succeed");
    client.storage_owner.track_route(&route);
    wait_for_storage_clock_route(&client, &route, false);
    client.storage_owner.hot_replicas.remove_key(&route.key);
    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
        .expect("delete CAS should succeed");
    assert!(cas.applied, "delete CAS should apply");

    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("non-pending stale allocation reclaim should succeed"),
        1,
        "deleted untracked routes should reclaim non-pending owner bytes"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "deleted non-pending allocation should be reusable"
    );
}

#[test]
fn capacity_pressure_forces_bounded_reclaim_of_untracked_allocation() {
    let _metrics_guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("capacity-force-untracked-segment"));
    let client = StoreClientBuilder::new(metadata, "capacity-force-untracked")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(16)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let stale = client
        .put("capacity-force-stale", b"0123456789abcdef")
        .expect("initial put should consume local capacity");
    client.storage_owner.track_route(&stale);
    wait_for_storage_clock_route(&client, &stale, false);
    client.storage_owner.hot_replicas.remove_key(&stale.key);
    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &stale.key, Some(stale.version), None)
        .expect("route delete CAS should succeed");
    assert!(cas.applied, "test setup must remove the stale route");

    // Startup seeds the successful-pass timestamp. After the 100ms minimum
    // cadence, a reserve miss is allowed to force a bounded candidate pass.
    sleep(Duration::from_millis(120));
    let fresh = client
        .put("capacity-force-fresh", b"fedcba9876543210")
        .expect("capacity pressure should reclaim only the proven-unreferenced allocation");
    assert_eq!(fresh.replicas[0].owner, *client.runtime_id());
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        16,
        "the new write should reuse the reclaimed local capacity"
    );
    assert!(
        client
            .query_route("capacity-force-stale")
            .expect("stale route lookup should succeed")
            .is_none(),
        "forced candidate reclaim must not republish the deleted route"
    );
}

#[test]
fn background_eviction_recovers_after_bounded_route_miss() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut client = StoreClientBuilder::new(metadata, "bounded-route-miss")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(Arc::new(TestTransport::new("bounded-route-miss-segment")))
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(64)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    for index in 0..4 {
        let route = client
            .put(&format!("live-{index}"), b"0123456789abcdef")
            .expect("public put should fill local capacity");
        wait_for_storage_clock_route(&client, &route, false);
        owner.track_route(&route);
    }
    directory.miss_bounded_reads.store(true, Ordering::Relaxed);
    let initial = owner
        .evict_until_low_watermark(90, 50)
        .expect("transient bounded miss should fail closed");
    assert_eq!(initial, 0);
    directory.miss_bounded_reads.store(false, Ordering::Relaxed);
    sleep(Duration::from_millis(120));
    let recovered = owner
        .evict_until_low_watermark(90, 50)
        .expect("healthy authorities should allow eviction again");
    eprintln!(
        "recovered={recovered} usage={} pending={} clock={}",
        owner.allocator.lock().usage_bytes().0,
        owner.pending_evictions.lock().len(),
        owner
            .hot_replicas
            .clock
            .lock()
            .entries
            .iter()
            .filter(|x| x.is_some())
            .count(),
    );
    client.storage_owner = owner;
    client
        .put("after-recovery", b"fedcba9876543210")
        .expect("public put must resume after the bounded lookup recovers");
}

#[test]
fn repeated_public_put_recovers_after_clock_misses() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut client = StoreClientBuilder::new(metadata, "clock-miss-queue")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(Arc::new(TestTransport::new("clock-miss-queue-segment")))
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(16 * 1024)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    for index in 0..1024 {
        let route = client
            .put(&format!("queue-live-{index}"), b"0123456789abcdef")
            .expect("public put should fill local capacity");
        owner.track_route(&route);
    }
    directory.miss_bounded_reads.store(true, Ordering::Relaxed);
    for _ in 0..4 {
        assert_eq!(
            owner
                .evict_until_low_watermark(90, 50)
                .expect("bounded miss"),
            0,
        );
    }
    directory.miss_bounded_reads.store(false, Ordering::Relaxed);
    client.storage_owner = owner.clone();
    let mut successful_writes = 0;
    for index in 0..40 {
        sleep(Duration::from_millis(120));
        if client
            .put(&format!("queue-recovered-{index}"), b"fedcba9876543210")
            .is_ok()
        {
            successful_writes += 1;
        }
    }
    eprintln!(
        "successful_writes={successful_writes} usage={} pending={} clock={}",
        owner.allocator.lock().usage_bytes().0,
        owner.pending_evictions.lock().len(),
        owner
            .hot_replicas
            .clock
            .lock()
            .entries
            .iter()
            .filter(|x| x.is_some())
            .count(),
    );
    assert_eq!(
        successful_writes, 40,
        "public writes must recover after the route lookup recovers"
    );
    assert!(
        owner.pending_evictions.lock().is_empty(),
        "recovery must drain the reclaim queue"
    );
}

#[test]
fn deleted_tracked_route_waits_for_publication_fence_before_reclaim() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("delete-pending-owner-segment"));
    let client = StoreClientBuilder::new(metadata, "delete-pending-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("delete-pending-stale", b"0123456789abcdef")
        .expect("stale put should succeed");
    client.storage_owner.track_route(&route);
    wait_for_storage_clock_route(&client, &route, false);
    let replica = route
        .replicas
        .iter()
        .find(|replica| replica.owner == *client.runtime_id())
        .expect("route should contain local replica")
        .clone();
    client.allocator.lock().mark_pending_allocation(
        &replica.segment_name,
        replica.segment_offset,
        replica.length,
        now_ms().saturating_add(40),
    );
    let cas = client
        .route_directory
        .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
        .expect("delete CAS should succeed");
    assert!(cas.applied, "delete CAS should apply");

    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    let reclaimed = client
        .storage_owner
        .reconcile_stale_clock_candidates(None, false)
        .expect("deleted route stale reclaim should succeed");
    assert_eq!(
        reclaimed, 0,
        "a pending publication fence must keep the allocation until its deadline"
    );
    sleep(Duration::from_millis(60));
    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    let reclaimed = client
        .storage_owner
        .reconcile_stale_clock_candidates(None, false)
        .expect("expired publication fence should allow stale reclaim");
    assert_eq!(
        reclaimed, 1,
        "a deleted route should release its allocation after the publication fence expires"
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "expired deleted-route allocation should be reusable"
    );
}

#[test]
fn forced_stale_candidate_reclaim_bypasses_interval_after_publication_fence() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("force-stale-reclaim-segment"));
    let client = StoreClientBuilder::new(metadata, "force-stale-reclaim")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .cold_tier_offload_priority(ColdTierOffloadPriorityConfig::default().eviction_scan_limit(1))
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let routes = [
        client
            .put("force-stale-a", b"abcdefgh")
            .expect("first put should succeed"),
        client
            .put("force-stale-b", b"ABCDEFGH")
            .expect("second put should succeed"),
    ];
    for route in &routes {
        wait_for_storage_clock_route(&client, route, false);
        let replica = &route.replicas[0];
        client.allocator.lock().mark_pending_allocation(
            &replica.segment_name,
            replica.segment_offset,
            replica.length,
            0,
        );
        let cas = client
            .route_directory
            .compare_and_swap_object_route(&client.lease, &route.key, Some(route.version), None)
            .expect("route delete CAS should succeed");
        assert!(cas.applied, "route delete CAS should apply");
    }

    client
        .storage_owner
        .stale_candidate_reconcile_completed_at_ms
        .store(0, Ordering::Relaxed);
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("first stale reclaim should succeed"),
        1
    );
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, false)
            .expect("second non-forced stale reclaim should be throttled"),
        0
    );
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, true)
            .expect("an immediate forced reclaim should respect minimum cadence"),
        0,
        "force_scan bypasses the successful-pass interval, not the 100ms guard"
    );
    sleep(Duration::from_millis(120));
    assert_eq!(
        client
            .storage_owner
            .reconcile_stale_clock_candidates(None, true)
            .expect("forced stale reclaim should run after the minimum cadence"),
        1
    );
    assert_eq!(
        client.allocator.lock().usage_bytes().0,
        0,
        "allocation pressure reclaim should release all deleted-route bytes"
    );
}

#[test]
fn forced_stale_candidate_reclaim_never_starts_owner_route_scan() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new(
        "forced-stale-reclaim-singleflight-segment",
    ));
    let client = StoreClientBuilder::new(metadata, "forced-stale-reclaim-singleflight")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(32)
                .scratch_bytes(4096)
                .alignment(1)
                .reclaim_grace_ms(60_000)
                .eviction_poll_interval(Duration::ZERO),
        )
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("forced-stale-reclaim-singleflight", b"0123456789abcdef")
        .expect("initial put should succeed");
    wait_for_storage_clock_route(&client, &route, false);
    client.storage_owner.hot_replicas.remove_key(&route.key);

    let counting_directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        counting_directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner
        .reconcile_stale_clock_candidates(None, true)
        .expect("forced bounded candidate reclaim should succeed");
    assert_eq!(
        counting_directory.owner_list_scans(),
        0,
        "candidate reclaim must not start an owner-wide route scan"
    );
}

#[test]
fn normal_eviction_does_not_list_all_owner_routes() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("eviction-no-owner-list-segment"));
    let client = StoreClientBuilder::new(metadata, "eviction-no-owner-list")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-no-owner-list", b"0123456789abcdef")
        .expect("initial put should succeed");
    let directory = Arc::new(CountingRouteDirectory::new(client.route_directory.clone()));
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    assert!(
        owner
            .evict_one_blocking(None)
            .expect("normal eviction should succeed"),
        "the cold local replica should be evicted"
    );
    assert_eq!(
        directory.owner_list_scans(),
        0,
        "normal eviction must use its bounded victim route lookup, not an owner-wide route scan"
    );
}

#[test]
fn eviction_rejects_stale_route_metadata_before_route_cas() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("eviction-release-reject-segment"));
    let client = StoreClientBuilder::new(metadata, "eviction-release-reject")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-release-reject", b"0123456789abcdef")
        .expect("initial put should succeed");
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        client.route_directory.clone(),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    let replica = route
        .replicas
        .iter()
        .find(|replica| replica.owner == *client.runtime_id())
        .expect("route should contain the local replica");
    let victim = ClockEntryId {
        route_key: route.key.clone(),
        segment_name: replica.segment_name.clone(),
        segment_offset: replica.segment_offset,
        allocation_id: replica.allocation_id,
    };
    let mut stale_route = route.clone();
    stale_route.replicas[0].length = stale_route.replicas[0].length.saturating_add(1);

    assert!(
        !owner
            .evict_route_replica(&victim, &stale_route, 0, true)
            .expect("stale route metadata should be rejected before eviction CAS"),
        "an eviction must not delete a route when its replica no longer matches the allocator"
    );
    assert!(
        !owner
            .hot_replicas
            .clock
            .lock()
            .allocation_spans_for_key(&route.key)
            .is_empty(),
        "a rejected eviction must retain an exact local tracking record"
    );
    assert!(
        client
            .query_route("eviction-release-reject")
            .expect("route lookup should succeed")
            .is_some(),
        "the stale caller must not delete the still-published route"
    );
    assert_eq!(
        owner.allocator.lock().usage_bytes().0,
        replica.length,
        "the rejected release must not mutate allocator ownership"
    );
}

#[test]
fn eviction_retains_token_when_applied_cas_reply_is_lost() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("eviction-applied-reply-loss-segment"));
    let client = StoreClientBuilder::new(metadata, "eviction-applied-reply-loss")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-applied-reply-loss", b"0123456789abcdef")
        .expect("initial put should succeed");
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
            confirmation_fails: AtomicBool::new(false),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    assert!(
        !owner
            .evict_one_blocking(None)
            .expect("unknown CAS outcome must retain a pending eviction instead of failing"),
        "the foreground attempt must not claim space before the outcome is confirmed"
    );
    assert_eq!(
        owner.pending_evictions.lock().len(),
        1,
        "an applied CAS with a lost reply must remain owner-tracked"
    );
    assert_eq!(
        owner.allocator.lock().usage_bytes().0,
        16,
        "the allocator allocation must remain non-reusable until confirmation"
    );
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(&metrics, "route_cas", "outcome_unknown", 1);

    sleep(Duration::from_millis(120));
    assert_eq!(
        owner
            .process_pending_evictions(1)
            .expect("the exact confirmation should succeed"),
        1,
        "one confirmed absent token should commit exactly once"
    );
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(
        owner.allocator.lock().usage_bytes().0,
        0,
        "the confirmed absent allocation should become reusable"
    );
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(&metrics, "route_confirmation", "absent", 1);
    assert_eviction_guard_event_at_least(&metrics, "local_commit", "released", 1);
}

#[test]
fn eviction_aborts_pending_token_when_unknown_cas_remains_referenced() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new(
        "eviction-referenced-confirmation-segment",
    ));
    let client = StoreClientBuilder::new(metadata, "eviction-referenced-confirmation")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-referenced-confirmation", b"0123456789abcdef")
        .expect("initial put should succeed");
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(FailBeforeApplyRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    assert!(!owner
        .evict_one_blocking(None)
        .expect("unknown CAS outcome should retain pending state"));
    sleep(Duration::from_millis(120));
    assert_eq!(
        owner
            .process_pending_evictions(1)
            .expect("referenced confirmation should succeed"),
        0,
        "a still-referenced route must abort instead of releasing"
    );
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 16);
    assert!(
        !owner
            .hot_replicas
            .clock
            .lock()
            .allocation_spans_for_key(&route.key)
            .is_empty(),
        "abort must keep or restore CLOCK tracking for the live allocation"
    );
}

#[test]
fn eviction_keeps_pending_token_when_exact_confirmation_is_indeterminate() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new(
        "eviction-indeterminate-confirmation-segment",
    ));
    let client = StoreClientBuilder::new(metadata, "eviction-indeterminate-confirmation")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-indeterminate-confirmation", b"0123456789abcdef")
        .expect("initial put should succeed");
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
            confirmation_fails: AtomicBool::new(true),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    assert!(!owner
        .evict_one_blocking(None)
        .expect("unknown CAS outcome should retain pending state"));
    sleep(Duration::from_millis(120));
    assert_eq!(
        owner
            .process_pending_evictions(1)
            .expect("indeterminate confirmation must not fail eviction worker"),
        0
    );
    assert_eq!(owner.pending_evictions.lock().len(), 1);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 16);
}

#[test]
fn pending_eviction_retries_settle_to_low_frequency_after_default_limit() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("eviction-pending-retry-backoff-segment"));
    let client = StoreClientBuilder::new(metadata, "eviction-pending-retry-backoff")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(32))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let route = client
        .put("eviction-pending-retry-backoff", b"0123456789abcdef")
        .expect("initial put should succeed");
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
            confirmation_fails: AtomicBool::new(true),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_route(&route);

    assert!(!owner
        .evict_one_blocking(None)
        .expect("unknown CAS outcome should retain pending state"));
    let identity = owner
        .pending_evictions
        .lock()
        .keys()
        .next()
        .cloned()
        .expect("failed CAS must create one pending token");

    // CAS reply loss already scheduled the first 100ms retry. The second
    // retry remains quick, while the third retains the token but switches to
    // the low-frequency interval instead of busy-looping RPCs.
    let before = now_ms();
    owner.defer_pending_eviction(&identity, PendingEvictionPhase::PendingConfirmation);
    let scheduled = owner
        .pending_evictions
        .lock()
        .get(&identity)
        .expect("token should remain pending")
        .next_attempt_at_ms;
    assert!(
        scheduled >= before.saturating_add(200),
        "the second retry should observe its configured exponential delay"
    );
    let before = now_ms();
    owner.defer_pending_eviction(&identity, PendingEvictionPhase::PendingConfirmation);
    let pending = owner.pending_evictions.lock();
    let pending = pending
        .get(&identity)
        .expect("token should remain pending after retry budget");
    let scheduled = pending.next_attempt_at_ms;
    assert!(
        scheduled >= before.saturating_add(PENDING_EVICTION_RETRY_MAX_MS),
        "the retained token must stop issuing confirmation RPCs at a hot cadence"
    );
    assert!(
        pending.deferred,
        "the retained reclaim token must be surfaced as deferred once its retry budget is exhausted"
    );
}

#[test]
fn background_watermark_batch_retains_token_when_applied_cas_reply_is_lost() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new(
        "background-batch-applied-reply-loss-segment",
    ));
    let client = StoreClientBuilder::new(metadata, "background-batch-applied-reply-loss")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(60))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let routes = (0..3)
        .map(|index| {
            client
                .put(
                    &format!("background-batch-applied-reply-loss-{index}"),
                    &[index as u8; 20],
                )
                .expect("put should succeed")
        })
        .collect::<Vec<_>>();
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
            confirmation_fails: AtomicBool::new(false),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_routes(&routes);

    assert_eq!(
        owner
            .evict_until_low_watermark(60, 0)
            .expect("batch eviction should retain unknown CAS outcomes"),
        2,
        "only CAS replies that were received may release their allocator allocations"
    );
    assert_eq!(owner.pending_evictions.lock().len(), 1);
    assert_eq!(
        owner.allocator.lock().usage_bytes().0,
        20,
        "the allocation with an applied but unacknowledged CAS must remain non-reusable"
    );
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(&metrics, "route_cas", "outcome_unknown", 1);

    sleep(Duration::from_millis(120));
    assert_eq!(
        owner
            .process_pending_evictions(1)
            .expect("the exact confirmation should succeed"),
        1,
        "the pending token should release exactly once after confirmation"
    );
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 0);
}

#[test]
fn background_watermark_batch_retains_all_tokens_when_complete_reply_is_lost() {
    let _metrics_guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new(
        "background-batch-complete-reply-loss-segment",
    ));
    let client = StoreClientBuilder::new(metadata, "background-batch-complete-reply-loss")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(transport)
        .local_memory(storage_config_with_bytes(60))
        .build(test_future_expiry_ms())
        .expect("client build should succeed");
    client
        .register_local_memory()
        .expect("local memory should register");

    let routes = (0..3)
        .map(|index| {
            client
                .put(
                    &format!("background-batch-complete-reply-loss-{index}"),
                    &[index as u8; 20],
                )
                .expect("put should succeed")
        })
        .collect::<Vec<_>>();
    let owner = test_storage_owner_state_with_route_directory(
        &client,
        Arc::new(ApplyBatchThenFailRouteDirectory {
            inner: client.route_directory.clone(),
            fail_once: AtomicBool::new(true),
        }),
        ColdTierOffloadPriorityConfig::default(),
    );
    owner.track_routes(&routes);

    assert_eq!(
        owner
            .evict_until_low_watermark(60, 0)
            .expect("batch reply loss must retain every token for confirmation"),
        0,
        "no allocation may be released when the complete batch outcome is unknown"
    );
    assert_eq!(owner.pending_evictions.lock().len(), 3);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 60);
    let metrics = render_prometheus_metrics();
    assert_eviction_guard_event_at_least(&metrics, "route_cas", "outcome_unknown", 3);

    sleep(Duration::from_millis(120));
    assert_eq!(
        owner
            .process_pending_evictions(3)
            .expect("each exact confirmation should succeed"),
        3,
        "all pending allocations should release exactly once after confirmation"
    );
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 0);
}

mod batch_put_status_tests;
mod multi_buffer_direct_metrics_tests;

struct AppliedMigrationReplyLossDirectory {
    inner: Arc<dyn RouteDirectory>,
    key: ObjectKey,
    fail_once: AtomicBool,
}
impl RouteDirectory for AppliedMigrationReplyLossDirectory {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        self.inner.get_object_route(observer, key)
    }
    fn confirm_replica_reference(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> Result<RouteReplicaReference> {
        self.inner.confirm_replica_reference(observer, key, replica)
    }
    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<mooncake_store_core::CasResult> {
        let result = self
            .inner
            .compare_and_swap_object_route(observer, key, expected, next)?;
        if key == &self.key && result.applied && self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected migration reply loss after apply".to_string(),
            ));
        }
        Ok(result)
    }
    fn metadata(&self) -> &dyn MetadataBackend {
        self.inner.metadata()
    }
}

#[test]
fn migration_applied_reply_loss_keeps_publicly_readable_generation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let ta = Arc::new(TestTransport::new("migration-unknown-a"));
    let tb = Arc::new(ta.peer("migration-unknown-b"));
    let tr = Arc::new(ta.peer("migration-unknown-reader"));
    let a = StoreClientBuilder::new(metadata.clone(), "migration-unknown-a")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("route", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(ta)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .unwrap();
    let mut b = StoreClientBuilder::new(metadata.clone(), "migration-unknown-b")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("route", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(tb)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .unwrap();
    let reader = StoreClientBuilder::new(metadata, "migration-unknown-reader")
        .state(ClientLifecycleState::Active)
        .label("storage", "false")
        .label("route", "false")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(tr)
        .live_client_sync_interval(fast_live_client_sync_interval())
        .local_memory(rw_only_config())
        .build(test_future_expiry_ms())
        .unwrap();
    a.register_local_memory().unwrap();
    b.register_local_memory().unwrap();
    reader.register_local_memory().unwrap();
    wait_for_membership_convergence(&[&a, &b, &reader]);
    let key = "migration-unknown";
    let payload = vec![0x41; 4096];
    let seeded = a.put(key, &payload).unwrap();
    assert_eq!(seeded.replicas[0].owner, *a.runtime_id());
    let target = b.segment_name().unwrap();
    b.route_directory = Arc::new(AppliedMigrationReplyLossDirectory {
        inner: b.route_directory.clone(),
        key: seeded.key.clone(),
        fail_once: AtomicBool::new(true),
    });
    let object_id = LogicalObjectId::new(
        NamespaceScope::with_defaults(Some("default"), None, None),
        key,
    );
    let error = b
        .execute_explicit_route_migration(
            &object_id,
            &ExplicitMigrationPlan {
                mode: ExplicitMigrationMode::Move,
                source: ReplicaReadSelector::Segment(seeded.replicas[0].segment_name.clone()),
                target_segments: vec![target],
                all_or_nothing: true,
            },
        )
        .expect_err("applied migration should lose its reply");
    assert!(error
        .to_string()
        .contains("injected migration reply loss after apply"));
    let published = reader.query_route(key).unwrap().unwrap();
    assert_eq!(published.replicas.len(), 1);
    assert_eq!(published.replicas[0].owner, *b.runtime_id());
    b.put("migration-reuse-probe", &vec![0x5a; payload.len()])
        .unwrap();
    assert_eq!(
        reader.get(key).unwrap(),
        payload,
        "an applied route must keep its generation after the CAS reply is lost"
    );
}

mod allocation_lifecycle_tests;
mod background_eviction_alignment_tests;
mod clock_hit_alignment_tests;
mod extent_store_orphan_publication_tests;
mod offload_waves_alignment_tests;
mod pinned_reconcile_review_tests;
mod public_placement_rollback_tests;
mod publication_failure_tests;
mod readable_filter_baseline_tests;
mod write_scratch_lifetime_tests;

#[test]
fn duplicate_put_preserves_original_allocation_without_pending_delete() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("duplicate-put-segment"));
    let mut local_memory = storage_config_with_bytes(64);
    local_memory.eviction_poll_interval = Duration::ZERO;
    let client = StoreClientBuilder::new(metadata, "duplicate-put")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(local_memory)
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("client memory should register");

    let original = client
        .put("duplicate-put", b"0123456789abcdef")
        .expect("original put should succeed");
    let original_replica = original.replicas.first().expect("original replica");
    let original_identity = AllocationIdentity {
        segment_name: original_replica.segment_name.clone(),
        offset_bytes: original_replica.segment_offset,
        length_bytes: original_replica.length,
        allocation_id: original_replica.allocation_id.expect("allocation id"),
    };
    let original_allocation = AllocationSpan {
        segment_name: original_identity.segment_name.clone(),
        offset_bytes: original_identity.offset_bytes,
        length_bytes: original_identity.length_bytes,
    };

    let error = client
        .put("duplicate-put", b"fedcba9876543210")
        .expect_err("duplicate put must fail");
    assert!(matches!(error, StoreError::Conflict(_)));
    assert!(client
        .storage_owner
        .pending_deletes
        .lock()
        .entries
        .is_empty());
    assert_eq!(
        client
            .allocator
            .lock()
            .allocation_identity(&original_allocation),
        Some(original_identity)
    );
    assert_eq!(
        client.get("duplicate-put").expect("read original"),
        b"0123456789abcdef"
    );
}

#[test]
fn namespace_quota_duplicate_put_is_rejected_before_reservation() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    metadata
        .put_tenant_policy(
            &TenantPolicy {
                scope: TenantPolicyScope::new("tenant-a", None::<String>, None::<String>),
                spec: TenantPolicySpec {
                    quota: Some(TenantQuotaPolicy {
                        max_bytes: Some(5),
                        max_objects: Some(1),
                    }),
                    routing: Some(TenantRoutePolicy {
                        route_topk: Some(2),
                    }),
                    ..TenantPolicySpec::default()
                },
                version: 1,
                updated_at_ms: 10,
                updated_by: "admin".to_string(),
            },
            None,
        )
        .expect("tenant quota policy should store");
    let transport = Arc::new(TestTransport::new("overwrite-quota-segment"));
    let client = StoreClientBuilder::new(metadata.clone(), "overwrite-quota-client")
        .tenant("tenant-a")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(10_000)
        .expect("quota client should build");

    client
        .put("key", b"1234")
        .expect("initial put should succeed");
    let error = client
        .put("key", b"12345")
        .expect_err("same object must reject duplicate put");
    assert!(matches!(error, StoreError::Conflict(_)));

    let quota = metadata
        .get_tenant_quota_state(&TenantPolicyScope::new(
            "tenant-a",
            None::<String>,
            None::<String>,
        ))
        .expect("quota state should load")
        .expect("quota state should exist");
    assert_eq!(quota.used_bytes, 4);
    assert_eq!(quota.used_objects, 1);

    let accounting = metadata
        .get_tenant_object_accounting(&ObjectKey::new("tenant-a::key"))
        .expect("object accounting should load")
        .expect("object accounting should exist");
    assert_eq!(accounting.committed_length, 4);
}

#[test]
fn batch_duplicate_identity_includes_domain_and_object_set() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("batch-identity-segment"));
    let client = StoreClientBuilder::new(metadata, "batch-identity")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client should build");
    let requests = [
        PutRequest::new("key", b"a")
            .tenant("tenant")
            .domain("domain-a")
            .object_set("set"),
        PutRequest::new("key", b"b")
            .tenant("tenant")
            .domain("domain-b")
            .object_set("set"),
        PutRequest::new("key", b"c")
            .tenant("tenant")
            .domain("domain-a")
            .object_set("other-set"),
    ];
    let items = requests
        .iter()
        .map(BatchPutItem::from_put_request)
        .collect::<Vec<_>>();

    client
        .validate_unique_requests(&items)
        .expect("distinct domain/object_set identities must be accepted");

    let duplicate = [
        BatchPutItem::from_put_request(&requests[0]),
        BatchPutItem::from_put_request(&requests[0]),
    ];
    assert!(matches!(
        client.validate_unique_requests(&duplicate),
        Err(StoreError::Conflict(_))
    ));
}

#[test]
fn concurrent_single_put_preserves_create_only_and_upsert_semantics() {
    for upsert in [false, true] {
        let key = "concurrent-single-put";
        let object_key = ObjectKey::from_scope(
            &NamespaceScope::with_defaults(Some("default"), None, None),
            key,
        );
        let metadata = Arc::new(BlockingCasMetadataBackend::new(
            Arc::new(InMemoryMetadataBackend::new()),
            &object_key.0,
        ));
        let client = Arc::new(
            StoreClientBuilder::new(metadata.clone(), "concurrent-single-put")
                .state(ClientLifecycleState::Active)
                .route_control(RouteControlMode::MetadataOnly)
                .transport(Arc::new(TestTransport::new("concurrent-single-put")))
                .local_memory(storage_config())
                .build(test_future_expiry_ms())
                .expect("client should build"),
        );
        client
            .register_local_memory()
            .expect("memory should register");
        metadata.arm_blocked_cas();
        let tasks = [b"first".as_slice(), b"other".as_slice()].map(|payload| {
            let client = client.clone();
            std::thread::spawn(move || {
                if upsert {
                    let buffers = [payload];
                    let request = MultiBufferPutRequest::new(key, &buffers);
                    client
                        .batch_upsert_from_multi_buffers(&[request])
                        .map(|_| ())
                } else {
                    client
                        .put_request(&PutRequest::new(key, payload))
                        .map(|_| ())
                }
            })
        });
        let both_blocked = metadata.wait_until_blocked_count(2, Duration::from_secs(5));
        metadata.release_blocked_cas();
        let results = tasks.map(|task| task.join().expect("writer should not panic"));
        assert!(
            both_blocked,
            "both writers must reach CAS before publication"
        );
        let winners = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(winners, if upsert { 2 } else { 1 }, "upsert={upsert}");
        if !upsert {
            assert!(results
                .iter()
                .any(|result| matches!(result, Err(StoreError::Conflict(_)))));
        }
        let payload = client.get(key).expect("published payload should read");
        if !upsert {
            let winner = results.iter().position(|result| result.is_ok()).unwrap();
            assert_eq!(payload, [b"first".as_slice(), b"other".as_slice()][winner]);
        } else {
            assert!([b"first".as_slice(), b"other".as_slice()].contains(&payload.as_slice()));
        }
    }
}

#[test]
fn observability_metrics_render_quota_batch_put_route_preload() {
    let _guard = metrics_test_lock().lock();
    reset_metrics();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("metrics-quota-batch-segment"));
    publish_storage_node(
        &metadata,
        &transport,
        "metrics-quota-storage",
        "metrics-quota-storage-seg",
        "pool-a",
    );
    let writer = StoreClientBuilder::new(metadata.clone(), "metrics-quota-writer")
        .state(ClientLifecycleState::Active)
        .label("pool", "pool-a")
        .label("storage", "false")
        .transport(transport)
        .local_memory(storage_config())
        .namespace_quota(NamespaceQuota::new().max_bytes(1024).max_objects(8))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("writer build should succeed");

    writer
        .batch_put(&[
            PutRequest::new("quota-batch-a", b"left"),
            PutRequest::new("quota-batch-b", b"right"),
        ])
        .expect("quota batch put should succeed");

    let metrics = render_prometheus_metrics();
    assert!(metrics.contains("operation=\"batch_put_stage_load_routes\",status=\"ok\""));
}
