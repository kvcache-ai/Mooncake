//! Cold tier state types and admission control.

use super::*;

/// Controls what happens to cold-tier routes and SSD data during `StoreClient::drop`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ColdTierShutdownMode {
    /// Preserve cold-only routes and SSD data for restart recovery.
    /// On Drop: remove our DRAM replicas from routes, mark devices Unregistered.
    /// Cold-only routes remain for the next incarnation to adopt.
    #[default]
    Restart,
    /// Full cleanup: delete all owned routes and SSD data.
    /// On Drop: remove our DRAM replicas, delete cold-only routes, delete SSD files,
    /// mark devices Unregistered.
    /// Hard pinning does not preserve this owner's replicas during decommission.
    /// Use `Restart` to preserve cold data, or migrate it before retiring the owner.
    Decommission,
}

pub(crate) type SharedColdTierDeviceCache = Arc<Mutex<ColdTierDeviceCache>>;

#[derive(Default)]
pub(crate) struct ColdTierDeviceCache {
    refreshed_at: Option<Instant>,
    pub(super) devices: Vec<ColdTierDeviceRecord>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct ColdTierDeviceSnapshot {
    cache_initialized: bool,
    pub(super) total_devices: usize,
    pub(super) schedulable_devices: usize,
    pub(super) total_used_bytes: u64,
    pub(super) total_reserved_bytes: u64,
    pub(super) total_capacity_bytes: Option<u64>,
    pub(super) by_state: BTreeMap<mooncake_store_core::ColdTierDeviceState, usize>,
}

pub(crate) fn cold_tier_device_visible_in_cache(device: &ColdTierDeviceRecord) -> bool {
    device.state != mooncake_store_core::ColdTierDeviceState::Unregistered
        && device.epoch.is_some()
        && device.root_dir.is_some()
}

impl ColdTierDeviceCache {
    pub(super) fn observability_snapshot(&self) -> ColdTierDeviceSnapshot {
        let visible_devices = self
            .devices
            .iter()
            .filter(|device| cold_tier_device_visible_in_cache(device))
            .collect::<Vec<_>>();
        let mut snapshot = ColdTierDeviceSnapshot {
            cache_initialized: self.refreshed_at.is_some(),
            total_devices: visible_devices.len(),
            ..ColdTierDeviceSnapshot::default()
        };
        let mut total_capacity = 0u64;
        let mut has_unknown_capacity = false;
        for device in visible_devices {
            if device.schedulable() {
                snapshot.schedulable_devices = snapshot.schedulable_devices.saturating_add(1);
            }
            snapshot.total_used_bytes = snapshot.total_used_bytes.saturating_add(device.used_bytes);
            snapshot.total_reserved_bytes = snapshot
                .total_reserved_bytes
                .saturating_add(device.reserved_bytes);
            match device.capacity_bytes {
                Some(capacity) => total_capacity = total_capacity.saturating_add(capacity),
                None => has_unknown_capacity = true,
            }
            *snapshot.by_state.entry(device.state).or_default() += 1;
        }
        snapshot.total_capacity_bytes = (!has_unknown_capacity).then_some(total_capacity);
        snapshot
    }

    pub(crate) fn snapshot(&self) -> Option<Vec<ColdTierDeviceRecord>> {
        self.refreshed_at?;
        Some(self.devices.clone())
    }

    pub(crate) fn store(&mut self, devices: Vec<ColdTierDeviceRecord>) {
        self.refreshed_at = Some(Instant::now());
        // Merge: if a locally-upserted record is newer (by updated_at_ms) than the
        // incoming refresh snapshot, keep the local version to avoid a stale
        // background refresh overwriting a recent apply_cold_tier_usage_delta.
        let merged = devices
            .into_iter()
            .map(|incoming| {
                match self
                    .devices
                    .iter()
                    .find(|d| d.device_id == incoming.device_id)
                {
                    Some(existing) if existing.updated_at_ms > incoming.updated_at_ms => {
                        existing.clone()
                    }
                    _ => incoming,
                }
            })
            .collect();
        self.devices = merged;
    }

    pub(crate) fn upsert(&mut self, device: ColdTierDeviceRecord) {
        self.refreshed_at = Some(Instant::now());
        match self
            .devices
            .iter_mut()
            .find(|current| current.device_id == device.device_id)
        {
            Some(current) => *current = device,
            None => self.devices.push(device),
        }
    }
}

pub(crate) fn shared_cold_tier_device_cache(namespace: &str) -> SharedColdTierDeviceCache {
    static COLD_TIER_DEVICE_CACHES: OnceLock<Mutex<BTreeMap<String, SharedColdTierDeviceCache>>> =
        OnceLock::new();
    let caches = COLD_TIER_DEVICE_CACHES.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut guard = caches.lock();
    guard
        .entry(namespace.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(ColdTierDeviceCache::default())))
        .clone()
}

pub(super) struct StorageOwnerColdTierConfig {
    pub(super) resolver: ColdTierBackendResolver,
    pub(super) nof_targets: cold_tier::nof::NofTargetManager,
    pub(super) devices: SharedColdTierDeviceCache,
    pub(super) watermarks: ColdTierWatermarkConfig,
    pub(super) rate_limits: ColdTierRateLimitConfig,
    pub(super) offload_mode: ColdTierOffloadMode,
    pub(super) offload_priority: ColdTierOffloadPriorityConfig,
    pub(super) runtime: ClientRuntimeId,
}

pub(super) struct ColdTierOffloadManager {
    pub(super) queue: Mutex<PendingOffloadQueue>,
    pub(super) materializing: AtomicBool,
    pub(super) settling_backings: Mutex<BTreeMap<ColdBackingIdentity, usize>>,
    /// Serializes local offload publication against extent-store orphan
    /// reclamation. Materialization holds read access from payload reservation
    /// through route CAS, rollback, and settlement; an orphan sweep takes write
    /// access around live-index construction and reclamation.
    pub(super) publication_gate: parking_lot::RwLock<()>,
    #[cfg(test)]
    pub(super) orphan_sweep_waiters: Mutex<usize>,
    #[cfg(test)]
    pub(super) orphan_sweep_waiters_changed: parking_lot::Condvar,
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct ColdBackingIdentity {
    pub(super) owner: ClientRuntimeId,
    pub(super) cold_tier_id: String,
    pub(super) object_locator: String,
}

#[derive(Default)]
pub(super) struct ColdTierCleanupManager {
    pub(super) scheduler: Arc<Mutex<FreeSchedulerState>>,
}

pub(super) struct ColdTierCleanupGuard {
    pub(super) scheduler: Arc<Mutex<FreeSchedulerState>>,
    pub(super) device_id: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct PendingOffloadQueueSnapshot {
    pub(super) total_pending: usize,
    pub(super) ready: usize,
    pub(super) delayed: usize,
    pub(super) max_attempts: u32,
    pub(super) total_attempts: u64,
}

pub(super) struct PendingOffloadQueue {
    pub(super) entries: VecDeque<PendingOffloadEntry>,
    pub(super) keys: BTreeSet<PendingOffloadKey>,
    pub(super) in_flight: BTreeSet<PendingOffloadKey>,
    pub(super) priority: ColdTierOffloadPriorityConfig,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct PendingOffloadKey {
    pub(super) route_key: ObjectKey,
}

#[derive(Clone, Debug)]
pub(super) struct PendingOffloadEntry {
    pub(super) key: PendingOffloadKey,
    pub(super) route_version: RouteVersion,
    pub(super) attempts: u32,
    pub(super) not_before: Instant,
    pub(super) enqueued_at: Instant,
    pub(super) length_bytes: Option<u64>,
}

pub(super) struct ColdTierOffloadRunGuard<'a> {
    pub(super) manager: &'a ColdTierOffloadManager,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ColdTierAdmissionOp {
    Offload,
    Restore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ColdTierAdmissionRejection {
    RuntimeLimit,
    DeviceLimit,
    DevicePaused,
}

/// Tracks offload queue pressure to enable adaptive restore throttling.
/// When the pending offload queue grows (indicating SSD write starvation),
/// the effective restore concurrency limit is reduced proportionally,
/// freeing SSD bandwidth for offload to catch up.
///
/// Inspired by Linux balance_dirty_pages (throttle producers when consumer
/// falls behind) and RocksDB write stall (linear slowdown based on backlog).
pub(super) struct OffloadPressureTracker {
    /// Current pending offload queue depth.
    pending_depth: AtomicUsize,
    /// Timestamp (ms since process start) of last successful offload completion.
    last_completion_ms: AtomicU64,
    /// Monotonic reference point for timestamps.
    epoch: Instant,
    /// Configuration thresholds.
    soft_threshold: usize,
    hard_threshold: usize,
    restore_floor: usize,
    restore_ceiling: usize,
    offload_boost: usize,
    stall_timeout_ms: u64,
}

impl OffloadPressureTracker {
    pub(super) fn new(config: &ColdTierRateLimitConfig) -> Self {
        Self {
            pending_depth: AtomicUsize::new(0),
            last_completion_ms: AtomicU64::new(0),
            epoch: Instant::now(),
            soft_threshold: config.pressure_soft_threshold.max(1),
            hard_threshold: config
                .pressure_hard_threshold
                .max(config.pressure_soft_threshold + 1),
            restore_floor: config.pressure_restore_floor.max(1),
            restore_ceiling: config.restore_device_max_in_flight.max(1),
            offload_boost: config
                .pressure_offload_boost
                .max(config.offload_device_max_in_flight),
            stall_timeout_ms: config.pressure_stall_timeout_ms.max(100),
        }
    }

    /// Compute effective restore device concurrency limit.
    /// Linear ramp-down between soft and hard thresholds.
    /// Also drops to floor immediately if offload is stalled (SSD write starvation).
    ///
    /// NOTE: No longer used in the admission path — restore admission is now
    /// unconditional (track-only).  Kept for diagnostics / metrics export.
    #[allow(dead_code)]
    pub(super) fn effective_restore_limit(&self) -> usize {
        let depth = self.pending_depth.load(Ordering::Relaxed);
        // If offload is stalled AND there's any pending work, SSD reads are
        // starving writes. Drop to floor immediately — don't wait for depth
        // to grow past soft threshold. This catches the burst scenario where
        // many concurrent reads saturate the disk before depth accumulates.
        if depth > 0 && self.is_offload_stalled() {
            return self.restore_floor;
        }
        if depth <= self.soft_threshold {
            return self.restore_ceiling;
        }
        if depth >= self.hard_threshold {
            return self.restore_floor;
        }
        // Linear interpolation between ceiling and floor
        let range = self.hard_threshold - self.soft_threshold;
        let excess = depth - self.soft_threshold;
        let scale = (range - excess) as f64 / range as f64;
        let effective =
            self.restore_floor as f64 + (self.restore_ceiling - self.restore_floor) as f64 * scale;
        (effective as usize)
            .max(self.restore_floor)
            .min(self.restore_ceiling)
    }

    /// Compute effective offload device concurrency limit.
    /// Under pressure: boost to allow faster backlog drain.
    pub(super) fn effective_offload_limit(&self, configured: usize) -> usize {
        if self.is_under_pressure() {
            self.offload_boost
        } else {
            configured
        }
    }

    /// True if pending_depth > soft_threshold OR offload appears stalled.
    pub(super) fn is_under_pressure(&self) -> bool {
        self.pending_depth.load(Ordering::Relaxed) > self.soft_threshold
            || self.is_offload_stalled()
    }

    fn is_offload_stalled(&self) -> bool {
        let last = self.last_completion_ms.load(Ordering::Relaxed);
        if last == 0 {
            // No completions yet; don't trigger stall on startup.
            return false;
        }
        let now_ms = self.epoch.elapsed().as_millis() as u64;
        now_ms.saturating_sub(last) > self.stall_timeout_ms
    }

    /// Called when a new entry is enqueued for offload.
    pub(super) fn increment_pending(&self) {
        self.pending_depth.fetch_add(1, Ordering::Relaxed);
    }

    /// Called when an offload completes (success or permanent skip).
    pub(super) fn decrement_pending(&self) {
        self.pending_depth.fetch_sub(1, Ordering::Relaxed);
        let now_ms = self.epoch.elapsed().as_millis() as u64;
        self.last_completion_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Sync with actual queue length (drift protection).
    pub(super) fn refresh_depth(&self, actual: usize) {
        self.pending_depth.store(actual, Ordering::Relaxed);
    }
}

#[cfg(test)]
type ClockHandoffHook = Box<dyn FnMut(&mut StorageClockState) + Send>;

#[derive(Default)]
pub(super) struct HotReplicaTracker {
    // Keep the hand and scan budget with one picker across clock lock handoffs.
    // Pickers and rebuilds take this before clock. Ordinary updates only take clock.
    pub(super) selection: Mutex<()>,
    pub(super) clock: Mutex<StorageClockState>,
    #[cfg(test)]
    pub(super) before_handoff: Mutex<Option<ClockHandoffHook>>,
}

pub(super) struct ColdTierAdmission {
    pub(super) config: ColdTierRateLimitConfig,
    pub(super) runtime_offload: Mutex<ColdTierAdmissionBucket>,
    pub(super) runtime_restore: Mutex<ColdTierAdmissionBucket>,
    pub(super) devices: Mutex<BTreeMap<String, ColdTierDeviceAdmissionState>>,
    pub(super) pressure: OffloadPressureTracker,
}

pub(super) struct ColdTierDeviceAdmissionState {
    pub(super) offload: ColdTierAdmissionBucket,
    pub(super) restore: ColdTierAdmissionBucket,
    pub(super) consecutive_errors: u32,
    pub(super) paused_until: Option<Instant>,
    pub(super) probe_in_flight: usize,
}

pub(super) struct ColdTierAdmissionBucket {
    pub(super) max_in_flight: usize,
    pub(super) ops_per_sec: u32,
    pub(super) tokens: f64,
    pub(super) last_refill: Instant,
    pub(super) in_flight: usize,
}

pub(super) struct ColdTierAdmissionPermit {
    pub(super) admission: Arc<ColdTierAdmission>,
    pub(super) device_id: String,
    pub(super) op: ColdTierAdmissionOp,
    pub(super) probe: bool,
    pub(super) released: AtomicBool,
}

#[derive(Default)]
pub(super) struct FreeSchedulerState {
    pub(super) active_devices: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct ColdTierCleanupResult {
    pub(super) scanned_devices: usize,
    pub(super) attempted_victims: usize,
    pub(super) freed_backings: usize,
    pub(super) skipped_backings: usize,
    pub(super) restored_devices: usize,
    pub(super) reached_low_watermark: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ColdTierCompactionResult {
    pub(crate) scanned_devices: usize,
    pub(crate) candidate_devices: usize,
    pub(crate) skipped_devices: usize,
    pub(crate) unsupported_devices: usize,
    pub(crate) backend_dead_bytes: u64,
    pub(crate) compacted_candidate_bytes: u64,
    pub(crate) reclaimed_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct PendingDeleteGcResult {
    pub(super) scanned_routes: usize,
    pub(super) cas_removed_routes: usize,
    pub(super) backend_deleted: usize,
    pub(super) backend_missing: usize,
    pub(super) pending_source_deleted: usize,
    pub(super) cas_conflicts: usize,
    pub(super) backend_errors: usize,
    pub(super) used_bytes_released: u64,
}

/// Outcome of one owner-side pending-delete cold reclaim attempt. Shared by the
/// Redis cold-backing index GC and the owner-local cold reclaim queue so both
/// delete the payload and release used_bytes identically.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ColdReclaimDisposition {
    /// Payload deleted, used_bytes released, route CAS advanced or removed.
    Reclaimed,
    /// Route not deletable yet (still Active, backing changed, or claim lost).
    NotEligible,
    /// Route CAS conflicted with a concurrent writer; retry later.
    Conflict,
    /// Route already gone; nothing left to reclaim.
    Gone,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ColdTierMaintenanceStats {
    pub(crate) devices: BTreeMap<String, BackendMaintenanceStats>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct ReclaimQueueSnapshot {
    pub(super) total_pending: usize,
    pub(super) due: usize,
    pub(super) cold_backing_reclaims: usize,
    pub(super) hot_segment_reclaims: usize,
    pub(super) by_qos_tier: BTreeMap<String, usize>,
    pub(super) by_policy_rank: BTreeMap<u8, usize>,
}

pub(super) type SharedRestorePromotionQueue = Arc<RestorePromotionQueue>;
pub(super) type SharedColdRestoreSingleflight = Arc<ColdRestoreSingleflight>;

pub(super) const DEFAULT_RESTORE_PROMOTION_QUEUE_LIMIT: usize = 1024;

pub(super) struct RestorePromotionQueue {
    pub(super) state: Mutex<RestorePromotionQueueState>,
    pub(super) idle: parking_lot::Condvar,
    pub(super) limit: usize,
    pub(super) batch_limit: usize,
    pub(super) max_in_flight: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RestorePromotionPushOutcome {
    Accepted,
    Shutdown,
    Duplicate,
    InFlight,
    Full,
}

#[derive(Default)]
pub(super) struct RestorePromotionQueueState {
    pub(super) entries: VecDeque<RestorePromotionTask>,
    pub(super) keys: BTreeSet<RestorePromotionKey>,
    pub(super) in_flight: BTreeSet<RestorePromotionKey>,
    pub(super) worker_active: bool,
    pub(super) shutdown: bool,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct RestorePromotionKey {
    pub(super) route_key: ObjectKey,
    pub(super) route_version: RouteVersion,
}

#[derive(Clone, Debug)]
pub(super) struct RestorePromotionTask {
    pub(super) key: RestorePromotionKey,
    pub(super) tenant: String,
    pub(super) object_id: LogicalObjectId,
    pub(super) qos_tier: Option<String>,
    pub(super) current: ObjectRoute,
    pub(super) payload: Arc<Vec<u8>>,
    pub(super) policy: ReplicationPolicy,
    pub(super) target_runtime: Option<ClientRuntimeId>,
    pub(super) target_segment: Option<SegmentName>,
}

pub(super) enum RestorePromotionPayload<'a> {
    Borrowed(&'a [u8]),
    Shared(Arc<Vec<u8>>),
}

impl RestorePromotionPayload<'_> {
    pub(super) fn into_arc(self) -> Arc<Vec<u8>> {
        match self {
            Self::Borrowed(payload) => Arc::new(payload.to_vec()),
            Self::Shared(payload) => payload,
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct ColdRestoreFlightKey {
    pub(super) route_key: ObjectKey,
    pub(super) route_version: RouteVersion,
    pub(super) cold_tier_id: String,
    pub(super) object_locator: String,
    pub(super) length: u64,
    pub(super) checksum: Option<u64>,
}

pub(super) struct ColdRestoreSingleflight {
    pub(super) state: StdMutex<ColdRestoreSingleflightState>,
    pub(super) max_distinct_flights: usize,
}

#[derive(Default)]
pub(super) struct ColdRestoreSingleflightState {
    pub(super) flights: BTreeMap<ColdRestoreFlightKey, Arc<ColdRestoreFlight>>,
}

pub(super) struct ColdRestoreFlight {
    pub(super) state: StdMutex<ColdRestoreFlightState>,
    pub(super) completed: StdCondvar,
    pub(super) waiters: AtomicUsize,
}

#[derive(Default)]
pub(super) struct ColdRestoreFlightState {
    pub(super) result: Option<Result<Arc<Vec<u8>>>>,
}

pub(super) enum ColdRestoreFlightRegistration {
    Leader(ColdRestoreFlightLeader),
    Waiter(Arc<ColdRestoreFlight>),
    Rejected,
}

pub(super) struct ColdRestoreFlightLeader {
    pub(super) key: ColdRestoreFlightKey,
    pub(super) flight: Arc<ColdRestoreFlight>,
    pub(super) singleflight: SharedColdRestoreSingleflight,
    pub(super) completed: bool,
}

pub(super) struct PendingOffloadMaterialization {
    pub(super) entry: PendingOffloadEntry,
    pub(super) route: ObjectRoute,
    pub(super) cold_backing: mooncake_store_core::ColdBackingRoute,
    pub(super) transient_nof: bool,
    /// The backing targets a provider-addressed physical KV target registered through NoF.
    pub(super) physical_nof: bool,
    pub(super) managed_nof: bool,
    pub(super) payload: PendingOffloadPayload,
    pub(super) device: Option<ColdTierDeviceRecord>,
    pub(super) permit: Option<ColdTierAdmissionPermit>,
}

pub(super) enum PendingBackingRoute {
    Cold(mooncake_store_core::ColdBackingRoute),
    Nof(mooncake_store_core::ColdBackingRoute),
    Managed {
        backing: mooncake_store_core::ColdBackingRoute,
        route: Box<ObjectRoute>,
    },
}

impl PendingBackingRoute {
    pub(super) fn is_nof(&self) -> bool {
        matches!(self, Self::Nof(_) | Self::Managed { .. })
    }

    pub(super) fn is_request_local(&self) -> bool {
        matches!(self, Self::Nof(_))
    }

    pub(super) fn backing(&self) -> &mooncake_store_core::ColdBackingRoute {
        match self {
            Self::Cold(backing) | Self::Nof(backing) => backing,
            Self::Managed { backing, .. } => backing,
        }
    }

    pub(super) fn managed_route(&self) -> Option<&ObjectRoute> {
        match self {
            Self::Managed { route, .. } => Some(route.as_ref()),
            _ => None,
        }
    }

    pub(super) fn publish_local(self, route: &mut ObjectRoute) {
        match self {
            Self::Cold(backing) => route.cold_backing = Some(backing),
            Self::Managed {
                route: managed_route,
                ..
            } => *route = *managed_route,
            Self::Nof(_) => {}
        }
    }
}

pub(super) enum PendingOffloadPayload {
    Hot(PinnedHotOffloadPayload),
    Ordinary(Vec<u8>),
}

pub(super) struct PinnedHotOffloadPayload {
    allocator: Arc<Mutex<LocalAllocatorState>>,
    identity: AllocationIdentity,
    region: StorageRegionSlice,
}

impl PendingOffloadPayload {
    pub(super) fn pin_local_memory(
        allocator: &Arc<Mutex<LocalAllocatorState>>,
        state: &Arc<Mutex<StoreState>>,
        replica: &ReplicaRoute,
    ) -> Result<Self> {
        let span = AllocationSpan {
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
        };
        let identity = {
            let mut allocator = allocator.lock();
            let identity = allocator.allocation_identity(&span).ok_or_else(|| {
                StoreError::Allocator(format!(
                    "local offload allocation is missing for {} offset={} len={}",
                    replica.segment_name.0, replica.segment_offset, replica.length
                ))
            })?;
            if replica
                .allocation_id
                .is_some_and(|allocation_id| allocation_id != identity.allocation_id)
            {
                return Err(StoreError::Allocator(format!(
                    "local offload allocation generation changed for {} offset={}: route={:?} current={}",
                    replica.segment_name.0,
                    replica.segment_offset,
                    replica.allocation_id,
                    identity.allocation_id
                )));
            }
            allocator.pin_allocation(&identity)?;
            identity
        };
        let region = state.lock().memory_ref().and_then(|memory| {
            memory.storage_slice(
                &replica.segment_name,
                replica.segment_offset as usize,
                replica.length as usize,
            )
        });
        match region {
            Ok(region) => Ok(Self::Hot(PinnedHotOffloadPayload {
                allocator: Arc::clone(allocator),
                identity,
                region,
            })),
            Err(error) => {
                if let Err(unpin_error) = allocator.lock().unpin_allocation(&identity) {
                    warn!(
                        segment = %identity.segment_name.0,
                        offset_bytes = identity.offset_bytes,
                        allocation_id = identity.allocation_id,
                        error = %unpin_error,
                        "failed to undo local offload allocation pin"
                    );
                }
                Err(error)
            }
        }
    }

    pub(super) fn from_vec(payload: Vec<u8>) -> Self {
        Self::Ordinary(payload)
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Hot(payload) => payload.region.as_slice(),
            Self::Ordinary(payload) => payload,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.as_slice().len()
    }
}

impl Drop for PinnedHotOffloadPayload {
    fn drop(&mut self) {
        if let Err(error) = self.allocator.lock().unpin_allocation(&self.identity) {
            warn!(
                segment = %self.identity.segment_name.0,
                offset_bytes = self.identity.offset_bytes,
                allocation_id = self.identity.allocation_id,
                error = %error,
                "failed to release local offload allocation pin"
            );
        }
    }
}

pub(super) struct PendingOffloadReadyRoute {
    pub(super) index: usize,
    pub(super) materialized_cold_backing: mooncake_store_core::ColdBackingRoute,
    pub(super) next_route: ObjectRoute,
}

pub(super) struct PendingOffloadCasOutcome {
    pub(super) materialized: usize,
    pub(super) used_add_bytes: i64,
    pub(super) reserved_release_bytes: i64,
    pub(super) cleanup: Vec<mooncake_store_core::ColdBackingRoute>,
}

pub(super) struct PendingOffloadCasContext<'a> {
    pub(super) backend: &'a dyn PersistentStorageBackend,
    pub(super) pending: &'a [PendingOffloadMaterialization],
    pub(super) first_error: &'a mut Option<StoreError>,
    pub(super) outcome: &'a mut PendingOffloadCasOutcome,
}

pub(super) enum PendingOffloadPrepareOutcome {
    Ready(Box<PendingOffloadMaterialization>),
    Retry(PendingOffloadEntry),
    RetryAfter(PendingOffloadEntry, Duration),
    Refreshed(PendingOffloadEntry),
    Skipped,
}

// ---------------------------------------------------------------------------
// Owner-side cold restore singleflight (dedup across prefetch / sync cold read)
// ---------------------------------------------------------------------------

/// RDMA coordinates for a cold restore that has data ready in segment memory.
/// Published as soon as SSD read completes — remote readers can RDMA from these
/// coordinates immediately, without waiting for route CAS.
#[derive(Clone, Debug)]
pub(super) struct OwnerColdRestoreOutcome {
    pub(super) segment_name: String,
    pub(super) segment_offset: u64,
    pub(super) length: u64,
    pub(super) checksum: Option<u64>,
    pub(super) target_chunks: Vec<SegmentTargetChunk>,
    pub(super) transport_endpoint: Option<String>,
    pub(super) transport_segment_descriptor: Option<String>,
    pub(super) timing: OwnerColdRestoreTiming,
}

#[derive(Clone, Debug, Default)]
pub(super) struct OwnerColdRestoreTiming {
    pub(super) admission_wait_us: u64,
    pub(super) ssd_read_us: u64,
    pub(super) memcpy_us: u64,
    pub(super) route_update_us: u64,
    pub(super) total_us: u64,
}

/// Owner-side cold restore deduplication map.
///
/// All paths that promote a cold-only key to DRAM on the owner go through this:
/// - `read_from_cold_one_shot` (sync gRPC handler for remote readers)
/// - `batch_is_exist` async prefetch
/// - `promote_owned_materialized_route_by_key` (migration tasks)
///
/// Two-stage design:
/// 1. Leader: admission → reserve segment → SSD read into segment → **publish outcome**
///    (Waiters are unblocked here — data is RDMA-readable from segment)
/// 2. Leader: route CAS (async, not on waiter's critical path)
///
/// Keyed by `ObjectKey` so concurrent requests for the same key share one SSD read.
pub(super) struct OwnerColdRestoreFlightMap {
    state: StdMutex<BTreeMap<ObjectKey, Arc<OwnerColdRestoreFlight>>>,
    max_flights: usize,
}

pub(super) struct OwnerColdRestoreFlight {
    /// Set once SSD read is done and data is in segment (RDMA-ready).
    /// Waiters poll/wait on this.
    data_ready: StdMutex<Option<Result<OwnerColdRestoreOutcome>>>,
    data_ready_cv: StdCondvar,
}

pub(super) enum OwnerColdRestoreFlightRole {
    /// This caller is responsible for executing the promote.
    Leader(OwnerColdRestoreFlightLeader),
    /// Another caller is already promoting this key; wait for their result.
    Waiter(Arc<OwnerColdRestoreFlight>),
    /// Too many concurrent flights; caller should proceed without dedup.
    Rejected,
}

pub(super) struct OwnerColdRestoreFlightLeader {
    key: ObjectKey,
    flight: Arc<OwnerColdRestoreFlight>,
    map: *const OwnerColdRestoreFlightMap,
    published: bool,
}

// SAFETY: OwnerColdRestoreFlightLeader is only accessed on a single thread
// (the leader that performs the promote). The raw pointer is used to remove
// the flight from the map on drop; the map outlives all leaders because it
// lives in StorageOwnerState.
unsafe impl Send for OwnerColdRestoreFlightLeader {}

impl OwnerColdRestoreFlightMap {
    pub(super) fn new(max_flights: usize) -> Self {
        Self {
            state: StdMutex::new(BTreeMap::new()),
            max_flights: max_flights.max(1),
        }
    }

    /// Attempt to register as leader for `key`, or join an existing flight.
    pub(super) fn acquire(&self, key: &ObjectKey) -> OwnerColdRestoreFlightRole {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(flight) = state.get(key) {
            return OwnerColdRestoreFlightRole::Waiter(flight.clone());
        }
        if state.len() >= self.max_flights {
            return OwnerColdRestoreFlightRole::Rejected;
        }
        let flight = Arc::new(OwnerColdRestoreFlight {
            data_ready: StdMutex::new(None),
            data_ready_cv: StdCondvar::new(),
        });
        state.insert(key.clone(), flight.clone());
        OwnerColdRestoreFlightRole::Leader(OwnerColdRestoreFlightLeader {
            key: key.clone(),
            flight,
            map: self as *const Self,
            published: false,
        })
    }

    /// Wait for data to become RDMA-ready (SSD read done), with timeout.
    /// Does NOT wait for route CAS — that happens asynchronously.
    pub(super) fn wait(
        &self,
        flight: &OwnerColdRestoreFlight,
        timeout: Duration,
    ) -> Result<OwnerColdRestoreOutcome> {
        let deadline = Instant::now() + timeout;
        let mut state = flight.data_ready.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(result) = state.as_ref() {
                return result.clone();
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(StoreError::Allocator(
                    "owner cold restore flight wait timed out".to_string(),
                ));
            }
            let (new_state, wait_result) = flight
                .data_ready_cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = new_state;
            if wait_result.timed_out() {
                if let Some(result) = state.as_ref() {
                    return result.clone();
                }
                return Err(StoreError::Allocator(
                    "owner cold restore flight wait timed out".to_string(),
                ));
            }
        }
    }

    /// Non-blocking check: returns the leader's published result if available,
    /// `None` if the leader is still in-flight. Used by batch coordinator to
    /// avoid blocking the coordinator thread on external singleflight leaders.
    pub(super) fn try_wait(
        &self,
        flight: &OwnerColdRestoreFlight,
    ) -> Option<Result<OwnerColdRestoreOutcome>> {
        let state = flight.data_ready.lock().unwrap_or_else(|e| e.into_inner());
        state.clone()
    }

    /// Remove a flight from the map (called after route CAS or on error).
    fn remove(&self, key: &ObjectKey) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
    }
}

impl OwnerColdRestoreFlightLeader {
    /// Publish RDMA coordinates to waiters — called as soon as SSD read is done.
    /// Waiters are unblocked immediately. Route CAS happens after this returns.
    /// The flight is removed from the map when this leader is dropped.
    pub(super) fn publish_data_ready(
        &mut self,
        result: Result<OwnerColdRestoreOutcome>,
    ) -> Result<OwnerColdRestoreOutcome> {
        {
            let mut state = self
                .flight
                .data_ready
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *state = Some(result.clone());
        }
        self.flight.data_ready_cv.notify_all();
        self.published = true;
        result
    }
}

impl Drop for OwnerColdRestoreFlightLeader {
    fn drop(&mut self) {
        if !self.published {
            // Leader died before publishing — notify waiters with error.
            let mut state = self
                .flight
                .data_ready
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *state = Some(Err(StoreError::InvalidState(
                "owner cold restore leader dropped before publishing result".to_string(),
            )));
            self.flight.data_ready_cv.notify_all();
        }
        // Always remove from map on drop (whether published or not).
        // SAFETY: same as above.
        let map = unsafe { &*self.map };
        map.remove(&self.key);
    }
}

impl Default for OwnerColdRestoreFlightMap {
    fn default() -> Self {
        // Default: allow up to 64 concurrent distinct flights (matches typical
        // workload where 40 sessions can each have one cold restore in-flight).
        Self::new(64)
    }
}

// ---------------------------------------------------------------------------
// ColdRestoreIoTracker: per-object concurrent SSD I/O counting.
//
// Tracks how many I/O workers are simultaneously reading the same object
// from SSD. If singleflight works correctly, this should always be 1.
// A value >1 means singleflight failed to dedup or was bypassed.
//
// Used at the execute_owner_cold_restore_ssd_phase_staging layer, which
// is the actual SSD read entry point for both singleflight-managed and
// rejected (bypass) paths.
// ---------------------------------------------------------------------------

pub(super) struct ColdRestoreIoTracker {
    /// Per-object concurrent I/O count.
    active: StdMutex<HashMap<ObjectKey, usize>>,
    /// High-water mark: max concurrent I/O workers seen for any single object.
    max_concurrent: AtomicUsize,
}

impl Default for ColdRestoreIoTracker {
    fn default() -> Self {
        Self {
            active: StdMutex::new(HashMap::new()),
            max_concurrent: AtomicUsize::new(1),
        }
    }
}

impl ColdRestoreIoTracker {
    /// Record the start of an SSD I/O for `key`. Returns an RAII guard that
    /// decrements the count on drop.
    pub(super) fn begin_io(&self, key: &ObjectKey) -> ColdRestoreIoGuard<'_> {
        let current = {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            let count = active.entry(key.clone()).or_insert(0);
            *count += 1;
            *count
        };
        // Update high-water mark (monotonic — never decreases).
        // Only touch the global metrics registry when singleflight is violated
        // (current > 1), keeping the normal path lock-free.
        if current > 1 {
            self.max_concurrent.fetch_max(current, Ordering::Relaxed);
            crate::client::cold_tier::set_cold_restore_max_concurrent_io_per_object(current);
        }
        ColdRestoreIoGuard {
            tracker: self,
            key: key.clone(),
        }
    }

    fn end_io(&self, key: &ObjectKey) {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = active.get_mut(key) {
            *count -= 1;
            if *count == 0 {
                active.remove(key);
            }
        }
    }

    /// Returns the high-water mark: max concurrent I/O workers observed for
    /// any single object since this tracker was created.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn max_concurrent_io(&self) -> usize {
        self.max_concurrent.load(Ordering::Relaxed)
    }
}

pub(super) struct ColdRestoreIoGuard<'a> {
    tracker: &'a ColdRestoreIoTracker,
    key: ObjectKey,
}

impl Drop for ColdRestoreIoGuard<'_> {
    fn drop(&mut self) {
        self.tracker.end_io(&self.key);
    }
}
