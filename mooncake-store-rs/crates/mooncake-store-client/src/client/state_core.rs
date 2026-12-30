use super::allocator::ReadPinRegistry;
use super::cold_tier::{ColdTierDeviceManager, EvictionReadySignal};
use super::helpers::align_up_u64;
use super::reclaim::{ReclaimQueue, ReclaimToken};
use super::remote::{ColdDeleteTarget, DeletePendingEntry};
use super::types::AllocationLifecycleConfig;
use super::{
    cold_tier, ColdRestoreIoTracker, ColdTierCleanupManager, ColdTierOffloadManager,
    ColdTierOffloadMode, ColdTierOffloadPriorityConfig, HotReplicaTracker,
    OwnerColdRestoreFlightMap,
};
use crate::memory::LocalMemoryState;
use crate::observability::registry;
use crate::placement::PlacementPlanner;
use crate::transport::StoreTransport;
use mooncake_store_core::{
    ClientEpoch, ClientLease, ClientRuntimeId, ClientStableId, LogicalObjectId, ObjectKey,
    ObjectRoute, ReplicaRoute, Result, RouteVersion, SegmentAnnouncement, SegmentLifecycleState,
    SegmentName, SegmentTargetChunk, StoreError,
};
#[cfg(test)]
use mooncake_store_core::{CompatibilityDescriptor, ReplicaTier, RouteState};
use mooncake_store_lifecycle::{LiveMembership, NodeRegistry};
use mooncake_store_route::quota::QuotaPolicyCache;
use mooncake_store_route::RouteOperations;
use mooncake_store_rs_transport::SegmentInfo;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

pub(crate) type SharedLiveClientCache = Arc<Mutex<LiveClientCache>>;

#[derive(Default)]
pub(crate) struct LiveClientCache {
    membership: LiveMembership,
    pub(super) quota_policies: Arc<QuotaPolicyCache>,
}

impl LiveClientCache {
    pub(super) fn snapshot(&self) -> Option<Vec<ClientLease>> {
        self.membership.snapshot()
    }

    pub(super) fn store(&mut self, leases: Vec<ClientLease>) {
        self.membership.store(leases);
    }

    fn retained_snapshot(&self) -> Option<Vec<ClientLease>> {
        self.membership.retained_snapshot()
    }
}

pub(crate) fn cached_live_client_snapshot(
    live_client_cache: &SharedLiveClientCache,
) -> Result<Vec<ClientLease>> {
    live_client_cache.lock().snapshot().ok_or_else(|| {
        StoreError::InvalidState(
            "live client snapshot is not initialized; build() must prewarm membership before serving requests"
                .to_string(),
        )
    })
}

pub(crate) fn cached_retained_live_client_snapshot(
    live_client_cache: &SharedLiveClientCache,
) -> Result<Vec<ClientLease>> {
    live_client_cache.lock().retained_snapshot().ok_or_else(|| {
        StoreError::InvalidState(
            "retained live client snapshot is not initialized; build() must prewarm membership before serving requests"
                .to_string(),
        )
    })
}

pub(super) fn shared_live_client_cache(namespace: &str) -> SharedLiveClientCache {
    static LIVE_CLIENT_CACHES: OnceLock<Mutex<BTreeMap<String, SharedLiveClientCache>>> =
        OnceLock::new();
    let caches = LIVE_CLIENT_CACHES.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut guard = caches.lock();
    guard
        .entry(namespace.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(LiveClientCache::default())))
        .clone()
}

pub(super) fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time should advance")
        .as_millis() as u64
}

#[cfg(test)]
mod state_core_tests {
    use super::*;
    use mooncake_store_core::ClientEpoch;

    #[test]
    fn stale_route_track_does_not_clear_reused_generation_pending_publication() {
        let owner = ClientRuntimeId::new("pending-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("pending-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 4096,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });

        let old = allocator
            .reserve_specific(&owner, &segment_name, 1024)
            .expect("old allocation should reserve");
        allocator
            .release(
                &owner,
                &segment_name,
                old.offset_bytes,
                old.length_bytes,
                old.allocation_id,
            )
            .expect("old allocation should release before reuse");
        let reused = allocator
            .reserve_specific(&owner, &segment_name, 1024)
            .expect("same physical span should be reusable");
        assert_eq!(reused.offset_bytes, old.offset_bytes);
        assert_ne!(reused.allocation_id, old.allocation_id);
        allocator.mark_pending_publication(&reused, current_time_ms().saturating_add(10_000));

        let delayed_old_route = ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new("default::delayed-old-route"),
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
                segment_name: segment_name.clone(),
                allocation_id: Some(old.allocation_id),
                offset: Some(old.offset_bytes),
                segment_offset: old.offset_bytes,
                length: old.length_bytes,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        };

        allocator.clear_pending_route(&delayed_old_route, &owner);

        assert!(
            allocator.is_pending_allocation(
                &AllocationSpan {
                    segment_name,
                    offset_bytes: reused.offset_bytes,
                    length_bytes: reused.length_bytes,
                },
                current_time_ms(),
            ),
            "a delayed old generation must not clear the reused generation publication fence"
        );
        assert_eq!(
            allocator.pending_publication_ready.len(),
            1,
            "a delayed old generation must not remove the reused publication from the ready queue"
        );
    }

    #[test]
    fn pending_publication_claim_is_exact_and_singleflighted() {
        let owner = ClientRuntimeId::new("claim-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("claim-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 4096,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });
        let deadline_ms = current_time_ms().saturating_add(100);
        let reservation = allocator
            .reserve_any_with_pending_publication(&owner, 1024, deadline_ms)
            .expect("reservation should create a pending publication");

        assert!(allocator
            .claim_due_pending_publications(deadline_ms.saturating_sub(1), 1)
            .is_empty());
        let claimed = allocator.claim_due_pending_publications(deadline_ms, 1);
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].identity.segment_name, reservation.segment_name);
        assert_eq!(claimed[0].identity.offset_bytes, reservation.offset_bytes);
        assert_eq!(claimed[0].identity.length_bytes, reservation.length_bytes);
        assert_eq!(claimed[0].identity.allocation_id, reservation.allocation_id);
        assert!(allocator
            .claim_due_pending_publications(deadline_ms, 1)
            .is_empty());

        allocator.retry_pending_publication(&claimed[0], deadline_ms.saturating_add(10));
        assert!(allocator
            .claim_due_pending_publications(deadline_ms.saturating_add(9), 1)
            .is_empty());
        assert_eq!(
            allocator
                .claim_due_pending_publications(deadline_ms.saturating_add(10), 1)
                .len(),
            1
        );

        let specific = allocator
            .reserve_specific_with_pending_publication(&owner, &segment_name, 1024, deadline_ms)
            .expect("specific reservation should create a pending publication");
        assert_ne!(specific.offset_bytes, reservation.offset_bytes);
    }

    #[test]
    fn pending_publication_ready_queue_claims_a_bounded_due_batch() {
        let owner = ClientRuntimeId::new("queue-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("queue-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name,
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 128 * 1024,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });

        let deadline_ms = current_time_ms().saturating_add(100);
        for _ in 0..96 {
            allocator
                .reserve_any_with_pending_publication(&owner, 1024, deadline_ms)
                .expect("each queued publication should reserve");
        }
        assert_eq!(
            allocator
                .pending_publication_ready
                .values()
                .map(|identities| identities.len())
                .sum::<usize>(),
            96
        );

        let first = allocator.claim_due_pending_publications(deadline_ms, 64);
        assert_eq!(
            first.len(),
            64,
            "recovery must claim only the configured batch"
        );
        assert_eq!(
            allocator
                .pending_publication_ready
                .values()
                .map(|identities| identities.len())
                .sum::<usize>(),
            32,
            "claimed entries leave the ready queue until they are finalized or retried"
        );

        let second = allocator.claim_due_pending_publications(deadline_ms, 64);
        assert_eq!(second.len(), 32);
        assert!(allocator.pending_publication_ready.is_empty());
    }

    #[test]
    fn pending_publication_default_capacity_keeps_byte_guard_independent() {
        let lifecycle = AllocationLifecycleConfig::default();
        assert_eq!(lifecycle.max_pending_publications, 8192);
        assert_eq!(lifecycle.max_pending_publication_bytes, 1024 * 1024 * 1024);
    }

    #[test]
    fn pending_publication_backpressure_rejects_before_physical_reserve() {
        let owner = ClientRuntimeId::new("backpressure-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("backpressure-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name,
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 4096,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });
        let lifecycle = AllocationLifecycleConfig::default()
            .max_pending_publications(1)
            .max_pending_publication_bytes(1024);
        let deadline_ms = current_time_ms().saturating_add(10_000);

        allocator
            .reserve_any_with_pending_publication_limited(&owner, 1024, deadline_ms, lifecycle)
            .expect("first pending publication should reserve");
        let result = allocator.reserve_any_with_pending_publication_limited(
            &owner,
            1024,
            deadline_ms,
            lifecycle,
        );

        assert!(matches!(result, Err(StoreError::Backpressure(_))));
        assert_eq!(allocator.usage_bytes().0, 1024);
        assert_eq!(allocator.pending_publication_count, 1);
        assert_eq!(allocator.pending_publication_bytes, 1024);
    }

    #[test]
    fn free_span_set_insert_matches_reference_coalescing() {
        fn ref_insert(spans: &mut Vec<(u64, u64)>, offset: u64, len: u64) {
            if len == 0 {
                return;
            }
            spans.push((offset, len));
            spans.sort_by_key(|&(o, _)| o);
            let mut merged: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
            for (o, l) in spans.drain(..) {
                if let Some(prev) = merged.last_mut() {
                    let prev_end = prev.0.saturating_add(prev.1);
                    if prev_end >= o {
                        let end = o.saturating_add(l);
                        prev.1 = prev_end.max(end) - prev.0;
                        continue;
                    }
                }
                merged.push((o, l));
            }
            *spans = merged;
        }

        fn ref_take_first_fit(spans: &mut Vec<(u64, u64)>, req: u64) -> Option<u64> {
            let idx = spans.iter().position(|&(_, l)| l >= req)?;
            let off = spans[idx].0;
            spans[idx].0 += req;
            spans[idx].1 -= req;
            if spans[idx].1 == 0 {
                spans.remove(idx);
            }
            Some(off)
        }

        let mut actual = FreeSpanSet::default();
        let mut reference: Vec<(u64, u64)> = Vec::new();

        for &(off, len) in &[
            (100u64, 0u64),
            (200, 50),
            (100, 50),
            (300, 50),
            (150, 50),
            (250, 50),
            (120, 200),
            (50, 400),
            (500, 10),
            (490, 10),
            (510, 10),
        ] {
            actual.insert(off, len);
            ref_insert(&mut reference, off, len);
            let actual_vec: Vec<(u64, u64)> = actual
                .spans
                .iter()
                .map(|s| (s.offset_bytes, s.length_bytes))
                .collect();
            assert_eq!(actual_vec, reference);
        }

        actual.clear();
        reference.clear();
        let mut rng: u64 = 0xd1b5_4a32_d192_ed03;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _ in 0..1000 {
            if next_u64() % 3 == 0 {
                let req = (next_u64() % 64) + 1;
                assert_eq!(
                    actual.take_first_fit(req),
                    ref_take_first_fit(&mut reference, req)
                );
            } else {
                let off = (next_u64() % 512) * 8;
                let len = (next_u64() % 16) * 8;
                actual.insert(off, len);
                ref_insert(&mut reference, off, len);
            }
            let actual_vec: Vec<(u64, u64)> = actual
                .spans
                .iter()
                .map(|s| (s.offset_bytes, s.length_bytes))
                .collect();
            assert_eq!(actual_vec, reference);
        }
    }

    #[test]
    fn free_span_set_insert_preserves_overflowing_span_without_truncation() {
        let mut near_max = FreeSpanSet::default();
        near_max.insert(u64::MAX - 5, 10);
        assert_eq!(near_max.spans.len(), 1);
        assert_eq!(near_max.spans[0].offset_bytes, u64::MAX - 5);
        assert_eq!(near_max.spans[0].length_bytes, 10);

        let mut at_max = FreeSpanSet::default();
        at_max.insert(u64::MAX, 10);
        assert_eq!(at_max.spans.len(), 1);
        assert_eq!(at_max.spans[0].offset_bytes, u64::MAX);
        assert_eq!(at_max.spans[0].length_bytes, 10);
    }

    #[test]
    fn exact_publication_tracking_removes_all_pending_indexes() {
        let owner = ClientRuntimeId::new("finalize-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("finalize-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 4096,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });
        let deadline_ms = current_time_ms().saturating_add(10_000);
        let reservation = allocator
            .reserve_any_with_pending_publication(&owner, 1024, deadline_ms)
            .expect("publication reserve should succeed");
        assert!(
            allocator.pending_deadlines.is_empty(),
            "publication recovery must not duplicate the legacy deadline index"
        );
        assert_eq!(allocator.pending_publication_ready.len(), 1);
        let route = ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new("default::finalize-pending"),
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
                segment_name,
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

        allocator.clear_pending_route(&route, &owner);

        assert!(allocator.pending_allocations.is_empty());
        assert!(allocator.pending_deadlines.is_empty());
        assert!(allocator.pending_publication_ready.is_empty());
        assert_eq!(allocator.pending_publication_count, 0);
        assert_eq!(allocator.pending_publication_bytes, 0);
        assert!(allocator
            .claim_due_pending_publications(deadline_ms, 1)
            .is_empty());
    }

    #[test]
    fn pending_publication_is_an_explicit_reserve_mode() {
        let owner = ClientRuntimeId::new("publication-mode-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("publication-mode-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 4096,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 1,
            tags: Vec::new(),
        });
        let deadline_ms = current_time_ms().saturating_add(100);

        let legacy = allocator
            .reserve_any_with_pending(&owner, 1024, deadline_ms)
            .expect("legacy reserve should succeed");
        let legacy_span = AllocationSpan {
            segment_name: legacy.segment_name.clone(),
            offset_bytes: legacy.offset_bytes,
            length_bytes: legacy.length_bytes,
        };
        assert!(matches!(
            allocator.pending_allocations.get(&legacy_span),
            Some(PendingAllocation::Legacy { .. })
        ));

        let publication = allocator
            .reserve_specific_with_pending_publication(&owner, &segment_name, 1024, deadline_ms)
            .expect("publication reserve should succeed");
        let publication_span = AllocationSpan {
            segment_name: publication.segment_name.clone(),
            offset_bytes: publication.offset_bytes,
            length_bytes: publication.length_bytes,
        };
        assert!(matches!(
            allocator.pending_allocations.get(&publication_span),
            Some(PendingAllocation::Publication { allocation_id, .. })
                if *allocation_id == publication.allocation_id
        ));
    }

    #[test]
    fn pending_publication_authority_failures_share_exponential_backoff() {
        let runtime = ClientRuntimeId::new("publication-backoff-owner", ClientEpoch(1));
        let mut retry = PendingPublicationAuthorityRetry::default();

        let first = retry.defer(&runtime, 1_000);
        assert!(first >= 2_000, "first retry must include the base delay");
        assert!(!retry.is_ready(first.saturating_sub(1)));
        assert!(retry.is_ready(first));

        let second = retry.defer(&runtime, first);
        assert!(
            second.saturating_sub(first) > first.saturating_sub(1_000),
            "each consecutive authority failure must increase the shared retry delay"
        );

        retry.reset();
        assert!(retry.is_ready(0));
        assert_eq!(retry.consecutive_failures, 0);
    }
}

#[derive(Default)]
pub(super) struct StoreState {
    pub(super) memory: Option<LocalMemoryState>,
    pub(super) registered_buffers: BTreeMap<usize, usize>,
    pub(super) local_transports: BTreeMap<String, Arc<dyn StoreTransport>>,
    pub(super) remote_segments: BTreeMap<String, u64>,
    confirmed_transfers: BTreeMap<ClientStableId, ClientEpoch>,
    pub(super) remote_segment_infos: BTreeMap<String, SegmentInfo>,
    pub(super) segment_target_metadata:
        BTreeMap<(ClientRuntimeId, SegmentName), SegmentTransportMetadata>,
    pub(super) segment_open_metadata: BTreeMap<String, SegmentTransportMetadata>,
    pub(super) pending_reclaims: VecDeque<PendingReclaim>,
    pub(super) pending_delete_notifications: BTreeSet<DeletePendingEntry>,
    pub(super) next_local_segment_id: u64,
}

impl StoreState {
    pub(super) fn needs_first_transfer<'a>(
        &self,
        mut peers: impl Iterator<Item = &'a ClientRuntimeId>,
    ) -> bool {
        peers.any(|peer| self.confirmed_transfers.get(&peer.stable_id) != Some(&peer.epoch))
    }

    pub(super) fn confirm_transfers<'a>(
        &mut self,
        peers: impl Iterator<Item = &'a ClientRuntimeId>,
    ) {
        for peer in peers {
            self.confirmed_transfers
                .entry(peer.stable_id.clone())
                .and_modify(|epoch| *epoch = (*epoch).max(peer.epoch))
                .or_insert(peer.epoch);
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct SegmentTransportMetadata {
    pub(super) target_chunks: Vec<SegmentTargetChunk>,
    pub(super) transport_endpoint: Option<String>,
    pub(super) transport_segment_descriptor: Option<String>,
}

/// Central state for a storage-owner runtime.  Cold tier fields
/// (cold_tier_devices, hot_replicas, offload_mode, offload_priority)
/// are consumed by the offload/restore pipeline.
pub(super) struct StorageOwnerState {
    pub(super) runtime: ClientRuntimeId,
    pub(super) route_ops: RouteOperations,
    pub(super) nodes: NodeRegistry,
    pub(super) route_namespace: String,
    pub(super) allocator: Arc<Mutex<LocalAllocatorState>>,
    pub(super) state: Arc<Mutex<StoreState>>,
    pub(super) cold_tier_devices: ColdTierDeviceManager,
    pub(super) hot_replicas: HotReplicaTracker,
    pub(super) nof_backing_tracking_enabled: bool,
    pub(super) nof_backings: HotReplicaTracker,
    pub(super) pending_offloads: ColdTierOffloadManager,
    pub(super) cold_tier_cleanup: ColdTierCleanupManager,
    pub(super) initial_cold_backing_repair_at_ms: AtomicU64,
    pub(super) extent_orphan_sweep_at_ms: AtomicU64,
    pub(super) pending_evictions: Mutex<BTreeMap<AllocationIdentity, PendingEviction>>,
    pub(super) pending_deletes: Mutex<PendingDeleteQueue>,
    pub(super) pending_cold_deletes: Mutex<PendingColdDeleteQueue>,
    pub(super) pending_delete_gc_cursors: Mutex<BTreeMap<Option<String>, ObjectKey>>,
    pub(super) pending_delete_next_due_at_ms: AtomicU64,
    pub(super) pending_publication_authority_retry: Mutex<PendingPublicationAuthorityRetry>,
    // Bounded candidate reconciliation is independent from owner-wide audit.
    // Normal CLOCK eviction only reaches it for a known stale candidate.
    pub(super) stale_candidate_reconcile_completed_at_ms: AtomicU64,
    pub(super) stale_candidate_reconcile_started_at_ms: AtomicU64,
    pub(super) stale_candidate_reconcile_in_progress: AtomicBool,
    pub(super) offload_mode: ColdTierOffloadMode,
    pub(super) offload_priority: ColdTierOffloadPriorityConfig,
    pub(super) owner_cold_restore_flights: OwnerColdRestoreFlightMap,
    pub(super) cold_restore_io_tracker: ColdRestoreIoTracker,
    /// Signaled by offload when an entry becomes Materialized (clean).
    pub(super) eviction_ready_signal: EvictionReadySignal,
    pub(super) read_pin_registry: ReadPinRegistry,
    pub(super) staging_pool: Mutex<Option<Arc<cold_tier::ColdRestoreStagingPool>>>,
    pub(super) pending_staging_slots:
        Mutex<HashMap<(SegmentName, u64), (cold_tier::StagingSlot, Instant)>>,
    pub(super) staging_pool_bytes: usize,
    pub(super) staging_slot_ttl: Duration,
}

#[derive(Default)]
pub(super) struct StorageClockState {
    pub(super) entries: Vec<Option<ClockEntry>>,
    pub(super) free_slots: Vec<usize>,
    pub(super) by_id: BTreeMap<ClockEntryId, usize>,
    pub(super) by_key: BTreeMap<ObjectKey, Vec<usize>>,
    pub(super) pending_hot_keys: BTreeSet<ObjectKey>,
    pub(super) hand: usize,
    pub(super) stale_reclaim_hand: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct ClockEntryId {
    pub(super) route_key: ObjectKey,
    pub(super) segment_name: SegmentName,
    pub(super) segment_offset: u64,
    pub(super) allocation_id: Option<u64>,
}

#[derive(Clone, Debug)]
pub(super) struct ClockEntry {
    pub(super) id: ClockEntryId,
    pub(super) length_bytes: u64,
    pub(super) hot: bool,
    pub(super) hot_credit: u8,
    pub(super) fresh_write: bool,
}

/// The exact local allocator record an eviction is allowed to release.
///
/// Segment names are unique for a runtime incarnation today. A future protocol
/// that permits same-name segment recreation must add its incarnation here and
/// to `ReplicaRoute` before treating it as destructively reusable.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Ord, PartialOrd)]
pub(super) struct AllocationIdentity {
    pub(super) segment_name: SegmentName,
    pub(super) offset_bytes: u64,
    pub(super) length_bytes: u64,
    pub(super) allocation_id: u64,
}

#[derive(Clone, Debug)]
pub(super) struct EvictionToken {
    pub(super) identity: AllocationIdentity,
    pub(super) kind: PendingEvictionKind,
    pub(super) route_key: Option<ObjectKey>,
    pub(super) expected_version: RouteVersion,
    pub(super) evicted_replica: Option<ReplicaRoute>,
    pub(super) clock_id: Option<ClockEntryId>,
    pub(super) next_route: Option<ObjectRoute>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PendingEvictionKind {
    RouteCas,
    AllocationCandidate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PendingEvictionPhase {
    Prepared,
    ReadyToCommit,
    PendingConfirmation,
    PendingAllocationConfirmation,
}

#[derive(Clone, Debug)]
pub(super) struct PendingEviction {
    pub(super) token: EvictionToken,
    pub(super) phase: PendingEvictionPhase,
    pub(super) confirmation_attempts: u32,
    pub(super) next_attempt_at_ms: u64,
    pub(super) confirmation_in_progress: bool,
    pub(super) deferred: bool,
}

pub(super) type PendingDelete = ReclaimToken<AllocationIdentity>;
pub(super) type PendingDeleteQueue = ReclaimQueue<AllocationIdentity>;

/// Cold-backing instantiation of the same generic owner-local reclaim queue
/// used for DRAM allocation deletes. The queue carries only protocol state;
/// the physical cold payload deletion and used_bytes release reuse the
/// existing pending-delete GC reclaim path.
pub(super) type PendingColdDelete = ReclaimToken<ColdDeleteTarget>;
pub(super) type PendingColdDeleteQueue = ReclaimQueue<ColdDeleteTarget>;

pub(super) struct UnknownPublication {
    // Remote reservations reach the owner before their route key is known.
    pub(super) key: Option<ObjectKey>,
    pub(super) bytes: u64,
    pub(super) scheduled: bool,
}

#[derive(Default)]
pub(super) struct LocalAllocatorState {
    pub(super) segments: BTreeMap<SegmentName, SegmentAllocator>,
    // Exact lookup only; the ready queues maintain retry order.
    pub(super) pending_allocations: HashMap<AllocationSpan, PendingAllocation>,
    pub(super) allocation_pins: BTreeMap<AllocationIdentity, AllocationPinState>,
    // Legacy reservations and publication recovery use separate ready indexes.
    pending_deadlines: BTreeSet<PendingDeadline>,
    // Order deadline buckets and deduplicate exact identities within each bucket.
    // Reserve avoids comparing full segment names in the ordered tree.
    pub(super) pending_publication_ready: BTreeMap<u64, HashSet<AllocationIdentity>>,
    pending_publication_count: usize,
    pending_publication_bytes: u64,
    pub(super) unknown: hashlink::LinkedHashMap<AllocationIdentity, UnknownPublication>,
    pub(super) unknown_bytes: u64,

    reconcile_candidate_cursor: Option<AllocationIdentity>,
}

#[derive(Clone, Debug)]
pub(super) enum PendingAllocation {
    // Local publication is synchronously tracked by the allocation owner.
    Legacy {
        deadline_ms: u64,
    },
    // A remote owner needs an exact recovery fence when asynchronous tracking is lost.
    Publication {
        allocation_id: u64,
        deadline_ms: u64,
        next_attempt_at_ms: u64,
        confirmation_in_progress: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct PendingPublication {
    pub(super) identity: AllocationIdentity,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct PendingDeadline {
    deadline_ms: u64,
    allocation: AllocationSpan,
}

#[derive(Default)]
pub(super) struct PendingPublicationAuthorityRetry {
    consecutive_failures: u32,
    next_attempt_at_ms: u64,
}

impl PendingPublicationAuthorityRetry {
    pub(super) fn is_ready(&self, now_ms: u64) -> bool {
        self.next_attempt_at_ms <= now_ms
    }

    pub(super) fn defer(&mut self, runtime: &ClientRuntimeId, now_ms: u64) -> u64 {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let shift = self.consecutive_failures.saturating_sub(1).min(6);
        let base_delay_ms = 1_000u64.saturating_mul(1u64 << shift).min(60_000);
        let seed = runtime
            .stable_id
            .0
            .bytes()
            .fold(u64::from(self.consecutive_failures), |hash, byte| {
                hash.wrapping_mul(31).wrapping_add(u64::from(byte))
            });
        let jitter_cap_ms = (base_delay_ms / 4).min(60_000 - base_delay_ms);
        self.next_attempt_at_ms = now_ms
            .saturating_add(base_delay_ms)
            .saturating_add(seed % jitter_cap_ms.saturating_add(1));
        self.next_attempt_at_ms
    }

    pub(super) fn reset(&mut self) {
        self.consecutive_failures = 0;
        self.next_attempt_at_ms = 0;
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct AllocationPinState {
    refs: u32,
    pub(super) deferred_release_owner: Option<ClientRuntimeId>,
}

struct UntrackedCandidateScan<'a> {
    tracked_identities: &'a BTreeSet<AllocationIdentity>,
    legacy_tracked_spans: &'a BTreeSet<AllocationSpan>,
    pending_evictions: &'a BTreeSet<AllocationIdentity>,
    now_ms: u64,
    preferred_segment: Option<&'a SegmentName>,
    candidate_limit: usize,
    inspection_limit: usize,
    start_after: Option<&'a AllocationIdentity>,
    stop_at: Option<&'a AllocationIdentity>,
}

#[derive(Default)]
struct UntrackedCandidateScanProgress {
    inspected: usize,
    last_scanned: Option<AllocationIdentity>,
}

impl LocalAllocatorState {
    pub(super) fn upsert(&mut self, announcement: &SegmentAnnouncement) {
        match self.segments.get_mut(&announcement.segment_name) {
            Some(segment) => {
                segment.merge_announcement(announcement);
                registry::record_segment(&segment.announcement);
            }
            None => {
                self.segments.insert(
                    announcement.segment_name.clone(),
                    SegmentAllocator::new(announcement.clone()),
                );
                registry::record_segment(announcement);
            }
        }
    }

    pub(super) fn announcement(&self, segment_name: &SegmentName) -> Option<SegmentAnnouncement> {
        self.segments
            .get(segment_name)
            .map(|segment| segment.announcement.clone())
    }

    pub(super) fn announcements(&self) -> Vec<SegmentAnnouncement> {
        self.segments
            .values()
            .map(|segment| segment.announcement.clone())
            .collect()
    }

    pub(super) fn usage_bytes(&self) -> (u64, u64) {
        self.segments
            .values()
            .fold((0u64, 0u64), |(used, capacity), segment| {
                (
                    used.saturating_add(segment.announcement.used_bytes),
                    capacity.saturating_add(segment.announcement.capacity_bytes),
                )
            })
    }

    pub(super) fn can_fit_after_eviction(
        &self,
        segment_name: Option<&SegmentName>,
        length_bytes: u64,
    ) -> bool {
        match segment_name {
            Some(segment_name) => self
                .segments
                .get(segment_name)
                .filter(|segment| segment.announcement.state == SegmentLifecycleState::Active)
                .is_some_and(|segment| segment.can_fit_after_eviction(length_bytes)),
            None => self
                .segments
                .values()
                .filter(|segment| segment.announcement.state == SegmentLifecycleState::Active)
                .any(|segment| segment.can_fit_after_eviction(length_bytes)),
        }
    }

    fn allocations(&self) -> Vec<AllocationSpan> {
        self.segments
            .values()
            .flat_map(|segment| segment.allocations())
            .collect()
    }

    pub(super) fn allocation_id(&self, allocation: &AllocationSpan) -> Option<u64> {
        self.segments
            .get(&allocation.segment_name)?
            .allocation_id(allocation.offset_bytes, allocation.length_bytes)
    }

    pub(super) fn allocation_identity(
        &self,
        allocation: &AllocationSpan,
    ) -> Option<AllocationIdentity> {
        self.allocation_id(allocation)
            .map(|allocation_id| AllocationIdentity {
                segment_name: allocation.segment_name.clone(),
                offset_bytes: allocation.offset_bytes,
                length_bytes: allocation.length_bytes,
                allocation_id,
            })
    }

    /// Selects only a bounded number of allocator-owned records that neither
    /// CLOCK nor an in-flight eviction token currently owns. The cursor moves
    /// across calls so a large allocator is never converted into a full scan.
    pub(super) fn untracked_reconcile_candidates(
        &mut self,
        tracked_identities: &BTreeSet<AllocationIdentity>,
        legacy_tracked_spans: &BTreeSet<AllocationSpan>,
        pending_evictions: &BTreeSet<AllocationIdentity>,
        now_ms: u64,
        preferred_segment: Option<&SegmentName>,
        limit: usize,
    ) -> Vec<AllocationIdentity> {
        const INSPECTION_LIMIT: usize = 256;
        if limit == 0 {
            return Vec::new();
        }
        let cursor = self.reconcile_candidate_cursor.clone();
        let mut candidates = Vec::with_capacity(limit);
        let mut progress = UntrackedCandidateScanProgress::default();
        self.append_untracked_reconcile_candidates(
            UntrackedCandidateScan {
                tracked_identities,
                legacy_tracked_spans,
                pending_evictions,
                now_ms,
                preferred_segment,
                candidate_limit: limit,
                inspection_limit: INSPECTION_LIMIT,
                start_after: cursor.as_ref(),
                stop_at: None,
            },
            &mut candidates,
            &mut progress,
        );
        if candidates.len() < limit && progress.inspected < INSPECTION_LIMIT && cursor.is_some() {
            self.append_untracked_reconcile_candidates(
                UntrackedCandidateScan {
                    tracked_identities,
                    legacy_tracked_spans,
                    pending_evictions,
                    now_ms,
                    preferred_segment,
                    candidate_limit: limit,
                    inspection_limit: INSPECTION_LIMIT,
                    start_after: None,
                    stop_at: cursor.as_ref(),
                },
                &mut candidates,
                &mut progress,
            );
        }
        if progress.last_scanned.is_some() {
            self.reconcile_candidate_cursor = progress.last_scanned;
        }
        candidates
    }

    fn append_untracked_reconcile_candidates(
        &self,
        scan: UntrackedCandidateScan<'_>,
        candidates: &mut Vec<AllocationIdentity>,
        progress: &mut UntrackedCandidateScanProgress,
    ) {
        let segment_start = scan
            .start_after
            .map_or(std::ops::Bound::Unbounded, |cursor| {
                std::ops::Bound::Included(&cursor.segment_name)
            });
        for (segment_name, segment) in self
            .segments
            .range((segment_start, std::ops::Bound::Unbounded))
        {
            if scan
                .stop_at
                .is_some_and(|cursor| segment_name > &cursor.segment_name)
            {
                return;
            }
            let offset_start = scan
                .start_after
                .filter(|cursor| cursor.segment_name == *segment_name)
                .map_or(std::ops::Bound::Unbounded, |cursor| {
                    std::ops::Bound::Included(cursor.offset_bytes)
                });
            for (offset_bytes, allocation) in segment
                .allocations
                .range((offset_start, std::ops::Bound::Unbounded))
            {
                if progress.inspected >= scan.inspection_limit
                    || candidates.len() >= scan.candidate_limit
                {
                    return;
                }
                let identity = AllocationIdentity {
                    segment_name: segment_name.clone(),
                    offset_bytes: *offset_bytes,
                    length_bytes: allocation.length_bytes,
                    allocation_id: allocation.allocation_id,
                };
                if scan.start_after.is_some_and(|cursor| identity <= *cursor) {
                    continue;
                }
                if scan.stop_at.is_some_and(|cursor| identity > *cursor) {
                    return;
                }
                progress.inspected = progress.inspected.saturating_add(1);
                progress.last_scanned = Some(identity.clone());
                let span = AllocationSpan {
                    segment_name: identity.segment_name.clone(),
                    offset_bytes: identity.offset_bytes,
                    length_bytes: identity.length_bytes,
                };
                if scan
                    .preferred_segment
                    .is_some_and(|segment| identity.segment_name != *segment)
                    || identity.allocation_id == 0
                    || scan.tracked_identities.contains(&identity)
                    || scan.legacy_tracked_spans.contains(&span)
                    || scan.pending_evictions.contains(&identity)
                    || self.is_pending_allocation(&span, scan.now_ms)
                {
                    continue;
                }
                candidates.push(identity);
            }
        }
    }

    pub(super) fn update_state(
        &mut self,
        segment_name: &SegmentName,
        next: SegmentLifecycleState,
    ) -> Result<()> {
        let segment = self
            .segments
            .get_mut(segment_name)
            .ok_or_else(|| StoreError::NotFound(format!("segment {} not found", segment_name.0)))?;
        segment.announcement.state = next;
        registry::record_segment(&segment.announcement);
        Ok(())
    }

    pub(super) fn remove(&mut self, segment_name: &SegmentName) {
        if let Some(segment) = self.segments.remove(segment_name) {
            registry::record_segment_removed(&segment.announcement);
        }
        let pending = self
            .pending_allocations
            .keys()
            .filter(|allocation| allocation.segment_name == *segment_name)
            .cloned()
            .collect::<Vec<_>>();
        for allocation in pending {
            self.remove_pending_allocation(&allocation);
        }
        self.allocation_pins
            .retain(|identity, _| identity.segment_name != *segment_name);
    }

    pub(super) fn reserve_any(
        &mut self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        let mut candidates = self
            .segments
            .values()
            .filter(|segment| segment.announcement.state == SegmentLifecycleState::Active)
            .map(|segment| {
                (
                    segment.remaining_capacity(),
                    segment.announcement.segment_name.clone(),
                )
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
        let mut last_capacity_error = None;
        for (_, segment_name) in candidates {
            match self.reserve_specific(owner, &segment_name, length_bytes) {
                Ok(reservation) => return Ok(reservation),
                Err(StoreError::Allocator(message)) => {
                    last_capacity_error = Some(StoreError::Allocator(message));
                }
                Err(error) => return Err(error),
            }
        }
        Err(last_capacity_error.unwrap_or_else(|| {
            StoreError::Allocator(format!(
                "no writable active segment available for {}",
                owner
            ))
        }))
    }

    pub(super) fn reserve_any_with_pending(
        &mut self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
        deadline_ms: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        let reservation = self.reserve_any(owner, length_bytes)?;
        self.mark_pending_reservation(&reservation, deadline_ms);
        Ok(reservation)
    }

    pub(super) fn reserve_any_with_pending_publication_limited(
        &mut self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
        deadline_ms: u64,
        lifecycle: AllocationLifecycleConfig,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        self.ensure_pending_publication_capacity(length_bytes, lifecycle)?;
        let reservation = self.reserve_any(owner, length_bytes)?;
        self.mark_pending_publication(&reservation, deadline_ms);
        Ok(reservation)
    }

    #[cfg(test)]
    pub(super) fn reserve_any_with_pending_publication(
        &mut self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
        deadline_ms: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        self.reserve_any_with_pending_publication_limited(
            owner,
            length_bytes,
            deadline_ms,
            AllocationLifecycleConfig::default(),
        )
    }

    pub(super) fn reserve_specific(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        if self.unknown_over_budget() {
            return Err(StoreError::Backpressure(
                "unconfirmed route publications exceed memory budget".into(),
            ));
        }
        let segment = self
            .segments
            .get_mut(segment_name)
            .ok_or_else(|| StoreError::NotFound(format!("segment {} not found", segment_name.0)))?;
        let reservation = segment.reserve(owner, segment_name, length_bytes)?;
        registry::record_segment(&segment.announcement);
        Ok(reservation)
    }

    pub(super) fn reserve_specific_with_pending(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
        deadline_ms: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        let reservation = self.reserve_specific(owner, segment_name, length_bytes)?;
        self.mark_pending_reservation(&reservation, deadline_ms);
        Ok(reservation)
    }

    pub(super) fn reserve_specific_with_pending_publication_limited(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
        deadline_ms: u64,
        lifecycle: AllocationLifecycleConfig,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        self.ensure_pending_publication_capacity(length_bytes, lifecycle)?;
        let reservation = self.reserve_specific(owner, segment_name, length_bytes)?;
        self.mark_pending_publication(&reservation, deadline_ms);
        Ok(reservation)
    }

    #[cfg(test)]
    fn reserve_specific_with_pending_publication(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
        deadline_ms: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        self.reserve_specific_with_pending_publication_limited(
            owner,
            segment_name,
            length_bytes,
            deadline_ms,
            AllocationLifecycleConfig::default(),
        )
    }

    pub(super) fn release(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> Result<()> {
        let span = AllocationSpan {
            segment_name: segment_name.clone(),
            offset_bytes,
            length_bytes,
        };
        if let Some(identity) = self.allocation_identity(&span) {
            if (allocation_id == 0 || allocation_id == identity.allocation_id)
                && self.allocation_pins.contains_key(&identity)
            {
                let pin = self
                    .allocation_pins
                    .get_mut(&identity)
                    .expect("allocation pin checked above");
                if let Some(deferred_owner) = pin.deferred_release_owner.as_ref() {
                    if deferred_owner != owner {
                        return Err(StoreError::Allocator(format!(
                            "segment release already deferred for {}:{} offset={} len={}",
                            owner, segment_name.0, offset_bytes, length_bytes
                        )));
                    }
                    if pin.refs != 0 {
                        return Ok(());
                    }
                    let release_result = self
                        .segments
                        .get_mut(segment_name)
                        .ok_or_else(|| {
                            StoreError::NotFound(format!(
                                "segment {} not found while retrying deferred release",
                                segment_name.0
                            ))
                        })
                        .and_then(|segment| {
                            segment.release(
                                owner,
                                segment_name,
                                offset_bytes,
                                length_bytes,
                                allocation_id,
                            )?;
                            registry::record_segment(&segment.announcement);
                            Ok(())
                        });
                    if release_result.is_ok() {
                        self.allocation_pins.remove(&identity);
                        self.remove_pending_allocation(&span);
                    }
                    return release_result;
                }
                pin.deferred_release_owner = Some(owner.clone());
                self.remove_pending_allocation(&span);
                return Ok(());
            }
        }
        let segment = self
            .segments
            .get_mut(segment_name)
            .ok_or_else(|| StoreError::NotFound(format!("segment {} not found", segment_name.0)))?;
        segment.release(
            owner,
            segment_name,
            offset_bytes,
            length_bytes,
            allocation_id,
        )?;
        registry::record_segment(&segment.announcement);
        self.remove_pending_allocation(&span);
        Ok(())
    }

    pub(super) fn pin_allocation(&mut self, identity: &AllocationIdentity) -> Result<()> {
        let span = AllocationSpan {
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
        };
        let current = self.allocation_identity(&span).ok_or_else(|| {
            StoreError::Allocator(format!(
                "cannot pin missing allocation {} offset={} len={}",
                identity.segment_name.0, identity.offset_bytes, identity.length_bytes
            ))
        })?;
        if current != *identity {
            return Err(StoreError::Allocator(format!(
                "cannot pin stale allocation {} offset={} expected={} actual={}",
                identity.segment_name.0,
                identity.offset_bytes,
                identity.allocation_id,
                current.allocation_id
            )));
        }
        let pin = self.allocation_pins.entry(identity.clone()).or_default();
        pin.refs = pin.refs.checked_add(1).ok_or_else(|| {
            StoreError::Allocator("allocation pin reference count overflow".to_string())
        })?;
        Ok(())
    }

    pub(super) fn unpin_allocation(&mut self, identity: &AllocationIdentity) -> Result<()> {
        let Some(pin) = self.allocation_pins.get_mut(identity) else {
            return Err(StoreError::InvalidState(format!(
                "allocation pin is missing for {} offset={} generation={}",
                identity.segment_name.0, identity.offset_bytes, identity.allocation_id
            )));
        };
        pin.refs = pin.refs.checked_sub(1).ok_or_else(|| {
            StoreError::InvalidState("allocation pin reference count underflow".to_string())
        })?;
        if pin.refs != 0 {
            return Ok(());
        }
        let deferred_release_owner = pin.deferred_release_owner.clone();
        let Some(owner) = deferred_release_owner else {
            self.allocation_pins.remove(identity);
            return Ok(());
        };
        let release_result = self
            .segments
            .get_mut(&identity.segment_name)
            .ok_or_else(|| {
                StoreError::NotFound(format!(
                    "segment {} not found while completing deferred release",
                    identity.segment_name.0
                ))
            })
            .and_then(|segment| {
                segment.release(
                    &owner,
                    &identity.segment_name,
                    identity.offset_bytes,
                    identity.length_bytes,
                    identity.allocation_id,
                )?;
                registry::record_segment(&segment.announcement);
                Ok(())
            });
        if let Err(error) = release_result {
            if let Some(pin) = self.allocation_pins.get_mut(identity) {
                // Keep the deferred owner with no active borrower. A later
                // stale-allocation reconciliation retries the physical
                // release before the range can be reused.
                pin.refs = 0;
            }
            return Err(error);
        }
        self.allocation_pins.remove(identity);
        self.remove_pending_allocation(&AllocationSpan {
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
        });
        Ok(())
    }

    /// Whether `owner` already released `identity` and the physical release is
    /// only waiting for the last borrower to unpin. Releasing it again is a
    /// no-op, so callers must not count it as a new reclaim.
    pub(super) fn release_deferred_until_unpin(
        &self,
        owner: &ClientRuntimeId,
        identity: &AllocationIdentity,
    ) -> bool {
        self.allocation_pins
            .get(identity)
            .is_some_and(|pin| pin.refs != 0 && pin.deferred_release_owner.as_ref() == Some(owner))
    }

    #[cfg(test)]
    pub(super) fn allocation_is_pinned(&self, identity: &AllocationIdentity) -> bool {
        self.allocation_pins
            .get(identity)
            .is_some_and(|pin| pin.refs != 0)
    }

    pub(super) fn mark_pending_allocation(
        &mut self,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        deadline_ms: u64,
    ) {
        let allocation = AllocationSpan {
            segment_name: segment_name.clone(),
            offset_bytes,
            length_bytes,
        };
        self.remove_pending_allocation(&allocation);
        self.pending_deadlines.insert(PendingDeadline {
            deadline_ms,
            allocation: allocation.clone(),
        });
        self.pending_allocations
            .insert(allocation, PendingAllocation::Legacy { deadline_ms });
    }

    pub(super) fn mark_pending_reservation(
        &mut self,
        reservation: &mooncake_store_core::SegmentReservation,
        deadline_ms: u64,
    ) {
        self.mark_pending_allocation(
            &reservation.segment_name,
            reservation.offset_bytes,
            reservation.length_bytes,
            deadline_ms,
        );
    }

    pub(super) fn unknown_over_budget(&self) -> bool {
        self.unknown_bytes != 0 && self.unknown_bytes > (self.usage_bytes().1 / 100).min(1 << 30)
    }

    pub(super) fn quarantine_reservation(
        &mut self,
        reservation: &mooncake_store_core::SegmentReservation,
        key: &ObjectKey,
    ) {
        let span = AllocationSpan {
            segment_name: reservation.segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
        };
        let Some(identity) = self.allocation_identity(&span) else {
            return;
        };
        if identity.allocation_id != reservation.allocation_id
            || !self.pending_allocations.contains_key(&span)
        {
            return;
        }
        // A delayed CAS can publish this generation after the reservation expires.
        self.mark_pending_publication(reservation, current_time_ms());
        self.quarantine_publication(&identity, Some(key.clone()));
    }

    pub(super) fn quarantine_publication(
        &mut self,
        identity: &AllocationIdentity,
        key: Option<ObjectKey>,
    ) {
        let span = AllocationSpan {
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
        };
        let Some(PendingAllocation::Publication {
            allocation_id,
            next_attempt_at_ms,
            ..
        }) = self.pending_allocations.get(&span)
        else {
            return;
        };
        if *allocation_id != identity.allocation_id {
            return;
        }
        self.remove_pending_publication_ready(*next_attempt_at_ms, identity);
        if let Some(entry) = self.unknown.get_mut(identity) {
            entry.scheduled = false;
            return;
        }
        let alignment = self.segments[&identity.segment_name]
            .announcement
            .alignment_bytes
            .max(1);
        let bytes = align_up_u64(identity.length_bytes, alignment);
        self.unknown.insert(
            identity.clone(),
            UnknownPublication {
                key,
                bytes,
                scheduled: false,
            },
        );
        self.unknown_bytes += bytes;
    }

    pub(super) fn mark_pending_publication(
        &mut self,
        reservation: &mooncake_store_core::SegmentReservation,
        deadline_ms: u64,
    ) {
        let allocation = AllocationSpan {
            segment_name: reservation.segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
        };
        let pending = PendingAllocation::Publication {
            allocation_id: reservation.allocation_id,
            deadline_ms,
            next_attempt_at_ms: deadline_ms,
            confirmation_in_progress: false,
        };
        self.remove_pending_allocation(&allocation);
        self.insert_pending_publication_ready(
            deadline_ms,
            AllocationIdentity {
                segment_name: allocation.segment_name.clone(),
                offset_bytes: allocation.offset_bytes,
                length_bytes: allocation.length_bytes,
                allocation_id: reservation.allocation_id,
            },
        );
        self.pending_allocations.insert(allocation, pending);
        self.pending_publication_count = self.pending_publication_count.saturating_add(1);
        self.pending_publication_bytes = self
            .pending_publication_bytes
            .saturating_add(reservation.length_bytes);
    }

    fn ensure_pending_publication_capacity(
        &self,
        length_bytes: u64,
        lifecycle: AllocationLifecycleConfig,
    ) -> Result<()> {
        let next_count = self.pending_publication_count.saturating_add(1);
        let next_bytes = self.pending_publication_bytes.saturating_add(length_bytes);
        if next_count > lifecycle.max_pending_publications
            || next_bytes > lifecycle.max_pending_publication_bytes
        {
            return Err(StoreError::Backpressure(format!(
                "pending publication ledger is full: entries={}/{} bytes={}/{}",
                self.pending_publication_count,
                lifecycle.max_pending_publications,
                self.pending_publication_bytes,
                lifecycle.max_pending_publication_bytes,
            )));
        }
        Ok(())
    }

    fn insert_pending_publication_ready(
        &mut self,
        next_attempt_at_ms: u64,
        identity: AllocationIdentity,
    ) {
        self.pending_publication_ready
            .entry(next_attempt_at_ms)
            .or_default()
            .insert(identity);
    }

    fn remove_pending_publication_ready(
        &mut self,
        next_attempt_at_ms: u64,
        identity: &AllocationIdentity,
    ) {
        let remove_bucket = self
            .pending_publication_ready
            .get_mut(&next_attempt_at_ms)
            .is_some_and(|entries| {
                entries.remove(identity);
                entries.is_empty()
            });
        if remove_bucket {
            self.pending_publication_ready.remove(&next_attempt_at_ms);
        }
    }

    fn remove_pending_allocation(
        &mut self,
        allocation: &AllocationSpan,
    ) -> Option<PendingAllocation> {
        let pending = self.pending_allocations.remove(allocation)?;
        match &pending {
            PendingAllocation::Legacy { deadline_ms } => {
                self.pending_deadlines.remove(&PendingDeadline {
                    deadline_ms: *deadline_ms,
                    allocation: allocation.clone(),
                });
            }
            PendingAllocation::Publication {
                allocation_id,
                next_attempt_at_ms,
                ..
            } => {
                self.pending_publication_count = self.pending_publication_count.saturating_sub(1);
                self.pending_publication_bytes = self
                    .pending_publication_bytes
                    .saturating_sub(allocation.length_bytes);
                let identity = AllocationIdentity {
                    segment_name: allocation.segment_name.clone(),
                    offset_bytes: allocation.offset_bytes,
                    length_bytes: allocation.length_bytes,
                    allocation_id: *allocation_id,
                };
                self.remove_pending_publication_ready(*next_attempt_at_ms, &identity);
                if let Some(entry) = self.unknown.remove(&identity) {
                    self.unknown_bytes -= entry.bytes;
                }
            }
        }
        Some(pending)
    }

    pub(super) fn clear_pending_route(&mut self, route: &ObjectRoute, runtime: &ClientRuntimeId) {
        for replica in route
            .replicas
            .iter()
            .filter(|replica| replica.owner == *runtime)
        {
            let allocation = AllocationSpan {
                segment_name: replica.segment_name.clone(),
                offset_bytes: replica.segment_offset,
                length_bytes: replica.length,
            };
            let should_clear = match self.pending_allocations.get(&allocation) {
                Some(PendingAllocation::Legacy { .. }) => true,
                Some(PendingAllocation::Publication { allocation_id, .. }) => {
                    replica.allocation_id.filter(|id| *id != 0) == Some(*allocation_id)
                }
                None => false,
            };
            if should_clear {
                self.remove_pending_allocation(&allocation);
            }
        }
    }

    pub(super) fn clear_pending_identity(&mut self, identity: &AllocationIdentity) {
        let allocation = AllocationSpan {
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
            length_bytes: identity.length_bytes,
        };
        if self.allocation_identity(&allocation).as_ref() == Some(identity) {
            self.remove_pending_allocation(&allocation);
        }
    }

    pub(super) fn pending_allocations(&mut self, now_ms: u64) -> BTreeSet<AllocationSpan> {
        self.pending_allocations
            .iter()
            .filter(|(allocation, pending)| match pending {
                PendingAllocation::Legacy { deadline_ms } => *deadline_ms > now_ms,
                PendingAllocation::Publication { allocation_id, .. } => {
                    self.allocation_id(allocation) == Some(*allocation_id)
                }
            })
            .map(|(allocation, _)| allocation.clone())
            .collect()
    }

    pub(super) fn is_pending_allocation(&self, allocation: &AllocationSpan, now_ms: u64) -> bool {
        self.pending_allocations
            .get(allocation)
            .is_some_and(|pending| match pending {
                PendingAllocation::Legacy { deadline_ms } => *deadline_ms > now_ms,
                PendingAllocation::Publication { allocation_id, .. } => {
                    self.allocation_id(allocation) == Some(*allocation_id)
                }
            })
    }

    pub(super) fn next_pending_deadline_ms(&mut self, now_ms: u64) -> Option<u64> {
        let legacy_deadline = loop {
            let Some(deadline) = self.pending_deadlines.first().cloned() else {
                break None;
            };
            let is_current = self
                .pending_allocations
                .get(&deadline.allocation)
                .is_some_and(|pending| {
                    matches!(pending, PendingAllocation::Legacy { deadline_ms } if *deadline_ms == deadline.deadline_ms && *deadline_ms > now_ms)
                });
            if is_current {
                break Some(deadline.deadline_ms);
            }
            self.pending_deadlines.pop_first();
        };

        let publication_deadline = loop {
            let Some((ready_at_ms, identity)) = self
                .pending_publication_ready
                .first_key_value()
                .and_then(|(next_attempt_at_ms, identities)| {
                    identities
                        .iter()
                        .next()
                        .cloned()
                        .map(|identity| (*next_attempt_at_ms, identity))
                })
            else {
                break None;
            };
            let allocation = AllocationSpan {
                segment_name: identity.segment_name.clone(),
                offset_bytes: identity.offset_bytes,
                length_bytes: identity.length_bytes,
            };
            let current_allocation_id = self.allocation_id(&allocation);
            let is_current = self
                .pending_allocations
                .get(&allocation)
                .is_some_and(|pending| {
                    matches!(
                        pending,
                        PendingAllocation::Publication {
                            allocation_id,
                            next_attempt_at_ms,
                            confirmation_in_progress,
                            ..
                        } if *allocation_id == identity.allocation_id
                            && *next_attempt_at_ms == ready_at_ms
                            && !*confirmation_in_progress
                            && current_allocation_id == Some(*allocation_id)
                    )
                });
            if is_current {
                // A due entry is retried by the surrounding drain loop. Avoid
                // a tight loop when the authority-level backoff is active.
                break Some(ready_at_ms.max(now_ms.saturating_add(10)));
            }
            self.remove_pending_publication_ready(ready_at_ms, &identity);
        };

        match (legacy_deadline, publication_deadline) {
            (Some(legacy), Some(publication)) => Some(legacy.min(publication)),
            (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
            (None, None) => None,
        }
    }

    pub(super) fn claim_due_pending_publications(
        &mut self,
        now_ms: u64,
        limit: usize,
    ) -> Vec<PendingPublication> {
        if limit == 0 {
            return Vec::new();
        }
        let mut candidates = Vec::with_capacity(limit);
        let mut inspected = 0usize;
        let inspection_limit = limit.saturating_mul(4).max(limit);
        while candidates.len() < limit && inspected < inspection_limit {
            let Some((ready_at_ms, identity)) = self
                .pending_publication_ready
                .first_key_value()
                .and_then(|(next_attempt_at_ms, identities)| {
                    identities
                        .iter()
                        .next()
                        .cloned()
                        .map(|identity| (*next_attempt_at_ms, identity))
                })
            else {
                break;
            };
            if ready_at_ms > now_ms {
                break;
            }
            self.remove_pending_publication_ready(ready_at_ms, &identity);
            inspected = inspected.saturating_add(1);

            let allocation = AllocationSpan {
                segment_name: identity.segment_name.clone(),
                offset_bytes: identity.offset_bytes,
                length_bytes: identity.length_bytes,
            };
            let current_allocation_id = self.allocation_id(&allocation);
            let matches_current = self.pending_allocations.get_mut(&allocation).is_some_and(
                |pending| match pending {
                    PendingAllocation::Publication {
                        allocation_id,
                        deadline_ms,
                        next_attempt_at_ms,
                        confirmation_in_progress,
                    } if *allocation_id == identity.allocation_id
                        && *deadline_ms <= now_ms
                        && *next_attempt_at_ms == ready_at_ms
                        && !*confirmation_in_progress
                        && current_allocation_id == Some(*allocation_id) =>
                    {
                        *confirmation_in_progress = true;
                        true
                    }
                    PendingAllocation::Legacy { .. } | PendingAllocation::Publication { .. } => {
                        false
                    }
                },
            );
            if matches_current {
                candidates.push(PendingPublication { identity });
            }
        }
        candidates
    }

    pub(super) fn retry_pending_publication(
        &mut self,
        publication: &PendingPublication,
        next_attempt_at_ms: u64,
    ) {
        let allocation = AllocationSpan {
            segment_name: publication.identity.segment_name.clone(),
            offset_bytes: publication.identity.offset_bytes,
            length_bytes: publication.identity.length_bytes,
        };
        let previous_next_attempt_at_ms =
            self.pending_allocations
                .get_mut(&allocation)
                .and_then(|pending| match pending {
                    PendingAllocation::Publication {
                        allocation_id,
                        next_attempt_at_ms: pending_next_attempt_at_ms,
                        confirmation_in_progress,
                        ..
                    } if *allocation_id == publication.identity.allocation_id => {
                        *confirmation_in_progress = false;
                        let previous = *pending_next_attempt_at_ms;
                        *pending_next_attempt_at_ms = next_attempt_at_ms;
                        Some(previous)
                    }
                    PendingAllocation::Legacy { .. } | PendingAllocation::Publication { .. } => {
                        None
                    }
                });
        if let Some(previous_next_attempt_at_ms) = previous_next_attempt_at_ms {
            self.remove_pending_publication_ready(
                previous_next_attempt_at_ms,
                &publication.identity,
            );
            self.insert_pending_publication_ready(next_attempt_at_ms, publication.identity.clone());
        }
    }

    pub(super) fn stale_allocations(
        &mut self,
        live_allocations: &BTreeSet<AllocationSpan>,
        now_ms: u64,
    ) -> Vec<AllocationSpan> {
        let pending = self.pending_allocations(now_ms);
        self.allocations()
            .into_iter()
            .filter(|allocation| !live_allocations.contains(allocation))
            .filter(|allocation| !pending.contains(allocation))
            .filter(|allocation| {
                self.allocation_identity(allocation).is_none_or(|identity| {
                    self.allocation_pins
                        .get(&identity)
                        .is_none_or(|pin| pin.refs == 0)
                })
            })
            .collect()
    }
}

#[derive(Clone, Copy)]
struct SegmentAllocation {
    length_bytes: u64,
    allocation_id: u64,
}

pub(super) struct SegmentAllocator {
    pub(super) announcement: SegmentAnnouncement,
    pub(super) cursor_bytes: u64,
    pub(super) free_spans: FreeSpanSet,
    allocations: BTreeMap<u64, SegmentAllocation>,
    pub(super) next_allocation_id: u64,
}

impl SegmentAllocator {
    pub(super) fn new(announcement: SegmentAnnouncement) -> Self {
        Self {
            cursor_bytes: announcement.used_bytes,
            announcement,
            free_spans: FreeSpanSet::default(),
            allocations: BTreeMap::new(),
            next_allocation_id: 1,
        }
    }

    pub(super) fn merge_announcement(&mut self, next: &SegmentAnnouncement) {
        self.announcement.owner = next.owner.clone();
        self.announcement.segment_name = next.segment_name.clone();
        self.announcement.transport_endpoint = next.transport_endpoint.clone();
        self.announcement.transport_segment_descriptor = next.transport_segment_descriptor.clone();
        self.announcement.capacity_bytes = next.capacity_bytes;
        self.announcement.target_chunks = next.target_chunks.clone();
        self.announcement.tags = next.tags.clone();
        self.announcement.state = next.state;
        self.announcement.alignment_bytes = next.alignment_bytes.max(1);
        self.announcement.used_bytes = self.announcement.used_bytes.max(next.used_bytes);
        self.cursor_bytes = self.cursor_bytes.max(next.used_bytes);
    }

    fn remaining_capacity(&self) -> u64 {
        self.announcement
            .capacity_bytes
            .saturating_sub(self.announcement.used_bytes)
    }

    fn can_fit_after_eviction(&self, length_bytes: u64) -> bool {
        // Zero-length requests are invalid even when capacity is available.
        length_bytes > 0
            && align_up_u64(length_bytes, self.announcement.alignment_bytes.max(1))
                <= self.announcement.capacity_bytes
    }

    fn allocations(&self) -> Vec<AllocationSpan> {
        self.allocations
            .iter()
            .map(|(offset_bytes, allocation)| AllocationSpan {
                segment_name: self.announcement.segment_name.clone(),
                offset_bytes: *offset_bytes,
                length_bytes: allocation.length_bytes,
            })
            .collect()
    }

    fn allocation_id(&self, offset_bytes: u64, length_bytes: u64) -> Option<u64> {
        self.allocations
            .get(&offset_bytes)
            .filter(|allocation| allocation.length_bytes == length_bytes)
            .map(|allocation| allocation.allocation_id)
    }

    fn take_allocation_id(&mut self) -> Result<u64> {
        let allocation_id = self.next_allocation_id.max(1);
        self.next_allocation_id = allocation_id.checked_add(1).ok_or_else(|| {
            StoreError::InvalidState("segment allocation generation exhausted".to_string())
        })?;
        Ok(allocation_id)
    }

    pub(super) fn reserve(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<mooncake_store_core::SegmentReservation> {
        if self.announcement.state != SegmentLifecycleState::Active {
            return Err(StoreError::InvalidState(format!(
                "segment {}:{} is not active",
                owner, segment_name.0
            )));
        }
        if length_bytes == 0 {
            return Err(StoreError::Allocator(
                "zero-length segment reservation is not supported".to_string(),
            ));
        }
        let alignment = self.announcement.alignment_bytes.max(1);
        let reserved_len = align_up_u64(length_bytes, alignment);
        let allocation_id = self.take_allocation_id()?;

        if let Some(offset_bytes) = self.free_spans.take_first_fit(reserved_len) {
            self.announcement.used_bytes = self
                .announcement
                .used_bytes
                .checked_add(reserved_len)
                .ok_or_else(|| {
                StoreError::InvalidState("segment reservation overflow".to_string())
            })?;
            self.allocations.insert(
                offset_bytes,
                SegmentAllocation {
                    length_bytes,
                    allocation_id,
                },
            );
            return Ok(mooncake_store_core::SegmentReservation {
                owner: owner.clone(),
                segment_name: segment_name.clone(),
                offset_bytes,
                length_bytes,
                allocation_id,
            });
        }

        let offset = align_up_u64(self.cursor_bytes, alignment);
        let next_cursor = offset
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::InvalidState("segment reservation overflow".to_string()))?;
        if next_cursor > self.announcement.capacity_bytes {
            return Err(StoreError::Allocator(format!(
                "segment capacity exhausted for {}:{} requested={} remaining={}",
                owner,
                segment_name.0,
                length_bytes,
                self.announcement.capacity_bytes.saturating_sub(offset)
            )));
        }
        self.cursor_bytes = next_cursor;
        self.announcement.used_bytes = self
            .announcement
            .used_bytes
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::InvalidState("segment reservation overflow".to_string()))?;
        self.allocations.insert(
            offset,
            SegmentAllocation {
                length_bytes,
                allocation_id,
            },
        );
        Ok(mooncake_store_core::SegmentReservation {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            offset_bytes: offset,
            length_bytes,
            allocation_id,
        })
    }

    pub(super) fn release(
        &mut self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> Result<()> {
        let alignment = self.announcement.alignment_bytes.max(1);
        let reserved_len = align_up_u64(length_bytes, alignment);
        let end = offset_bytes
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("segment release overflow".to_string()))?;
        if end > self.announcement.capacity_bytes {
            return Err(StoreError::Allocator(format!(
                "segment release exceeds capacity for {}:{} offset={} len={}",
                owner, segment_name.0, offset_bytes, length_bytes
            )));
        }
        let reserved = self
            .allocations
            .get(&offset_bytes)
            .copied()
            .ok_or_else(|| {
                StoreError::Allocator(format!(
                    "segment release missing live allocation for {}:{} offset={} len={}",
                    owner, segment_name.0, offset_bytes, length_bytes
                ))
            })?;
        if reserved.length_bytes != length_bytes {
            return Err(StoreError::Allocator(format!(
                "segment release length mismatch for {}:{} offset={} expected={} actual={}",
                owner, segment_name.0, offset_bytes, reserved.length_bytes, length_bytes
            )));
        }
        if allocation_id != 0 && reserved.allocation_id != allocation_id {
            return Err(StoreError::Allocator(format!("segment release stale allocation generation for {}:{} offset={} expected={} actual={}", owner, segment_name.0, offset_bytes, reserved.allocation_id, allocation_id)));
        }
        self.allocations.remove(&offset_bytes);
        self.free_spans.insert(offset_bytes, reserved_len);
        self.announcement.used_bytes = self.announcement.used_bytes.saturating_sub(reserved_len);
        self.trim_tail();
        if self.announcement.used_bytes == 0 {
            self.cursor_bytes = 0;
            self.free_spans.clear();
            self.allocations.clear();
        }
        Ok(())
    }

    fn trim_tail(&mut self) {
        loop {
            let Some(offset_bytes) = self.free_spans.take_tail_ending(self.cursor_bytes) else {
                return;
            };
            self.cursor_bytes = offset_bytes;
        }
    }
}

#[derive(Clone)]
pub(super) struct FreeSpan {
    offset_bytes: u64,
    length_bytes: u64,
}

/// Ordered free-space set shared by memory segments and managed block backends.
#[derive(Default)]
pub(super) struct FreeSpanSet {
    spans: Vec<FreeSpan>,
}

impl FreeSpanSet {
    #[cfg(feature = "nof-spdk")]
    pub(super) fn from_range(offset_bytes: u64, length_bytes: u64) -> Self {
        let mut set = Self::default();
        set.insert(offset_bytes, length_bytes);
        set
    }

    pub(super) fn take_first_fit(&mut self, length_bytes: u64) -> Option<u64> {
        let index = self
            .spans
            .iter()
            .position(|span| span.length_bytes >= length_bytes)?;
        let offset_bytes = self.spans[index].offset_bytes;
        self.spans[index].offset_bytes += length_bytes;
        self.spans[index].length_bytes -= length_bytes;
        if self.spans[index].length_bytes == 0 {
            self.spans.remove(index);
        }
        Some(offset_bytes)
    }

    pub(super) fn insert(&mut self, offset_bytes: u64, length_bytes: u64) {
        if length_bytes == 0 {
            return;
        }
        let mut merged_end = offset_bytes.saturating_add(length_bytes);
        let idx = self
            .spans
            .partition_point(|span| span.offset_bytes < offset_bytes);

        let merge_left = idx > 0 && {
            let left = &self.spans[idx - 1];
            left.offset_bytes.saturating_add(left.length_bytes) >= offset_bytes
        };

        let mut right_end_idx = idx;
        while right_end_idx < self.spans.len()
            && self.spans[right_end_idx].offset_bytes <= merged_end
        {
            let right = &self.spans[right_end_idx];
            merged_end = merged_end.max(right.offset_bytes.saturating_add(right.length_bytes));
            right_end_idx += 1;
        }

        if merge_left {
            let left_offset = self.spans[idx - 1].offset_bytes;
            let left_end = left_offset.saturating_add(self.spans[idx - 1].length_bytes);
            self.spans[idx - 1].length_bytes = left_end.max(merged_end) - left_offset;
            if right_end_idx > idx {
                self.spans.drain(idx..right_end_idx);
            }
        } else if right_end_idx > idx {
            self.spans[idx] = FreeSpan {
                offset_bytes,
                length_bytes: merged_end - offset_bytes,
            };
            if right_end_idx > idx + 1 {
                self.spans.drain((idx + 1)..right_end_idx);
            }
        } else {
            self.spans.insert(
                idx,
                FreeSpan {
                    offset_bytes,
                    length_bytes,
                },
            );
        }
    }

    #[cfg(feature = "nof-spdk")]
    pub(super) fn contains(&self, offset_bytes: u64, length_bytes: u64) -> bool {
        let Some(end) = offset_bytes.checked_add(length_bytes) else {
            return false;
        };
        self.spans.iter().any(|span| {
            span.offset_bytes <= offset_bytes
                && end <= span.offset_bytes.saturating_add(span.length_bytes)
        })
    }

    #[cfg(feature = "nof-spdk")]
    pub(super) fn overlaps(&self, offset_bytes: u64, length_bytes: u64) -> bool {
        let Some(end) = offset_bytes.checked_add(length_bytes) else {
            return true;
        };
        self.spans.iter().any(|span| {
            offset_bytes < span.offset_bytes.saturating_add(span.length_bytes)
                && span.offset_bytes < end
        })
    }

    #[cfg(feature = "nof-spdk")]
    pub(super) fn total_bytes(&self) -> u64 {
        self.spans.iter().map(|span| span.length_bytes).sum()
    }

    fn take_tail_ending(&mut self, end: u64) -> Option<u64> {
        let last = self.spans.last()?;
        if last.offset_bytes.saturating_add(last.length_bytes) != end {
            return None;
        }
        self.spans.pop().map(|span| span.offset_bytes)
    }

    pub(super) fn clear(&mut self) {
        self.spans.clear();
    }
}

#[derive(Clone)]
pub(super) enum WriteMode {
    LocalOnly,
    Routed {
        planner: PlacementPlanner,
        replica_count: usize,
    },
}

#[derive(Clone, Debug)]
pub(super) struct ReplicaWriteTarget {
    pub(super) storage_runtime: ClientRuntimeId,
    pub(super) segment_name: SegmentName,
    pub(super) transport_endpoint: Option<String>,
    pub(super) target_chunks: Vec<mooncake_store_core::SegmentTargetChunk>,
}

pub(super) struct PreparedObjectWrite<'a> {
    pub(super) tenant: &'a str,
    pub(super) object_id: LogicalObjectId,
    pub(super) qos_tier: Option<&'a str>,
    pub(super) scoped_key: ObjectKey,
    pub(super) value: Option<&'a [u8]>,
    pub(super) value_len: usize,
    pub(super) checksum: Option<u64>,
    pub(super) registered_source: Option<*mut c_void>,
    pub(super) quota_reservation: Option<mooncake_store_core::TenantQuotaReservationRequest>,
    pub(super) targets: Vec<ReplicaWriteTarget>,
    pub(super) reservations: Vec<mooncake_store_core::SegmentReservation>,
}

impl PreparedObjectWrite<'_> {
    pub(super) fn value_tenant(&self) -> &str {
        self.tenant
    }
}

#[derive(Clone, Debug)]
pub(super) struct StorageRuntimeReservationRequest {
    pub(super) storage_runtime: ClientRuntimeId,
    pub(super) segment_name: Option<SegmentName>,
    pub(super) length_bytes: u64,
    pub(super) require_local_memory: bool,
}

#[derive(Clone, Debug)]
pub(super) struct AllocationReleaseRequest {
    pub(super) storage_runtime: ClientRuntimeId,
    pub(super) segment_name: SegmentName,
    pub(super) offset_bytes: u64,
    pub(super) length_bytes: u64,
    pub(super) allocation_id: u64,
}

pub(super) struct PendingRoutePublish {
    pub(super) key: ObjectKey,
    pub(super) quota_reservation: Option<mooncake_store_core::TenantQuotaReservationRequest>,
    pub(super) route: ObjectRoute,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PreferredSegmentSource {
    Request,
    TenantPolicy,
}

impl PreferredSegmentSource {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::TenantPolicy => "tenant_policy",
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum ReplicaPlacementTarget {
    StorageRuntime(ClientRuntimeId),
    Segment {
        storage_runtime: ClientRuntimeId,
        segment_name: SegmentName,
    },
}

impl ReplicaPlacementTarget {
    pub(super) fn storage_runtime(&self) -> &ClientRuntimeId {
        match self {
            Self::StorageRuntime(storage_runtime) => storage_runtime,
            Self::Segment {
                storage_runtime, ..
            } => storage_runtime,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ReplicaPlacementCandidate {
    pub(super) target: ReplicaPlacementTarget,
    pub(super) soft: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PendingReclaim {
    pub(super) due_at_ms: u64,
    pub(super) policy_rank: u8,
    pub(super) tenant: String,
    pub(super) qos_tier: String,
    #[allow(dead_code)] // cold tier cleanup resolves backing for SSD deletion
    pub(super) route_key: ObjectKey,
    pub(super) storage_runtime: ClientRuntimeId,
    pub(super) segment_name: SegmentName,
    pub(super) offset_bytes: u64,
    pub(super) length_bytes: u64,
    pub(super) allocation_id: u64,
    #[allow(dead_code)] // cold tier cleanup schedules SSD deletion after route removal
    pub(super) cold_backing: Option<mooncake_store_core::ColdBackingRoute>,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct AllocationSpan {
    pub(super) segment_name: SegmentName,
    pub(super) offset_bytes: u64,
    pub(super) length_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReclaimMode {
    Scheduled,
    Immediate,
    Deferred,
}

#[cfg(test)]
mod offload_pin_tests {
    use super::*;

    #[test]
    fn allocation_pin_defers_reuse_until_offload_io_completes() {
        let owner = ClientRuntimeId::new("pin-owner", ClientEpoch(1));
        let segment_name = SegmentName::new("pin-segment");
        let mut allocator = LocalAllocatorState::default();
        allocator.upsert(&SegmentAnnouncement {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 8192,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 4096,
            tags: Vec::new(),
        });
        let reservation = allocator
            .reserve_specific(&owner, &segment_name, 4096)
            .expect("allocation should reserve");
        let identity = AllocationIdentity {
            segment_name: segment_name.clone(),
            offset_bytes: reservation.offset_bytes,
            length_bytes: reservation.length_bytes,
            allocation_id: reservation.allocation_id,
        };
        allocator
            .pin_allocation(&identity)
            .expect("offload should pin the allocation");

        allocator
            .release(
                &owner,
                &segment_name,
                reservation.offset_bytes,
                reservation.length_bytes,
                reservation.allocation_id,
            )
            .expect("release should defer while the allocation is pinned");
        allocator
            .release(
                &owner,
                &segment_name,
                reservation.offset_bytes,
                reservation.length_bytes,
                reservation.allocation_id,
            )
            .expect("duplicate deferred release should be idempotent");
        assert_eq!(
            allocator.allocation_identity(&AllocationSpan {
                segment_name: segment_name.clone(),
                offset_bytes: reservation.offset_bytes,
                length_bytes: reservation.length_bytes,
            }),
            Some(identity.clone())
        );
        assert_eq!(allocator.usage_bytes().0, 4096);

        allocator
            .unpin_allocation(&identity)
            .expect("last unpin should complete the deferred release");
        assert_eq!(allocator.usage_bytes().0, 0);
        assert!(allocator
            .allocation_identity(&AllocationSpan {
                segment_name,
                offset_bytes: reservation.offset_bytes,
                length_bytes: reservation.length_bytes,
            })
            .is_none());
    }
}
