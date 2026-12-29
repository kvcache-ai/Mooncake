use super::*;
use crate::control_plane::EvictionService;
use crate::AllocationLifecycleConfig;
use mooncake_store_core::{ReplicaTier, RouteState};

fn clock_hit_route(runtime: &ClientRuntimeId) -> ObjectRoute {
    ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new("clock-hit"),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: runtime.clone(),
            segment_name: SegmentName::new("clock-hit-segment"),
            offset: Some(0),
            segment_offset: 0,
            allocation_id: None,
            length: 1024,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    }
}

fn clock_hit_adapter() -> LocalAllocatorAdapter {
    let runtime = ClientRuntimeId::new("clock-hit-owner", ClientEpoch(1));
    let allocator = Arc::new(Mutex::new(LocalAllocatorState::default()));
    LocalAllocatorAdapter {
        runtime: runtime.clone(),
        storage_owner: test_storage_owner_state(&runtime, allocator.clone()),
        allocator,
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
        transfer_stall_timeout: Duration::from_secs(1),
        request_timeout_override: None,
        allocation_lifecycle: AllocationLifecycleConfig::default(),
    }
}

#[test]
fn clock_reservation_reclaims_live_replica_after_growth_and_reheat() {
    check_clock_reservation(ClockLayout::Growing, &[2]);
}

#[test]
fn clock_reservation_reclaims_after_two_separated_read_hits() {
    check_clock_reservation(ClockLayout::Single, &[1, 3]);
    check_clock_reservation(ClockLayout::Single, &[2, 4]);
}

#[test]
fn clock_reservation_bounds_repeated_read_hits() {
    check_clock_reservation(ClockLayout::Single, &[1, 2, 3, 4]);
}

#[test]
fn clock_reservation_reclaims_last_when_first_is_hit_after_final_visit() {
    check_clock_reservation(ClockLayout::HitFirst, &[1, 3]);
}

#[test]
fn clock_reservation_reclaims_first_when_last_is_hit_before_empty_tail() {
    check_clock_reservation(ClockLayout::HitLast, &[1, 3]);
}

enum ClockLayout {
    Single,
    Growing,
    HitFirst,
    HitLast,
}

fn check_clock_reservation(layout: ClockLayout, hits: &'static [usize]) {
    use super::super::{HotReplicaTracker, StorageClockState};

    let two_hot = matches!(layout, ClockLayout::HitFirst | ClockLayout::HitLast);
    let transport = Arc::new(TestTransport::new("clock-reserve-segment"));
    let client = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), "clock-reserve")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport)
        .local_memory(storage_config_with_bytes(if two_hot { 32 } else { 16 }))
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    let route = client.put("victim", b"0123456789abcdef").unwrap();
    wait_for_storage_clock_route(&client, &route, false);
    let replica = &route.replicas[0];
    let adapter = LocalAllocatorAdapter {
        runtime: client.runtime_id().clone(),
        allocator: client.allocator.clone(),
        storage_owner: client.storage_owner.clone(),
        lifecycle_state: test_lifecycle_state(ClientLifecycleState::Active),
        transfer_stall_timeout: Duration::from_secs(1),
        request_timeout_override: None,
        allocation_lifecycle: AllocationLifecycleConfig::default(),
    };

    let tracker = &adapter.storage_owner.hot_replicas;
    let mut clock = StorageClockState::default();
    let mut keys = vec![route.key.clone()];
    // HitLast puts both replicas before an empty tail. Otherwise the
    // intended victim sits alone in the last chunk.
    if matches!(layout, ClockLayout::HitLast) {
        clock.track_route(&route, &adapter.runtime);
    }
    if two_hot {
        let other = client.put("other", b"0123456789abcdef").unwrap();
        wait_for_storage_clock_route(&client, &other, false);
        clock.track_route(&other, &adapter.runtime);
        keys.push(other.key);
    }
    if matches!(layout, ClockLayout::HitLast) {
        clock
            .entries
            .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK + 1, || None);
    } else {
        clock
            .entries
            .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK, || None);
        clock.track_route(&route, &adapter.runtime);
    }
    clock.mark_hot_keys(&keys);
    tracker.replace_clock(clock);
    let runtime = adapter.runtime.clone();
    let passes = Arc::new(AtomicUsize::new(0));
    let observed = passes.clone();
    *tracker.before_handoff.lock() = Some(Box::new(move |clock| {
        if matches!(layout, ClockLayout::Growing) {
            clock.track_route(&clock_hit_route(&runtime), &runtime);
        }
        if clock.hand == 0 {
            if hits.contains(&(observed.fetch_add(1, Ordering::Relaxed) + 1)) {
                clock.mark_hot_keys(&keys);
            }
        } else if two_hot && observed.load(Ordering::Relaxed) == 4 {
            // Hit the other replica after its fifth visit.
            clock.mark_hot_keys(&keys[1..]);
        }
    }));
    let reservation = adapter
        .reserve_specific(&adapter.runtime, &replica.segment_name, 16)
        .unwrap();
    assert_eq!(passes.load(Ordering::Relaxed), 4);
    assert_eq!(reservation.offset_bytes, replica.segment_offset);
    assert!(client.query_route("victim").unwrap().is_none());
    if two_hot {
        assert!(client.query_route("other").unwrap().is_some());
    }
    adapter
        .release(
            &adapter.runtime,
            &reservation.segment_name,
            reservation.offset_bytes,
            reservation.length_bytes,
            reservation.allocation_id,
        )
        .unwrap();
}

#[test]
fn clock_hit_report_does_not_reheat_tracked_routes_on_sync() {
    let adapter = clock_hit_adapter();
    let route = clock_hit_route(&adapter.runtime);
    adapter
        .batch_track_routes(std::slice::from_ref(&route))
        .unwrap();
    adapter
        .batch_report_route_hits(std::slice::from_ref(&route.key))
        .unwrap();
    {
        let mut clock = adapter.storage_owner.hot_replicas.clock.lock();
        // Consume the read credit through the production CLOCK victim path.
        assert!(clock.pick_victim_clock(None).is_some());
    }
    adapter.storage_owner.sync_route(&route);
    let clock = adapter.storage_owner.hot_replicas.clock.lock();
    let index = clock.by_key[&route.key][0];
    let entry = clock.entries[index].as_ref().unwrap();
    assert_eq!(
        entry.hot_credit, 0,
        "synchronization must not replay an already consumed hit"
    );
    assert!(!entry.hot);
}

#[test]
fn clock_hit_report_without_nof_does_not_touch_nof_clock() {
    let adapter = clock_hit_adapter();
    let key = ObjectKey::new("untracked-hit");
    let report = adapter
        .batch_report_route_hits(std::slice::from_ref(&key))
        .unwrap();
    let _ = report;
    assert!(adapter
        .storage_owner
        .nof_backings
        .clock
        .lock()
        .pending_hot_keys
        .is_empty());
    assert!(adapter
        .storage_owner
        .hot_replicas
        .clock
        .lock()
        .pending_hot_keys
        .contains(&key));
}

#[test]
fn clock_hit_report_with_nof_does_not_remember_untracked_keys() {
    let mut adapter = clock_hit_adapter();
    Arc::get_mut(&mut adapter.storage_owner)
        .unwrap()
        .nof_backing_tracking_enabled = true;
    let key = ObjectKey::new("dram-only-hit");
    adapter
        .batch_report_route_hits(std::slice::from_ref(&key))
        .unwrap();
    assert!(adapter
        .storage_owner
        .nof_backings
        .clock
        .lock()
        .pending_hot_keys
        .is_empty());
    assert!(adapter
        .storage_owner
        .hot_replicas
        .clock
        .lock()
        .pending_hot_keys
        .contains(&key));
}

#[test]
fn clock_pending_hit_is_consumed_once_when_local_replicas_are_tracked() {
    let adapter = clock_hit_adapter();
    let mut route = clock_hit_route(&adapter.runtime);
    let mut second = route.replicas[0].clone();
    second.segment_offset = 1024;
    route.replicas.push(second);
    adapter
        .batch_report_route_hits(std::slice::from_ref(&route.key))
        .unwrap();
    adapter
        .batch_track_routes(std::slice::from_ref(&route))
        .unwrap();
    {
        let mut clock = adapter.storage_owner.hot_replicas.clock.lock();
        for index in &clock.by_key[&route.key] {
            assert_eq!(clock.entries[*index].as_ref().unwrap().hot_credit, 2);
        }
        assert!(clock.pick_victim_clock(None).is_some());
    }
    adapter.storage_owner.sync_route(&route);
    let clock = adapter.storage_owner.hot_replicas.clock.lock();
    for index in &clock.by_key[&route.key] {
        assert_eq!(
            clock.entries[*index].as_ref().unwrap().hot_credit,
            0,
            "the pending hit must be consumed once for every local replica"
        );
    }
}
