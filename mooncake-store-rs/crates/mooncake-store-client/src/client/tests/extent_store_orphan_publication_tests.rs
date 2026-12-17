use super::super::ExtentStoreStorageBackend;
use super::*;

struct ExtentOrphanSweepGraceEnvGuard {
    previous: Option<String>,
}

impl Drop for ExtentOrphanSweepGraceEnvGuard {
    fn drop(&mut self) {
        const GRACE_ENV: &str = "MC_STORE_RS_EXTENT_ORPHAN_SWEEP_GRACE_MS";
        match self.previous.take() {
            Some(value) => std::env::set_var(GRACE_ENV, value),
            None => std::env::remove_var(GRACE_ENV),
        }
    }
}

fn disable_extent_orphan_sweep_grace_for_test() -> ExtentOrphanSweepGraceEnvGuard {
    const GRACE_ENV: &str = "MC_STORE_RS_EXTENT_ORPHAN_SWEEP_GRACE_MS";
    let previous = std::env::var(GRACE_ENV).ok();
    std::env::set_var(GRACE_ENV, "0");
    ExtentOrphanSweepGraceEnvGuard { previous }
}

#[test]
fn extent_store_orphan_sweep_waits_for_inflight_route_publication() {
    let _cold_guard = enable_cold_tier_for_test();
    let _grace_guard = disable_extent_orphan_sweep_grace_for_test();
    let root = cold_tier_test_root("extent-orphan-publication");
    let payload = vec![0x5au8; 16 * 1024];
    let backend = Arc::new(
        ExtentStoreStorageBackend::new_with_segment_size_for_test(&root, 64 * 1024)
            .expect("extent store backend should build"),
    );
    let metadata = Arc::new(BlockingCasMetadataBackend::with_options(
        Arc::new(InMemoryMetadataBackend::new()),
        ObjectKey::new("default::extent-orphan-publication"),
        None,
        None,
        0,
    ));
    let client = StoreClientBuilder::new(metadata.clone(), "extent-orphan-publication")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new(
            "extent-orphan-publication-segment",
        )))
        .local_memory(storage_config_with_bytes(1024 * 1024))
        .cold_tier_rate_limits(
            ColdTierRateLimitConfig {
                pressure_offload_boost: 1,
                pressure_soft_threshold: usize::MAX - 1,
                pressure_hard_threshold: usize::MAX,
                offload_poll_interval_ms: 60_000,
                ..ColdTierRateLimitConfig::default()
            }
            .offload_runtime_max_in_flight(8)
            .offload_device_max_in_flight(1),
        )
        .cold_tier_target(
            ColdTierTargetConfig::directory(
                "extent-orphan-publication",
                ColdTierKind::Ssd,
                root.clone(),
            )
            .extent_store_engine(),
        )
        .cold_tier_backend_override("extent-orphan-publication", backend.clone())
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");

    let key = "extent-orphan-publication";
    client.put(key, &payload).expect("put should publish");
    let route = client
        .query_route(key)
        .expect("route should query")
        .expect("route should exist");
    assert_eq!(
        route
            .cold_backing
            .as_ref()
            .expect("route should have pending backing")
            .state,
        mooncake_store_core::ColdBackingState::PendingOffload
    );
    client
        .storage_owner
        .pending_offloads
        .discard_for_debug_evict_all(&route.key);
    client.storage_owner.enqueue_pending_offload(&route);

    metadata.arm_blocked_cas();
    let storage_owner = &client.storage_owner;
    let mut sweep_waited = false;
    std::thread::scope(|scope| {
        let materialize_route = route.clone();
        let materialize = scope.spawn(move || {
            cold_tier::materialize_pending_offload_routes_bounded(
                storage_owner,
                std::slice::from_ref(&materialize_route),
            )
        });
        assert!(
            metadata.wait_until_blocked(Duration::from_secs(2)),
            "offload should reach the blocked route publication CAS"
        );

        let filler_payload = vec![0xeeu8; 16 * 1024];
        for index in 0..32 {
            if backend
                .maintenance_stats()
                .expect("maintenance stats should succeed")
                .extent_segment_count
                >= 2
            {
                break;
            }
            let filler = mooncake_store_core::ColdBackingRoute {
                owner: client.runtime_id().clone(),
                cold_tier_id: "extent-orphan-publication".to_string(),
                object_locator: format!("orphan-filler-{index}"),
                length: filler_payload.len() as u64,
                checksum: None,
                state: mooncake_store_core::ColdBackingState::Materialized,
                replicas: Vec::new(),
            };
            backend
                .put_object(&filler, &filler_payload)
                .expect("orphan filler write should succeed");
        }
        assert!(
            backend
                .maintenance_stats()
                .expect("maintenance stats should succeed")
                .extent_segment_count
                >= 2,
            "fillers should seal the segment containing the in-flight payload"
        );

        storage_owner
            .extent_orphan_sweep_at_ms
            .store(0, Ordering::Release);
        let sweep = scope.spawn(move || storage_owner.sweep_extent_store_orphans());
        sweep_waited = storage_owner
            .pending_offloads
            .wait_for_orphan_sweep_wait(Duration::from_secs(2));

        metadata.release_blocked_cas();
        let materialized = materialize
            .join()
            .expect("materialize thread should not panic")
            .expect("materialize should succeed");
        let sweep_result = sweep.join().expect("sweep thread should not panic");
        assert_eq!(materialized, 1);
        sweep_result.expect("orphan sweep should succeed");
    });

    let backing = client
        .query_route(key)
        .expect("route should query")
        .expect("route should exist")
        .cold_backing
        .expect("route should have published backing");
    assert_eq!(
        backing.state,
        mooncake_store_core::ColdBackingState::Materialized
    );
    assert_eq!(
        backend
            .get_object(&backing)
            .expect("published payload should remain readable")
            .as_deref(),
        Some(payload.as_slice())
    );
    assert!(
        sweep_waited,
        "orphan sweep must wait for the in-flight route publication"
    );
    let stats = backend
        .maintenance_stats()
        .expect("maintenance stats should succeed");
    assert!(stats.extent_live_bytes >= payload.len() as u64);
    assert!(
        stats.extent_dead_bytes > 0,
        "orphan fillers should still be reclaimed"
    );
    assert!(
        root.join("segments")
            .join(format!("{:016x}.seg", 1))
            .exists(),
        "the segment containing the published payload must remain"
    );
}

#[test]
fn extent_store_orphan_sweep_keeps_replicated_payloads() {
    let _cold_guard = enable_cold_tier_for_test();
    let _grace_guard = disable_extent_orphan_sweep_grace_for_test();
    let primary_id = "extent-replica-sweep-a";
    let secondary_id = "extent-replica-sweep-b";
    let primary_root = cold_tier_test_root(primary_id);
    let secondary_root = cold_tier_test_root(secondary_id);
    let payload = vec![0x5au8; 16 * 1024];
    let primary_backend = Arc::new(
        ExtentStoreStorageBackend::new_with_segment_size_for_test(&primary_root, 64 * 1024)
            .expect("primary extent store should build"),
    );
    let secondary_backend = Arc::new(
        ExtentStoreStorageBackend::new_with_segment_size_for_test(&secondary_root, 64 * 1024)
            .expect("secondary extent store should build"),
    );
    let metadata: Arc<dyn mooncake_store_core::MetadataBackend> =
        Arc::new(InMemoryMetadataBackend::new());
    let client = StoreClientBuilder::new(metadata.clone(), "extent-replica-sweep")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new("extent-replica-sweep-segment")))
        .local_memory(storage_config_with_bytes(1024 * 1024))
        .cold_tier_rate_limits(
            ColdTierRateLimitConfig {
                pressure_offload_boost: 1,
                pressure_soft_threshold: usize::MAX - 1,
                pressure_hard_threshold: usize::MAX,
                offload_poll_interval_ms: 60_000,
                ..ColdTierRateLimitConfig::default()
            }
            .offload_runtime_max_in_flight(8)
            .offload_device_max_in_flight(1),
        )
        .cold_tier_targets([
            ColdTierTargetConfig::directory(primary_id, ColdTierKind::Ssd, primary_root.clone())
                .extent_store_engine(),
            ColdTierTargetConfig::directory(
                secondary_id,
                ColdTierKind::Ssd,
                secondary_root.clone(),
            )
            .extent_store_engine(),
        ])
        .cold_tier_backend_override(primary_id, primary_backend.clone())
        .cold_tier_backend_override(secondary_id, secondary_backend.clone())
        .build(test_future_expiry_ms())
        .expect("client should build");
    client
        .register_local_memory()
        .expect("memory should register");
    let key = "extent-replica-sweep";
    client.put(key, &payload).expect("put should publish");
    let route = client
        .query_route(key)
        .expect("route should query")
        .expect("route should exist");
    assert_eq!(
        route
            .cold_backing
            .as_ref()
            .expect("route should have pending backing")
            .state,
        mooncake_store_core::ColdBackingState::PendingOffload
    );
    client
        .storage_owner
        .pending_offloads
        .discard_for_debug_evict_all(&route.key);
    let mut replicated = route.clone();
    replicated.version = route.version.next();
    let replica_id = [primary_id, secondary_id]
        .into_iter()
        .find(|device_id| {
            *device_id
                != replicated
                    .cold_backing
                    .as_ref()
                    .expect("pending backing")
                    .cold_tier_id
                    .as_str()
        })
        .expect("replica device");
    {
        let backing = replicated.cold_backing.as_mut().expect("pending backing");
        backing
            .replicas
            .push(mooncake_store_core::ColdBackingReplica {
                owner: backing.owner.clone(),
                cold_tier_id: replica_id.to_string(),
                object_locator: backing.object_locator.clone(),
            });
    }
    assert!(
        mooncake_store_core::MetadataBackend::compare_and_swap_object_route(
            metadata.as_ref(),
            &route.key,
            Some(route.version),
            Some(&replicated),
        )
        .expect("replica route should publish")
        .applied
    );
    let materialized = cold_tier::materialize_pending_offload_routes_bounded(
        &client.storage_owner,
        std::slice::from_ref(&replicated),
    )
    .expect("replicated offload should materialize");
    assert_eq!(materialized, 1);
    let published = client
        .query_route(key)
        .expect("route should query")
        .expect("route should exist")
        .cold_backing
        .expect("route should have published backing");
    assert_eq!(
        published.state,
        mooncake_store_core::ColdBackingState::Materialized
    );
    assert_eq!(published.replicas.len(), 1);
    let replica = &published.replicas[0];
    assert_ne!(published.cold_tier_id, replica.cold_tier_id);
    let primary_store = if published.cold_tier_id == primary_id {
        primary_backend.clone()
    } else {
        secondary_backend.clone()
    };
    let replica_store = if replica.cold_tier_id == primary_id {
        primary_backend.clone()
    } else {
        secondary_backend.clone()
    };
    let replica_backing = mooncake_store_core::ColdBackingRoute {
        owner: replica.owner.clone(),
        cold_tier_id: replica.cold_tier_id.clone(),
        object_locator: replica.object_locator.clone(),
        length: published.length,
        checksum: published.checksum,
        state: published.state,
        replicas: Vec::new(),
    };
    assert_eq!(
        primary_store
            .get_object(&published)
            .expect("primary payload should be readable before sweep")
            .as_deref(),
        Some(payload.as_slice())
    );
    assert_eq!(
        replica_store
            .get_object(&replica_backing)
            .expect("replica payload should be readable before sweep")
            .as_deref(),
        Some(payload.as_slice())
    );
    let filler_payload = vec![0xeeu8; 16 * 1024];
    for (device_id, backend) in [
        (published.cold_tier_id.as_str(), &primary_store),
        (replica.cold_tier_id.as_str(), &replica_store),
    ] {
        for index in 0..64 {
            if backend
                .maintenance_stats()
                .expect("maintenance stats should succeed")
                .extent_segment_count
                >= 3
            {
                break;
            }
            let filler = mooncake_store_core::ColdBackingRoute {
                owner: client.runtime_id().clone(),
                cold_tier_id: device_id.to_string(),
                object_locator: format!("orphan-filler-{index}"),
                length: filler_payload.len() as u64,
                checksum: None,
                state: mooncake_store_core::ColdBackingState::Materialized,
                replicas: Vec::new(),
            };
            backend
                .put_object(&filler, &filler_payload)
                .expect("orphan filler write should succeed");
        }
        assert!(
            backend
                .maintenance_stats()
                .expect("maintenance stats should succeed")
                .extent_segment_count
                >= 3,
            "fillers should seal the segment containing the replicated payload"
        );
    }
    client
        .storage_owner
        .extent_orphan_sweep_at_ms
        .store(0, Ordering::Release);
    client
        .storage_owner
        .sweep_extent_store_orphans()
        .expect("orphan sweep should succeed");
    assert_eq!(
        primary_store
            .get_object(&published)
            .expect("primary payload should survive the sweep")
            .as_deref(),
        Some(payload.as_slice())
    );
    assert_eq!(
        replica_store
            .get_object(&replica_backing)
            .expect("replica payload should survive the sweep")
            .as_deref(),
        Some(payload.as_slice())
    );
    for backend in [&primary_store, &replica_store] {
        let stats = backend
            .maintenance_stats()
            .expect("maintenance stats should succeed");
        assert!(stats.extent_live_bytes >= payload.len() as u64);
        assert!(
            stats.extent_dead_bytes > 0,
            "an unreferenced extent payload should still be reclaimed"
        );
    }
}
