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
