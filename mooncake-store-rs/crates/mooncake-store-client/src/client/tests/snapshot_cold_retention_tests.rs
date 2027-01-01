use super::*;

#[test]
fn file_backing_lru_preserves_snapshot_hardpin() {
    let _cold = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let root = cold_tier_test_root("snapshot-cold-lru");
    let mut client = StoreClientBuilder::new(metadata.clone(), "snapshot-cold-lru")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::MetadataOnly)
        .transport(Arc::new(TestTransport::new("snapshot-cold-lru")))
        .local_memory(storage_config_with_bytes(4096))
        .cold_tier_watermarks(
            ColdTierWatermarkConfig::default()
                .high_bytes(150)
                .low_bytes(110),
        )
        .cold_tier_target(ColdTierTargetConfig::directory(
            "snapshot-cold-lru",
            ColdTierKind::Ssd,
            root,
        ))
        .build(test_future_expiry_ms())
        .unwrap();
    client.register_local_memory().unwrap();
    // Drive the production maintenance passes deterministically without a worker race.
    client.cold_tier.shutdown();
    let policy =
        ReplicationPolicy::new().storage_policy(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: vec!["weights/cold-lru".into()],
            data_type: "weight".into(),
        });
    client
        .put_with_policy("snapshot", &[1; 100], &policy)
        .unwrap();
    client
        .storage_owner
        .materialize_pending_offloads_bounded(32)
        .unwrap();
    let snapshot = client.query_route("snapshot").unwrap().unwrap();
    let backing = snapshot.cold_backing.unwrap();
    assert_eq!(
        backing.state,
        mooncake_store_core::ColdBackingState::Materialized
    );
    let backend = client
        .storage_owner
        .cold_tier_devices
        .backend_for(&backing)
        .unwrap();
    assert_eq!(backend.get_object(&backing).unwrap().unwrap(), vec![1; 100]);
    client.put("ordinary", &[2; 100]).unwrap();
    client
        .storage_owner
        .materialize_pending_offloads_bounded(32)
        .unwrap();
    let ordinary = client.query_route("ordinary").unwrap().unwrap();
    let ordinary_backing = ordinary.cold_backing.unwrap();
    assert_eq!(
        backend.get_object(&ordinary_backing).unwrap().unwrap(),
        vec![2; 100]
    );
    let cleaned = client
        .storage_owner
        .free_cold_tier_until_low_watermark_bounded(1, 32)
        .unwrap();
    assert_eq!(cleaned.freed_backings, 1);
    client
        .storage_owner
        .garbage_collect_pending_delete_backings()
        .unwrap();
    let snapshot = client.query_route("snapshot").unwrap().unwrap();
    assert!(snapshot.is_hard_pinned());
    assert_eq!(snapshot.cold_backing.as_ref(), Some(&backing));
    assert_eq!(backend.get_object(&backing).unwrap().unwrap(), vec![1; 100]);
    assert!(backend.get_object(&ordinary_backing).unwrap().is_none());
    assert_eq!(client.get("snapshot").unwrap(), vec![1; 100]);
    assert_eq!(client.get("ordinary").unwrap(), vec![2; 100]);
    client.remove("snapshot", true).unwrap();
    client.remove("ordinary", true).unwrap();
}
