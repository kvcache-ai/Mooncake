use mooncake_store_core::{
    ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId,
    ColdBackingRoute, ColdBackingState, CompatibilityDescriptor, MetadataBackend, ObjectKey,
    ObjectRoute, ReplicaRoute, ReplicaTier, RouteState, RouteStore, RouteVersion,
};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;

fn lease(stable_id: impl Into<String>) -> ClientLease {
    ClientLease {
        runtime: ClientRuntimeId::new(stable_id.into(), ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: u64::MAX,
    }
}

fn cold_route(key: &str, device_id: &str) -> ObjectRoute {
    ObjectRoute {
        key: ObjectKey::new(key),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
            segment_name: mooncake_store_core::SegmentName::new("segment"),
            allocation_id: None,
            offset: Some(0),
            segment_offset: 0,
            length: 1,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: Some(ColdBackingRoute {
            owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
            cold_tier_id: device_id.to_string(),
            object_locator: format!("locator-{key}"),
            length: 1,
            checksum: None,
            state: ColdBackingState::Materialized,
            replicas: Vec::new(),
        }),
        nof_backing: None,
        storage_policy: None,
    }
}

#[test]
fn live_client_pages_walk_more_than_one_thousand_entries_without_duplicates() {
    let backend = InMemoryMetadataBackend::new();
    for index in 0..1_100 {
        backend
            .upsert_client_lease(&lease(format!("node-{index:04}")))
            .unwrap();
    }

    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let (page, next) = backend
            .list_live_clients_page(cursor.as_deref(), 127)
            .unwrap();
        seen.extend(page.into_iter().map(|entry| entry.runtime.stable_id.0));
        cursor = next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 1_100);
    let unique = seen.iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(unique.len(), seen.len());
    assert_eq!(seen.first().map(String::as_str), Some("node-0000"));
    assert_eq!(seen.last().map(String::as_str), Some("node-1099"));
}

#[test]
fn tenant_views_keep_discovery_pages_isolated() {
    let backend = InMemoryMetadataBackend::new_hard_isolated();
    let tenant_a = backend.for_tenant("tenant-a").unwrap();
    let tenant_b = backend.for_tenant("tenant-b").unwrap();
    tenant_a.upsert_client_lease(&lease("shared-name")).unwrap();
    tenant_b.upsert_client_lease(&lease("shared-name")).unwrap();

    let (page_a, next_a) = tenant_a.list_live_clients_page(None, 16).unwrap();
    let (page_b, next_b) = tenant_b.list_live_clients_page(None, 16).unwrap();
    assert_eq!(page_a.len(), 1);
    assert_eq!(page_b.len(), 1);
    assert!(next_a.is_none());
    assert!(next_b.is_none());
    assert_eq!(page_a[0].runtime.stable_id, page_b[0].runtime.stable_id);
    assert_ne!(tenant_a.route_namespace(), tenant_b.route_namespace());
}

#[test]
fn cold_device_index_pages_track_insert_update_and_delete() {
    let backend = InMemoryMetadataBackend::new();
    for index in 0..5 {
        let route = cold_route(&format!("object-{index}"), "device-a");
        backend
            .compare_exchange(&route.key, None, Some(&route))
            .unwrap();
    }
    let (first, cursor) = backend
        .list_object_routes_by_cold_backing_page("device-a", None, 2)
        .unwrap();
    assert_eq!(first.len(), 2);
    assert!(cursor.is_some());
    let (second, next) = backend
        .list_object_routes_by_cold_backing_page("device-a", cursor.as_deref(), 8)
        .unwrap();
    assert_eq!(second.len(), 3);
    assert!(next.is_none());

    let key = ObjectKey::new("object-0");
    let current = backend.get_object_route(&key).unwrap().unwrap();
    let mut moved = current.clone();
    moved.version = RouteVersion(2);
    moved.cold_backing.as_mut().unwrap().cold_tier_id = "device-b".into();
    backend
        .compare_exchange(&key, Some(current.version), Some(&moved))
        .unwrap();
    let (device_a, _) = backend
        .list_object_routes_by_cold_backing_page("device-a", None, 8)
        .unwrap();
    let (device_b, _) = backend
        .list_object_routes_by_cold_backing_page("device-b", None, 8)
        .unwrap();
    assert_eq!(device_a.len(), 4);
    assert_eq!(device_b.len(), 1);

    backend
        .compare_exchange(&key, Some(moved.version), None)
        .unwrap();
    let (device_b, _) = backend
        .list_object_routes_by_cold_backing_page("device-b", None, 8)
        .unwrap();
    assert!(device_b.is_empty());
}
