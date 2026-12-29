mod cold_tier;
mod etcd_backend;
mod in_memory;
mod keyspace;
mod redis_backend;
mod segment_state;
mod store_backend;

pub use etcd_backend::{EtcdMetadataBackend, EtcdMetadataConfig};
pub use in_memory::InMemoryMetadataBackend;
pub use keyspace::{parse_route_policy_domain, MetadataKeyspace};
pub use redis_backend::{
    is_legacy_redis_auth_arity_error, resolve_redis_auth, ClientLeaseLiveness,
    RedisMetadataBackend, RedisMetadataCleanupReport, RedisMetadataConfig, ResolvedRedisAuth,
};
pub use store_backend::{build_store_backends, build_store_metadata_backend, StoreBackends};

#[cfg(test)]
fn verify_drain_pages(
    backend: &(impl mooncake_store_core::MetadataBackend + mooncake_store_core::RouteStore),
    mut lease: mooncake_store_core::ClientLease,
    mut route: mooncake_store_core::ObjectRoute,
) {
    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, ColdBackingRoute, ColdBackingState, ColdTierDeviceRecord,
        ColdTierDeviceState, ColdTierTargetSpec, ObjectKey,
    };
    use std::collections::BTreeSet;
    let device = ColdTierDeviceRecord {
        device_id: "drain-index".into(),
        stable_id: "storage".into(),
        epoch: Some(1),
        cold_tier_id: "drain-index".into(),
        kind: "ssd".into(),
        target: ColdTierTargetSpec::Directory {
            path: "/test".into(),
        },
        root_dir: None,
        state: ColdTierDeviceState::Healthy,
        capacity_bytes: None,
        used_bytes: 0,
        reserved_bytes: 0,
        failure_count: 0,
        last_error: None,
        tags: Vec::new(),
        updated_at_ms: 1,
    };
    backend.put_cold_tier_device_if_absent(&device).unwrap();
    let mut expected = BTreeSet::new();
    for index in 0..19 {
        lease.runtime = ClientRuntimeId::new(format!("owner-{index}"), ClientEpoch(1));
        backend.upsert_client_lease(&lease).unwrap();
        route.key = ObjectKey::new(format!("scope/object%{index}"));
        route.cold_backing = Some(ColdBackingRoute {
            owner: lease.runtime.clone(),
            cold_tier_id: device.device_id.clone(),
            object_locator: route.key.0.clone(),
            length: 1,
            checksum: None,
            state: ColdBackingState::Materialized,
            replicas: vec![],
        });
        assert!(
            backend
                .compare_exchange(&route.key, None, Some(&route))
                .unwrap()
                .applied
        );
        expected.insert(route.key.clone());
    }
    let mut clients = BTreeSet::new();
    let mut position = None;
    for _ in 0..64 {
        let (items, next) = backend
            .list_live_clients_page(position.as_deref(), 3)
            .unwrap();
        assert!(items.len() <= 3);
        clients.extend(items.into_iter().map(|item| item.runtime));
        position = next;
        if position.is_none() {
            break;
        }
    }
    assert_eq!(clients.len(), 19);
    let mut keys = BTreeSet::new();
    let mut position = None;
    for _ in 0..64 {
        let (items, next) = backend
            .list_object_routes_by_cold_backing_page("drain-index", position.as_deref(), 3)
            .unwrap();
        assert!(items.len() <= 3);
        keys.extend(items.into_iter().map(|item| item.key));
        position = next;
        if position.is_none() {
            break;
        }
    }
    assert!(position.is_none());
    assert_eq!(keys, expected);
    for key in keys {
        assert!(
            backend
                .compare_exchange(&key, Some(route.version), None)
                .unwrap()
                .applied
        );
    }
    assert_eq!(
        backend
            .list_object_routes_by_cold_backing_page("drain-index", None, 3)
            .unwrap(),
        (vec![], None)
    );
}
