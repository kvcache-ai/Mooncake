use std::sync::Arc;

use mooncake_store_authority::{CasResult, RouteCas};
use mooncake_store_core::RouteStore;
use mooncake_store_core::{
    ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId,
    ColdBackingState, CompatibilityDescriptor, MetadataBackend, NofBackingRoute, ObjectKey,
    ObjectRoute, Result, RouteState, RouteVersion, StoreError,
};
use mooncake_store_route::{
    build_embedded_wrh_route_directory, LocalRouteAuthority, RouteControlRequest,
    RouteControlResponse, RouteControlTransport, RouteMembershipProvider, RouteRecoveryIndex,
};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;

struct NoopRouteControlTransport;

impl RouteControlTransport for NoopRouteControlTransport {
    fn send_route_control(
        &self,
        _lease: &ClientLease,
        _request: RouteControlRequest,
    ) -> Result<RouteControlResponse> {
        Err(StoreError::Unsupported(
            "route CAS contract test does not use remote authorities".to_string(),
        ))
    }
}

struct SingleLeaseMembership {
    lease: ClientLease,
}

impl RouteMembershipProvider for SingleLeaseMembership {
    fn live_clients(
        &self,
        _force_refresh: bool,
        _operation: &'static str,
    ) -> Result<Vec<ClientLease>> {
        Ok(vec![self.lease.clone()])
    }

    fn reconcile_suspects(&self, _leases: &[ClientLease]) {}

    fn is_suspect(&self, _runtime: &ClientRuntimeId) -> bool {
        false
    }

    fn mark_suspect(
        &self,
        _runtime: ClientRuntimeId,
        _quarantine_until: std::time::Instant,
        _observed: Option<&ClientLease>,
    ) {
    }

    fn clear_suspect(&self, _runtime: &ClientRuntimeId) {}
}

fn test_lease(id: &str) -> ClientLease {
    ClientLease {
        runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        expires_at_ms: u64::MAX,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        endpoints: ClientEndpointSet::default(),
    }
}

fn test_route(key: &ObjectKey, version: u64) -> ObjectRoute {
    ObjectRoute {
        key: key.clone(),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(version),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::mooncake_v1(),
        replicas: Vec::new(),
        cold_backing: None,
        nof_backing: None,
        storage_policy: None,
    }
}

fn nof_route(key: &ObjectKey, version: u64, target_id: &str) -> ObjectRoute {
    let mut route = test_route(key, version);
    route.nof_backing = Some(NofBackingRoute {
        target_id: target_id.to_string(),
        owner: test_lease("nof-owner").runtime,
        object_locator: format!("locator-{version}"),
        length: 16,
        checksum: Some(7),
        state: ColdBackingState::Materialized,
        replicas: Vec::new(),
    });
    route
}

fn exercise_cas(
    get: impl Fn(&ObjectKey) -> Result<Option<ObjectRoute>>,
    update: impl Fn(&ObjectKey, Option<RouteVersion>, Option<&ObjectRoute>) -> Result<CasResult>,
    expected_delete_version: Option<RouteVersion>,
) {
    let key = ObjectKey::new("authority-cas-contract");
    let route_v1 = test_route(&key, 1);
    let route_v2 = test_route(&key, 2);

    let created = update(&key, None, Some(&route_v1)).expect("initial route publish");
    assert!(created.applied);
    assert_eq!(get(&key).unwrap(), Some(route_v1.clone()));
    assert_eq!(created.current, Some(route_v1.clone()));

    let conflict = update(&key, None, Some(&route_v2)).expect("conflicting route publish");
    assert!(!conflict.applied);
    assert_eq!(conflict.current, Some(route_v1.clone()));

    let updated =
        update(&key, Some(route_v1.version), Some(&route_v2)).expect("route version update");
    assert!(updated.applied);
    assert_eq!(updated.current, Some(route_v2.clone()));

    let deleted = update(&key, Some(route_v2.version), None).expect("route delete");
    assert!(deleted.applied);
    assert!(get(&key).unwrap().is_none());
    assert_eq!(deleted.current, None);
    assert_eq!(deleted.delete_version, expected_delete_version);
}

#[test]
fn metadata_directory_has_conditional_updates_without_delete_markers() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let directory =
        mooncake_store_route::build_metadata_route_directory(metadata.clone(), metadata);
    let observer = test_lease("central");
    exercise_cas(
        |key| directory.get_object_route(&observer, key),
        |key, expected, next| {
            directory.compare_and_swap_object_route(&observer, key, expected, next)
        },
        None,
    );
}

#[test]
fn local_route_authority_implements_the_authority_cas_contract() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let lease = test_lease("authority-cas-local");
    let membership = Arc::new(SingleLeaseMembership {
        lease: lease.clone(),
    });
    let _directory = build_embedded_wrh_route_directory(
        1,
        <dyn mooncake_store_authority::RouteTable>::DEFAULT_DELETE_MARKER_BUDGET_BYTES,
        metadata.clone(),
        None,
        &lease,
        Arc::new(NoopRouteControlTransport),
        membership,
    );
    let authority =
        LocalRouteAuthority::new(metadata.route_namespace(), lease.runtime.stable_id.clone());
    exercise_cas(
        |key| authority.get_route(key),
        |key, expected, next| authority.compare_and_swap_object_route(key, expected, next),
        Some(RouteVersion(2)),
    );
}

#[test]
fn tenant_route_writes_are_visible_only_in_the_matching_route_view() {
    let root = InMemoryMetadataBackend::new_hard_isolated();
    let writer = root.for_route_tenant("tenant-a").unwrap();
    let reader = root.for_route_tenant("tenant-a").unwrap();
    let other = root.for_route_tenant("tenant-b").unwrap();
    let key = ObjectKey::new("shared-key");
    let route = test_route(&key, 1);
    assert!(
        writer
            .compare_exchange(&key, None, Some(&route))
            .unwrap()
            .applied
    );
    assert_eq!(reader.get_object_route(&key).unwrap(), Some(route));
    assert!(other.get_object_route(&key).unwrap().is_none());
    assert!(writer.for_route_tenant("tenant-b").is_none());
}

#[test]
fn recovery_hint_is_a_copy_and_does_not_mutate_the_route_store() {
    let store: Arc<dyn RouteStore> = Arc::new(InMemoryMetadataBackend::new());
    let index = RouteRecoveryIndex::new(store.clone());
    let key = ObjectKey::new("recovery-hint");
    let mut persisted = test_route(&key, 7);
    persisted.replicas.push(mooncake_store_core::ReplicaRoute {
        owner: test_lease("old-owner").runtime,
        segment_name: mooncake_store_core::SegmentName::new("segment"),
        allocation_id: Some(1),
        offset: Some(0),
        segment_offset: 0,
        length: 16,
        checksum: Some(7),
        tier: mooncake_store_core::ReplicaTier::Dram,
        priority: 0,
    });
    store
        .compare_exchange(&key, None, Some(&persisted))
        .unwrap();

    let hint = index.recovery_hint(&key).unwrap().unwrap();
    assert_eq!(hint.version, RouteVersion(8));
    assert!(hint.replicas.is_empty());
    assert_eq!(store.get_object_route(&key).unwrap(), Some(persisted));
}

#[test]
fn stale_nof_index_cannot_replace_or_remove_a_newer_route() {
    let store: Arc<dyn RouteStore> = Arc::new(InMemoryMetadataBackend::new());
    let index = RouteRecoveryIndex::new(store.clone());
    let key = ObjectKey::new("nof-index");
    let old = nof_route(&key, 3, "target-a");
    let current = nof_route(&key, 4, "target-b");
    store.compare_exchange(&key, None, Some(&current)).unwrap();

    index.mirror_nof(&old).unwrap();
    index.verify_nof_target_removed(&key, "target-a").unwrap();
    assert!(matches!(
        index.verify_nof_target_removed(&key, "target-b"),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        index.list_nof_routes("target-b").unwrap(),
        vec![current.clone()]
    );
    assert!(index.list_nof_routes("target-a").unwrap().is_empty());

    let error = index.remove_stale_nof(&old).unwrap_err();
    assert!(matches!(error, StoreError::Conflict(_)));
    assert_eq!(store.get_object_route(&key).unwrap(), Some(current));
}
