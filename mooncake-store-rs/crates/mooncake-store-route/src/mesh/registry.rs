use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, CasResult,
    ClientRuntimeId, ClientStableId, ColdBackingState, NamespaceScope, ObjectKey, ObjectRoute,
    Result, ReuseIdentity, RouteCasRequest, RouteVersion, StoreError,
};
use parking_lot::Mutex as ParkingMutex;

use crate::metrics::record_delete_marker_state;
use crate::shim::RouteAuthorityService;
use crate::table::{LocalRouteTable, RouteGaugeSnapshot};
use crate::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteOwnerPage, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};

pub(crate) fn bind_local_authority_service(
    namespace: &str,
    authority: &ClientStableId,
    service: Arc<dyn RouteAuthorityService>,
) {
    let mesh = route_mesh(namespace);
    let mut slot = mesh.authorities.get_mut(&authority.0);
    if let Some(ref mut entry) = slot {
        entry.service = Some(service);
    }
}

pub(crate) fn authority_get(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> Result<Option<ObjectRoute>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.get(key))
}

pub(crate) fn authority_get_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<Option<ObjectRoute>>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.get_many(keys))
}

pub(crate) fn authority_get_record(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> Result<RouteAuthorityRecord> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.get_record(key))
}

pub(crate) fn authority_get_records(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<RouteAuthorityRecord>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.get_records(keys))
}

pub(crate) fn authority_get_presence_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<RouteAuthorityPresence>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.get_presence_many(keys))
}

pub(crate) fn authority_get_filtered_presence_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<RouteAuthorityPresence>> {
    let mesh = route_mesh(namespace);
    let filter = mesh.readable_filter.lock().clone();
    match filter {
        None => with_attached_authority(&mesh, authority, |table| table.get_presence_many(keys)),
        Some(readable) => with_readable_authority(&mesh, authority, keys, &readable, |table, _| {
            table.get_presence_many(keys)
        }),
    }
}

pub(crate) fn authority_contains_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<bool>> {
    let mesh = route_mesh(namespace);
    let filter = mesh.readable_filter.lock().clone();
    match filter {
        None => with_attached_authority(&mesh, authority, |table| table.contains_many(keys)),
        Some(readable) => {
            with_readable_authority(&mesh, authority, keys, &readable, |_, results| results)
        }
    }
}

fn with_attached_authority<T>(
    mesh: &ClusterRouteMesh,
    authority: &ClientStableId,
    read: impl FnOnce(&LocalRouteTable) -> T,
) -> Result<T> {
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(read(&slot.table))
}

fn with_readable_authority<T>(
    mesh: &ClusterRouteMesh,
    authority: &ClientStableId,
    keys: &[ObjectKey],
    readable: &BTreeSet<ClientRuntimeId>,
    read: impl FnOnce(&LocalRouteTable, Vec<bool>) -> T,
) -> Result<T> {
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    let results = slot.table.contains_readable_many(keys, readable);
    if results.iter().any(|result| !result) {
        let evict_keys = keys
            .iter()
            .zip(&results)
            .filter(|(_, result)| !**result)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        slot.table.evict_unreadable_routes(&evict_keys, readable);
    }
    Ok(read(&slot.table, results))
}

pub(crate) fn authority_get_delete_marker(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> Option<RouteVersion> {
    let mesh = route_mesh(namespace);
    mesh.authorities
        .get(&authority.0)
        .and_then(|slot| slot.table.delete_marker(key))
}

pub(crate) fn authority_get_delete_markers(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Vec<Option<RouteVersion>> {
    let mesh = route_mesh(namespace);
    mesh.authorities
        .get(&authority.0)
        .map(|slot| slot.table.delete_markers(keys))
        .unwrap_or_else(|| vec![None; keys.len()])
}

pub(crate) fn authority_list_routes_by_replica_owner(
    namespace: &str,
    authority: &ClientStableId,
    owner: &ClientRuntimeId,
) -> Result<Vec<ObjectRoute>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    let page = slot
        .table
        .list_by_replica_owner_page(owner, None, DEFAULT_ROUTE_OWNER_PAGE_SIZE);
    if page.next_cursor.is_some() {
        return Err(StoreError::Unsupported(
            "complete owner-route listing exceeds the bounded compatibility page".to_string(),
        ));
    }
    Ok(page.routes)
}

pub(crate) fn authority_get_allocation_route_references(
    namespace: &str,
    authority: &ClientStableId,
    identities: &[AllocationRouteIdentity],
) -> Result<Vec<AllocationRouteReferenceState>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    slot.table.allocation_route_references(identities)
}

pub(crate) fn authority_get_allocation_route_reference_keys(
    namespace: &str,
    authority: &ClientStableId,
    identities: &[AllocationRouteIdentity],
) -> Result<Vec<AllocationRouteReference>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    slot.table.allocation_route_reference_keys(identities)
}

pub(crate) fn authority_list_routes_by_replica_owner_page(
    namespace: &str,
    authority: &ClientStableId,
    owner: &ClientRuntimeId,
    cursor: Option<&str>,
    snapshot_epoch: Option<u64>,
    limit: usize,
) -> Result<RouteOwnerPage> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    slot.table
        .list_by_replica_owner_page_at_epoch(owner, cursor, limit, snapshot_epoch)
}

pub(crate) fn authority_list_routes(
    namespace: &str,
    authority: &ClientStableId,
) -> Result<Vec<ObjectRoute>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.list_routes())
}

pub(crate) fn authority_list_routes_in_scope(
    namespace: &str,
    authority: &ClientStableId,
    scope: &NamespaceScope,
) -> Result<Vec<ObjectRoute>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.list_in_scope(scope))
}

pub(crate) fn authority_list_reuse_candidates(
    namespace: &str,
    authority: &ClientStableId,
    reuse: &ReuseIdentity,
) -> Result<Vec<ObjectRoute>> {
    let mesh = route_mesh(namespace);
    let slot = mesh
        .authorities
        .get(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.list_reuse_candidates(reuse))
}

pub(crate) fn authority_compare_and_swap(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
    expected: Option<RouteVersion>,
    next: Option<&ObjectRoute>,
) -> Result<CasResult> {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.compare_and_swap(key, expected, next))
}

pub(crate) fn authority_compare_and_swap_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<Vec<CasResult>> {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    Ok(slot.table.compare_and_swap_many(requests))
}

pub(crate) fn authority_replace(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
    next: Option<&ObjectRoute>,
) -> Result<()> {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    slot.table.replace(key, next);
    Ok(())
}

pub(crate) fn authority_replace_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<()> {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    slot.table.replace_many(requests);
    Ok(())
}

struct ClusterRouteMesh {
    authorities: DashMap<String, AuthoritySlot>,
    readable_filter: ParkingMutex<Option<Arc<BTreeSet<ClientRuntimeId>>>>,
}

impl ClusterRouteMesh {
    fn new() -> Self {
        Self {
            authorities: DashMap::new(),
            readable_filter: ParkingMutex::new(None),
        }
    }
}

pub fn update_readable_filter(namespace: &str, filter: Option<BTreeSet<ClientRuntimeId>>) {
    let mesh = route_mesh(namespace);
    *mesh.readable_filter.lock() = filter.map(Arc::new);
}

pub fn is_readable_filter_active(namespace: &str) -> bool {
    let mesh = route_mesh(namespace);
    let active = mesh.readable_filter.lock().is_some();
    active
}

pub fn route_has_readable_replicas(namespace: &str, route: &ObjectRoute) -> bool {
    let mesh = route_mesh(namespace);
    let filter = mesh.readable_filter.lock().clone();
    match filter {
        None => true,
        Some(readable) => {
            route.replicas.iter().any(|r| readable.contains(&r.owner))
                || route
                    .cold_backing
                    .as_ref()
                    .is_some_and(|cb| cb.state == ColdBackingState::Materialized)
        }
    }
}

#[derive(Default)]
struct AuthoritySlot {
    ref_count: usize,
    table: LocalRouteTable,
    service: Option<Arc<dyn RouteAuthorityService>>,
}

pub(crate) fn register_local_authority(
    namespace: &str,
    authority: &ClientStableId,
    delete_marker_budget_bytes: usize,
) {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .entry(authority.0.clone())
        .or_insert_with(|| AuthoritySlot {
            table: LocalRouteTable::with_delete_marker_budget(delete_marker_budget_bytes),
            ..AuthoritySlot::default()
        });
    slot.ref_count += 1;
    let snapshot = slot.table.delete_marker_snapshot();
    record_delete_marker_state(
        snapshot.entries as u64,
        snapshot.accounted_bytes as u64,
        snapshot.budget_bytes as u64,
    );
}

pub(crate) fn unregister_local_authority(namespace: &str, authority: &ClientStableId) {
    let mesh = route_mesh(namespace);
    match mesh.authorities.entry(authority.0.clone()) {
        dashmap::mapref::entry::Entry::Occupied(mut occ) => {
            let slot = occ.get_mut();
            if slot.ref_count > 1 {
                slot.ref_count -= 1;
            } else {
                occ.remove();
                record_delete_marker_state(0, 0, 0);
            }
        }
        dashmap::mapref::entry::Entry::Vacant(_) => {}
    };
}

pub(crate) fn authority_is_local(namespace: &str, authority: &ClientStableId) -> bool {
    let mesh = route_mesh(namespace);
    mesh.authorities
        .get(&authority.0)
        .is_some_and(|slot| slot.ref_count > 0)
}

pub(crate) fn local_authority_service(
    namespace: &str,
    authority: &ClientStableId,
) -> Option<Arc<dyn RouteAuthorityService>> {
    let mesh = route_mesh(namespace);
    mesh.authorities
        .get(&authority.0)
        .and_then(|slot| slot.service.clone())
}

fn route_meshes() -> &'static DashMap<String, Arc<ClusterRouteMesh>> {
    static ROUTE_MESHES: OnceLock<DashMap<String, Arc<ClusterRouteMesh>>> = OnceLock::new();
    ROUTE_MESHES.get_or_init(DashMap::new)
}

fn route_mesh(namespace: &str) -> Arc<ClusterRouteMesh> {
    route_meshes()
        .entry(namespace.to_string())
        .or_insert_with(|| Arc::new(ClusterRouteMesh::new()))
        .value()
        .clone()
}

/// Collects local authority entry counts without walking or cloning object routes.
///
/// Shared registrations count once; distinct tables count independently. Each
/// table is read consistently, but the process-wide snapshot is not atomic.
///
/// Callers must not hold a metrics sink lock: route mutations may invoke that
/// sink while holding an authority write lock.
pub fn snapshot_route_gauges() -> RouteGaugeSnapshot {
    // Release the namespace registry before acquiring any authority locks.
    let meshes: Vec<_> = route_meshes()
        .iter()
        .map(|entry| entry.value().clone())
        .collect();
    let mut snapshot = RouteGaugeSnapshot::default();
    for mesh in meshes {
        collect_mesh_gauges(&mesh, &mut snapshot);
    }
    snapshot
}

fn collect_mesh_gauges(mesh: &ClusterRouteMesh, snapshot: &mut RouteGaugeSnapshot) {
    for slot in &mesh.authorities {
        snapshot.merge(slot.table.gauge_snapshot());
    }
}

fn not_attached(authority: &ClientStableId) -> StoreError {
    StoreError::NotFound(format!(
        "route authority {} is not attached locally",
        authority
    ))
}

#[cfg(test)]
mod gauge_tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, CompatibilityDescriptor, ReplicaRoute, ReplicaTier, RouteState, SegmentName,
    };

    fn route() -> ObjectRoute {
        ObjectRoute {
            key: ObjectKey::new("tenant-a::shared-key"),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("gauge-owner", ClientEpoch(1)),
                segment_name: SegmentName::new("segment"),
                allocation_id: Some(1),
                offset: Some(0),
                segment_offset: 0,
                length: 1,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    fn snapshot_namespaces(namespaces: &[&str]) -> RouteGaugeSnapshot {
        let mut snapshot = RouteGaugeSnapshot::default();
        for namespace in namespaces {
            collect_mesh_gauges(&route_mesh(namespace), &mut snapshot);
        }
        snapshot
    }

    #[test]
    fn route_gauges_count_tables_once_and_follow_authority_lifetimes() {
        let namespaces = ["gauge-lifetime-a", "gauge-lifetime-b"];
        let first = ClientStableId::new("authority-a");
        let second = ClientStableId::new("authority-b");
        let mut route = route();
        route.key = ObjectKey::new("gauge-lifetime-tenant::shared-key");
        register_local_authority(namespaces[0], &first, 1024);
        register_local_authority(namespaces[0], &first, 1024);
        register_local_authority(namespaces[0], &second, 1024);
        register_local_authority(namespaces[1], &first, 1024);
        for (namespace, authority) in [
            (namespaces[0], &first),
            (namespaces[0], &second),
            (namespaces[1], &first),
        ] {
            authority_replace(namespace, authority, &route.key, Some(&route)).unwrap();
        }

        let snapshot = snapshot_namespaces(&namespaces);
        assert_eq!(snapshot.objects_by_tenant["gauge-lifetime-tenant"], 3);
        assert_eq!(
            snapshot.replicas_by_runtime[&route.replicas[0].owner]["dram"],
            3
        );
        assert_eq!(
            snapshot_route_gauges().objects_by_tenant["gauge-lifetime-tenant"],
            3
        );
        unregister_local_authority(namespaces[0], &first);
        assert_eq!(snapshot_namespaces(&namespaces), snapshot);

        // Removing one table's key must not erase another table's contribution.
        authority_replace(namespaces[0], &second, &route.key, None).unwrap();
        assert_eq!(
            snapshot_namespaces(&namespaces).objects_by_tenant["gauge-lifetime-tenant"],
            2
        );
        unregister_local_authority(namespaces[0], &second);
        unregister_local_authority(namespaces[0], &first);
        assert_eq!(
            snapshot_namespaces(&namespaces).objects_by_tenant["gauge-lifetime-tenant"],
            1
        );
        unregister_local_authority(namespaces[1], &first);
        assert_eq!(
            snapshot_namespaces(&namespaces),
            RouteGaugeSnapshot::default()
        );
        assert!(!snapshot_route_gauges()
            .objects_by_tenant
            .contains_key("gauge-lifetime-tenant"));

        register_local_authority(namespaces[0], &first, 1024);
        assert_eq!(
            snapshot_namespaces(&namespaces),
            RouteGaugeSnapshot::default()
        );
        unregister_local_authority(namespaces[0], &first);
    }

    #[test]
    fn route_gauge_snapshot_is_consistent_during_table_mutations() {
        let namespace = "gauge-concurrent-snapshot";
        let authority = ClientStableId::new("authority");
        register_local_authority(namespace, &authority, 1024);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut route = route();
                barrier.wait();
                for index in 0..128 {
                    route.version = RouteVersion(2 * index + 1);
                    authority_replace(namespace, &authority, &route.key, Some(&route)).unwrap();
                    authority_replace(namespace, &authority, &route.key, None).unwrap();
                }
            });
            barrier.wait();
            for _ in 0..128 {
                let snapshot = snapshot_namespaces(&[namespace]);
                let objects: u64 = snapshot.objects_by_tenant.values().sum();
                let replicas: u64 = snapshot
                    .replicas_by_runtime
                    .values()
                    .flat_map(|tiers| tiers.values())
                    .sum();
                assert!(objects <= 1);
                assert_eq!(objects, replicas);
            }
        });
        assert_eq!(
            snapshot_namespaces(&[namespace]),
            RouteGaugeSnapshot::default()
        );
        unregister_local_authority(namespace, &authority);
    }
}
