use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, CasResult,
    ClientRuntimeId, ClientStableId, NamespaceScope, ObjectKey, ObjectRoute, Result, ReuseIdentity,
    RouteCasRequest, RouteState, RouteVersion, StoreError,
};
use parking_lot::Mutex as ParkingMutex;

use crate::metrics::record_delete_marker_state;
use crate::shim::RouteAuthorityService;
use crate::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteOwnerPage, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
use mooncake_store_authority::ReadableOwners;
use mooncake_store_authority::{LocalRouteTable, RouteGaugeSnapshot};

#[cfg(test)]
mod readable_filter_tests;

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

pub(crate) fn authority_contains_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<bool>> {
    let mesh = route_mesh(namespace);
    let filter_disabled = mesh.readable_filter.lock().is_none();
    if filter_disabled {
        let slot = mesh
            .authorities
            .get(&authority.0)
            .ok_or_else(|| not_attached(authority))?;
        if slot.ref_count == 0 {
            return Err(not_attached(authority));
        }
        // Recheck membership under the table guard before taking the read-only path.
        if mesh.readable_filter.lock().is_none() && !slot.table.has_suspects(keys) {
            return Ok(slot.table.contains_many(keys));
        }
    }
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    // Sample membership after acquiring the table, not before waiting for it.
    let filter = mesh.readable_filter.lock().clone();
    match filter {
        None => {
            slot.table.clear_suspects(keys);
            Ok(slot.table.contains_many(keys))
        }
        Some(readable) => Ok(slot.table.contains_and_evict_unreadable(keys, &readable)),
    }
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
    slot.check_capacity(std::iter::once((key, expected, next)))?;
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
    slot.check_capacity(
        requests
            .iter()
            .map(|r| (&r.key, r.expected, r.next.as_ref())),
    )?;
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
    slot.check_capacity(std::iter::once((key, None, next)))?;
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
    slot.check_capacity(requests.iter().map(|r| (&r.key, None, r.next.as_ref())))?;
    slot.table.replace_many(requests);
    Ok(())
}

struct ClusterRouteMesh {
    authorities: DashMap<String, AuthoritySlot>,
    readable_filter: ParkingMutex<Option<Arc<ReadableOwners>>>,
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
    *mesh.readable_filter.lock() =
        filter.map(|runtimes| Arc::new(ReadableOwners::from_runtimes(runtimes)));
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
        Some(readable) => mooncake_store_authority::route_has_readable_replicas(route, &readable),
    }
}

#[derive(Default)]
struct AuthoritySlot {
    ref_count: usize,
    table: LocalRouteTable,
    max_route_entries: Option<usize>,
    service: Option<Arc<dyn RouteAuthorityService>>,
}

impl AuthoritySlot {
    // Check the entire batch under the same slot lock as the mutation. Do not
    // depend on deletes in this batch succeeding to make room for new keys.
    fn check_capacity<'a>(
        &self,
        requests: impl ExactSizeIterator<
            Item = (&'a ObjectKey, Option<RouteVersion>, Option<&'a ObjectRoute>),
        >,
    ) -> Result<()> {
        let Some(limit) = self.max_route_entries else {
            return Ok(());
        };
        let available = limit.saturating_sub(self.table.route_count());
        if requests.len() <= available {
            return Ok(());
        }
        let mut additions = HashSet::new();
        let mut saw_delete = false;
        for (key, expected, next) in requests {
            let Some(route) = next.filter(|route| route.state != RouteState::Tombstone) else {
                saw_delete = true;
                continue;
            };
            let presence = self.table.entry_presence(key);
            if presence.live_version.is_some() {
                continue;
            }
            // A preceding delete can change or evict a marker. Only use the
            // original marker to rule out an insert while it is still stable.
            if !saw_delete
                && (expected.is_some() && expected != presence.delete_version
                    || presence.delete_version.is_some_and(|v| route.version <= v))
            {
                continue;
            }
            if available == 0 || (additions.insert(key) && additions.len() > available) {
                return Err(StoreError::Backpressure(format!(
                    "route entry limit reached: {limit}"
                )));
            }
        }
        Ok(())
    }
}

pub(crate) fn register_local_authority(
    namespace: &str,
    authority: &ClientStableId,
    delete_marker_budget_bytes: usize,
    max_route_entries: Option<usize>,
) {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .entry(authority.0.clone())
        .or_insert_with(|| AuthoritySlot {
            table: LocalRouteTable::with_delete_marker_budget(delete_marker_budget_bytes),
            max_route_entries,
            ..AuthoritySlot::default()
        });
    slot.ref_count += 1;
    slot.table.record_delete_marker_state();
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
            storage_policy: None,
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
    fn route_entry_limit_rejects_growth_without_partial_writes() {
        let namespace = "route-entry-limit";
        let id = ClientStableId::new("limited");
        register_local_authority(namespace, &id, 1024, Some(1));
        let authority = crate::LocalRouteAuthority::new(namespace, id.clone());
        let first = route();
        let mut second = first.clone();
        second.key = ObjectKey::new("tenant-a::second");
        let batch = [first.clone(), second.clone()].map(|route| RouteCasRequest {
            key: route.key.clone(),
            expected: None,
            next: Some(route),
        });
        assert!(matches!(
            authority.compare_and_swap_routes(&batch),
            Err(StoreError::Backpressure(_))
        ));
        assert!(matches!(
            authority.replace_routes(&batch),
            Err(StoreError::Backpressure(_))
        ));
        assert!(authority.list_routes().unwrap().is_empty());
        let repeated = [batch[0].clone(), batch[0].clone()];
        let results = authority.compare_and_swap_routes(&repeated).unwrap();
        assert!(results[0].applied);
        assert!(!results[1].applied);
        let conflict = authority
            .compare_and_swap_route(&second.key, Some(RouteVersion(42)), Some(&second))
            .unwrap();
        assert!(!conflict.applied);
        assert!(matches!(
            authority.replace_route(&second.key, Some(&second)),
            Err(StoreError::Backpressure(_))
        ));
        assert!(matches!(
            authority.compare_and_swap_route(&second.key, None, Some(&second)),
            Err(StoreError::Backpressure(_))
        ));
        let mut updated = first.clone();
        updated.version = RouteVersion(2);
        authority.replace_route(&first.key, Some(&updated)).unwrap();
        assert_eq!(authority.get_route(&first.key).unwrap(), Some(updated));
        authority.replace_route(&first.key, None).unwrap();
        authority.replace_route(&second.key, Some(&second)).unwrap();
        authority.replace_route(&first.key, Some(&first)).unwrap();
        assert_eq!(authority.list_routes().unwrap(), vec![second]);
        unregister_local_authority(namespace, &id);
    }

    #[test]
    fn route_entry_limit_serializes_competing_writers() {
        let namespace = "route-entry-limit-concurrent";
        let id = ClientStableId::new("limited");
        register_local_authority(namespace, &id, 1024, Some(1));
        let authority = crate::LocalRouteAuthority::new(namespace, id.clone());
        let barrier = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let writers = ["a", "b"].map(|key| {
                let authority = &authority;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut next = route();
                    next.key = ObjectKey::new(key);
                    barrier.wait();
                    authority.compare_and_swap_route(&next.key, None, Some(&next))
                })
            });
            writers.map(|writer| writer.join().unwrap())
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert!(results
            .iter()
            .any(|r| matches!(r, Err(StoreError::Backpressure(_)))));
        assert_eq!(authority.list_routes().unwrap().len(), 1);
        unregister_local_authority(namespace, &id);
    }

    #[test]
    fn route_gauges_count_tables_once_and_follow_authority_lifetimes() {
        let namespaces = ["gauge-lifetime-a", "gauge-lifetime-b"];
        let first = ClientStableId::new("authority-a");
        let second = ClientStableId::new("authority-b");
        let mut route = route();
        route.key = ObjectKey::new("gauge-lifetime-tenant::shared-key");
        register_local_authority(namespaces[0], &first, 1024, None);
        register_local_authority(namespaces[0], &first, 1024, None);
        register_local_authority(namespaces[0], &second, 1024, None);
        register_local_authority(namespaces[1], &first, 1024, None);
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

        register_local_authority(namespaces[0], &first, 1024, None);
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
        register_local_authority(namespace, &authority, 1024, None);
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
