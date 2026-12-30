use std::sync::{Arc, OnceLock};

use dashmap::{try_result::TryResult, DashMap};
use mooncake_store_authority::{CasResult, RouteCasRequest};
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState,
    ClientRuntimeId, ClientStableId, NamespaceScope, ObjectKey, ObjectRoute, Result, ReuseIdentity,
    RouteVersion, StoreError,
};

use crate::metrics::record_delete_marker_state;
use crate::shim::RouteAuthorityService;
use crate::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteOwnerPage, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
use mooncake_store_authority::{RouteGaugeSnapshot, RouteTable};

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
    let filter_disabled = !crate::is_readable_filter_active(namespace);
    if filter_disabled {
        let slot = mesh
            .authorities
            .get(&authority.0)
            .ok_or_else(|| not_attached(authority))?;
        if slot.ref_count == 0 {
            return Err(not_attached(authority));
        }
        // Recheck membership under the table guard before taking the read-only path.
        if !crate::is_readable_filter_active(namespace) && !slot.table.has_suspects(keys) {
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
    let filter = crate::readability::readable_filter(namespace);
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

pub(crate) fn authority_list_routes_by_cold_backing_page(
    namespace: &str,
    authority: &ClientStableId,
    cold_tier_id: &str,
    cursor: Option<&str>,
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
        .list_by_cold_backing_page(cold_tier_id, cursor, limit)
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
    update_authority(namespace, authority, |table| {
        table.compare_and_swap(key, expected, next)
    })
}

pub(crate) fn authority_compare_and_swap_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<Vec<CasResult>> {
    update_authority(namespace, authority, |table| {
        table.compare_and_swap_many(requests)
    })
}

pub(crate) fn authority_replace(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
    next: Option<&ObjectRoute>,
) -> Result<()> {
    update_authority(namespace, authority, |table| table.replace(key, next))
}

pub(crate) fn authority_replace_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<()> {
    update_authority(namespace, authority, |table| table.replace_many(requests))
}

fn update_authority<T>(
    namespace: &str,
    authority: &ClientStableId,
    update: impl FnOnce(&mut dyn RouteTable) -> T,
) -> Result<T> {
    let mesh = route_mesh(namespace);
    let mut slot = mesh
        .authorities
        .get_mut(&authority.0)
        .ok_or_else(|| not_attached(authority))?;
    if slot.ref_count == 0 {
        return Err(not_attached(authority));
    }
    let result = update(slot.table.as_mut());
    if let Some(growth) = slot.table.take_index_growth() {
        #[cfg(test)]
        let mut after_visit = slot.after_growth_visit.take();
        drop(slot);
        let id = authority.0.clone();
        let mut slice = std::time::Instant::now();
        let mut small_steps = 0;
        let started = growth.spawn(move |mut step| {
            // An uncontended try-lock can repeatedly beat a waking writer.
            // Periodically leave the guard free even on successful visits.
            // Avoid paying a timer delay on every step under continuous reads.
            if slice.elapsed() >= std::time::Duration::from_micros(500) {
                std::thread::sleep(std::time::Duration::from_micros(1));
                slice = std::time::Instant::now();
            }
            let slot = match mesh.authorities.try_get_mut(&id) {
                TryResult::Present(slot) => Some(slot),
                TryResult::Absent => None,
                TryResult::Locked => {
                    // Wait without spinning. Like foreground writers, growth
                    // can be delayed while readers keep the shard shared.
                    small_steps = 4;
                    std::thread::yield_now();
                    mesh.authorities.get_mut(&id)
                }
            };
            if small_steps > 0 {
                small_steps -= 1;
                step.contended();
            }
            if let Some(mut slot) = slot {
                if slot.ref_count > 0 {
                    slot.table.apply_index_growth(step);
                }
            }
            #[cfg(test)]
            if let Some(hook) = &mut after_visit {
                hook();
            }
        });
        if let Err(error) = started {
            // Dropping the unstarted work releases its reservations. The
            // foreground mutation has already committed and must not retry.
            tracing::warn!(%error, authority = %authority.0, "could not start route index growth");
        }
    }
    Ok(result)
}

struct ClusterRouteMesh {
    authorities: DashMap<String, AuthoritySlot>,
}

impl ClusterRouteMesh {
    fn new() -> Self {
        Self {
            authorities: DashMap::new(),
        }
    }
}

struct AuthoritySlot {
    #[cfg(test)]
    after_growth_visit: Option<Box<dyn FnMut() + Send + Sync>>,
    ref_count: usize,
    table: Box<dyn RouteTable>,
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
            #[cfg(test)]
            after_growth_visit: None,
            ref_count: 0,
            table: <dyn RouteTable>::new(delete_marker_budget_bytes),
            service: None,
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
    fn readers_observe_routes_during_growth_and_worker_drains_after_release() {
        use std::sync::mpsc::{channel, RecvTimeoutError};
        use std::time::Duration;

        let ns = "growth-under-reads";
        let id = ClientStableId::new("busy");
        register_local_authority(ns, &id, 1024);
        let mesh = route_mesh(ns);
        let (tx, rx) = channel();
        let (resume, paused) = channel();
        let paused = parking_lot::Mutex::new(paused);
        let mut visits = 0;
        let timeout = Duration::from_secs(10);
        mesh.authorities.get_mut(&id.0).unwrap().after_growth_visit = Some(Box::new(move || {
            visits += 1;
            // Pause after publication, while the source and destination coexist.
            if visits == 2 {
                tx.send(()).unwrap();
                paused.lock().recv_timeout(timeout).unwrap();
            }
        }));
        let batch: Vec<_> = (0..10_240)
            .map(|i| {
                let mut next = route();
                next.key = ObjectKey::new(format!("busy::key-{i}"));
                RouteCasRequest {
                    key: next.key.clone(),
                    expected: None,
                    next: Some(next),
                }
            })
            .collect();
        authority_replace_many(ns, &id, &batch).unwrap();
        rx.recv_timeout(timeout).unwrap();
        let reader = mesh.authorities.get(&id.0).unwrap();
        resume.send(()).unwrap();
        // The worker needs exclusive shard access for the next step.
        // A reader can still see every key across both maps in this visit.
        for request in &batch {
            assert_eq!(reader.table.get(&request.key), request.next);
        }
        drop(reader);
        assert_eq!(
            rx.recv_timeout(timeout),
            Err(RecvTimeoutError::Disconnected)
        );
        assert_eq!(authority_list_routes(ns, &id).unwrap().len(), batch.len());
        unregister_local_authority(ns, &id);
    }

    #[test]
    fn background_growth_yields_and_stops_at_authority_replacement() {
        use std::sync::mpsc::{channel, RecvTimeoutError};
        use std::time::Duration;
        let ns = "growth-lifetime";
        let id = ClientStableId::new("growth-owner");
        register_local_authority(ns, &id, 1024);
        let mesh = route_mesh(ns);
        let (paused, wait) = channel();
        let (resume, release) = channel();
        let release = parking_lot::Mutex::new(release);
        let timeout = Duration::from_secs(10);
        let mut visits = 0;
        mesh.authorities.get_mut(&id.0).unwrap().after_growth_visit = Some(Box::new(move || {
            visits += 1;
            // Preflight and publish the first index, then preflight the second.
            if visits == 3 {
                paused.send(()).unwrap();
                release.lock().recv_timeout(timeout).unwrap();
            }
        }));
        let batch: Vec<_> = (0..12_000)
            .map(|i| {
                let mut next = route();
                next.key = ObjectKey::new(format!("growth::key-{i}"));
                RouteCasRequest {
                    key: next.key.clone(),
                    expected: None,
                    next: Some(next),
                }
            })
            .collect();
        authority_replace_many(ns, &id, &batch).unwrap();
        wait.recv_timeout(timeout).unwrap();
        assert!(mesh.authorities.try_get_mut(&id.0).is_present());
        // The worker is between guarded visits. Contending CAS operations
        // must still observe one authority, even if the key has not moved.
        let mut next = batch[1].next.clone().unwrap();
        next.version = RouteVersion(2);
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            let mut callers = Vec::new();
            for _ in 0..8 {
                callers.push(scope.spawn(|| {
                    start.wait();
                    authority_compare_and_swap(
                        ns,
                        &id,
                        &next.key,
                        Some(RouteVersion(1)),
                        Some(&next),
                    )
                    .unwrap()
                }));
            }
            let mut applied = 0;
            for caller in callers {
                let result = caller.join().unwrap();
                applied += usize::from(result.applied);
                assert_eq!(result.current.as_ref(), Some(&next));
            }
            assert_eq!(applied, 1);
        });
        assert_eq!(
            authority_get(ns, &id, &next.key).unwrap().as_ref(),
            Some(&next)
        );

        let key = &batch[0].key;
        assert_eq!(authority_get(ns, &id, key).unwrap(), batch[0].next);
        authority_replace(ns, &id, key, None).unwrap();
        assert!(authority_get(ns, &id, key).unwrap().is_none());
        unregister_local_authority(ns, &id);
        register_local_authority(ns, &id, 1024);
        let fresh = route();
        authority_replace(ns, &id, &fresh.key, Some(&fresh)).unwrap();
        resume.send(()).unwrap();
        // The hook's sender lives until this worker exits.
        assert_eq!(
            wait.recv_timeout(timeout),
            Err(RecvTimeoutError::Disconnected)
        );
        assert_eq!(authority_list_routes(ns, &id).unwrap(), vec![fresh]);
        unregister_local_authority(ns, &id);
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
