use super::delete_marker::DeleteMarkerStore;
use super::gauges::RouteGaugeSnapshot;
use super::indexes::{Identity, Indexes, Links};
use super::slots::{ordered, Published, Slots, SHARDS};
use super::stored::StoredRoute;
use crate::metrics::{record_cas_outcome, record_delete_marker_event};
use crate::{RouteAuthorityPresence, RouteAuthorityRecord, RouteOwnerPage};
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, CasResult,
    ClientRuntimeId, ColdBackingState, CompatibilityDescriptor, NamespaceScope, ObjectKey,
    ObjectRoute, Result, ReuseIdentity, RouteCasRequest, RouteState, RouteVersion,
};
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) struct LocalRouteTable {
    // Mutation lock order: scan gates, key slots, reverse-index buckets,
    // delete markers, gauges, then the compatibility template. Each lock set is
    // acquired in sorted order.
    // Index readers use published snapshots and must not acquire key slots.
    slots: Slots,
    // One bounded template. Prepare owned descriptors before publication locks;
    // only accepted updates may replace the template.
    last_compatibility: RwLock<Option<Arc<CompatibilityDescriptor>>>,
    indexes: Indexes,
    markers: RwLock<DeleteMarkerStore>,
    gauges: Box<[RwLock<RouteGaugeSnapshot>]>,
}

struct Edit<'a> {
    key: &'a ObjectKey,
    expected: Option<RouteVersion>,
    next: Option<&'a ObjectRoute>,
    published: Option<Published>,
    links: Links,
}

struct Outcome {
    applied: bool,
    current: Option<Published>,
    delete_version: Option<RouteVersion>,
}
impl Outcome {
    fn cas(self) -> CasResult {
        let result = CasResult {
            applied: self.applied,
            current: self.current.as_deref().map(StoredRoute::to_route),
            delete_version: self.delete_version,
            version_floor: None,
        };
        record_cas_outcome(&result);
        result
    }
}
#[derive(Clone, Copy)]
enum Operation<'a> {
    Cas,
    Replace,
    Evict(&'a BTreeSet<ClientRuntimeId>),
}

enum Markers<'a> {
    Read(RwLockReadGuard<'a, DeleteMarkerStore>),
    Write(RwLockWriteGuard<'a, DeleteMarkerStore>),
}
impl Markers<'_> {
    fn get(&self, key: &ObjectKey) -> Option<RouteVersion> {
        match self {
            Self::Read(m) => m.get(key),
            Self::Write(m) => m.get(key),
        }
    }
    fn writable(&mut self) -> &mut DeleteMarkerStore {
        match self {
            Self::Write(m) => m,
            Self::Read(_) => unreachable!("a marker mutation requires the exclusive guard"),
        }
    }
}

impl Edit<'_> {
    fn accepts(
        &self,
        op: Operation<'_>,
        old: Option<&StoredRoute>,
        marker: Option<RouteVersion>,
    ) -> bool {
        match op {
            Operation::Cas => match (self.expected, old) {
                (None, None) => true,
                (Some(expected), Some(route)) => expected == route.version,
                (Some(expected), None) => marker == Some(expected),
                _ => false,
            },
            Operation::Replace => match self.next {
                Some(r) if r.state == RouteState::Tombstone => {
                    old.is_none_or(|v| v.version <= r.version)
                        && marker.is_none_or(|v| v < r.version)
                }
                Some(r) => old.is_none_or(|v| v.version <= r.version),
                None => self.expected.zip(old).is_none_or(|(v, r)| v >= r.version),
            },
            Operation::Evict(owners) => old.is_some_and(|route| !readable(route, owners)),
        }
    }
}

fn readable(route: &StoredRoute, owners: &BTreeSet<ClientRuntimeId>) -> bool {
    route
        .replicas
        .iter()
        .any(|replica| owners.contains(&replica.owner))
        || route
            .cold_backing
            .as_ref()
            .is_some_and(|backing| backing.state == ColdBackingState::Materialized)
}

impl LocalRouteTable {
    pub(crate) fn with_delete_marker_budget(budget: usize) -> Self {
        Self {
            slots: Slots::default(),
            last_compatibility: RwLock::default(),
            indexes: Indexes::default(),
            markers: RwLock::new(DeleteMarkerStore::new(budget)),
            gauges: (0..SHARDS).map(|_| RwLock::default()).collect(),
        }
    }
    pub(crate) fn get(&self, key: &ObjectKey) -> Option<ObjectRoute> {
        self.slots
            .read_one(&key.0, |r| r.cloned())
            .as_deref()
            .map(StoredRoute::to_route)
    }
    fn snapshots(
        &self,
        keys: &[ObjectKey],
        markers: bool,
    ) -> Vec<(Option<Published>, Option<RouteVersion>)> {
        if let [key] = keys {
            return vec![self.slots.read_one(&key.0, |r| {
                (
                    r.cloned(),
                    if markers && r.is_none() {
                        self.delete_marker(key)
                    } else {
                        None
                    },
                )
            })];
        }
        let names: Vec<_> = keys.iter().map(|k| k.0.as_str()).collect();
        self.slots.read_many(&names, |routes| {
            let guard =
                (markers && routes.iter().any(Option::is_none)).then(|| self.markers.read());
            routes
                .iter()
                .zip(keys)
                .map(|(r, k)| {
                    let marker = if r.is_none() {
                        guard.as_ref().and_then(|m| m.get(k))
                    } else {
                        None
                    };
                    (r.clone(), marker)
                })
                .collect()
        })
    }
    pub(crate) fn get_many(&self, keys: &[ObjectKey]) -> Vec<Option<ObjectRoute>> {
        self.snapshots(keys, false)
            .into_iter()
            .map(|(r, _)| r.as_deref().map(StoredRoute::to_route))
            .collect()
    }
    pub(crate) fn get_record(&self, key: &ObjectKey) -> RouteAuthorityRecord {
        let (r, delete_version) = self.slots.read_one(&key.0, |r| {
            // Publication removes an older marker before installing a live
            // route under this slot's write lock. A live snapshot therefore
            // needs no access to the shared deletion FIFO.
            (
                r.cloned(),
                r.is_none().then(|| self.delete_marker(key)).flatten(),
            )
        });
        RouteAuthorityRecord {
            route: r.as_deref().map(StoredRoute::to_route),
            delete_version,
        }
    }
    pub(crate) fn get_records(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityRecord> {
        self.snapshots(keys, true)
            .into_iter()
            .map(|(r, delete_version)| RouteAuthorityRecord {
                route: r.as_deref().map(StoredRoute::to_route),
                delete_version,
            })
            .collect()
    }
    pub(crate) fn get_presence_many(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityPresence> {
        self.snapshots(keys, true)
            .into_iter()
            .map(|(r, delete_version)| RouteAuthorityPresence {
                live_version: r.map(|r| r.version),
                delete_version,
            })
            .collect()
    }
    fn contains_with_filter(
        &self,
        keys: &[ObjectKey],
        owners: Option<&BTreeSet<ClientRuntimeId>>,
    ) -> Vec<bool> {
        let snapshots = self.snapshots(keys, false);
        if let Some(owners) = owners {
            if snapshots
                .iter()
                .any(|(route, _)| route.as_deref().is_some_and(|r| !readable(r, owners)))
            {
                // Revalidate the entire batch under the write guards before evicting.
                let edits = keys.iter().map(|k| self.edit(k, None, None)).collect();
                return self
                    .apply(edits, Operation::Evict(owners))
                    .into_iter()
                    .map(|r| r.current.is_some())
                    .collect();
            }
        }
        snapshots
            .into_iter()
            .map(|(route, _)| route.is_some())
            .collect()
    }

    pub(crate) fn contains_many(&self, keys: &[ObjectKey]) -> Vec<bool> {
        self.contains_with_filter(keys, None)
    }

    pub(crate) fn contains_readable_many(
        &self,
        keys: &[ObjectKey],
        owners: &BTreeSet<ClientRuntimeId>,
    ) -> Vec<bool> {
        self.contains_with_filter(keys, Some(owners))
    }

    pub(crate) fn gauge_snapshot(&self) -> RouteGaugeSnapshot {
        // Writers hold the affected shards for the complete batch. Acquire all
        // shards in the same order to preserve the authority snapshot contract.
        let guards: Vec<_> = self.gauges.iter().map(RwLock::read).collect();
        let mut snapshot = RouteGaugeSnapshot::default();
        for guard in guards {
            snapshot.merge(&guard);
        }
        snapshot
    }

    #[cfg(test)]
    fn evict_unreadable_routes(&self, keys: &[ObjectKey], owners: &BTreeSet<ClientRuntimeId>) {
        let edits = keys.iter().map(|key| self.edit(key, None, None)).collect();
        self.apply(edits, Operation::Evict(owners));
    }

    fn prepare_compatibility(
        &self,
        descriptor: &CompatibilityDescriptor,
    ) -> Arc<CompatibilityDescriptor> {
        if let Some(shared) = self
            .last_compatibility
            .read()
            .as_ref()
            .filter(|v| v.as_ref() == descriptor)
        {
            return Arc::clone(shared);
        }
        Arc::new(descriptor.clone())
    }

    // Recheck after acceptance: concurrent writers and earlier entries in this
    // batch may have published a matching template since preparation. Only
    // compare descriptors and exchange Arc handles here. The caller drops the
    // displaced allocation after releasing all publication locks.
    fn publish_compatibility(
        &self,
        descriptor: &mut Arc<CompatibilityDescriptor>,
    ) -> Option<Arc<CompatibilityDescriptor>> {
        let matches = |shared: &&Arc<CompatibilityDescriptor>| {
            Arc::ptr_eq(shared, descriptor) || shared.as_ref() == descriptor.as_ref()
        };
        if let Some(shared) = self.last_compatibility.read().as_ref().filter(matches) {
            if Arc::ptr_eq(shared, descriptor) {
                return None;
            }
            return Some(std::mem::replace(descriptor, Arc::clone(shared)));
        }
        let mut last = self.last_compatibility.write();
        if let Some(shared) = last.as_ref().filter(matches) {
            if Arc::ptr_eq(shared, descriptor) {
                return None;
            }
            Some(std::mem::replace(descriptor, Arc::clone(shared)))
        } else {
            last.replace(Arc::clone(descriptor))
        }
    }
    fn edit<'a>(
        &self,
        key: &'a ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&'a ObjectRoute>,
    ) -> Edit<'a> {
        let published = next.filter(|r| r.state != RouteState::Tombstone).map(|r| {
            Arc::new(StoredRoute::new(
                r,
                self.prepare_compatibility(&r.compatibility),
                self.slots
                    .stored_key(&key.0)
                    .unwrap_or_else(|| Arc::from(key.0.as_str())),
            ))
        });
        let links = published
            .as_ref()
            .map(|r| self.indexes.links(&key.0, r))
            .unwrap_or_default();
        Edit {
            key,
            expected,
            next,
            published,
            links,
        }
    }
    fn batch<'a>(&self, rs: &'a [RouteCasRequest]) -> Vec<Edit<'a>> {
        rs.iter()
            .map(|r| self.edit(&r.key, r.expected, r.next.as_ref()))
            .collect()
    }

    fn apply(&self, edits: Vec<Edit<'_>>, op: Operation<'_>) -> Vec<Outcome> {
        let keys = ordered(edits.iter().map(|r| r.key.0.as_str()).collect());
        let positions: Vec<_> = edits
            .iter()
            .map(|r| keys.binary_search(&r.key.0.as_str()).unwrap())
            .collect();
        // Reserve before locking. Each edit retires at most one snapshot and
        // link set, including prepared values from rejected updates. Keep the
        // final link sets here too so their destruction follows slot unlock.
        let mut retired = Vec::with_capacity(edits.len());
        let mut links = Vec::with_capacity(keys.len());
        let mut retired_compatibilities = Vec::with_capacity(edits.len());
        let results = self.slots.write(&keys, |slots, stored_keys| {
            links.extend(keys.iter().enumerate().map(|(i, k)| {
                slots[i]
                    .route
                    .as_ref()
                    .map(|r| self.indexes.links(k, r))
                    .unwrap_or_default()
            }));
            let mut indexes = self.indexes.lock(
                links
                    .iter()
                    .chain(edits.iter().map(|r| &r.links))
                    .flatten()
                    .map(|(i, _)| *i)
                    .collect(),
            );
            let mut markers = if edits.iter().all(|e| e.published.is_some()) {
                let guard = self.markers.read();
                if edits.iter().all(|e| guard.get(e.key).is_none()) {
                    Markers::Read(guard)
                } else {
                    drop(guard);
                    Markers::Write(self.markers.write())
                }
            } else {
                Markers::Write(self.markers.write())
            };
            let gauge_shards = ordered(keys.iter().map(|k| self.slots.stripe(k)).collect());
            let mut gauges: Vec<_> = gauge_shards
                .iter()
                .map(|&i| self.gauges[i].write())
                .collect();
            let mut results = Vec::with_capacity(edits.len());
            #[cfg(test)]
            tests::at_publish(false);
            for (mut edit, i) in edits.into_iter().zip(positions) {
                let old = &mut slots[i].route;
                let marker = markers.get(edit.key);
                let blocked = edit
                    .published
                    .as_ref()
                    .is_some_and(|r| marker.is_some_and(|v| v >= r.version));
                if blocked || !edit.accepts(op, old.as_deref(), marker) {
                    retired.push((edit.published, edit.links));
                    if blocked {
                        record_delete_marker_event("blocked_stale_route", 1);
                    }
                    results.push(Outcome {
                        applied: false,
                        current: old.clone(),
                        delete_version: if old.is_none() { marker } else { None },
                    });
                    continue;
                }
                let deletion = match edit.next {
                    Some(r) if r.state == RouteState::Tombstone => Some(r.version),
                    Some(_) => None,
                    None => old
                        .as_ref()
                        .map(|r| r.version)
                        .into_iter()
                        .chain(edit.expected)
                        .max(),
                };
                if let Some(v) = deletion {
                    let m = markers.writable();
                    let evicted = m.record(edit.key, v);
                    record_delete_marker_event("capacity_evicted", evicted as u64);
                    m.report_state();
                } else if let (Some(_), Some(r)) = (marker, &edit.published) {
                    let m = markers.writable();
                    if m.remove_if_older(edit.key, r.version) {
                        record_delete_marker_event("superseded", 1);
                        m.report_state();
                    }
                }
                if let Some(route) = edit.published.as_mut() {
                    // Resolve the key under the pinned slot: concurrent insertion
                    // and retirement can change the directory allocation.
                    let route = Arc::get_mut(route).expect("unpublished edit owns its snapshot");
                    if let Some(retired) = self.publish_compatibility(&mut route.compatibility) {
                        retired_compatibilities.push(retired);
                    }
                    if route.key.as_ref() == edit.key.0 && !Arc::ptr_eq(&route.key, &stored_keys[i])
                    {
                        route.key = Arc::clone(&stored_keys[i]);
                    }
                }
                indexes.replace(
                    &stored_keys[i],
                    &links[i],
                    &edit.links,
                    edit.published.as_ref(),
                );
                let previous_links = std::mem::replace(&mut links[i], edit.links);
                let gauge_index = gauge_shards
                    .binary_search(&self.slots.stripe(&edit.key.0))
                    .unwrap();
                gauges[gauge_index].update(edit.key, old.as_deref(), edit.published.as_deref());
                #[cfg(test)]
                tests::after_gauge_update();
                retired.push((std::mem::replace(old, edit.published), previous_links));
                results.push(Outcome {
                    applied: true,
                    current: old.clone(),
                    delete_version: deletion,
                });
            }
            #[cfg(test)]
            tests::at_publish(true);
            results
        });
        #[cfg(test)]
        tests::before_retire(&retired, &links);
        results
    }
    pub(crate) fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> CasResult {
        self.apply(vec![self.edit(key, expected, next)], Operation::Cas)
            .pop()
            .unwrap()
            .cas()
    }
    pub(crate) fn compare_and_swap_many(&self, r: &[RouteCasRequest]) -> Vec<CasResult> {
        self.apply(self.batch(r), Operation::Cas)
            .into_iter()
            .map(Outcome::cas)
            .collect()
    }
    pub(crate) fn replace(&self, key: &ObjectKey, next: Option<&ObjectRoute>) {
        self.apply(vec![self.edit(key, None, next)], Operation::Replace);
    }
    pub(crate) fn replace_many(&self, r: &[RouteCasRequest]) {
        self.apply(self.batch(r), Operation::Replace);
    }

    pub(crate) fn report_marker_state(&self) {
        self.markers.read().report_state();
    }
    pub(crate) fn delete_marker(&self, key: &ObjectKey) -> Option<RouteVersion> {
        self.markers.read().get(key)
    }
    pub(crate) fn delete_markers(&self, keys: &[ObjectKey]) -> Vec<Option<RouteVersion>> {
        self.markers.read().get_many(keys)
    }
    pub(crate) fn list_routes(&self) -> Vec<ObjectRoute> {
        self.slots.all().iter().map(|r| r.to_route()).collect()
    }
    fn list(&self, id: Identity) -> Vec<ObjectRoute> {
        self.indexes
            .list(&id)
            .iter()
            .map(|r| r.to_route())
            .collect()
    }
    pub(crate) fn list_in_scope(&self, scope: &NamespaceScope) -> Vec<ObjectRoute> {
        self.list(Identity::Scope(scope.clone()))
    }
    pub(crate) fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Vec<ObjectRoute> {
        self.list(Identity::Reuse(reuse.clone()))
    }
    pub(crate) fn list_by_replica_owner_page(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> RouteOwnerPage {
        self.indexes
            .owner_page(owner, cursor, limit, None)
            .expect("unconditional owner page")
    }
    pub(crate) fn list_by_replica_owner_page_at_epoch(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
        expected_epoch: Option<u64>,
    ) -> Result<RouteOwnerPage> {
        self.indexes
            .owner_page(owner, cursor, limit, expected_epoch)
    }
    pub(crate) fn allocation_route_references(
        &self,
        ids: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        Ok(self.indexes.states(ids))
    }
    pub(crate) fn allocation_route_reference_keys(
        &self,
        ids: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        Ok(self.indexes.keys(ids))
    }
}

impl Default for LocalRouteTable {
    fn default() -> Self {
        Self::with_delete_marker_budget(super::delete_marker::DEFAULT_DELETE_MARKER_BUDGET_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DEFAULT_ROUTE_OWNER_PAGE_SIZE;
    use mooncake_store_core::{route_reuse_identity, StoreError};
    use mooncake_store_core::{
        ClientEpoch, CompatibilityDescriptor, ReplicaRoute, ReplicaTier, RouteState, SegmentName,
    };
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use crate::metrics::record_cas_outcome;

    use crate::{set_route_metrics_sink, RouteMetricsSink};

    static METRICS_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn owner_cursor_uses_index_key_when_published_key_differs() {
        let table = LocalRouteTable::default();
        let a = test_route(&ObjectKey::new("public-z"), 1);
        let b = test_route(&ObjectKey::new("public-a"), 1);
        table.replace(&ObjectKey::new("index-a"), Some(&a));
        table.replace(&ObjectKey::new("index-b"), Some(&b));
        let owner = &a.replicas[0].owner;
        let first = table.list_by_replica_owner_page(owner, None, 1);
        assert_eq!(first.routes, vec![a.clone()]);
        assert_eq!(first.next_cursor.as_deref(), Some("index-a"));
        let second = table
            .list_by_replica_owner_page_at_epoch(
                owner,
                first.next_cursor.as_deref(),
                1,
                first.snapshot_epoch,
            )
            .unwrap();
        assert_eq!(second.routes, vec![b]);
        assert!(second.next_cursor.is_none());
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn gauge_snapshot_cannot_observe_a_partially_published_batch() {
        let table = LocalRouteTable::default();
        let keys = [
            ObjectKey::new("tenant::batch-a"),
            ObjectKey::new("tenant::batch-b"),
        ];
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for version in 1..128 {
                    table.replace_many(&keys.each_ref().map(|key| RouteCasRequest {
                        key: key.clone(),
                        expected: None,
                        next: Some(test_route(key, version)),
                    }));
                    table.replace_many(&keys.each_ref().map(|key| RouteCasRequest {
                        key: key.clone(),
                        expected: None,
                        next: None,
                    }));
                }
            });
            start.wait();
            for _ in 0..256 {
                let gauges = table.gauge_snapshot();
                let objects: u64 = gauges.objects_by_tenant.values().sum();
                let replicas: u64 = gauges
                    .replicas_by_runtime
                    .values()
                    .flat_map(|r| r.values())
                    .sum();
                assert!(objects == 0 || objects == 2);
                assert_eq!(objects, replicas);
            }
        });
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn gauge_snapshot_waits_for_the_complete_cross_shard_batch() {
        let table = LocalRouteTable::default();
        let first = ObjectKey::new("tenant::gauge-first");
        let second = (0..)
            .map(|i| ObjectKey::new(format!("tenant::gauge-second-{i}")))
            .find(|key| table.slots.stripe(&key.0) != table.slots.stripe(&first.0))
            .unwrap();
        let shards = [table.slots.stripe(&first.0), table.slots.stripe(&second.0)];
        let batch = [first, second].map(|key| RouteCasRequest {
            next: Some(test_route(&key, 1)),
            key,
            expected: None,
        });
        std::thread::scope(|scope| {
            let (entered, at_first_update) = mpsc::channel();
            let (resume, wait) = mpsc::channel();
            let table = &table;
            scope.spawn(move || {
                AFTER_GAUGE_UPDATE.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                table.replace_many(&batch);
            });
            at_first_update
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            // The first counter has changed, but both shard guards must still
            // be exclusive. This checks the interleaving without relying on a sleep.
            for shard in shards {
                assert!(table.gauges[shard].try_read().is_none());
            }
            let (started, snapshot_started) = mpsc::channel();
            let (answer, snapshot) = mpsc::channel();
            scope.spawn(move || {
                started.send(()).unwrap();
                answer.send(table.gauge_snapshot()).unwrap();
            });
            snapshot_started
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            assert!(matches!(
                snapshot.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            resume.send(()).unwrap();
            let gauges = snapshot.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(gauges.objects_by_tenant.values().sum::<u64>(), 2);
            assert_eq!(
                gauges
                    .replicas_by_runtime
                    .values()
                    .flat_map(|r| r.values())
                    .sum::<u64>(),
                2
            );
        });
        assert_gauges_match_routes(&table);
    }

    #[derive(Default)]
    struct RecordingRouteMetricsSink {
        cas_outcomes: Mutex<Vec<&'static str>>,
        delete_marker_events: Mutex<Vec<(&'static str, u64)>>,
    }

    impl RouteMetricsSink for RecordingRouteMetricsSink {
        fn record_route_repair(&self, _operation: &'static str) {}

        fn record_route_cas(&self, outcome: &'static str) {
            self.cas_outcomes.lock().unwrap().push(outcome);
        }

        fn record_delete_marker_state(&self, _entries: u64, _bytes: u64, _budget_bytes: u64) {}

        fn record_delete_marker_event(&self, event: &'static str, count: u64) {
            self.delete_marker_events
                .lock()
                .unwrap()
                .push((event, count));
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
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
                segment_name: SegmentName::new("seg".to_string()),
                allocation_id: None,
                segment_offset: 0,
                length: 100,
                checksum: Some(42),
                offset: Some(0),
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    #[test]
    fn repeated_owner_scope_and_compatibility_changes_preserve_index_contracts() {
        let table = LocalRouteTable::default();
        let mut expected = HashMap::<String, ObjectRoute>::new();
        let scopes = [
            NamespaceScope::new("tenant", "domain", "a"),
            NamespaceScope::new("tenant", "domain", "b"),
        ];
        let owners: Vec<_> = (0..6)
            .map(|index| {
                ClientRuntimeId::new(format!("owner-{}", index % 3), ClientEpoch(index / 3 + 1))
            })
            .collect();
        for round in 0..32 {
            for slot in 0..32 {
                let key = ObjectKey::new(format!("tenant::key-{slot:03}"));
                if round % 4 == 3 {
                    table.replace(&key, None);
                    expected.remove(&key.0);
                } else {
                    let mut route = test_route(&key, round as u64 + 1);
                    route.namespace = Some(scopes[(round + slot) % scopes.len()].clone());
                    route.logical_key = Some(format!("logical-{slot}"));
                    route.replicas[0].owner = owners[(round + slot) % owners.len()].clone();
                    route.replicas[0].segment_offset = (slot * 128 + round) as u64;
                    route.compatibility.store_api_minor_version = (round % 3) as u32;
                    route
                        .compatibility
                        .capabilities
                        .insert(format!("custom-{}", (round + slot) % 7));
                    table.replace(&key, Some(&route));
                    expected.insert(key.0.clone(), route.clone());
                    let mut returned = table.get(&key).unwrap();
                    returned.key.0.clear();
                    returned.compatibility.capabilities.clear();
                    returned.replicas.clear();
                    assert_eq!(table.get(&key), Some(route));
                }
                table.replace(&key, Some(&test_route(&key, 0)));
                assert_eq!(table.get(&key).as_ref(), expected.get(&key.0));
            }
            assert_eq!(table.list_routes().len(), expected.len());
            for owner in &owners {
                let mut found = Vec::new();
                let mut cursor = None;
                loop {
                    let page = table.list_by_replica_owner_page(owner, cursor.as_deref(), 3);
                    found.extend(page.routes);
                    cursor = page.next_cursor;
                    assert!(found.len() <= expected.len());
                    if cursor.is_none() {
                        break;
                    }
                }
                let mut wanted: Vec<_> = expected
                    .values()
                    .filter(|route| route.replicas.iter().any(|replica| &replica.owner == owner))
                    .cloned()
                    .collect();
                wanted.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                assert_eq!(found, wanted);
            }
            for scope in &scopes {
                let mut found = table.list_in_scope(scope);
                let mut wanted: Vec<_> = expected
                    .values()
                    .filter(|route| route.namespace.as_ref() == Some(scope))
                    .cloned()
                    .collect();
                found.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                wanted.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                assert_eq!(found, wanted);
            }
            for route in expected.values() {
                let reuse = route_reuse_identity(route).unwrap();
                let mut found = table.list_reuse_candidates(&reuse);
                let mut wanted: Vec<_> = expected
                    .values()
                    .filter(|route| {
                        route_reuse_identity(route).is_ok_and(|identity| identity == reuse)
                    })
                    .cloned()
                    .collect();
                found.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                wanted.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                assert_eq!(found, wanted);
            }
        }
        for slot in 0..32 {
            table.replace(&ObjectKey::new(format!("tenant::key-{slot:03}")), None);
        }
        assert!(table.list_routes().is_empty());
        assert!(table.indexes.is_empty());
    }

    #[test]
    fn reverse_indexes_share_one_immutable_key_allocation() {
        let key = ObjectKey::new("tenant::shared-key");
        let mut route = test_route(&key, 1);
        let scope = NamespaceScope::new("tenant", "domain", "set");
        route.namespace = Some(scope.clone());
        route.logical_key = Some("shared-key".into());
        let reuse = route_reuse_identity(&route).unwrap();
        let owner = route.replicas[0].owner.clone();
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        route.version = RouteVersion(2);
        table.replace(&key, Some(&route));
        let shared_key = table.slots.stored_key(&key.0).unwrap();
        table.slots.read_one(&key.0, |route| {
            assert!(Arc::ptr_eq(&route.unwrap().key, &shared_key));
        });
        let links = table
            .slots
            .read_one(&key.0, |r| table.indexes.links(&key.0, r.unwrap()));
        assert!(table.indexes.keys_share_allocation(&shared_key, &links));
        table.replace(&key, None);
        assert!(table
            .list_by_replica_owner_page(&owner, None, 1)
            .routes
            .is_empty());
        assert!(table.list_in_scope(&scope).is_empty());
        assert!(table.list_reuse_candidates(&reuse).is_empty());
    }

    #[test]
    fn stored_route_preserves_payload_key_and_independent_owned_reads() {
        let key = ObjectKey::new("lookup::key");
        let mut route = test_route(&key, 1);
        route.key = ObjectKey::new("payload::different-key");
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        let mut returned = table.get(&key).unwrap();
        returned.key.0.clear();
        assert_eq!(table.get(&key), Some(route));
        table.replace(&key, None);
        assert!(table.slots.entries().is_empty());
        assert!(table.indexes.is_empty());
    }

    #[test]
    fn stored_routes_share_compatibility_without_sharing_returned_mutations() {
        let first_key = ObjectKey::new("shared-compat-first");
        let second_key = ObjectKey::new("shared-compat-second");
        let first = test_route(&first_key, 1);
        let second = test_route(&second_key, 2);
        let table = LocalRouteTable::default();
        table.replace(&first_key, Some(&first));
        table.replace(&second_key, Some(&second));
        let stored_first = table.slots.read_one(&first_key.0, |r| r.cloned()).unwrap();
        let stored_second = table.slots.read_one(&second_key.0, |r| r.cloned()).unwrap();
        assert!(std::ptr::eq(
            stored_first
                .compatibility
                .capabilities
                .iter()
                .next()
                .unwrap(),
            stored_second
                .compatibility
                .capabilities
                .iter()
                .next()
                .unwrap(),
        ));
        let mut returned = table.get(&first_key).unwrap();
        returned.compatibility.capabilities.clear();
        assert_eq!(table.get(&first_key), Some(first));
        assert_eq!(table.get(&second_key), Some(second));
    }

    #[test]
    fn rejected_cas_preserves_shared_compatibility() {
        assert_rejected_updates_preserve_shared_compatibility(true);
    }

    #[test]
    fn stale_mirror_preserves_shared_compatibility() {
        assert_rejected_updates_preserve_shared_compatibility(false);
    }

    fn assert_rejected_updates_preserve_shared_compatibility(cas: bool) {
        for batched in [false, true] {
            let table = LocalRouteTable::default();
            let routes: Vec<_> = (0..16)
                .map(|i| test_route(&ObjectKey::new(format!("tenant::sharing-{i}")), 2))
                .collect();
            let requests: Vec<_> = routes
                .iter()
                .flat_map(|route| {
                    let mut rejected = route.clone();
                    rejected.version = RouteVersion(1);
                    rejected.compatibility.store_api_minor_version = 99;
                    [
                        RouteCasRequest {
                            key: route.key.clone(),
                            expected: None,
                            next: Some(route.clone()),
                        },
                        RouteCasRequest {
                            key: route.key.clone(),
                            expected: Some(RouteVersion(99)),
                            next: Some(rejected),
                        },
                    ]
                })
                .collect();
            for batch in requests.chunks(if batched { requests.len() } else { 1 }) {
                if cas {
                    let results = table.compare_and_swap_many(batch);
                    for (request, result) in batch.iter().zip(results) {
                        assert_eq!(result.applied, request.expected.is_none());
                    }
                } else {
                    table.replace_many(batch);
                }
            }
            let first = table
                .slots
                .read_one(&routes[0].key.0, |r| r.cloned())
                .unwrap();
            for route in &routes {
                assert_eq!(table.get(&route.key), Some(route.clone()));
                table.slots.read_one(&route.key.0, |stored| {
                    assert!(Arc::ptr_eq(
                        &first.compatibility,
                        &stored.unwrap().compatibility
                    ));
                });
            }
            assert!(Arc::ptr_eq(
                &first.compatibility,
                table.last_compatibility.read().as_ref().unwrap()
            ));
        }
    }

    #[test]
    fn stored_route_preserves_custom_compatibility_and_optional_fields() {
        use mooncake_store_core::{ColdBackingReplica, ColdBackingRoute, NofBackingRoute};
        let key = ObjectKey::new("custom-route");
        let mut route = test_route(&key, 3);
        route.namespace = Some(NamespaceScope::new("tenant", "domain", "set"));
        route.logical_key = Some("logical".into());
        route.canonical_key = Some("canonical".into());
        route.sharing_scope = Some("shared".into());
        route.qos_tier = Some("gold".into());
        route.compatibility.store_api_minor_version = 17;
        route
            .compatibility
            .capabilities
            .insert("future-capability".into());
        route.cold_backing = Some(ColdBackingRoute {
            owner: route.replicas[0].owner.clone(),
            cold_tier_id: "cold-device".into(),
            object_locator: "opaque-locator".into(),
            length: 100,
            checksum: Some(42),
            state: ColdBackingState::Materialized,
            replicas: vec![ColdBackingReplica {
                owner: route.replicas[0].owner.clone(),
                cold_tier_id: "other-device".into(),
                object_locator: "other-locator".into(),
            }],
        });
        route.nof_backing = route.cold_backing.as_ref().map(NofBackingRoute::from_cold);
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        let other_key = ObjectKey::new("other-compatibility");
        table.replace(&other_key, Some(&test_route(&other_key, 1)));
        assert_eq!(table.get(&key), Some(route.clone()));
        let mut newer = route.clone();
        newer.version = RouteVersion(4);
        newer.compatibility.capabilities.clear();
        table.replace(&key, Some(&newer));
        assert_eq!(table.get(&key), Some(newer));
        table.replace(&key, Some(&route));
        assert_eq!(table.get(&key).unwrap().version, RouteVersion(4));
        table.replace(&key, None);
        assert!(table.get(&key).is_none());
    }

    #[test]
    fn stored_reuse_identity_matches_public_identity_boundaries() {
        for name in ["tenant::logical", "no-scope", "::empty", "tenant::"] {
            for namespace in [
                None,
                Some(NamespaceScope::new("tenant", "domain", "objects")),
            ] {
                for logical_key in [None, Some("logical/custom".to_string())] {
                    for canonical in [None, Some("opaque-canonical".to_string())] {
                        for sharing in [None, Some("shared-custom".to_string())] {
                            let key = ObjectKey::new(name);
                            let mut route = test_route(&key, 1);
                            route.namespace = namespace.clone();
                            route.logical_key = logical_key.clone();
                            route.canonical_key = canonical.clone();
                            route.sharing_scope = sharing.clone();
                            let expected = route_reuse_identity(&route);
                            let stored = StoredRoute::new(
                                &route,
                                Arc::new(route.compatibility.clone()),
                                Arc::from("different-table-key"),
                            );
                            assert_eq!(
                                stored.reuse_identity().map_err(|e| e.to_string()),
                                expected.map_err(|e| e.to_string())
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn shared_snapshots_survive_overwrite_retirement_and_recreation() {
        let table = LocalRouteTable::default();
        let key = ObjectKey::new("tenant::snapshot-key");
        let first = test_route(&key, 1);
        table.replace(&key, Some(&first));
        let original = table.slots.read_one(&key.0, |r| r.cloned()).unwrap();
        let original_key = table.slots.stored_key(&key.0).unwrap();
        let mut second = first.clone();
        second.version = RouteVersion(2);
        second
            .compatibility
            .capabilities
            .insert("custom-capability".into());
        second.replicas[0].owner = ClientRuntimeId::new("new-owner", ClientEpoch(2));
        table.replace(&key, Some(&second));
        assert_eq!(original.to_route(), first);
        assert_eq!(table.get(&key), Some(second.clone()));
        assert!(Arc::ptr_eq(
            &original_key,
            &table.slots.stored_key(&key.0).unwrap()
        ));
        assert!(table.indexes.keys_share_allocation(
            &original_key,
            &table
                .slots
                .read_one(&key.0, |r| table.indexes.links(&key.0, r.unwrap()))
        ));
        table.replace(&key, None);
        assert!(table.slots.entries().is_empty());
        assert!(table.indexes.is_empty());
        second.version = RouteVersion(3);
        table.replace(&key, Some(&second));
        let recreated_key = table.slots.stored_key(&key.0).unwrap();
        assert!(!Arc::ptr_eq(&original_key, &recreated_key));
        assert!(table.indexes.keys_share_allocation(
            &recreated_key,
            &table
                .slots
                .read_one(&key.0, |r| table.indexes.links(&key.0, r.unwrap()))
        ));
        assert_eq!(original.to_route(), first);
        assert_eq!(table.get(&key), Some(second));
    }

    #[test]
    fn concurrent_writers_share_one_template_and_preserve_custom_descriptors() {
        let table = Arc::new(LocalRouteTable::default());
        let start = Arc::new(std::sync::Barrier::new(8));
        let snapshots = std::thread::scope(|scope| {
            let mut tasks = Vec::new();
            for index in 0..8 {
                let table = &table;
                let start = &start;
                tasks.push(scope.spawn(move || {
                    let key = ObjectKey::new(format!("tenant::concurrent-{index}"));
                    let first = test_route(&key, 1);
                    start.wait();
                    table.replace(&key, Some(&first));
                    table.slots.read_one(&key.0, |r| r.cloned()).unwrap()
                }));
            }
            tasks
                .into_iter()
                .map(|task| task.join().unwrap())
                .collect::<Vec<_>>()
        });
        for route in &snapshots {
            assert!(Arc::ptr_eq(
                &route.compatibility,
                &snapshots[0].compatibility
            ));
        }
        std::thread::scope(|scope| {
            for index in 0..8 {
                let table = &table;
                scope.spawn(move || {
                    let key = ObjectKey::new(format!("tenant::concurrent-{index}"));
                    let mut next = test_route(&key, 2);
                    next.compatibility.store_api_minor_version = index + 1;
                    next.compatibility
                        .capabilities
                        .insert(format!("custom-{index}"));
                    table.replace(&key, Some(&next));
                    let mut returned = table.get(&key).unwrap();
                    assert_eq!(returned, next);
                    returned.compatibility.capabilities.clear();
                    returned.key.0.clear();
                    assert_eq!(table.get(&key), Some(next));
                });
            }
        });
        for route in snapshots {
            assert_eq!(route.version, RouteVersion(1));
            assert_eq!(
                route.compatibility.as_ref(),
                &CompatibilityDescriptor::mooncake_v1()
            );
        }
    }

    #[test]
    fn cas_outcomes_are_reported_to_the_event_sink() {
        let _guard = METRICS_TEST_LOCK.lock().unwrap();
        let sink = Arc::new(RecordingRouteMetricsSink::default());
        set_route_metrics_sink(sink.clone());
        let result = CasResult {
            applied: true,
            current: None,
            delete_version: None,
            version_floor: None,
        };

        record_cas_outcome(&result);

        assert!(sink.cas_outcomes.lock().unwrap().contains(&"ok"));
    }

    #[test]
    fn local_route_table_mutations_own_route_gauge_updates() {
        let key = ObjectKey::new("tenant-a::authority-route");
        let route = test_route(&key, 1);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot().objects_by_tenant["tenant-a"], 1);
        assert_eq!(
            table.gauge_snapshot().replicas_by_runtime[&route.replicas[0].owner]["dram"],
            1
        );

        table.replace(&key, None);
        assert_eq!(table.gauge_snapshot(), RouteGaugeSnapshot::default());
    }

    fn assert_gauges_match_routes(table: &LocalRouteTable) {
        let mut expected = RouteGaugeSnapshot::default();
        for (key, route) in table.slots.entries() {
            let tenant = key
                .split_once("::")
                .or_else(|| key.split_once('/'))
                .map_or("default", |(tenant, _)| tenant);
            *expected
                .objects_by_tenant
                .entry(tenant.to_owned())
                .or_default() += 1;
            for replica in &route.replicas {
                let tier = match replica.tier {
                    mooncake_store_core::ReplicaTier::Dram => "dram",
                    mooncake_store_core::ReplicaTier::Nvme => "nvme",
                    mooncake_store_core::ReplicaTier::File => "file",
                    mooncake_store_core::ReplicaTier::Unknown => "unknown",
                };
                *expected
                    .replicas_by_runtime
                    .entry(replica.owner.clone())
                    .or_default()
                    .entry(tier)
                    .or_default() += 1;
            }
        }
        assert_eq!(table.gauge_snapshot(), expected);
    }

    #[test]
    fn route_gauges_handle_replays_conflicts_and_delete_markers() {
        let key = ObjectKey::new("tenant-a::replayed");
        let mut route = test_route(&key, 1);
        route.replicas.push(route.replicas[0].clone());
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        table.replace(&key, Some(&route));
        assert_gauges_match_routes(&table);
        assert_eq!(table.gauge_snapshot().objects_by_tenant["tenant-a"], 1);
        assert_eq!(
            table.gauge_snapshot().replicas_by_runtime[&route.replicas[0].owner]["dram"],
            2
        );

        let before = table.gauge_snapshot().clone();
        assert!(
            !table
                .compare_and_swap(&key, Some(RouteVersion(99)), None)
                .applied
        );
        assert_eq!(table.gauge_snapshot(), before);

        route.version = RouteVersion(2);
        route.state = RouteState::Deleting;
        route.replicas.reverse();
        table.replace(&key, Some(&route));
        assert_gauges_match_routes(&table);
        route.version = RouteVersion(3);
        route.replicas.clear();
        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot().objects_by_tenant["tenant-a"], 1);
        assert!(table.gauge_snapshot().replicas_by_runtime.is_empty());

        route.version = RouteVersion(4);
        route.state = RouteState::Tombstone;
        table.replace(&key, Some(&route));
        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot(), RouteGaugeSnapshot::default());
        route.state = RouteState::Active;
        route.version = RouteVersion(3);
        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot(), RouteGaugeSnapshot::default());

        route.version = RouteVersion(5);
        assert!(table.compare_and_swap(&key, None, Some(&route)).applied);
        assert_gauges_match_routes(&table);
        table.evict_unreadable_routes(std::slice::from_ref(&key), &BTreeSet::new());
        table.replace(&key, None);
        table.replace(&key, None);
        assert_eq!(table.gauge_snapshot(), RouteGaugeSnapshot::default());
    }

    #[test]
    fn route_gauges_match_full_recount_after_mixed_mutations() {
        use mooncake_store_core::{ClientEpoch, ReplicaTier};

        let table = LocalRouteTable::default();
        let mut seed = 0x5eed_u64;
        for version in 1..=512 {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let index = (seed >> 32) % 24;
            let key = ObjectKey::new(match index % 3 {
                0 => format!("tenant-a::key-{index}"),
                1 => format!("tenant-b/key-{index}"),
                _ => format!("unscoped-{index}"),
            });
            let mut route = test_route(&key, version);
            let replica_template = route.replicas[0].clone();
            route.replicas.clear();
            for replica_index in 0..(seed >> 16) % 4 {
                let mut replica = replica_template.clone();
                replica.owner = ClientRuntimeId::new(
                    format!("owner-{}", (seed >> 8) % 3),
                    ClientEpoch(1 + replica_index % 2),
                );
                replica.tier = match (seed >> 24) % 4 {
                    0 => ReplicaTier::Dram,
                    1 => ReplicaTier::Nvme,
                    2 => ReplicaTier::File,
                    _ => ReplicaTier::Unknown,
                };
                route.replicas.push(replica);
            }
            match seed % 8 {
                0 => table.replace(&key, Some(&route)),
                1 => {
                    let expected = table.get(&key).map(|old| old.version);
                    assert!(table.compare_and_swap(&key, expected, Some(&route)).applied);
                }
                2 => {
                    assert!(
                        !table
                            .compare_and_swap(&key, Some(RouteVersion(u64::MAX)), Some(&route))
                            .applied
                    );
                }
                3 => table.replace(&key, None),
                4 => {
                    route.state = RouteState::Tombstone;
                    table.replace(&key, Some(&route));
                }
                5 => {
                    route.version = RouteVersion(0);
                    table.replace(&key, Some(&route));
                }
                6 => {
                    route.state = RouteState::Deleting;
                    table.replace(&key, Some(&route));
                }
                _ => table.evict_unreadable_routes(&[key], &BTreeSet::new()),
            }
            assert_gauges_match_routes(&table);
        }
    }

    #[test]
    fn route_gauge_cardinality_depends_on_labels_and_cleans_up_at_zero() {
        let table = LocalRouteTable::default();
        for index in 0..1024 {
            let key = ObjectKey::new(format!("tenant-a::key-{index}"));
            table.replace(&key, Some(&test_route(&key, 1)));
        }
        let gauges = table.gauge_snapshot();
        assert_eq!(gauges.objects_by_tenant.len(), 1);
        assert_eq!(gauges.objects_by_tenant["tenant-a"], 1024);
        assert_eq!(gauges.replicas_by_runtime.len(), 1);
        assert_eq!(gauges.replicas_by_runtime.values().next().unwrap().len(), 1);
        assert_gauges_match_routes(&table);
        for index in 0..1024 {
            table.replace(&ObjectKey::new(format!("tenant-a::key-{index}")), None);
        }
        assert_eq!(table.gauge_snapshot(), RouteGaugeSnapshot::default());
    }

    #[test]
    fn presence_reads_live_delete_and_missing_versions() {
        let live_key = ObjectKey::new("presence-live");
        let deleted_key = ObjectKey::new("presence-deleted");
        let missing_key = ObjectKey::new("presence-missing");
        let table = LocalRouteTable::default();
        table.replace(&live_key, Some(&test_route(&live_key, 4)));
        table.replace(&deleted_key, Some(&test_route(&deleted_key, 2)));
        table.replace(&deleted_key, None);

        assert_eq!(
            table.get_presence_many(&[live_key, deleted_key, missing_key]),
            vec![
                RouteAuthorityPresence {
                    live_version: Some(RouteVersion(4)),
                    delete_version: None,
                },
                RouteAuthorityPresence {
                    live_version: None,
                    delete_version: Some(RouteVersion(2)),
                },
                RouteAuthorityPresence::default(),
            ]
        );
    }

    #[test]
    fn replace_ignores_stale_route_at_delete_marker() {
        let key = ObjectKey::new("key-a".to_string());
        let old = test_route(&key, 3);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&old));
        table.replace(&key, None);
        table.replace(&key, Some(&old));

        assert!(
            table.get(&key).is_none(),
            "delayed mirror replace must not resurrect an evicted route"
        );
        assert_eq!(table.delete_marker(&key), Some(RouteVersion(3)));
    }

    #[test]
    fn replace_many_records_routes_blocked_by_delete_markers() {
        let _guard = METRICS_TEST_LOCK.lock().unwrap();
        let sink = Arc::new(RecordingRouteMetricsSink::default());
        set_route_metrics_sink(sink.clone());
        let key = ObjectKey::new("batch-marker-metric".to_string());
        let route = test_route(&key, 3);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&route));
        table.replace(&key, None);
        sink.delete_marker_events.lock().unwrap().clear();
        table.replace_many(&[RouteCasRequest {
            key,
            expected: None,
            next: Some(route),
        }]);

        assert!(sink
            .delete_marker_events
            .lock()
            .unwrap()
            .contains(&("blocked_stale_route", 1)));
    }

    #[test]
    fn replace_accepts_newer_route_above_delete_marker() {
        let key = ObjectKey::new("key-a".to_string());
        let old = test_route(&key, 3);
        let new = test_route(&key, 4);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&old));
        table.replace(&key, None);
        table.replace(&key, Some(&new));

        assert_eq!(
            table.get(&key).as_ref().map(|route| route.version),
            Some(RouteVersion(4))
        );
        assert_eq!(table.delete_marker(&key), None);
    }

    #[test]
    fn replace_ignores_delayed_older_route_when_newer_route_is_present() {
        let key = ObjectKey::new("key-a".to_string());
        let old = test_route(&key, 3);
        let new = test_route(&key, 4);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&old));
        table.replace(&key, Some(&new));
        table.replace(&key, Some(&old));

        assert_eq!(
            table.get(&key).as_ref().map(|route| route.version),
            Some(RouteVersion(4)),
            "a delayed mirror must not roll a live route back to an older version"
        );
    }

    #[test]
    fn versioned_delete_mirror_retains_actual_marker_over_stale_live_route() {
        let key = ObjectKey::new("versioned-delete".to_string());
        let old = test_route(&key, 1);
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&old));
        table.replace_many(&[RouteCasRequest {
            key: key.clone(),
            expected: Some(RouteVersion(5)),
            next: None,
        }]);
        assert!(table.get(&key).is_none());
        assert_eq!(table.delete_marker(&key), Some(RouteVersion(5)));
        table.replace(&key, Some(&test_route(&key, 4)));
        assert!(table.get(&key).is_none());
        table.replace(&key, Some(&test_route(&key, 6)));
        assert_eq!(table.get(&key).unwrap().version, RouteVersion(6));
    }

    #[test]
    fn replace_many_ignores_delayed_delete_when_newer_route_is_present() {
        let key = ObjectKey::new("key-a".to_string());
        let old = test_route(&key, 3);
        let new = test_route(&key, 4);
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&old));
        table.replace(&key, Some(&new));
        table.replace_many(&[RouteCasRequest {
            key: key.clone(),
            expected: Some(old.version),
            next: None,
        }]);

        assert_eq!(
            table.get(&key).as_ref().map(|route| route.version),
            Some(RouteVersion(4)),
            "a delayed mirror delete must not remove a newer route"
        );
    }

    #[test]
    fn replace_many_installs_delete_marker_when_route_is_missing() {
        let key = ObjectKey::new("missing-delete-marker".to_string());
        let table = LocalRouteTable::default();

        table.replace_many(&[RouteCasRequest {
            key: key.clone(),
            expected: Some(RouteVersion(9)),
            next: None,
        }]);

        assert_eq!(table.get(&key), None);
        assert_eq!(table.delete_marker(&key), Some(RouteVersion(9)));
        let stale = test_route(&key, 9);
        table.replace(&key, Some(&stale));
        assert_eq!(table.get(&key), None);

        let newer = test_route(&key, 10);
        table.replace(&key, Some(&newer));
        assert_eq!(table.get(&key), Some(newer));
        assert_eq!(table.delete_marker(&key), None);
    }

    #[test]
    fn tombstone_route_is_stored_as_delete_marker() {
        let key = ObjectKey::new("tombstone-marker".to_string());
        let table = LocalRouteTable::default();
        let mut tombstone = test_route(&key, 4);
        tombstone.state = RouteState::Tombstone;
        tombstone.replicas.clear();

        table.replace(&key, Some(&tombstone));

        assert_eq!(table.get(&key), None);
        assert_eq!(table.delete_marker(&key), Some(RouteVersion(4)));
    }

    #[test]
    fn unconditional_insert_above_delete_marker_is_allowed() {
        let key = ObjectKey::new("marker-initial-insert".to_string());
        let table = LocalRouteTable::default();
        table.replace_many(&[RouteCasRequest {
            key: key.clone(),
            expected: Some(RouteVersion(4)),
            next: None,
        }]);

        let stale = test_route(&key, 4);
        let stale_result = table.compare_and_swap(&key, None, Some(&stale));
        assert!(!stale_result.applied);
        assert_eq!(stale_result.delete_version, Some(RouteVersion(4)));

        let newer = test_route(&key, 5);
        let newer_result = table.compare_and_swap(&key, None, Some(&newer));
        assert!(newer_result.applied);
        assert_eq!(table.get(&key), Some(newer));
        assert_eq!(table.delete_marker(&key), None);
    }

    #[test]
    fn owner_route_pages_are_sorted_bounded_and_resume_after_cursor() {
        for (keys, expected_second) in [
            (vec!["route-c", "route-a", "route-b"], vec!["route-c"]),
            (
                vec!["route-c", "route-a", "route-b", "route-d"],
                vec!["route-c", "route-d"],
            ),
        ] {
            let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
            let table = LocalRouteTable::default();
            for key in keys {
                let key = ObjectKey::new(key.to_string());
                table.replace(&key, Some(&test_route(&key, 1)));
            }

            let first = table
                .list_by_replica_owner_page_at_epoch(&owner, None, 2, None)
                .expect("first page should establish a snapshot epoch");
            assert_eq!(
                first
                    .routes
                    .iter()
                    .map(|route| route.key.0.as_str())
                    .collect::<Vec<_>>(),
                vec!["route-a", "route-b"]
            );
            assert_eq!(first.next_cursor.as_deref(), Some("route-b"));

            let second = table
                .list_by_replica_owner_page_at_epoch(&owner, first.next_cursor.as_deref(), 2, None)
                .expect("second page should establish a snapshot epoch");
            assert_eq!(
                second
                    .routes
                    .iter()
                    .map(|route| route.key.0.as_str())
                    .collect::<Vec<_>>(),
                expected_second
            );
            assert_eq!(second.next_cursor, None);
        }
    }

    #[test]
    fn owner_route_page_snapshot_rejects_owner_mutation_between_pages() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let table = LocalRouteTable::default();
        for key in ["route-a", "route-b"] {
            let key = ObjectKey::new(key.to_string());
            table.replace(&key, Some(&test_route(&key, 1)));
        }

        let first = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .expect("first page should establish a snapshot epoch");
        let epoch = first
            .snapshot_epoch
            .expect("snapshot page must return an epoch");
        assert_eq!(first.next_cursor.as_deref(), Some("route-a"));

        let replacement_key = ObjectKey::new("route-b".to_string());
        table.replace(&replacement_key, Some(&test_route(&replacement_key, 2)));

        assert!(matches!(
            table.list_by_replica_owner_page_at_epoch(
                &owner,
                first.next_cursor.as_deref(),
                1,
                Some(epoch),
            ),
            Err(StoreError::StaleEpoch(_))
        ));
    }

    #[test]
    fn owner_route_index_tracks_replica_owner_replacement() {
        let old_owner = ClientRuntimeId::new("owner-old", ClientEpoch(1));
        let new_owner = ClientRuntimeId::new("owner-new", ClientEpoch(2));
        let key = ObjectKey::new("route-owner-move".to_string());
        let table = LocalRouteTable::default();
        let mut old_route = test_route(&key, 1);
        old_route.replicas[0].owner = old_owner.clone();
        table.replace(&key, Some(&old_route));

        let mut new_route = old_route.clone();
        new_route.version = RouteVersion(2);
        new_route.replicas[0].owner = new_owner.clone();
        table.replace(&key, Some(&new_route));

        assert!(table
            .list_by_replica_owner_page(&old_owner, None, 0)
            .routes
            .is_empty());
        assert_eq!(
            table
                .list_by_replica_owner_page(&new_owner, None, 0)
                .routes
                .into_iter()
                .map(|route| route.key.0)
                .collect::<Vec<_>>(),
            vec!["route-owner-move"]
        );
    }

    #[test]
    fn owner_route_page_clamps_requested_limit() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let table = LocalRouteTable::default();
        for index in 0..=DEFAULT_ROUTE_OWNER_PAGE_SIZE {
            let key = ObjectKey::new(format!("route-{index:04}"));
            table.replace(&key, Some(&test_route(&key, 1)));
        }

        for limit in [0, usize::MAX] {
            let page = table.list_by_replica_owner_page(&owner, None, limit);
            assert_eq!(page.routes.len(), DEFAULT_ROUTE_OWNER_PAGE_SIZE);
            assert_eq!(
                page.next_cursor.as_deref(),
                page.routes.last().map(|route| route.key.0.as_str())
            );
        }
    }

    #[test]
    fn owner_route_index_removes_deleted_keys_and_deduplicates_replica_owners() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let key = ObjectKey::new("route-a");
        let mut route = test_route(&key, 1);
        route.replicas.push(route.replicas[0].clone());
        let table = LocalRouteTable::default();

        table.replace(&key, Some(&route));
        assert_eq!(
            table
                .list_by_replica_owner_page(&owner, None, 0)
                .routes
                .len(),
            1
        );

        table.replace(&key, None);
        assert!(table
            .list_by_replica_owner_page(&owner, None, 0)
            .routes
            .is_empty());
        assert!(table
            .indexes
            .list(&Identity::Owner(owner.clone()))
            .is_empty());
    }

    #[test]
    fn allocation_reverse_index_fails_closed_on_same_start_generation_or_length_change() {
        let key = ObjectKey::new("route-allocation-reference".to_string());
        let mut route = test_route(&key, 1);
        route.replicas[0].allocation_id = Some(7);
        let identity = AllocationRouteIdentity {
            owner: route.replicas[0].owner.clone(),
            segment_name: route.replicas[0].segment_name.clone(),
            offset_bytes: route.replicas[0].segment_offset,
            length_bytes: route.replicas[0].length,
            allocation_id: 7,
        };
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));

        assert_eq!(
            table
                .allocation_route_references(std::slice::from_ref(&identity))
                .expect("exact generation should be indexed"),
            vec![AllocationRouteReferenceState::Exact]
        );

        let mut replacement = route.clone();
        replacement.version = RouteVersion(2);
        replacement.replicas[0].allocation_id = Some(8);
        table.replace(&key, Some(&replacement));
        assert_eq!(
            table
                .allocation_route_references(std::slice::from_ref(&identity))
                .expect("new generation at the same start must block reclaim"),
            vec![AllocationRouteReferenceState::Conflict]
        );

        replacement.replicas[0].allocation_id = Some(7);
        replacement.replicas[0].length = 99;
        replacement.version = RouteVersion(3);
        table.replace(&key, Some(&replacement));
        assert_eq!(
            table
                .allocation_route_references(std::slice::from_ref(&identity))
                .expect("length change at the same start must block reclaim"),
            vec![AllocationRouteReferenceState::Conflict]
        );

        table.replace(&key, None);
        assert_eq!(
            table
                .allocation_route_references(&[identity])
                .expect("removed route should be absent"),
            vec![AllocationRouteReferenceState::Absent]
        );
    }

    #[test]
    fn allocation_reverse_index_returns_the_unique_exact_route_key() {
        let key = ObjectKey::new("route-allocation-reference-key".to_string());
        let mut route = test_route(&key, 1);
        route.replicas[0].allocation_id = Some(7);
        let identity = AllocationRouteIdentity {
            owner: route.replicas[0].owner.clone(),
            segment_name: route.replicas[0].segment_name.clone(),
            offset_bytes: route.replicas[0].segment_offset,
            length_bytes: route.replicas[0].length,
            allocation_id: 7,
        };
        let table = LocalRouteTable::default();
        table.replace(&key, Some(&route));

        let references = table
            .allocation_route_reference_keys(std::slice::from_ref(&identity))
            .expect("exact identity should have a unique route key");
        assert_eq!(references[0].state, AllocationRouteReferenceState::Exact);
        assert_eq!(references[0].route_key, Some(key));
    }

    use std::cell::RefCell;
    use std::sync::{mpsc, Barrier};
    use std::time::Duration;
    type PublishHook = Box<dyn Fn(bool)>;
    type RetireHook = Box<dyn FnOnce(&[(Option<Published>, Links)], &[Links])>;
    thread_local! {
        static HOOK: RefCell<Option<PublishHook>> = const { RefCell::new(None) };
        static AFTER_GAUGE_UPDATE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
        static BEFORE_RETIRE: RefCell<Option<RetireHook>> = const { RefCell::new(None) };
    }
    pub(super) fn before_retire(retired: &[(Option<Published>, Links)], links: &[Links]) {
        let hook = BEFORE_RETIRE.with(|hook| hook.borrow_mut().take());
        if let Some(hook) = hook {
            hook(retired, links);
        }
    }
    pub(super) fn after_gauge_update() {
        let hook = AFTER_GAUGE_UPDATE.with(|hook| hook.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
    pub(super) fn at_publish(after: bool) {
        HOOK.with(|h| {
            if let Some(f) = h.borrow().as_ref() {
                f(after);
            }
        });
    }

    #[test]
    fn replaced_and_rejected_snapshots_outlive_publication_guards() {
        let table = LocalRouteTable::with_delete_marker_budget(4096);
        let keys = [
            "tenant::retire-a",
            "tenant::retire-b",
            "tenant::retire-c",
            "tenant::retire-d",
        ]
        .map(ObjectKey::new);
        let initial = keys.each_ref().map(|key| test_route(key, 1));
        for route in &initial {
            table.replace(&route.key, Some(route));
        }
        table.replace(&keys[3], None);
        let a2 = test_route(&keys[0], 2);
        let a3 = test_route(&keys[0], 3);
        let rejected = test_route(&keys[2], 2);
        let edits = vec![
            table.edit(&keys[0], Some(RouteVersion(1)), Some(&a2)),
            table.edit(&keys[0], Some(RouteVersion(2)), Some(&a3)),
            table.edit(&keys[1], Some(RouteVersion(1)), None),
            table.edit(&keys[2], Some(RouteVersion(99)), Some(&rejected)),
            table.edit(&keys[3], None, Some(&initial[3])),
        ];
        let watched = vec![
            table
                .slots
                .read_one(&keys[0].0, |r| Arc::downgrade(r.unwrap())),
            table
                .slots
                .read_one(&keys[1].0, |r| Arc::downgrade(r.unwrap())),
            Arc::downgrade(edits[3].published.as_ref().unwrap()),
            Arc::downgrade(edits[4].published.as_ref().unwrap()),
        ];
        let during_publish = watched.clone();
        HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |after| {
                if after {
                    assert!(
                        during_publish.iter().all(|route| route.upgrade().is_some()),
                        "snapshots must survive until the publication guards are released"
                    );
                }
            }));
        });
        let outcomes = table.apply(edits, Operation::Cas);
        HOOK.with(|hook| hook.borrow_mut().take());
        assert_eq!(
            outcomes.iter().map(|r| r.applied).collect::<Vec<_>>(),
            vec![true, true, true, false, false]
        );
        assert_eq!(
            table.get_many(&keys),
            vec![Some(a3), None, Some(initial[2].clone()), None]
        );
        assert_eq!(table.delete_marker(&keys[1]), Some(RouteVersion(1)));
        assert_eq!(table.delete_marker(&keys[3]), Some(RouteVersion(1)));
        assert_eq!(table.gauge_snapshot().objects_by_tenant["tenant"], 2);
        assert!(watched.iter().all(|route| route.upgrade().is_none()));
        // A successful earlier edit in the same batch remains owned by its result.
        assert_eq!(outcomes[0].current.as_deref().unwrap().to_route(), a2);
        let intermediate = Arc::downgrade(outcomes[0].current.as_ref().unwrap());
        drop(outcomes);
        assert!(intermediate.upgrade().is_none());
    }

    #[test]
    fn retired_routes_and_links_do_not_block_queries_or_updates() {
        let table = Arc::new(LocalRouteTable::with_delete_marker_budget(4096));
        let key = ObjectKey::new("tenant::retirement-progress");
        let old = test_route(&key, 1);
        let mut next = test_route(&key, 2);
        next.replicas[0].segment_offset = 200;
        next.replicas[0].offset = Some(200);
        table.replace(&key, Some(&old));
        let old_snapshot = table.slots.read_one(&key.0, |r| Arc::downgrade(r.unwrap()));
        let old_links = table.edit(&key, None, Some(&old)).links;
        let next_links = table.edit(&key, None, Some(&next)).links;
        std::thread::scope(|scope| {
            let (entered, at_retirement) = mpsc::channel();
            let (resume, wait) = mpsc::channel();
            let t = &table;
            let k = &key;
            let n = &next;
            let weak = old_snapshot.clone();
            let writer = scope.spawn(move || {
                BEFORE_RETIRE.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move |retired, links| {
                        assert_eq!(retired.len(), 1);
                        assert_eq!(retired[0].1, old_links);
                        assert_eq!(links, [next_links]);
                        assert!(weak.upgrade().is_some());
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                assert!(
                    t.compare_and_swap(k, Some(RouteVersion(1)), Some(n))
                        .applied
                );
            });
            at_retirement.recv_timeout(Duration::from_secs(5)).unwrap();
            let (completed, receive) = mpsc::channel();
            let reader = scope.spawn(move || {
                assert_eq!(t.get_record(k).route, Some(n.clone()));
                assert_eq!(
                    t.list_by_replica_owner_page(&n.replicas[0].owner, None, 8)
                        .routes,
                    vec![n.clone()]
                );
                assert_eq!(t.gauge_snapshot().objects_by_tenant["tenant"], 1);
                let newer = test_route(k, 3);
                assert!(
                    t.compare_and_swap(k, Some(RouteVersion(2)), Some(&newer))
                        .applied
                );
                completed.send(()).unwrap();
            });
            let progress = receive.recv_timeout(Duration::from_secs(5));
            // Resume before asserting so a failed lock check can unwind both workers.
            let _ = resume.send(());
            assert!(
                progress.is_ok(),
                "retirement must not retain publication locks"
            );
            reader.join().unwrap();
            writer.join().unwrap();
        });
        assert!(old_snapshot.upgrade().is_none());
        assert_eq!(table.get(&key).unwrap().version, RouteVersion(3));
    }

    #[test]
    fn overwrite_blocks_reverse_queries_until_both_locations_are_published() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let key = ObjectKey::new("concurrent-reclaim");
        let mut old = test_route(&key, 1);
        old.replicas[0].allocation_id = Some(11);
        let mut new = old.clone();
        new.version = RouteVersion(2);
        new.replicas[0].segment_offset = 72;
        new.replicas[0].allocation_id = Some(12);
        let ids = [&old, &new].map(|route| {
            let r = &route.replicas[0];
            AllocationRouteIdentity {
                owner: r.owner.clone(),
                segment_name: r.segment_name.clone(),
                offset_bytes: r.segment_offset,
                length_bytes: r.length,
                allocation_id: r.allocation_id.unwrap(),
            }
        });
        for after in [false, true] {
            table.replace(&key, None);
            let mut previous = old.clone();
            previous.version = RouteVersion(if after { 5 } else { 3 });
            let mut next = new.clone();
            next.version = RouteVersion(previous.version.0 + 1);
            table.replace(&key, Some(&previous));
            std::thread::scope(|scope| {
                let (entered, at_hook) = mpsc::channel();
                let (resume, wait) = mpsc::channel();
                let t = &table;
                let k = &key;
                scope.spawn(move || {
                    HOOK.with(|h| {
                        *h.borrow_mut() = Some(Box::new(move |phase| {
                            if phase == after {
                                entered.send(()).unwrap();
                                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                            }
                        }))
                    });
                    assert!(
                        t.compare_and_swap(k, Some(previous.version), Some(&next))
                            .applied
                    );
                });
                at_hook.recv_timeout(Duration::from_secs(5)).unwrap();
                let (started, start) = mpsc::channel();
                let (answer, receive) = mpsc::channel();
                let ids = &ids;
                scope.spawn(move || {
                    started.send(()).unwrap();
                    answer
                        .send(t.allocation_route_references(ids).unwrap())
                        .unwrap();
                });
                start.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(matches!(
                    receive.recv_timeout(Duration::from_millis(20)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ));
                resume.send(()).unwrap();
                assert_eq!(
                    receive.recv_timeout(Duration::from_secs(5)).unwrap(),
                    vec![
                        AllocationRouteReferenceState::Absent,
                        AllocationRouteReferenceState::Exact
                    ]
                );
            });
        }
    }

    #[test]
    fn independent_keys_in_one_directory_can_progress_during_publication() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let a = ObjectKey::new("one-directory");
        let b = (0..)
            .map(|i| ObjectKey::new(format!("candidate-{i}")))
            .find(|k| table.slots.stripe(&k.0) == table.slots.stripe(&a.0))
            .unwrap();
        let expected = test_route(&b, 1);
        table.replace(&b, Some(&expected));
        let (inside, entered) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        std::thread::scope(|scope| {
            let t = &table;
            scope.spawn(move || {
                HOOK.with(|h| {
                    *h.borrow_mut() = Some(Box::new(move |after| {
                        if !after {
                            inside.send(()).unwrap();
                            wait.recv_timeout(Duration::from_secs(5)).unwrap();
                        }
                    }))
                });
                t.replace(&a, Some(&test_route(&a, 2)));
            });
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(table.get(&b), Some(expected));
            release.send(()).unwrap();
        });
    }

    #[test]
    fn opposite_order_batches_have_one_winner_and_readers_see_whole_batches() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let a = ObjectKey::new("batch-left");
        let b = ObjectKey::new("batch-right");
        let start = Barrier::new(3);
        std::thread::scope(|scope| {
            let workers: Vec<_> = [[&a, &b], [&b, &a]]
                .into_iter()
                .map(|keys| {
                    let gate = &start;
                    let t = &table;
                    scope.spawn(move || {
                        gate.wait();
                        let batch = keys.map(|key| RouteCasRequest {
                            key: key.clone(),
                            expected: None,
                            next: Some(test_route(key, 1)),
                        });
                        t.compare_and_swap_many(&batch)
                            .into_iter()
                            .map(|r| r.applied)
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            start.wait();
            let mut answers: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
            answers.sort();
            assert_eq!(answers, vec![vec![false, false], vec![true, true]]);
        });
        let keys = [a, b];
        std::thread::scope(|scope| {
            let t = &table;
            let both = &keys;
            let running = scope.spawn(move || {
                for v in 2..1000 {
                    t.replace_many(&both.each_ref().map(|k| RouteCasRequest {
                        key: k.clone(),
                        expected: None,
                        next: Some(test_route(k, v)),
                    }));
                }
            });
            loop {
                let presence = table.get_presence_many(&keys);
                assert_eq!(presence[0], presence[1]);
                if running.is_finished() {
                    break;
                }
            }
        });
    }

    #[test]
    fn delete_recreate_in_one_batch_retires_only_the_final_empty_slot() {
        let table = LocalRouteTable::with_delete_marker_budget(256);
        let a = ObjectKey::new("recreated");
        let b = ObjectKey::new("fifo-evict");
        table.replace(&a, Some(&test_route(&a, 1)));
        let old = table.slots.read_one(&a.0, |r| r.cloned().unwrap());
        let requests = vec![
            RouteCasRequest {
                key: a.clone(),
                expected: Some(RouteVersion(1)),
                next: None,
            },
            RouteCasRequest {
                key: a.clone(),
                expected: Some(RouteVersion(1)),
                next: Some(test_route(&a, 2)),
            },
            RouteCasRequest {
                key: b.clone(),
                expected: None,
                next: Some(test_route(&b, 4)),
            },
            RouteCasRequest {
                key: b.clone(),
                expected: Some(RouteVersion(4)),
                next: None,
            },
            RouteCasRequest {
                key: a.clone(),
                expected: Some(RouteVersion(2)),
                next: None,
            },
        ];
        assert!(table
            .compare_and_swap_many(&requests)
            .iter()
            .all(|r| r.applied));
        assert_eq!(
            table.delete_markers(&[a.clone(), b]),
            vec![Some(RouteVersion(2)), None]
        );
        table.replace(&a, Some(&test_route(&a, 3)));
        let new = table.slots.read_one(&a.0, |r| r.cloned().unwrap());
        assert!(!Arc::ptr_eq(&old, &new));
        assert_eq!(old.version, RouteVersion(1));
        assert!(!table.compare_and_swap(&a, Some(old.version), None).applied);
    }

    #[test]
    fn reverse_queries_distinguish_shared_inactive_and_legacy_allocations() {
        use AllocationRouteReferenceState::{Absent, Conflict, Exact};
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let a = ObjectKey::new("shared-a");
        let b = ObjectKey::new("shared-b");
        let mut first = test_route(&a, 1);
        first.replicas[0].allocation_id = Some(9);
        let r = &first.replicas[0];
        let id = AllocationRouteIdentity {
            owner: r.owner.clone(),
            segment_name: r.segment_name.clone(),
            offset_bytes: r.segment_offset,
            length_bytes: r.length,
            allocation_id: 9,
        };
        let check = |status, unique, key| {
            assert_eq!(
                table
                    .allocation_route_references(std::slice::from_ref(&id))
                    .unwrap(),
                [status]
            );
            assert_eq!(
                table
                    .allocation_route_reference_keys(std::slice::from_ref(&id))
                    .unwrap(),
                [AllocationRouteReference {
                    state: unique,
                    route_key: key
                }]
            );
        };
        let mut second = first.clone();
        second.key = b.clone();
        table.replace(&a, Some(&first));
        table.replace(&b, Some(&second));
        check(Exact, Conflict, None);
        second.state = RouteState::Deleting;
        table.replace(&b, Some(&second));
        check(Exact, Exact, Some(a.clone()));
        let mut legacy = second.replicas[0].clone();
        legacy.allocation_id = None;
        second.replicas.push(legacy);
        table.replace(&b, Some(&second));
        check(Conflict, Exact, Some(a.clone()));
        table.replace(&a, None);
        check(Conflict, Absent, None);
        second.state = RouteState::Active;
        table.replace(&b, Some(&second));
        check(Conflict, Conflict, None);
        let mut zero = id.clone();
        zero.allocation_id = 0;
        assert_eq!(
            table.allocation_route_references(&[zero]).unwrap(),
            [Conflict]
        );
        table.replace(&b, None);
        check(Absent, Absent, None);
    }

    #[test]
    fn retained_members_publish_new_snapshots_and_advance_owner_epoch() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let key = ObjectKey::new("tenant::retained-member");
        let mut route = test_route(&key, 1);
        let scope = NamespaceScope::new("tenant", "domain", "objects");
        route.namespace = Some(scope.clone());
        route.logical_key = Some("retained-member".into());
        let reuse = mooncake_store_core::route_reuse_identity(&route).unwrap();
        let owner = route.replicas[0].owner.clone();
        table.replace(&key, Some(&route));
        let previous = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .unwrap();

        route.version = RouteVersion(2);
        route.qos_tier = Some("updated".into());
        route.replicas[0].checksum = Some(99);
        assert!(
            table
                .compare_and_swap(&key, Some(RouteVersion(1)), Some(&route))
                .applied
        );
        assert_eq!(table.list_in_scope(&scope), vec![route.clone()]);
        assert_eq!(table.list_reuse_candidates(&reuse), vec![route.clone()]);
        let current = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .unwrap();
        assert_eq!(current.routes, vec![route]);
        assert_eq!(
            current.snapshot_epoch,
            previous.snapshot_epoch.map(|epoch| epoch.wrapping_add(1))
        );
        assert!(matches!(
            table.list_by_replica_owner_page_at_epoch(&owner, None, 1, previous.snapshot_epoch),
            Err(StoreError::StaleEpoch(_))
        ));
    }

    #[test]
    fn live_record_reads_do_not_wait_for_unrelated_delete_markers() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let keys = [ObjectKey::new("live-a"), ObjectKey::new("live-b")];
        for key in &keys {
            table.replace(key, Some(&test_route(key, 1)));
        }
        std::thread::scope(|scope| {
            let _markers = table.markers.write();
            let (finished, receive) = mpsc::channel();
            let table = &table;
            let keys = &keys;
            scope.spawn(move || {
                let single = table.get_record(&keys[0]);
                assert!(single.route.is_some());
                assert_eq!(single.delete_version, None);
                assert!(table
                    .get_records(keys)
                    .iter()
                    .all(|record| { record.route.is_some() && record.delete_version.is_none() }));
                assert!(table.get_presence_many(keys).iter().all(|record| {
                    record.live_version == Some(RouteVersion(1)) && record.delete_version.is_none()
                }));
                finished.send(()).unwrap();
            });
            receive.recv_timeout(Duration::from_secs(5)).unwrap();
        });
    }

    #[test]
    fn retained_allocation_users_refresh_conflicts_and_activity_in_batch_order() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let first_key = ObjectKey::new("first");
        let second_key = ObjectKey::new("second");
        let mut first = test_route(&first_key, 1);
        first.replicas[0].allocation_id = Some(7);
        let mut second = first.clone();
        second.key = second_key.clone();
        let replica = &first.replicas[0];
        let identity = AllocationRouteIdentity {
            owner: replica.owner.clone(),
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
            length_bytes: replica.length,
            allocation_id: 7,
        };
        table.replace(&first_key, Some(&first));
        table.replace(&second_key, Some(&second));

        // The secondary user changes twice in one batch without changing its
        // link. The final inactive projection must no longer conflict with the
        // first user's unique active reference.
        let mut changed = second.clone();
        changed.version = RouteVersion(2);
        changed.replicas[0].allocation_id = Some(8);
        second.version = RouteVersion(3);
        second.state = RouteState::Deleting;
        let requests = [changed, second].map(|route| RouteCasRequest {
            key: second_key.clone(),
            expected: Some(RouteVersion(route.version.0 - 1)),
            next: Some(route),
        });
        assert!(table
            .compare_and_swap_many(&requests)
            .iter()
            .all(|r| r.applied));
        assert_eq!(
            table
                .allocation_route_reference_keys(std::slice::from_ref(&identity))
                .unwrap(),
            vec![AllocationRouteReference {
                state: AllocationRouteReferenceState::Exact,
                route_key: Some(first_key.clone()),
            }]
        );

        // A new conflicting replica at the existing start must be considered,
        // even though the set of allocation links remains unchanged.
        first.version = RouteVersion(2);
        let mut conflict = first.replicas[0].clone();
        conflict.length += 1;
        first.replicas.push(conflict);
        table.replace(&first_key, Some(&first));
        assert_eq!(
            table
                .allocation_route_references(std::slice::from_ref(&identity))
                .unwrap(),
            vec![AllocationRouteReferenceState::Conflict]
        );
        table.replace(&first_key, None);
        assert_eq!(
            table.allocation_route_reference_keys(&[identity]).unwrap()[0].state,
            AllocationRouteReferenceState::Absent
        );
    }

    #[test]
    fn mixed_batches_match_sequential_state_and_indexes() {
        fn sorted(mut routes: Vec<ObjectRoute>) -> Vec<ObjectRoute> {
            routes.sort_by(|a, b| a.key.0.cmp(&b.key.0));
            routes
        }

        for seed in [1_u64, 17, 91, 4093] {
            let batch_table = LocalRouteTable::with_delete_marker_budget(512);
            let serial_table = LocalRouteTable::with_delete_marker_budget(512);
            let keys: Vec<_> = (0..12)
                .map(|i| ObjectKey::new(format!("tenant::mixed-{i:02}")))
                .collect();
            let owners: Vec<_> = (0..3)
                .map(|i| ClientRuntimeId::new(format!("owner-{i}"), ClientEpoch(1)))
                .collect();
            let scopes = [
                NamespaceScope::new("tenant", "domain", "a"),
                NamespaceScope::new("tenant", "domain", "b"),
            ];
            let mut state = seed;
            let mut identities = Vec::new();
            let mut reuse_ids = BTreeSet::new();
            for round in 0..192_u64 {
                let requests: Vec<_> = (0..round % 9)
                    .map(|position| {
                        // A fixed sequence makes failures reproducible; the small key
                        // space deliberately produces duplicate keys within batches.
                        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let key = keys[(state >> 32) as usize % keys.len()].clone();
                        let current = serial_table.get_record(&key);
                        let version = current
                            .route
                            .as_ref()
                            .map(|r| r.version)
                            .or(current.delete_version);
                        let expected = match position % 3 {
                            0 => version,
                            1 => Some(RouteVersion(0)),
                            _ => None,
                        };
                        let mut route = test_route(&key, round + 1);
                        route.namespace = Some(scopes[(state >> 8) as usize % 2].clone());
                        route.logical_key = Some("shared-logical-key".into());
                        route.compatibility.store_api_minor_version = (state % 3) as u32;
                        route.state = match (state >> 12) % 5 {
                            0 => RouteState::Tombstone,
                            1 => RouteState::Deleting,
                            _ => RouteState::Active,
                        };
                        let replica = &mut route.replicas[0];
                        replica.owner = owners[(state >> 16) as usize % owners.len()].clone();
                        replica.segment_offset = ((state >> 20) % 4) * 128;
                        replica.offset = Some(replica.segment_offset);
                        replica.length = 16 + (state % 2) * 16;
                        replica.allocation_id = Some(1 + (state >> 24) % 3);
                        replica.checksum = Some(state);
                        identities.push(AllocationRouteIdentity {
                            owner: replica.owner.clone(),
                            segment_name: replica.segment_name.clone(),
                            offset_bytes: replica.segment_offset,
                            length_bytes: replica.length,
                            allocation_id: replica.allocation_id.unwrap(),
                        });
                        reuse_ids.insert(route_reuse_identity(&route).unwrap());
                        RouteCasRequest {
                            key,
                            expected,
                            next: (position % 4 != 3).then_some(route),
                        }
                    })
                    .collect();
                if round % 3 == 0 {
                    batch_table.replace_many(&requests);
                    for request in &requests {
                        serial_table.replace_many(std::slice::from_ref(request));
                    }
                } else {
                    let actual = batch_table.compare_and_swap_many(&requests);
                    let expected: Vec<_> = requests
                        .iter()
                        .map(|r| serial_table.compare_and_swap(&r.key, r.expected, r.next.as_ref()))
                        .collect();
                    assert_eq!(actual, expected, "seed={seed}, round={round}");
                }
                assert_eq!(
                    batch_table.get_records(&keys),
                    serial_table.get_records(&keys)
                );
                assert_eq!(
                    batch_table.get_presence_many(&keys),
                    serial_table.get_presence_many(&keys)
                );
                assert_eq!(batch_table.gauge_snapshot(), serial_table.gauge_snapshot());
                assert_eq!(
                    sorted(batch_table.list_routes()),
                    sorted(serial_table.list_routes())
                );
                for owner in &owners {
                    assert_eq!(
                        batch_table.list_by_replica_owner_page(owner, None, 32),
                        serial_table.list_by_replica_owner_page(owner, None, 32),
                    );
                }
                for scope in &scopes {
                    assert_eq!(
                        sorted(batch_table.list_in_scope(scope)),
                        sorted(serial_table.list_in_scope(scope))
                    );
                }
                for reuse in &reuse_ids {
                    assert_eq!(
                        sorted(batch_table.list_reuse_candidates(reuse)),
                        sorted(serial_table.list_reuse_candidates(reuse))
                    );
                }
                assert_eq!(
                    batch_table
                        .allocation_route_references(&identities)
                        .unwrap(),
                    serial_table
                        .allocation_route_references(&identities)
                        .unwrap()
                );
                assert_eq!(
                    batch_table
                        .allocation_route_reference_keys(&identities)
                        .unwrap(),
                    serial_table
                        .allocation_route_reference_keys(&identities)
                        .unwrap()
                );
            }
        }
    }

    #[test]
    fn prepared_eviction_rechecks_replacement_readability() {
        use mooncake_store_core::ColdBackingRoute;

        for cold in [false, true] {
            let table = LocalRouteTable::default();
            let key = ObjectKey::new("tenant::eviction-race");
            let old = test_route(&key, 1);
            table.replace(&key, Some(&old));
            let owner = ClientRuntimeId::new("live-owner", ClientEpoch(2));
            let live = BTreeSet::from([owner.clone()]);
            // Model the interval between observing an unreadable snapshot and
            // acquiring publication locks. A concurrent repair makes it readable.
            let edits = vec![table.edit(&key, None, None)];
            let mut repaired = old.clone();
            repaired.version = RouteVersion(2);
            if cold {
                repaired.replicas.clear();
                repaired.cold_backing = Some(ColdBackingRoute {
                    owner,
                    cold_tier_id: "cold".into(),
                    object_locator: "object".into(),
                    length: 100,
                    checksum: Some(42),
                    state: ColdBackingState::Materialized,
                    replicas: Vec::new(),
                });
            } else {
                repaired.replicas[0].owner = owner;
            }
            table.replace(&key, Some(&repaired));
            let result = table.apply(edits, Operation::Evict(&live));
            assert!(!result[0].applied);
            assert_eq!(table.get(&key), Some(repaired));
            assert_eq!(table.delete_marker(&key), None);
            assert_eq!(table.contains_readable_many(&[key], &live), vec![true]);
            assert_gauges_match_routes(&table);
        }
    }

    #[test]
    fn reverse_readers_wait_for_complete_checksum_batches() {
        let table = LocalRouteTable::default();
        let namespace = NamespaceScope::new("tenant", "domain", "batch");
        let old: Vec<_> = (0..16)
            .map(|i| {
                let key = ObjectKey::new(format!("tenant::checksum-{i:02}"));
                let mut route = test_route(&key, 1);
                route.namespace = Some(namespace.clone());
                route.logical_key = Some("shared-logical-key".into());
                route.replicas[0].segment_offset = i * 128;
                table.replace(&key, Some(&route));
                route
            })
            .collect();
        let owner = old[0].replicas[0].owner.clone();
        let reuse = route_reuse_identity(&old[0]).unwrap();
        let page = table.list_by_replica_owner_page(&owner, None, 32);
        let next: Vec<_> = old
            .iter()
            .map(|route| {
                let mut next = route.clone();
                next.version = RouteVersion(2);
                next.replicas[0].checksum = Some(99);
                next
            })
            .collect();
        std::thread::scope(|scope| {
            let (entered, paused) = mpsc::channel();
            let (resume, wait) = mpsc::channel();
            let table = &table;
            let next = &next;
            scope.spawn(move || {
                AFTER_GAUGE_UPDATE.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                table.replace_many(
                    &next
                        .iter()
                        .map(|route| RouteCasRequest {
                            key: route.key.clone(),
                            expected: None,
                            next: Some(route.clone()),
                        })
                        .collect::<Vec<_>>(),
                );
            });
            paused.recv_timeout(Duration::from_secs(5)).unwrap();
            let (started, starts) = mpsc::channel();
            let (done, results) = mpsc::channel();
            for kind in 0..4 {
                let started = started.clone();
                let done = done.clone();
                let owner = &owner;
                let namespace = &namespace;
                let reuse = &reuse;
                scope.spawn(move || {
                    started.send(()).unwrap();
                    let mut routes = match kind {
                        0 => table.list_by_replica_owner_page(owner, None, 32).routes,
                        1 => table.list_in_scope(namespace),
                        2 => table.list_reuse_candidates(reuse),
                        _ => table
                            .get_many(&next.iter().map(|r| r.key.clone()).collect::<Vec<_>>())
                            .into_iter()
                            .map(Option::unwrap)
                            .collect(),
                    };
                    routes.sort_by(|a, b| a.key.0.cmp(&b.key.0));
                    done.send(routes).unwrap();
                });
            }
            for _ in 0..4 {
                starts.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            assert!(matches!(
                results.recv_timeout(Duration::from_millis(20)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            resume.send(()).unwrap();
            for _ in 0..4 {
                assert_eq!(results.recv_timeout(Duration::from_secs(5)).unwrap(), *next);
            }
        });
        assert_eq!(page.routes, old);
        assert!(matches!(
            table.list_by_replica_owner_page_at_epoch(&owner, None, 32, page.snapshot_epoch),
            Err(StoreError::StaleEpoch(_))
        ));
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn batch_records_remain_consistent_during_delete_and_recreation() {
        let table = LocalRouteTable::default();
        let keys: Vec<_> = (0..8)
            .map(|i| ObjectKey::new(format!("batch-record-{i}")))
            .collect();
        for key in &keys {
            table.replace(key, Some(&test_route(key, 1)));
        }
        // Preserve caller order, including duplicates, while slots are retired
        // and recreated. The extra absent key also exercises miss validation.
        let mut reads = keys.clone();
        reads.reverse();
        reads.push(keys[0].clone());
        reads.push(ObjectKey::new("always-missing"));
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for version in 2..258 {
                    let next = (version % 2 == 0).then_some(version);
                    let requests: Vec<_> = keys
                        .iter()
                        .map(|key| RouteCasRequest {
                            key: key.clone(),
                            expected: Some(RouteVersion(version)),
                            next: next.map(|version| test_route(key, version)),
                        })
                        .collect();
                    table.replace_many(&requests);
                }
            });
            start.wait();
            for _ in 0..512 {
                let records = table.get_records(&reads);
                assert_eq!(records.last(), Some(&RouteAuthorityRecord::default()));
                let first = &records[0];
                assert_ne!(first.route.is_some(), first.delete_version.is_some());
                for (key, record) in reads.iter().zip(&records).take(keys.len() + 1) {
                    assert_eq!(record.delete_version, first.delete_version);
                    assert_eq!(
                        record.route.as_ref().map(|r| r.version),
                        first.route.as_ref().map(|r| r.version)
                    );
                    if let Some(route) = &record.route {
                        assert_eq!(&route.key, key);
                    }
                }
            }
        });
        for key in &keys {
            assert_eq!(table.get(key), None);
            assert_eq!(table.delete_marker(key), Some(RouteVersion(257)));
        }
        assert!(table.indexes.is_empty());
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn sparse_allocation_offsets_remain_distinct_across_address_boundaries() {
        let table = LocalRouteTable::with_delete_marker_budget(512);
        let offsets = [0, 1, 65535, 65536, (1_u64 << 32) + 1, u64::MAX - 16];
        let mut identities = Vec::new();
        let mut keys = Vec::new();
        for (index, offset) in offsets.into_iter().enumerate() {
            let key = ObjectKey::new(format!("offset-{index}"));
            let mut route = test_route(&key, 1);
            let replica = &mut route.replicas[0];
            replica.segment_offset = offset;
            replica.length = 16;
            replica.allocation_id = Some(index as u64 + 1);
            identities.push(AllocationRouteIdentity {
                owner: replica.owner.clone(),
                segment_name: replica.segment_name.clone(),
                offset_bytes: offset,
                length_bytes: 16,
                allocation_id: index as u64 + 1,
            });
            table.replace(&key, Some(&route));
            keys.push(key);
        }
        table.replace(&keys[2], None);
        let references = table.allocation_route_reference_keys(&identities).unwrap();
        for (index, reference) in references.iter().enumerate() {
            if index == 2 {
                assert_eq!(reference.state, AllocationRouteReferenceState::Absent);
                assert_eq!(reference.route_key, None);
            } else {
                assert_eq!(reference.state, AllocationRouteReferenceState::Exact);
                assert_eq!(reference.route_key, Some(keys[index].clone()));
            }
        }
    }
}
