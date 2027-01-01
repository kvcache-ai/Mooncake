use std::collections::{BTreeSet, HashMap};
use std::hash::Hash;
use std::mem::size_of;
use std::ops::Bound;
use std::sync::Arc;

use hashlink::LinkedHashMap;
use mooncake_store_core::{
    route_reuse_identity, AllocationRouteIdentity, AllocationRouteReference,
    AllocationRouteReferenceState, ClientRuntimeId, NamespaceScope, ObjectKey, ObjectRoute,
    ReplicaRoute, Result, ReuseIdentity, RouteState, RouteVersion, StoreError,
};

use super::growth::{GrowingMap, IndexGrowth};
use super::stored::{
    alloc_key_for, owner_key_for, reuse_fingerprint, AllocKey, AllocationMatch, Interner, OwnerKey,
    StoredRoute,
};
use super::ReadableOwners;
use crate::table::DeleteMarkerStore;
use crate::RouteGaugeSnapshot;
use crate::{CasResult, RouteCasRequest, RouteMetricsSink, RouteOwnerPage, RouteTable};
use crate::{RouteAuthorityPresence, RouteAuthorityRecord};

const DEFAULT_SUSPECT_BUDGET_BYTES: usize = 128 * 1024 * 1024;

struct SuspectRoute {
    version: RouteVersion,
    accounted_bytes: usize,
}

fn route_is_suspect(route: &ObjectRoute, readable: &ReadableOwners) -> bool {
    // Non-active routes act as delete fences and NoF backends have a lifecycle
    // independent of the descriptor owner's lease.
    route.state == RouteState::Active
        && !readable.route_is_readable(route)
        && route.nof_backing.is_none()
        && !route.is_hard_pinned()
}

// Charge the retained live route, all dynamic fields and conservative per-route
// shares of the derived indexes.
fn suspect_route_bytes(key: &ObjectKey, route: &ObjectRoute) -> usize {
    let mut bytes = size_of::<ObjectRoute>()
        .saturating_add(size_of::<SuspectRoute>())
        .saturating_add(key.0.capacity().saturating_mul(6))
        .saturating_add(route.key.0.capacity())
        .saturating_add(512);
    for value in [
        &route.logical_key,
        &route.canonical_key,
        &route.sharing_scope,
        &route.qos_tier,
    ]
    .into_iter()
    .flatten()
    {
        bytes = bytes.saturating_add(value.capacity().saturating_mul(2));
    }
    if let Some(scope) = &route.namespace {
        bytes = bytes.saturating_add(
            (scope.tenant.capacity() + scope.domain.capacity() + scope.object_set.capacity())
                .saturating_mul(3),
        );
    }
    // Legacy keys can synthesize namespace/reuse identities even without metadata.
    bytes = bytes.saturating_add(key.0.len().saturating_mul(3));
    for capability in &route.compatibility.capabilities {
        bytes = bytes
            .saturating_add(capability.capacity())
            .saturating_add(128);
    }
    bytes = bytes.saturating_add(
        route
            .replicas
            .capacity()
            .saturating_mul(size_of::<ReplicaRoute>()),
    );
    for replica in &route.replicas {
        bytes = bytes
            .saturating_add(replica.owner.stable_id.0.capacity().saturating_mul(4))
            .saturating_add(replica.segment_name.0.capacity().saturating_mul(2))
            .saturating_add(key.0.len().saturating_mul(2))
            .saturating_add(768);
    }
    if let Some(cold) = &route.cold_backing {
        bytes = bytes
            .saturating_add(cold.owner.stable_id.0.capacity())
            .saturating_add(cold.cold_tier_id.capacity())
            .saturating_add(cold.object_locator.capacity())
            .saturating_add(
                cold.replicas
                    .capacity()
                    .saturating_mul(size_of::<mooncake_store_core::ColdBackingReplica>()),
            );
        for replica in &cold.replicas {
            bytes = bytes
                .saturating_add(replica.owner.stable_id.0.capacity())
                .saturating_add(replica.cold_tier_id.capacity())
                .saturating_add(replica.object_locator.capacity());
        }
    }
    if let Some(policy) = &route.storage_policy {
        bytes = bytes
            .saturating_add(size_of::<mooncake_store_core::ObjectStoragePolicy>())
            .saturating_add(policy.data_type.capacity())
            .saturating_add(
                policy
                    .group_ids
                    .capacity()
                    .saturating_mul(size_of::<String>()),
            );
        for group in &policy.group_ids {
            bytes = bytes.saturating_add(group.capacity());
        }
    }
    bytes.saturating_add(63) / 64 * 64
}

#[derive(Default)]
pub(crate) struct LocalRouteTable {
    routes: GrowingMap<Arc<str>, StoredRoute>,
    growth: IndexGrowth,
    intern: Interner,
    owner_index: HashMap<OwnerKey, BTreeSet<Arc<str>>>,
    cold_index: HashMap<String, BTreeSet<Arc<str>>>,
    allocation_start_index: GrowingMap<AllocKey, AllocSlot>,
    owner_epochs: HashMap<OwnerKey, u64>,
    // Snapshot tokens are taken from this clock. Dropping an owner that no
    // longer has routes must not let the next generation reuse an old token.
    owner_epoch_clock: u64,
    scope_index: GrowingMap<NamespaceScope, GrowingMap<Arc<str>, ()>>,
    reuse_index: GrowingMap<u128, AllocSlot>,
    delete_markers: DeleteMarkerStore,
    suspects: LinkedHashMap<ObjectKey, SuspectRoute>,
    suspect_bytes: usize,
    suspect_budget: Option<usize>,
    gauges: RouteGaugeSnapshot,
}

impl RouteTable for LocalRouteTable {
    fn has_suspects(&self, keys: &[ObjectKey]) -> bool {
        keys.iter().any(|key| self.suspects.contains_key(key))
    }

    fn clear_suspects(&mut self, keys: &[ObjectKey]) {
        for key in keys {
            self.clear_suspect(key);
        }
    }

    fn take_index_growth(&mut self) -> Option<IndexGrowth> {
        self.growth.take()?.for_dispatch(self)
    }

    fn apply_index_growth(&mut self, step: super::IndexGrowthStep<'_>) {
        step.apply(self);
    }

    fn gauge_snapshot(&self) -> &RouteGaugeSnapshot {
        &self.gauges
    }

    fn get(&self, key: &ObjectKey) -> Option<ObjectRoute> {
        self.routes
            .get_key_value(key.0.as_str())
            .map(|(stored_key, route)| self.materialize(stored_key, route))
    }

    fn get_many(&self, keys: &[ObjectKey]) -> Vec<Option<ObjectRoute>> {
        keys.iter().map(|key| self.get(key)).collect()
    }

    fn get_record(&self, key: &ObjectKey) -> RouteAuthorityRecord {
        RouteAuthorityRecord {
            route: self.get(key),
            delete_version: self.delete_marker(key),
        }
    }

    fn get_records(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityRecord> {
        keys.iter().map(|key| self.get_record(key)).collect()
    }

    fn get_presence_many(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityPresence> {
        keys.iter().map(|key| self.get_presence(key)).collect()
    }

    fn contains_many(&self, keys: &[ObjectKey]) -> Vec<bool> {
        keys.iter()
            .map(|key| {
                self.routes
                    .get(key.0.as_str())
                    .is_some_and(|route| route.state == RouteState::Active)
            })
            .collect()
    }

    fn contains_and_evict_unreadable(
        &mut self,
        keys: &[ObjectKey],
        readable: &ReadableOwners,
    ) -> Vec<bool> {
        let results = self.contains_readable_many(keys, readable);
        for (key, is_readable) in keys.iter().zip(&results) {
            let key = std::slice::from_ref(key);
            if *is_readable {
                self.clear_suspects(key);
            } else {
                self.quarantine_unreadable_routes(key, readable);
            }
        }
        results
    }

    fn delete_marker(&self, key: &ObjectKey) -> Option<RouteVersion> {
        self.delete_markers.get(key)
    }

    fn delete_markers(&self, keys: &[ObjectKey]) -> Vec<Option<RouteVersion>> {
        self.delete_markers.get_many(keys)
    }

    fn list_routes(&self) -> Vec<ObjectRoute> {
        // The chained iterator's lower bound omits the source during migration.
        // Preserve the single allocation of a stable HashMap scan.
        let mut routes = Vec::with_capacity(self.routes.len());
        routes.extend(
            self.routes
                .iter()
                .map(|(key, route)| self.materialize(key, route)),
        );
        routes
    }

    fn allocation_route_references(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        identities
            .iter()
            .map(|identity| self.allocation_reference_state(identity))
            .collect()
    }

    fn allocation_route_reference_keys(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        identities
            .iter()
            .map(|identity| self.allocation_reference_key(identity))
            .collect()
    }

    fn list_by_replica_owner_page(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> RouteOwnerPage {
        self.list_by_replica_owner_page_at_epoch(owner, cursor, limit, None)
            .expect("unconditional owner page must succeed")
    }

    fn list_by_replica_owner_page_at_epoch(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
        expected_epoch: Option<u64>,
    ) -> Result<RouteOwnerPage> {
        let owner_key = owner_key_for(&self.intern, owner);
        let snapshot_epoch = owner_key
            .and_then(|key| self.owner_epochs.get(&key).copied())
            .unwrap_or_default();
        if let Some(expected_epoch) = expected_epoch.filter(|epoch| *epoch != snapshot_epoch) {
            return Err(StoreError::StaleEpoch(format!(
                "owner-route snapshot changed for {owner}: expected epoch {expected_epoch}, current epoch {snapshot_epoch}"
            )));
        }
        let Some(owner_key) = owner_key else {
            return Ok(RouteOwnerPage {
                routes: Vec::new(),
                next_cursor: None,
                snapshot_epoch: Some(snapshot_epoch),
            });
        };
        let Some(keys) = self.owner_index.get(&owner_key) else {
            return Ok(RouteOwnerPage {
                routes: Vec::new(),
                next_cursor: None,
                snapshot_epoch: Some(snapshot_epoch),
            });
        };
        let start = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let limit = if limit == 0 {
            RouteOwnerPage::DEFAULT_PAGE_SIZE
        } else {
            limit.clamp(1, RouteOwnerPage::DEFAULT_PAGE_SIZE)
        };
        let mut routes: Vec<ObjectRoute> = Vec::with_capacity(limit);
        for key in keys.range::<str, _>((start, Bound::Unbounded)) {
            let Some(route) = self.routes.get(key.as_ref()) else {
                continue;
            };
            if routes.len() == limit.max(1) {
                let next_cursor = routes.last().map(|route| route.key.0.clone());
                return Ok(RouteOwnerPage {
                    routes,
                    next_cursor,
                    snapshot_epoch: Some(snapshot_epoch),
                });
            }
            routes.push(self.materialize(key, route));
        }
        Ok(RouteOwnerPage {
            routes,
            next_cursor: None,
            snapshot_epoch: Some(snapshot_epoch),
        })
    }

    fn list_by_cold_backing_page(
        &self,
        cold_tier_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<RouteOwnerPage> {
        let Some(keys) = self.cold_index.get(cold_tier_id) else {
            return Ok(RouteOwnerPage {
                routes: Vec::new(),
                next_cursor: None,
                snapshot_epoch: None,
            });
        };
        let limit = if limit == 0 {
            RouteOwnerPage::DEFAULT_PAGE_SIZE
        } else {
            limit.clamp(1, RouteOwnerPage::DEFAULT_PAGE_SIZE)
        };
        let start = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let mut routes = Vec::with_capacity(limit);
        for key in keys.range::<str, _>((start, Bound::Unbounded)) {
            let Some(route) = self.routes.get(key.as_ref()) else {
                continue;
            };
            routes.push(self.materialize(key, route));
            if routes.len() == limit {
                return Ok(RouteOwnerPage {
                    next_cursor: routes.last().map(|route| route.key.0.clone()),
                    routes,
                    snapshot_epoch: None,
                });
            }
        }
        Ok(RouteOwnerPage {
            routes,
            next_cursor: None,
            snapshot_epoch: None,
        })
    }

    fn list_in_scope(&self, scope: &NamespaceScope) -> Vec<ObjectRoute> {
        self.scope_index
            .get(scope)
            .into_iter()
            .flat_map(|keys| keys.keys())
            .filter_map(|key| {
                self.routes
                    .get(key.as_ref())
                    .map(|route| self.materialize(key, route))
            })
            .collect()
    }

    fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Vec<ObjectRoute> {
        let Some(keys) = self.reuse_index.get(&reuse_fingerprint(reuse)) else {
            return Vec::new();
        };
        keys.iter()
            .filter_map(|key| {
                let route = self.routes.get(key.as_ref())?;
                let restored = self.materialize(key, route);
                route_reuse_identity(&restored)
                    .ok()
                    .filter(|identity| identity == reuse)
                    .map(|_| restored)
            })
            .collect()
    }

    fn compare_and_swap(
        &mut self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> CasResult {
        let current_version = self.routes.get(key.0.as_str()).map(|route| route.version);
        let marker = self.delete_marker(key);
        let matches = match (expected, current_version, marker) {
            (None, None, _) => true,
            (Some(version), Some(current), _) => current == version,
            (Some(version), None, Some(marker)) => marker == version,
            _ => false,
        };
        let marker_blocked = self.delete_marker_blocks_insert(key, next);
        if !matches || marker_blocked {
            if marker_blocked {
                <dyn RouteMetricsSink>::delete_marker_event("blocked_stale_route", 1);
            }
            let delete_version = if current_version.is_none() {
                marker
            } else {
                None
            };
            let result = CasResult {
                applied: false,
                current: self.get(key),
                delete_version,
                version_floor: None,
            };
            <dyn RouteMetricsSink>::cas_outcome(&result);
            return result;
        }

        let applied_delete_version = self.apply_update(key, next, expected);
        let result = CasResult {
            applied: true,
            current: next
                .filter(|route| route.state != RouteState::Tombstone)
                .cloned(),
            delete_version: applied_delete_version,
            version_floor: None,
        };
        <dyn RouteMetricsSink>::cas_outcome(&result);
        result
    }

    fn compare_and_swap_many(&mut self, requests: &[RouteCasRequest]) -> Vec<CasResult> {
        requests
            .iter()
            .map(|request| {
                self.compare_and_swap(&request.key, request.expected, request.next.as_ref())
            })
            .collect()
    }

    fn replace(&mut self, key: &ObjectKey, next: Option<&ObjectRoute>) {
        if self.replace_is_stale(key, None, next) {
            if self.delete_marker_blocks_insert(key, next) {
                <dyn RouteMetricsSink>::delete_marker_event("blocked_stale_route", 1);
            }
            return;
        }
        self.apply_update(key, next, None);
    }

    fn replace_many(&mut self, requests: &[RouteCasRequest]) {
        for request in requests {
            if self.replace_is_stale(&request.key, request.expected, request.next.as_ref()) {
                if self.delete_marker_blocks_insert(&request.key, request.next.as_ref()) {
                    <dyn RouteMetricsSink>::delete_marker_event("blocked_stale_route", 1);
                }
                continue;
            }
            self.apply_update(&request.key, request.next.as_ref(), request.expected);
        }
    }

    fn record_delete_marker_state(&self) {
        let snapshot = self.delete_markers.snapshot();
        <dyn RouteMetricsSink>::delete_marker_state(
            snapshot.entries as u64,
            snapshot.accounted_bytes as u64,
            snapshot.budget_bytes as u64,
        );
    }
}

impl LocalRouteTable {
    #[cfg(test)]
    fn with_suspect_budget(budget: usize) -> Self {
        Self {
            suspect_budget: Some(budget),
            ..Self::default()
        }
    }

    fn clear_suspect(&mut self, key: &ObjectKey) {
        if let Some(marker) = self.suspects.remove(key) {
            self.suspect_bytes = self.suspect_bytes.saturating_sub(marker.accounted_bytes);
        }
    }

    pub(crate) fn with_delete_marker_budget(budget_bytes: usize) -> Self {
        Self {
            delete_markers: DeleteMarkerStore::new(budget_bytes),
            ..Self::default()
        }
    }

    fn materialize(&self, key: &Arc<str>, route: &StoredRoute) -> ObjectRoute {
        route.to_route(&self.intern, key.as_ref())
    }

    pub(crate) fn get_presence(&self, key: &ObjectKey) -> RouteAuthorityPresence {
        let (live_version, non_active_version) = match self.routes.get(key.0.as_str()) {
            Some(route) if route.state == RouteState::Active => (Some(route.version), None),
            Some(route) => (None, Some(route.version)),
            None => (None, None),
        };
        RouteAuthorityPresence {
            live_version,
            delete_version: match (self.delete_marker(key), non_active_version) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            },
        }
    }

    fn contains_readable_many(&self, keys: &[ObjectKey], readable: &ReadableOwners) -> Vec<bool> {
        keys.iter()
            .map(|key| match self.routes.get(key.0.as_str()) {
                None => false,
                Some(route) => route.has_readable_replica(&self.intern, readable),
            })
            .collect()
    }

    fn quarantine_unreadable_routes(&mut self, keys: &[ObjectKey], readable: &ReadableOwners) {
        for key in keys {
            let map_key = key.0.as_str();
            let readable_now = self
                .routes
                .get(map_key)
                .is_some_and(|stored| stored.has_readable_replica(&self.intern, readable));
            if readable_now {
                self.clear_suspect(key);
                continue;
            }
            let Some(version) = self.routes.get(map_key).map(|stored| stored.version) else {
                continue;
            };
            if self
                .suspects
                .get(key)
                .is_some_and(|marker| marker.version == version)
            {
                continue;
            }
            let route = {
                let stored = self.routes.get(map_key).expect("route is present");
                stored.to_route(&self.intern, map_key)
            };
            if !route_is_suspect(&route, readable) {
                self.clear_suspect(key);
                continue;
            }
            let accounted_bytes = suspect_route_bytes(key, &route);
            self.clear_suspect(key);
            self.suspects.insert(
                key.clone(),
                SuspectRoute {
                    version,
                    accounted_bytes,
                },
            );
            self.suspect_bytes = self.suspect_bytes.saturating_add(accounted_bytes);
            while self.suspect_bytes > self.suspect_budget.unwrap_or(DEFAULT_SUSPECT_BUDGET_BYTES) {
                let Some((old_key, marker)) = self.suspects.pop_front() else {
                    break;
                };
                self.suspect_bytes = self.suspect_bytes.saturating_sub(marker.accounted_bytes);
                let old_map_key = old_key.0.as_str();
                let evict = self
                    .routes
                    .get(old_map_key)
                    .is_some_and(|current| current.version == marker.version)
                    && {
                        let stored = self
                            .routes
                            .get(old_map_key)
                            .expect("version-matched route is present");
                        route_is_suspect(&stored.to_route(&self.intern, old_map_key), readable)
                    };
                if evict {
                    self.apply_update(&old_key, None, None);
                }
            }
        }
    }

    fn allocation_reference_state(
        &self,
        identity: &AllocationRouteIdentity,
    ) -> Result<AllocationRouteReferenceState> {
        if identity.allocation_id == 0 {
            return Ok(AllocationRouteReferenceState::Conflict);
        }
        let Some(start) = alloc_key_for(&self.intern, identity) else {
            return Ok(AllocationRouteReferenceState::Absent);
        };
        let Some(keys) = self.allocation_start_index.get(&start) else {
            return Ok(AllocationRouteReferenceState::Absent);
        };
        let mut saw_exact = false;
        for key in keys.iter() {
            let route = self.routes.get(key.as_ref()).ok_or_else(|| {
                StoreError::InvalidState(format!(
                    "allocation reverse index references missing route {key}"
                ))
            })?;
            match route.allocation_match(&self.intern, identity) {
                AllocationMatch::Conflict => return Ok(AllocationRouteReferenceState::Conflict),
                AllocationMatch::MissingStart => {
                    return Err(StoreError::InvalidState(format!(
                        "allocation reverse index route {key} does not reference the indexed start"
                    )))
                }
                AllocationMatch::Exact => saw_exact = true,
            }
        }
        Ok(if saw_exact {
            AllocationRouteReferenceState::Exact
        } else {
            AllocationRouteReferenceState::Conflict
        })
    }

    fn allocation_reference_key(
        &self,
        identity: &AllocationRouteIdentity,
    ) -> Result<AllocationRouteReference> {
        if identity.allocation_id == 0 {
            return Ok(AllocationRouteReference::conflict());
        }
        let Some(start) = alloc_key_for(&self.intern, identity) else {
            return Ok(AllocationRouteReference::absent());
        };
        let Some(keys) = self.allocation_start_index.get(&start) else {
            return Ok(AllocationRouteReference::absent());
        };
        let mut exact_key = None;
        for key in keys.iter() {
            let route = self.routes.get(key.as_ref()).ok_or_else(|| {
                StoreError::InvalidState(format!(
                    "allocation reverse index references missing route {key}"
                ))
            })?;
            if route.state != RouteState::Active {
                continue;
            }
            match route.allocation_match(&self.intern, identity) {
                AllocationMatch::Conflict => return Ok(AllocationRouteReference::conflict()),
                AllocationMatch::MissingStart => {
                    return Err(StoreError::InvalidState(format!(
                        "allocation reverse index route {key} does not reference the indexed start"
                    )))
                }
                AllocationMatch::Exact => {
                    if exact_key
                        .replace(ObjectKey::new(key.as_ref().to_string()))
                        .is_some()
                    {
                        return Ok(AllocationRouteReference::conflict());
                    }
                }
            }
        }
        Ok(match exact_key {
            Some(key) => AllocationRouteReference::exact(key),
            None => AllocationRouteReference::absent(),
        })
    }

    fn replace_is_stale(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> bool {
        match next {
            Some(route) => {
                if route.state == RouteState::Tombstone {
                    return self
                        .routes
                        .get(key.0.as_str())
                        .is_some_and(|current| current.version > route.version)
                        || self
                            .delete_marker(key)
                            .is_some_and(|marker| marker >= route.version);
                }
                self.routes
                    .get(key.0.as_str())
                    .is_some_and(|current| route.version < current.version)
                    || self
                        .delete_marker(key)
                        .is_some_and(|marker| route.version <= marker)
            }
            None => expected.is_some_and(|version| {
                self.routes
                    .get(key.0.as_str())
                    .is_some_and(|current| current.version > version)
            }),
        }
    }

    fn delete_marker_blocks_insert(&self, key: &ObjectKey, next: Option<&ObjectRoute>) -> bool {
        let Some(route) = next else {
            return false;
        };
        route.state != RouteState::Tombstone
            && self
                .delete_marker(key)
                .is_some_and(|marker| route.version <= marker)
    }

    fn apply_update(
        &mut self,
        key: &ObjectKey,
        next: Option<&ObjectRoute>,
        delete_version: Option<RouteVersion>,
    ) -> Option<RouteVersion> {
        let stored_key = self
            .routes
            .get_key_value(key.0.as_str())
            .map(|(stored_key, _)| stored_key.clone())
            .unwrap_or_else(|| Arc::<str>::from(key.0.as_str()));
        let old_pairs = self
            .routes
            .get(key.0.as_str())
            .map(|route| route.gauge_replicas(&self.intern));
        let next_live = next.filter(|route| route.state != RouteState::Tombstone);
        // Identical mirrors must preserve the original FIFO age.
        let identical_mirror = self.routes.get(key.0.as_str()).is_some_and(|old| {
            next_live.is_some_and(|next| old.to_route(&self.intern, key.0.as_str()) == *next)
        });
        if !identical_mirror {
            self.clear_suspect(key);
        }
        let next_pairs = next_live.map(|route| {
            route
                .replicas
                .iter()
                .map(|replica| (replica.owner.clone(), replica.tier))
                .collect::<Vec<_>>()
        });
        self.gauges
            .update_resolved(key, old_pairs.as_deref(), next_pairs.as_deref());

        let old_owners = self
            .routes
            .get(key.0.as_str())
            .map(|route| route.owner_keys())
            .unwrap_or_default();
        let mut new_route =
            next_live.map(|route| StoredRoute::commit(&mut self.intern, &stored_key, route));
        let new_owners = new_route
            .as_ref()
            .map(|route| route.owner_keys())
            .unwrap_or_default();
        self.bump_owner_epochs(&old_owners, &new_owners);

        if self.routes.contains_key(key.0.as_str()) {
            self.remove_indexes(key.0.as_str());
        }

        let result = match next {
            Some(route) if route.state == RouteState::Tombstone => {
                if let Some(previous) = self.routes.remove(key.0.as_str()) {
                    previous.release_names(&mut self.intern);
                }
                self.record_delete_marker(key, route.version);
                Some(route.version)
            }
            Some(route) => {
                let committed = new_route.take().expect("live route was committed");
                if let Some(previous) = self.routes.insert(stored_key.clone(), committed) {
                    previous.release_names(&mut self.intern);
                }
                if self.delete_markers.remove_if_older(key, route.version) {
                    <dyn RouteMetricsSink>::delete_marker_event("superseded", 1);
                    self.record_delete_marker_state();
                }
                self.insert_indexes(&stored_key);
                None
            }
            None => {
                let version = self
                    .routes
                    .get(key.0.as_str())
                    .map(|route| route.version)
                    .into_iter()
                    .chain(delete_version)
                    .max();
                if let Some(previous) = self.routes.remove(key.0.as_str()) {
                    previous.release_names(&mut self.intern);
                }
                if let Some(version) = version {
                    self.record_delete_marker(key, version);
                    return self.finish_epoch_prune(&old_owners, Some(version));
                }
                version
            }
        };
        self.finish_epoch_prune(&old_owners, result)
    }

    fn finish_epoch_prune(
        &mut self,
        old_owners: &BTreeSet<OwnerKey>,
        result: Option<RouteVersion>,
    ) -> Option<RouteVersion> {
        for owner in old_owners {
            if !self.owner_index.contains_key(owner) {
                self.owner_epochs.remove(owner);
            }
        }
        result
    }

    fn record_delete_marker(&mut self, key: &ObjectKey, version: RouteVersion) {
        let evicted_count = self.delete_markers.record(key, version);
        if evicted_count != 0 {
            <dyn RouteMetricsSink>::delete_marker_event("capacity_evicted", evicted_count as u64);
        }
        self.record_delete_marker_state();
    }

    fn bump_owner_epochs(&mut self, old: &BTreeSet<OwnerKey>, next: &BTreeSet<OwnerKey>) {
        let mut owners = old.clone();
        owners.extend(next.iter().copied());
        for owner in owners {
            self.owner_epoch_clock = self.owner_epoch_clock.wrapping_add(1);
            if self.owner_epoch_clock == 0 {
                self.owner_epoch_clock = 1;
            }
            self.owner_epochs.insert(owner, self.owner_epoch_clock);
        }
    }

    fn insert_indexes(&mut self, key: &Arc<str>) {
        let route = self
            .routes
            .get(key.as_ref())
            .expect("inserted route is resident");
        for owner in route.owner_keys() {
            self.owner_index
                .entry(owner)
                .or_default()
                .insert(key.clone());
        }
        for start in route.alloc_keys() {
            insert_unique_slot(&mut self.allocation_start_index, start, key);
        }
        if let Some(scope) = route.scope_key(key.as_ref()) {
            let members = self.scope_index.upsert(scope, |_| {}, GrowingMap::default);
            members.insert(key.clone(), ());
            if members.needs_growth() {
                // Only a scheduled move needs an owned lookup key. Never
                // retain a reference into the moving scope directory.
                let scope = route.scope_key(key.as_ref()).expect("scope is present");
                members.schedule(&mut self.growth, move |table| {
                    table.scope_index.get_mut(&scope)
                });
            }
            if self.scope_index.needs_growth() {
                self.scope_index
                    .schedule(&mut self.growth, |table| Some(&mut table.scope_index));
            }
        }
        for device_id in route.cold_devices() {
            self.cold_index
                .entry(device_id.to_owned())
                .or_default()
                .insert(key.clone());
        }
        if let Some(fingerprint) = route.reuse_fingerprint() {
            insert_unique_slot(&mut self.reuse_index, fingerprint, key);
        }
        if self.routes.needs_growth() {
            self.routes
                .schedule(&mut self.growth, |table| Some(&mut table.routes));
        }
        if self.reuse_index.needs_growth() {
            self.reuse_index
                .schedule(&mut self.growth, |table| Some(&mut table.reuse_index));
        }
        if self.allocation_start_index.needs_growth() {
            self.allocation_start_index
                .schedule(&mut self.growth, |table| {
                    Some(&mut table.allocation_start_index)
                });
        }
    }

    fn remove_indexes(&mut self, key: &str) {
        let route = self
            .routes
            .get(key)
            .expect("removed route is still resident");
        let owners = route.owner_keys();
        let starts = route.alloc_keys();
        let scope = route.scope_key(key);
        let fingerprint = route.reuse_fingerprint();
        for owner in owners {
            remove_ordered_index_key(&mut self.owner_index, &owner, key);
        }
        for start in starts {
            remove_unique_slot(&mut self.allocation_start_index, &start, key);
        }
        if let Some(scope) = scope {
            remove_index_key(&mut self.scope_index, &scope, key);
        }
        for device_id in route.cold_devices() {
            if let Some(keys) = self.cold_index.get_mut(device_id) {
                keys.remove(key);
                if keys.is_empty() {
                    self.cold_index.remove(device_id);
                }
            }
        }
        if let Some(fingerprint) = fingerprint {
            remove_unique_slot(&mut self.reuse_index, &fingerprint, key);
        }
    }
}

/// Reverse-index value for an identity that usually names one route.
///
/// Insert and remove keep a single route inline. A second route sharing the
/// allocation start or reuse fingerprint upgrades the slot, and removing back
/// down to one route restores the inline form.
#[derive(Clone)]
enum AllocSlot {
    One(Arc<str>),
    #[allow(clippy::box_collection)]
    Many(Box<BTreeSet<Arc<str>>>),
}

impl AllocSlot {
    fn one(key: Arc<str>) -> Self {
        Self::One(key)
    }

    fn insert(&mut self, key: Arc<str>) {
        match self {
            Self::Many(keys) => {
                keys.insert(key);
            }
            Self::One(existing) if existing.as_ref() == key.as_ref() => {}
            Self::One(_) => {
                let previous = std::mem::replace(self, Self::Many(Box::default()));
                let Self::One(existing) = previous else {
                    unreachable!("unique slot was inline");
                };
                let Self::Many(keys) = self else {
                    unreachable!("unique slot placeholder holds many routes");
                };
                keys.insert(existing);
                keys.insert(key);
            }
        }
    }

    /// Returns true when the slot no longer names any route.
    fn remove(&mut self, key: &str) -> bool {
        let inline = match self {
            Self::One(existing) if existing.as_ref() == key => return true,
            Self::One(_) => return false,
            Self::Many(keys) => {
                keys.remove(key);
                match keys.len() {
                    0 => return true,
                    1 => keys.iter().next().cloned(),
                    _ => None,
                }
            }
        };
        if let Some(only) = inline {
            *self = Self::One(only);
        }
        false
    }

    fn iter(&self) -> AllocSlotIter<'_> {
        match self {
            Self::One(key) => AllocSlotIter::One(Some(key)),
            Self::Many(keys) => AllocSlotIter::Many(keys.iter()),
        }
    }

    #[cfg(test)]
    fn is_inline(&self) -> bool {
        matches!(self, Self::One(_))
    }
}

enum AllocSlotIter<'a> {
    One(Option<&'a Arc<str>>),
    Many(std::collections::btree_set::Iter<'a, Arc<str>>),
}

impl<'a> Iterator for AllocSlotIter<'a> {
    type Item = &'a Arc<str>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(key) => key.take(),
            Self::Many(keys) => keys.next(),
        }
    }
}

fn insert_unique_slot<K: Eq + Hash>(
    index: &mut GrowingMap<K, AllocSlot>,
    identity: K,
    key: &Arc<str>,
) {
    index.upsert(
        identity,
        |slot| slot.insert(key.clone()),
        || AllocSlot::one(key.clone()),
    );
}

fn remove_unique_slot<K: Eq + Hash>(index: &mut GrowingMap<K, AllocSlot>, identity: &K, key: &str) {
    let remove = {
        let Some(slot) = index.get_mut(identity) else {
            return;
        };
        slot.remove(key)
    };
    if remove {
        index.remove(identity);
    }
}

fn remove_ordered_index_key<K: Eq + Hash>(
    index: &mut HashMap<K, BTreeSet<Arc<str>>>,
    identity: &K,
    key: &str,
) {
    let Some(keys) = index.get_mut(identity) else {
        return;
    };
    keys.remove(key);
    if keys.is_empty() {
        index.remove(identity);
    }
}

fn remove_index_key<K: Eq + Hash>(
    index: &mut GrowingMap<K, GrowingMap<Arc<str>, ()>>,
    identity: &K,
    key: &str,
) {
    let Some(keys) = index.get_mut(identity) else {
        return;
    };
    keys.remove(key);
    if keys.is_empty() {
        index.remove(identity);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, ColdBackingState, CompatibilityDescriptor, ReplicaRoute, ReplicaTier,
        RouteState, SegmentName,
    };
    use std::sync::{Arc, Mutex};

    static METRICS_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn suspect_fifo_preserves_routes_until_budget_and_does_not_refresh_failures() {
        let keys = [
            ObjectKey::new("a"),
            ObjectKey::new("b"),
            ObjectKey::new("c"),
        ];
        let routes = keys.each_ref().map(|key| test_route(key, 1));
        let bytes = suspect_route_bytes(&keys[0], &routes[0]);
        let mut table = LocalRouteTable::with_suspect_budget(bytes * 2);
        for (key, route) in keys.iter().zip(&routes) {
            table.replace(key, Some(route));
        }
        table.quarantine_unreadable_routes(&keys[..2], &ReadableOwners::default());
        assert!(table.get(&keys[0]).is_some());
        assert_eq!(table.delete_marker(&keys[0]), None);
        assert!(
            !table
                .compare_and_swap(&keys[0], None, Some(&routes[0]))
                .applied
        );
        table.quarantine_unreadable_routes(&keys[..1], &ReadableOwners::default());
        table.quarantine_unreadable_routes(&keys[2..], &ReadableOwners::default());
        assert!(table.get(&keys[0]).is_none());
        assert_eq!(table.delete_marker(&keys[0]), Some(RouteVersion(1)));
        assert!(table.get(&keys[1]).is_some());
        assert!(table.suspect_bytes <= bytes * 2);
    }

    #[test]
    fn suspect_recovery_and_updates_clear_markers_but_stale_mirrors_do_not() {
        let key = ObjectKey::new("suspect");
        let route = test_route(&key, 2);
        let mut table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        table.replace(&key, Some(&test_route(&key, 1)));
        assert_eq!(table.suspects[&key].version, RouteVersion(2));
        table.replace(&key, Some(&route));
        assert_eq!(table.suspects[&key].version, RouteVersion(2));
        assert!(
            table.contains_readable_many(
                std::slice::from_ref(&key),
                &ReadableOwners::from_runtimes(BTreeSet::from([route.replicas[0].owner.clone()]))
            )[0]
        );
        table.quarantine_unreadable_routes(
            std::slice::from_ref(&key),
            &ReadableOwners::from_runtimes(BTreeSet::from([route.replicas[0].owner.clone()])),
        );
        assert!(table.suspects.is_empty());
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        assert!(
            table
                .compare_and_swap(&key, Some(RouteVersion(2)), Some(&test_route(&key, 3)))
                .applied
        );
        assert!(table.suspects.is_empty());
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        table.replace(&key, None);
        assert!(table.suspects.is_empty());
        assert_eq!(table.suspect_bytes, 0);
    }

    #[test]
    fn suspect_fifo_rechecks_recovered_oldest_and_bounds_retained_routes() {
        let key = ObjectKey::new("recovered");
        let route = test_route(&key, 1);
        let budget = suspect_route_bytes(&key, &route);
        let mut table = LocalRouteTable::with_suspect_budget(budget);
        table.replace(&key, Some(&route));
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        let readable =
            ReadableOwners::from_runtimes(BTreeSet::from([route.replicas[0].owner.clone()]));
        for index in 0..100 {
            let next_key = ObjectKey::new(format!("churn-{index}"));
            let mut next = test_route(&next_key, 1);
            next.replicas[0].owner = ClientRuntimeId::new(format!("owner-{index}"), ClientEpoch(1));
            table.replace(&next_key, Some(&next));
            table.quarantine_unreadable_routes(&[next_key], &readable);
            assert!(table.suspect_bytes <= budget);
            assert!(table.routes.len() <= 2);
            assert_gauges_match_routes(&table);
        }
        assert!(table.get(&key).is_some());
        assert!(table
            .list_by_replica_owner_page_at_epoch(&route.replicas[0].owner, None, 1, None)
            .is_ok());
    }

    fn cold_route(key: &ObjectKey) -> ObjectRoute {
        let mut route = test_route(key, 1);
        route.cold_backing = Some(mooncake_store_core::ColdBackingRoute {
            owner: ClientRuntimeId::new("cold-primary", ClientEpoch(1)),
            cold_tier_id: "disk".into(),
            object_locator: "locator".into(),
            length: 1,
            checksum: None,
            state: ColdBackingState::Materialized,
            replicas: vec![mooncake_store_core::ColdBackingReplica {
                owner: ClientRuntimeId::new("cold-replica", ClientEpoch(1)),
                cold_tier_id: "replica-disk".into(),
                object_locator: "replica-locator".into(),
            }],
        });
        route
    }

    #[test]
    fn cold_device_pages_follow_replacement_and_removal() {
        let mut table = LocalRouteTable::with_suspect_budget(1 << 20);
        let a = ObjectKey::new("device-a");
        let b = ObjectKey::new("device-b");
        for key in [&a, &b] {
            let mut route = cold_route(key);
            route.replicas.clear();
            table.replace(key, Some(&route));
        }
        let first = table.list_by_cold_backing_page("disk", None, 1).unwrap();
        assert_eq!(first.routes[0].key, a);
        table.replace(&a, None);
        let second = table
            .list_by_cold_backing_page("disk", first.next_cursor.as_deref(), 1)
            .unwrap();
        assert_eq!(second.routes[0].key, b);
        assert_eq!(
            table
                .list_by_cold_backing_page("replica-disk", None, 10)
                .unwrap()
                .routes,
            second.routes
        );
        table.replace(&b, Some(&test_route(&b, 2)));
        assert!(table.cold_index.is_empty());
    }

    #[test]
    fn suspect_cold_all_owners_missing_enters_fifo_and_evicts_with_delete_marker() {
        let keys = [ObjectKey::new("cold-a"), ObjectKey::new("cold-b")];
        let routes = keys.each_ref().map(cold_route);
        let budget = suspect_route_bytes(&keys[0], &routes[0]);
        let mut table = LocalRouteTable::with_suspect_budget(budget);
        for (key, route) in keys.iter().zip(&routes) {
            table.replace(key, Some(route));
        }
        assert_eq!(
            table.contains_readable_many(&keys, &ReadableOwners::default()),
            vec![false, false]
        );
        table.quarantine_unreadable_routes(&keys[..1], &ReadableOwners::default());
        assert!(table.suspects.contains_key(&keys[0]));
        assert!(table.get(&keys[0]).is_some());
        table.quarantine_unreadable_routes(&keys[1..], &ReadableOwners::default());
        assert!(table.get(&keys[0]).is_none());
        assert_eq!(table.delete_marker(&keys[0]), Some(RouteVersion(1)));
        assert!(table.get(&keys[1]).is_some());
    }

    #[test]
    fn suspect_cold_any_readable_owner_and_recovered_oldest_are_preserved() {
        let key = ObjectKey::new("cold-recover");
        let route = cold_route(&key);
        let cold = route.cold_backing.as_ref().unwrap();
        for owner in [
            &route.replicas[0].owner,
            &cold.owner,
            &cold.replicas[0].owner,
        ] {
            let readable = ReadableOwners::from_runtimes(BTreeSet::from([owner.clone()]));
            let mut table = LocalRouteTable::with_suspect_budget(suspect_route_bytes(&key, &route));
            table.replace(&key, Some(&route));
            table.quarantine_unreadable_routes(
                std::slice::from_ref(&key),
                &ReadableOwners::default(),
            );
            assert!(table.suspects.contains_key(&key));
            assert_eq!(
                table.contains_readable_many(std::slice::from_ref(&key), &readable),
                vec![true]
            );
            let next_key = ObjectKey::new("cold-pressure");
            let mut next = test_route(&next_key, 1);
            next.replicas[0].owner = ClientRuntimeId::new("pressure-owner", ClientEpoch(1));
            table.replace(&next_key, Some(&next));
            table.quarantine_unreadable_routes(&[next_key], &readable);
            assert!(table.get(&key).is_some());
            assert!(!table.suspects.contains_key(&key));
            table.quarantine_unreadable_routes(std::slice::from_ref(&key), &readable);
            assert!(!table.suspects.contains_key(&key));
        }
    }

    #[test]
    fn suspect_cold_accepts_new_epoch_but_hot_requires_exact_epoch() {
        let key = ObjectKey::new("cold-epoch");
        let mut route = cold_route(&key);
        let cold = route.cold_backing.as_ref().unwrap();
        let readable = ReadableOwners::from_runtimes(BTreeSet::from([ClientRuntimeId::new(
            cold.owner.stable_id.0.clone(),
            ClientEpoch(2),
        )]));
        let mut table = LocalRouteTable::with_suspect_budget(0);
        table.replace(&key, Some(&route));
        assert_eq!(
            table.contains_readable_many(std::slice::from_ref(&key), &readable),
            vec![true]
        );
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &readable);
        assert!(table.get(&key).is_some());
        let older = ReadableOwners::from_runtimes(BTreeSet::from([ClientRuntimeId::new(
            route
                .cold_backing
                .as_ref()
                .unwrap()
                .owner
                .stable_id
                .0
                .clone(),
            ClientEpoch(0),
        )]));
        assert_eq!(
            table.contains_readable_many(std::slice::from_ref(&key), &older),
            vec![false]
        );
        route.cold_backing = None;
        let readable = ReadableOwners::from_runtimes(BTreeSet::from([ClientRuntimeId::new(
            route.replicas[0].owner.stable_id.0.clone(),
            ClientEpoch(2),
        )]));
        table.replace(&key, Some(&route));
        assert_eq!(
            table.contains_readable_many(std::slice::from_ref(&key), &readable),
            vec![false]
        );
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &readable);
        assert!(table.get(&key).is_none());
    }

    #[test]
    fn suspect_pending_cold_requires_readable_hot_and_nof_keeps_recovery_guard() {
        let key = ObjectKey::new("backed");
        for state in [
            ColdBackingState::PendingOffload,
            ColdBackingState::PendingDelete,
        ] {
            let mut route = cold_route(&key);
            route.cold_backing.as_mut().unwrap().state = state;
            let mut table = LocalRouteTable::with_suspect_budget(0);
            table.replace(&key, Some(&route));
            let readable =
                ReadableOwners::from_runtimes(BTreeSet::from([route.replicas[0].owner.clone()]));
            table.quarantine_unreadable_routes(std::slice::from_ref(&key), &readable);
            assert!(table.get(&key).is_some());
            assert_eq!(
                table
                    .contains_readable_many(std::slice::from_ref(&key), &ReadableOwners::default()),
                vec![false]
            );
            table.quarantine_unreadable_routes(
                std::slice::from_ref(&key),
                &ReadableOwners::default(),
            );
            assert!(table.get(&key).is_none());
        }
        for state in [
            ColdBackingState::PendingOffload,
            ColdBackingState::Materialized,
            ColdBackingState::PendingDelete,
        ] {
            let mut route = cold_route(&key);
            route.cold_backing.as_mut().unwrap().state = state;
            route.nof_backing = Some(mooncake_store_core::NofBackingRoute::from_cold(
                route.cold_backing.as_ref().unwrap(),
            ));
            route.cold_backing = None;
            let mut table = LocalRouteTable::with_suspect_budget(0);
            table.replace(&key, Some(&route));
            table.quarantine_unreadable_routes(
                std::slice::from_ref(&key),
                &ReadableOwners::default(),
            );
            assert!(table.get(&key).is_some());
            assert!(table.suspects.is_empty());
            assert_eq!(table.delete_marker(&key), None);
        }
    }

    #[test]
    fn materialized_nof_only_route_is_readable_even_with_empty_readable_set() {
        let key = ObjectKey::new("nof-materialized-only");
        let mut route = cold_route(&key);
        route.replicas.clear();
        route.nof_backing = Some(mooncake_store_core::NofBackingRoute::from_cold(
            route.cold_backing.as_ref().unwrap(),
        ));
        route.cold_backing = None;

        let empty = ReadableOwners::default();
        assert!(empty.route_is_readable(&route));

        let mut table = LocalRouteTable::with_suspect_budget(0);
        table.replace(&key, Some(&route));
        assert_eq!(
            table.contains_and_evict_unreadable(std::slice::from_ref(&key), &empty),
            vec![true]
        );
        assert!(table.get(&key).is_some());
        assert!(table.suspects.is_empty());
        assert_eq!(table.delete_marker(&key), None);
    }

    #[test]
    fn non_materialized_nof_only_route_is_unreadable_without_eviction() {
        let key = ObjectKey::new("nof-non-materialized-only");
        for state in [
            ColdBackingState::PendingOffload,
            ColdBackingState::PendingDelete,
        ] {
            let mut route = cold_route(&key);
            let hot_replica = route.replicas.pop().unwrap();
            route.cold_backing.as_mut().unwrap().state = state;
            let nof = mooncake_store_core::NofBackingRoute::from_cold(
                route.cold_backing.as_ref().unwrap(),
            );
            let nof_owner_readable =
                ReadableOwners::from_runtimes(BTreeSet::from([nof.owner.clone()]));
            route.nof_backing = Some(nof);
            route.cold_backing = None;

            let empty = ReadableOwners::default();
            assert!(!empty.route_is_readable(&route));
            assert!(!nof_owner_readable.route_is_readable(&route));

            let mut table = LocalRouteTable::with_suspect_budget(0);
            table.replace(&key, Some(&route));
            assert_eq!(
                table.contains_and_evict_unreadable(std::slice::from_ref(&key), &empty),
                vec![false]
            );
            assert!(table.get(&key).is_some());
            assert!(table.suspects.is_empty());
            assert_eq!(table.delete_marker(&key), None);

            // Adding a readable hot replica makes the route readable while pending.
            let hot_readable =
                ReadableOwners::from_runtimes(BTreeSet::from([hot_replica.owner.clone()]));
            route.replicas.push(hot_replica);
            table.replace(&key, Some(&route));
            assert!(hot_readable.route_is_readable(&route));
            assert_eq!(
                table.contains_and_evict_unreadable(std::slice::from_ref(&key), &hot_readable),
                vec![true]
            );
        }
    }

    #[test]
    fn deleting_materialized_nof_only_route_is_unreadable_without_eviction() {
        let key = ObjectKey::new("nof-deleting-only");
        let mut route = cold_route(&key);
        route.version = RouteVersion(4);
        route.state = RouteState::Deleting;
        route.replicas.clear();
        let nof =
            mooncake_store_core::NofBackingRoute::from_cold(route.cold_backing.as_ref().unwrap());
        let nof_owner_readable = ReadableOwners::from_runtimes(BTreeSet::from([nof.owner.clone()]));
        route.nof_backing = Some(nof);
        route.cold_backing = None;

        let empty = ReadableOwners::default();
        assert!(!empty.route_is_readable(&route));
        assert!(!nof_owner_readable.route_is_readable(&route));

        let mut table = LocalRouteTable::with_suspect_budget(0);
        table.replace(&key, Some(&route));
        assert_eq!(table.contains_many(std::slice::from_ref(&key)), vec![false]);
        assert_eq!(
            table.contains_and_evict_unreadable(std::slice::from_ref(&key), &empty),
            vec![false]
        );
        assert_eq!(
            table.contains_and_evict_unreadable(std::slice::from_ref(&key), &nof_owner_readable),
            vec![false]
        );
        assert_eq!(
            table.get(&key).map(|stored| stored.state),
            Some(RouteState::Deleting)
        );
        assert!(table.suspects.is_empty());
        assert_eq!(table.delete_marker(&key), None);
        assert_eq!(
            table.get_presence(&key),
            RouteAuthorityPresence {
                live_version: None,
                delete_version: Some(RouteVersion(4)),
            }
        );

        // Deleting non-NoF routes must also remain non-visible without being evicted as suspect.
        let cold_key = ObjectKey::new("cold-deleting");
        let mut deleting_cold = cold_route(&cold_key);
        deleting_cold.version = RouteVersion(5);
        deleting_cold.state = RouteState::Deleting;
        table.replace(&cold_key, Some(&deleting_cold));
        assert_eq!(
            table.contains_and_evict_unreadable(std::slice::from_ref(&cold_key), &empty),
            vec![false]
        );
        assert_eq!(
            table.get(&cold_key).map(|stored| stored.state),
            Some(RouteState::Deleting)
        );
        assert!(table.suspects.is_empty());
    }

    #[test]
    fn suspect_accounting_charges_cold_primary_replica_and_reserved_capacity() {
        let key = ObjectKey::new("cold-large");
        let mut route = cold_route(&key);
        let baseline = suspect_route_bytes(&key, &route);
        let cold = route.cold_backing.as_mut().unwrap();
        cold.owner.stable_id.0.reserve(10_000);
        cold.cold_tier_id.reserve(10_000);
        cold.object_locator.reserve(10_000);
        cold.replicas[0].owner.stable_id.0.reserve(10_000);
        cold.replicas[0].cold_tier_id.reserve(10_000);
        cold.replicas[0].object_locator.reserve(10_000);
        let dynamic_bytes = suspect_route_bytes(&key, &route);
        // suspect_route_bytes() rounds up to 64 bytes, so both sides can differ by up to 63.
        assert!(dynamic_bytes >= baseline + 60_000 - 63);
        let cold = route.cold_backing.as_mut().unwrap();
        let old_capacity = cold.replicas.capacity();
        cold.replicas.reserve(100);
        let additional_bytes = (cold.replicas.capacity() - old_capacity)
            * size_of::<mooncake_store_core::ColdBackingReplica>();
        assert!(suspect_route_bytes(&key, &route) >= dynamic_bytes + additional_bytes - 63);
        // Table insertion clones strings, so qualify retained length as well as spare capacity.
        route
            .cold_backing
            .as_mut()
            .unwrap()
            .object_locator
            .push_str(&"x".repeat(10_000));
        let mut table = LocalRouteTable::with_suspect_budget(baseline);
        table.replace(&key, Some(&route));
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        assert!(table.get(&key).is_none());
        assert_eq!(table.suspect_bytes, 0);
    }

    #[test]
    fn suspect_fifo_preserves_hard_pinned_routes_under_pressure() {
        let key = ObjectKey::new("pinned");
        let mut route = cold_route(&key);
        route.storage_policy = Some(Box::new(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            ..Default::default()
        }));
        let mut table = LocalRouteTable::with_suspect_budget(0);
        table.replace(&key, Some(&route));
        assert_eq!(
            table.contains_readable_many(std::slice::from_ref(&key), &ReadableOwners::default()),
            vec![false]
        );
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        assert!(table.get(&key).is_some());
        assert!(table.suspects.is_empty());
        assert_eq!(table.delete_marker(&key), None);

        // Explicit removal retains its existing force-delete contract.
        table.replace(&key, None);
        assert!(table.get(&key).is_none());
    }

    #[test]
    fn suspect_accounting_charges_large_dynamic_fields_and_oversized_routes() {
        let key = ObjectKey::new("large");
        let mut route = test_route(&key, 1);
        let baseline = suspect_route_bytes(&key, &route);
        route.qos_tier = Some("x".repeat(10_000));
        route.replicas[0].segment_name = SegmentName::new("s".repeat(10_000));
        route.compatibility.capabilities.insert("c".repeat(10_000));
        assert!(suspect_route_bytes(&key, &route) >= baseline + 30_000);
        let mut table = LocalRouteTable::with_suspect_budget(baseline);
        table.replace(&key, Some(&route));
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        assert!(table.get(&key).is_none());
        assert!(table.suspects.is_empty());
        assert_eq!(table.suspect_bytes, 0);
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
            storage_policy: None,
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

    // Above the first background threshold but below the synchronous limit.
    const GROWTH_KEYS: usize = 12_000;

    fn growth_route(i: usize, version: u64) -> ObjectRoute {
        let mut route = test_route(&ObjectKey::new(format!("tenant::k-{i}")), version);
        route.namespace = Some(NamespaceScope::new("tenant", "domain", "set"));
        route.logical_key = Some(format!("k-{i}"));
        route.canonical_key = Some(format!("tenant/domain/set/k-{i}"));
        route.sharing_scope = Some("tenant".into());
        let replica = &mut route.replicas[0];
        replica.segment_offset = i as u64 * 100 + version * 10_000_000;
        replica.offset = Some(replica.segment_offset);
        replica.allocation_id = Some(i as u64 + 1);
        route
    }

    #[test]
    fn reinsertion_preserves_payloads_and_presence_during_growth() {
        let mut table = LocalRouteTable::default();
        for i in 0..GROWTH_KEYS {
            let r = growth_route(i, 1);
            table.replace(&r.key, Some(&r));
        }
        let mut ran = false;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            if ran || !table.routes.migrating() {
                return;
            }
            ran = true;
            for i in (0..GROWTH_KEYS).step_by(3) {
                let key = growth_route(i, 1).key;
                table.replace(&key, None);
                assert_eq!(table.get_presence(&key).live_version, None);
                assert_eq!(
                    table.get_presence(&key).delete_version,
                    Some(RouteVersion(1))
                );
            }
            for i in (0..GROWTH_KEYS).step_by(3) {
                let mut r = growth_route(i, 2);
                let key = r.key.clone();
                r.key = ObjectKey::new(format!("other::{i}"));
                table.replace(&key, Some(&r));
                assert_eq!(table.get(&key).unwrap(), r);
                assert_eq!(table.get_presence(&key).delete_version, None);
            }
        });
        assert!(ran);
        for i in 0..GROWTH_KEYS {
            let v = if i % 3 == 0 { 2 } else { 1 };
            let mut r = growth_route(i, v);
            let key = r.key.clone();
            if v == 2 {
                r.key = ObjectKey::new(format!("other::{i}"));
            }
            assert_eq!(table.get_presence(&key).live_version, Some(r.version));
            assert_eq!(table.get(&key), Some(r));
        }
    }

    #[test]
    fn batch_replace_respects_live_and_deleted_versions_during_growth() {
        let mut table = LocalRouteTable::default();
        for i in 0..GROWTH_KEYS {
            let route = growth_route(i, 3);
            table.replace(&route.key, Some(&route));
        }
        let mut checked = false;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            if checked || !table.routes.migrating() {
                return;
            }
            let live = growth_route(201, 3);
            let req = |version, next| RouteCasRequest {
                key: live.key.clone(),
                expected: Some(RouteVersion(version)),
                next,
            };
            table.replace_many(&[req(2, None), req(3, Some(growth_route(201, 2)))]);
            assert_eq!(table.get(&live.key).as_ref(), Some(&live));
            table.replace_many(&[req(3, None), req(3, Some(live.clone()))]);
            assert!(table.get(&live.key).is_none());
            assert_eq!(table.delete_marker(&live.key), Some(RouteVersion(3)));
            table.replace_many(&[req(3, Some(growth_route(201, 4)))]);
            checked = true;
        });
        assert!(checked);
        let restored = growth_route(201, 4);
        assert_eq!(table.get(&restored.key), Some(restored));
        assert_eq!(table.routes.len(), GROWTH_KEYS);
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn growth_drains_without_writes_and_preserves_owner_pages() {
        let mut table = LocalRouteTable::default();
        for i in 0..GROWTH_KEYS {
            let route = growth_route(i, 1);
            table.replace(&route.key, Some(&route));
        }
        let sample = growth_route(321, 1);
        let scope = sample.namespace.as_ref().unwrap();
        let owner = &sample.replicas[0].owner;
        let first = table.list_by_replica_owner_page(owner, None, 1);
        let cursor = first.next_cursor.as_deref().unwrap();
        let epoch = first.snapshot_epoch.unwrap();
        let mut seen = [false; 4];
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            let active = [
                table.routes.migrating(),
                table.allocation_start_index.migrating(),
                table.scope_index[scope].migrating(),
                table.reuse_index.migrating(),
            ];
            if active != seen && active.iter().any(|v| *v) {
                assert_eq!(table.get(&sample.key).as_ref(), Some(&sample));
            }
            for (flag, now) in seen.iter_mut().zip(active) {
                *flag |= now;
            }
        });
        assert_eq!(seen, [true; 4]);
        assert!(!table.routes.migrating());
        assert!(!table.allocation_start_index.migrating());
        assert!(!table.scope_index[scope].migrating());
        assert!(!table.reuse_index.migrating());
        let page = table
            .list_by_replica_owner_page_at_epoch(owner, Some(cursor), 1, Some(epoch))
            .unwrap();
        assert_eq!(page.snapshot_epoch, Some(epoch));
        assert!(page.routes[0].key.0.as_str() > cursor);
        assert_eq!(table.list_in_scope(scope).len(), GROWTH_KEYS);
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn concurrent_index_growth_preserves_routes_and_secondary_indexes() {
        let mut table = LocalRouteTable::default();
        let mut expected = HashMap::new();
        for i in 0..GROWTH_KEYS {
            let route = growth_route(i, 1);
            table.replace(&route.key, Some(&route));
            expected.insert(i, route);
        }
        let check = |table: &LocalRouteTable, expected: &HashMap<usize, ObjectRoute>| {
            let scope = NamespaceScope::new("tenant", "domain", "set");
            let mut found = table.list_in_scope(&scope);
            found.sort_by(|a, b| a.key.0.cmp(&b.key.0));
            let mut routes: Vec<_> = expected.values().cloned().collect();
            routes.sort_by(|a, b| a.key.0.cmp(&b.key.0));
            assert_eq!(routes, found);
            assert_eq!(table.list_routes().len(), expected.len());
            assert_eq!(table.allocation_start_index.iter().count(), expected.len());
            assert_gauges_match_routes(table);
            for route in expected.values() {
                assert_eq!(table.get(&route.key).as_ref(), Some(route));
                let start = alloc_key_for(
                    &table.intern,
                    &AllocationRouteIdentity {
                        owner: route.replicas[0].owner.clone(),
                        segment_name: route.replicas[0].segment_name.clone(),
                        offset_bytes: route.replicas[0].segment_offset,
                        length_bytes: route.replicas[0].length,
                        allocation_id: route.replicas[0].allocation_id.unwrap(),
                    },
                )
                .unwrap();
                assert!(table.allocation_start_index[&start]
                    .iter()
                    .any(|k| k.as_ref() == route.key.0.as_str()));
                let reuse = route_reuse_identity(route).unwrap();
                assert_eq!(table.list_reuse_candidates(&reuse), vec![route.clone()]);
            }
        };
        let mut steps = 0;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            steps += 1;
            // Exercise old and already-moved entries between guard acquisitions.
            let i = (steps * 1741) % GROWTH_KEYS;
            let route = growth_route(i, steps as u64 + 2);
            if steps % 5 == 0 {
                table.replace(&route.key, None);
                expected.remove(&i);
            } else {
                let version = expected
                    .get(&i)
                    .map(|r| r.version)
                    .or_else(|| table.delete_marker(&route.key));
                assert!(
                    table
                        .compare_and_swap(&route.key, version, Some(&route))
                        .applied
                );
                expected.insert(i, route);
            }
            if steps == 100 {
                check(&table, &expected);
            }
        });
        assert!(steps > 100);
        check(&table, &expected);
    }

    fn insert_range(table: &mut LocalRouteTable, range: std::ops::Range<usize>) {
        for i in range {
            let route = test_route(&ObjectKey::new(format!("tenant::route-{i}")), 1);
            table.replace(&route.key, Some(&route));
        }
    }

    #[test]
    fn list_routes_includes_both_maps_during_migration() {
        let mut table = LocalRouteTable::default();
        insert_range(&mut table, 0..GROWTH_KEYS);
        let mut checked = false;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            let remaining = table.routes.remaining_entries();
            if !checked && (1..=GROWTH_KEYS / 10).contains(&remaining) {
                let routes = table.list_routes();
                assert_eq!(routes.len(), GROWTH_KEYS);
                assert_eq!(routes.capacity(), GROWTH_KEYS);
                let unique: std::collections::HashSet<_> = routes.iter().map(|r| &r.key).collect();
                assert_eq!(unique.len(), GROWTH_KEYS);
                checked = true;
            }
        });
        assert!(checked);
    }

    #[test]
    fn growth_skips_cancelled_batches_and_survives_threshold_churn() {
        // The second eligible table has capacity 28,672 and schedules at 24,576.
        const TRIGGER: usize = 28_672 - 4096;
        for delete_at in 0..=2 {
            let mut table = LocalRouteTable::default();
            insert_range(&mut table, 0..TRIGGER - 1);
            drop(table.take_index_growth());
            let key = ObjectKey::new("tenant::churn");
            let mut starts = 0;
            for version in 1..=8 {
                table.replace(&key, Some(&test_route(&key, version)));
                if delete_at == 0 {
                    table.replace(&key, None);
                    assert!(table.take_index_growth().is_none());
                    continue;
                }
                let work = table.take_index_growth();
                if delete_at == 1 || work.is_none() {
                    table.replace(&key, None);
                }
                if let Some(work) = work {
                    starts += 1;
                    let mut first = true;
                    work.run(|step| {
                        step(&mut table);
                        if first && delete_at == 2 {
                            table.replace(&key, None);
                        }
                        first = false;
                    });
                }
                assert_eq!(table.routes.len(), TRIGGER - 1);
                assert!(table.get(&key).is_none());
            }
            assert_eq!(starts, usize::from(delete_at != 0));
            assert!(!table.routes.migrating());
        }
    }

    #[test]
    fn growth_cancels_when_deletions_overtake_preparation() {
        for delete_before_preflight in [true, false] {
            let mut table = LocalRouteTable::default();
            insert_range(&mut table, 0..GROWTH_KEYS);
            let work = table.take_index_growth().unwrap();
            let mut remove = Some(|table: &mut LocalRouteTable| {
                for i in 1..GROWTH_KEYS {
                    table.replace(&ObjectKey::new(format!("tenant::route-{i}")), None);
                }
            });
            if delete_before_preflight {
                remove.take().unwrap()(&mut table);
            }
            work.run(|step| {
                step(&mut table);
                // Also test deletion between the first preflight and publication.
                if let Some(delete) = remove.take() {
                    delete(&mut table);
                }
                assert!(!table.routes.migrating() && !table.reuse_index.migrating());
            });
            // The original capacity and the ability to schedule must survive.
            insert_range(&mut table, GROWTH_KEYS..2 * GROWTH_KEYS);
            assert!(table.take_index_growth().is_some());
        }
    }

    #[test]
    fn scope_directory_moves_while_members_change_and_scopes_are_reused() {
        let mut table = LocalRouteTable::default();
        let scoped = |i: usize, version| {
            let mut route = growth_route(i, version);
            route.namespace = Some(NamespaceScope::new("tenant", "domain", format!("set-{i}")));
            route
        };
        for i in 0..GROWTH_KEYS {
            let route = scoped(i, 1);
            table.replace(&route.key, Some(&route));
        }
        let mut changed = false;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            if !changed && table.scope_index.migrating() {
                for i in (0..GROWTH_KEYS).step_by(17) {
                    let route = scoped(i, 2);
                    let scope = route.namespace.as_ref().unwrap();
                    table.replace(&route.key, None);
                    assert!(table.list_in_scope(scope).is_empty());
                    table.replace(&route.key, Some(&route));
                }
                changed = true;
            }
        });
        assert!(changed && !table.scope_index.migrating());
        assert_eq!(table.scope_index.len(), GROWTH_KEYS);
        for i in 0..GROWTH_KEYS {
            let route = scoped(i, if i % 17 == 0 { 2 } else { 1 });
            assert_eq!(
                table.list_in_scope(route.namespace.as_ref().unwrap()),
                vec![route]
            );
        }
    }

    #[test]
    fn dropped_work_retries_and_stale_work_cannot_resize_a_replacement() {
        let mut table = LocalRouteTable::default();
        insert_range(&mut table, 0..GROWTH_KEYS);
        drop(table.take_index_growth().unwrap());
        insert_range(&mut table, GROWTH_KEYS..GROWTH_KEYS + 1);
        let stale = table.take_index_growth().unwrap();
        let mut replacement = LocalRouteTable::default();
        insert_range(&mut replacement, 0..GROWTH_KEYS + 100);
        let mut visits = 0;
        stale.run(|step| {
            visits += 1;
            step(&mut replacement);
        });
        // The route and reuse indexes each reject their task on the first visit.
        assert_eq!(visits, 2);
        replacement
            .take_index_growth()
            .unwrap()
            .run(|step| step(&mut replacement));
        assert_eq!(replacement.list_routes().len(), GROWTH_KEYS + 100);
        assert_gauges_match_routes(&replacement);
    }

    #[test]
    fn foreground_can_outgrow_a_pending_resize_and_schedule_the_next_one() {
        let mut table = LocalRouteTable::default();
        insert_range(&mut table, 0..GROWTH_KEYS);
        let stale = table.take_index_growth().unwrap();
        // Simulate a batch passing the old capacity before publication.
        insert_range(&mut table, GROWTH_KEYS..16_000);
        let mut visits = 0;
        stale.run(|step| {
            visits += 1;
            step(&mut table);
        });
        // The route and reuse indexes each reject their task on the first visit.
        assert_eq!(visits, 2);
        insert_range(&mut table, 16_000..26_000);
        let mut steps = 0;
        let mut inserted = false;
        table.take_index_growth().unwrap().run(|step| {
            step(&mut table);
            steps += 1;
            if !inserted && table.routes.migrating() {
                inserted = true;
                // Continue past destination capacity while the source is live.
                insert_range(&mut table, 26_000..60_000);
            }
        });
        assert!(inserted && steps > 1);
        assert_eq!(table.list_routes().len(), 60_000);
        for i in 0..60_000 {
            let key = ObjectKey::new(format!("tenant::route-{i}"));
            assert_eq!(table.get(&key), Some(test_route(&key, 1)));
        }
        assert_gauges_match_routes(&table);
    }

    #[test]
    fn repeated_owner_scope_and_compatibility_changes_preserve_index_contracts() {
        let mut table = LocalRouteTable::default();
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
        assert!(table.owner_index.is_empty() && table.allocation_start_index.is_empty());
        assert!(table.scope_index.is_empty() && table.reuse_index.is_empty());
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
        let mut table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        route.version = RouteVersion(2);
        table.replace(&key, Some(&route));
        let pointer = table
            .routes
            .get_key_value(key.0.as_str())
            .unwrap()
            .0
            .as_ptr();
        assert_eq!(table.routes[key.0.as_str()].key.as_ptr(), pointer);
        let owner_key = owner_key_for(&table.intern, &owner).expect("owner name is interned");
        let start = alloc_key_for(
            &table.intern,
            &mooncake_store_core::AllocationRouteIdentity {
                owner: owner.clone(),
                segment_name: route.replicas[0].segment_name.clone(),
                offset_bytes: route.replicas[0].segment_offset,
                length_bytes: route.replicas[0].length,
                allocation_id: 1,
            },
        )
        .expect("allocation start is interned");
        assert_eq!(
            table.owner_index[&owner_key]
                .iter()
                .next()
                .unwrap()
                .as_ptr(),
            pointer
        );
        assert!(table.allocation_start_index[&start].is_inline());
        assert_eq!(
            table.allocation_start_index[&start]
                .iter()
                .next()
                .unwrap()
                .as_ptr(),
            pointer
        );
        assert_eq!(
            table.scope_index[&scope].keys().next().unwrap().as_ptr(),
            pointer
        );
        assert!(table.reuse_index[&reuse_fingerprint(&reuse)].is_inline());
        assert_eq!(
            table.reuse_index[&reuse_fingerprint(&reuse)]
                .iter()
                .next()
                .unwrap()
                .as_ptr(),
            pointer
        );
        table.replace(&key, None);
        assert!(table.owner_index.is_empty() && table.allocation_start_index.is_empty());
        assert!(table.scope_index.is_empty() && table.reuse_index.is_empty());
    }

    #[test]
    fn unique_slots_stay_inline_for_replicas_and_shrink_after_a_shared_identity() {
        let key = ObjectKey::new("tenant::replicas");
        let mut route = test_route(&key, 1);
        route.replicas[0].allocation_id = Some(1);
        for (offset, allocation_id) in [(64u64, 2u64), (128, 3)] {
            let mut replica = route.replicas[0].clone();
            replica.segment_offset = offset;
            replica.allocation_id = Some(allocation_id);
            route.replicas.push(replica);
        }
        let scope = NamespaceScope::new("tenant", "domain", "set");
        route.namespace = Some(scope.clone());
        route.logical_key = Some("shared-logical".into());
        let mut table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        assert_eq!(table.allocation_start_index.len(), 3);
        assert!(table
            .allocation_start_index
            .values()
            .all(AllocSlot::is_inline));
        let reuse = route_reuse_identity(&route).unwrap();
        assert!(table.reuse_index[&reuse_fingerprint(&reuse)].is_inline());

        let other = ObjectKey::new("tenant::alias");
        let mut alias = test_route(&other, 1);
        alias.namespace = Some(scope);
        alias.logical_key = Some("shared-logical".into());
        alias.replicas[0].segment_offset = route.replicas[0].segment_offset;
        alias.replicas[0].allocation_id = Some(1);
        alias.replicas[0].length = route.replicas[0].length;
        table.replace(&other, Some(&alias));
        let shared = mooncake_store_core::AllocationRouteIdentity {
            owner: route.replicas[0].owner.clone(),
            segment_name: route.replicas[0].segment_name.clone(),
            offset_bytes: route.replicas[0].segment_offset,
            length_bytes: route.replicas[0].length,
            allocation_id: 1,
        };
        let start =
            alloc_key_for(&table.intern, &shared).expect("shared allocation start is interned");
        assert!(!table.allocation_start_index[&start].is_inline());
        assert!(!table.reuse_index[&reuse_fingerprint(&reuse)].is_inline());
        assert_eq!(
            table
                .allocation_route_reference_keys(std::slice::from_ref(&shared))
                .expect("two exact routes conflict")[0]
                .state,
            AllocationRouteReferenceState::Conflict
        );
        let mut found = table.list_reuse_candidates(&reuse);
        found.sort_by(|left, right| left.key.0.cmp(&right.key.0));
        assert_eq!(found.len(), 2);

        table.replace(&other, None);
        assert!(table.allocation_start_index[&start].is_inline());
        assert!(table.reuse_index[&reuse_fingerprint(&reuse)].is_inline());
        assert_eq!(
            table.allocation_start_index[&start]
                .iter()
                .next()
                .map(|item| item.as_ref()),
            Some(key.0.as_str())
        );
        table.replace(&key, None);
        assert!(table.allocation_start_index.is_empty());
        assert!(table.reuse_index.is_empty());
    }

    #[test]
    fn stored_route_preserves_payload_key_and_independent_owned_reads() {
        let key = ObjectKey::new("lookup::key");
        let mut route = test_route(&key, 1);
        route.key = ObjectKey::new("payload::different-key");
        let mut table = LocalRouteTable::default();
        table.replace(&key, Some(&route));
        let mut returned = table.get(&key).unwrap();
        returned.key.0.clear();
        assert_eq!(table.get(&key), Some(route));
        table.replace(&key, None);
        assert!(table.routes.is_empty() && table.owner_index.is_empty());
    }

    #[test]
    fn stored_routes_share_compatibility_without_sharing_returned_mutations() {
        let first_key = ObjectKey::new("shared-compat-first");
        let second_key = ObjectKey::new("shared-compat-second");
        let first = test_route(&first_key, 1);
        let second = test_route(&second_key, 2);
        let mut table = LocalRouteTable::default();
        table.replace(&first_key, Some(&first));
        table.replace(&second_key, Some(&second));
        let mut returned = table.get(&first_key).unwrap();
        returned.compatibility.capabilities.clear();
        assert_eq!(table.get(&first_key), Some(first));
        assert_eq!(table.get(&second_key), Some(second));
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
        let mut table = LocalRouteTable::default();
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
    fn cas_outcomes_are_reported_to_the_event_sink() {
        let _guard = METRICS_TEST_LOCK.lock().unwrap();
        let sink = Arc::new(RecordingRouteMetricsSink::default());
        <dyn RouteMetricsSink>::install(sink.clone());
        let result = CasResult {
            applied: true,
            current: None,
            delete_version: None,
            version_floor: None,
        };

        <dyn RouteMetricsSink>::cas_outcome(&result);

        assert!(sink.cas_outcomes.lock().unwrap().contains(&"ok"));
    }

    #[test]
    fn local_route_table_mutations_own_route_gauge_updates() {
        let key = ObjectKey::new("tenant-a::authority-route");
        let route = test_route(&key, 1);
        let mut table = LocalRouteTable::default();

        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot().objects_by_tenant["tenant-a"], 1);
        assert_eq!(
            table.gauge_snapshot().replicas_by_runtime[&route.replicas[0].owner]["dram"],
            1
        );

        table.replace(&key, None);
        assert_eq!(table.gauge_snapshot(), &RouteGaugeSnapshot::default());
    }

    fn assert_gauges_match_routes(table: &LocalRouteTable) {
        let mut expected = RouteGaugeSnapshot::default();
        for (key, route) in table.routes.iter() {
            let tenant = key
                .split_once("::")
                .or_else(|| key.split_once('/'))
                .map_or("default", |(tenant, _)| tenant);
            *expected
                .objects_by_tenant
                .entry(tenant.to_owned())
                .or_default() += 1;
            for (owner, tier) in route.gauge_replicas(&table.intern) {
                let tier = match tier {
                    mooncake_store_core::ReplicaTier::Dram => "dram",
                    mooncake_store_core::ReplicaTier::Nvme => "nvme",
                    mooncake_store_core::ReplicaTier::File => "file",
                    mooncake_store_core::ReplicaTier::Unknown => "unknown",
                };
                *expected
                    .replicas_by_runtime
                    .entry(owner)
                    .or_default()
                    .entry(tier)
                    .or_default() += 1;
            }
        }
        assert_eq!(table.gauge_snapshot(), &expected);
    }

    #[test]
    fn route_gauges_handle_replays_conflicts_and_delete_markers() {
        let key = ObjectKey::new("tenant-a::replayed");
        let mut route = test_route(&key, 1);
        route.replicas.push(route.replicas[0].clone());
        let mut table = LocalRouteTable::default();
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
        assert_eq!(table.gauge_snapshot(), &before);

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
        assert_eq!(table.gauge_snapshot(), &RouteGaugeSnapshot::default());
        route.state = RouteState::Active;
        route.version = RouteVersion(3);
        table.replace(&key, Some(&route));
        assert_eq!(table.gauge_snapshot(), &RouteGaugeSnapshot::default());

        route.version = RouteVersion(5);
        assert!(table.compare_and_swap(&key, None, Some(&route)).applied);
        assert_gauges_match_routes(&table);
        table.quarantine_unreadable_routes(std::slice::from_ref(&key), &ReadableOwners::default());
        table.replace(&key, None);
        table.replace(&key, None);
        assert_eq!(table.gauge_snapshot(), &RouteGaugeSnapshot::default());
    }

    #[test]
    fn route_gauges_match_full_recount_after_mixed_mutations() {
        use mooncake_store_core::{ClientEpoch, ReplicaTier};

        let mut table = LocalRouteTable::default();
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
                    let expected = table.routes.get(key.0.as_str()).map(|old| old.version);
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
                _ => table.quarantine_unreadable_routes(&[key], &ReadableOwners::default()),
            }
            assert_gauges_match_routes(&table);
        }
    }

    #[test]
    fn route_gauge_cardinality_depends_on_labels_and_cleans_up_at_zero() {
        let mut table = LocalRouteTable::default();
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
        assert_eq!(table.gauge_snapshot(), &RouteGaugeSnapshot::default());
    }

    #[test]
    fn presence_reads_live_delete_and_missing_versions() {
        let live_key = ObjectKey::new("presence-live");
        let deleted_key = ObjectKey::new("presence-deleted");
        let missing_key = ObjectKey::new("presence-missing");
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();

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
        <dyn RouteMetricsSink>::install(sink.clone());
        let key = ObjectKey::new("batch-marker-metric".to_string());
        let route = test_route(&key, 3);
        let mut table = LocalRouteTable::default();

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
        let mut table = LocalRouteTable::default();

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
        let mut table = LocalRouteTable::default();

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
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();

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
        let mut table = LocalRouteTable::default();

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
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();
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
            let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();
        for index in 0..=RouteOwnerPage::DEFAULT_PAGE_SIZE {
            let key = ObjectKey::new(format!("route-{index:04}"));
            table.replace(&key, Some(&test_route(&key, 1)));
        }

        for limit in [0, usize::MAX] {
            let page = table.list_by_replica_owner_page(&owner, None, limit);
            assert_eq!(page.routes.len(), RouteOwnerPage::DEFAULT_PAGE_SIZE);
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
        let mut table = LocalRouteTable::default();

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
        assert!(owner_key_for(&table.intern, &owner)
            .is_none_or(|owner_key| !table.owner_index.contains_key(&owner_key)));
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
        let mut table = LocalRouteTable::default();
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
        let mut table = LocalRouteTable::default();
        table.replace(&key, Some(&route));

        let references = table
            .allocation_route_reference_keys(std::slice::from_ref(&identity))
            .expect("exact identity should have a unique route key");
        assert_eq!(references[0].state, AllocationRouteReferenceState::Exact);
        assert_eq!(references[0].route_key, Some(key));
    }

    #[test]
    fn key_override_pages_keep_owner_order_and_release_the_name_on_delete() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let mut table = LocalRouteTable::default();
        let mut keys = Vec::new();
        for index in 0..3 {
            let key = ObjectKey::new(format!("tenant::logical-{index}"));
            let mut route = test_route(&key, 1);
            route.logical_key = Some(format!("logical-{index}"));
            route.canonical_key = Some(format!("canonical-{index}"));
            table.replace(&key, Some(&route));
            keys.push(key);
        }

        let first = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 2, None)
            .expect("override page establishes an epoch");
        assert_eq!(
            first
                .routes
                .iter()
                .map(|route| route.key.0.as_str())
                .collect::<Vec<_>>(),
            vec!["tenant::logical-0", "tenant::logical-1"]
        );
        let second = table
            .list_by_replica_owner_page_at_epoch(&owner, first.next_cursor.as_deref(), 2, None)
            .expect("override page resumes");
        assert_eq!(
            second
                .routes
                .iter()
                .map(|route| route.key.0.as_str())
                .collect::<Vec<_>>(),
            vec!["tenant::logical-2"]
        );

        for key in &keys {
            table.replace(key, None);
        }
        assert!(owner_key_for(&table.intern, &owner).is_none());
        assert!(table.owner_epochs.is_empty());
        assert!(table.routes.is_empty());
    }

    #[test]
    fn tombstone_without_a_live_route_does_not_keep_a_resident_record() {
        let key = ObjectKey::new("missing-tombstone".to_string());
        let mut tombstone = test_route(&key, 4);
        tombstone.state = RouteState::Tombstone;
        let mut table = LocalRouteTable::default();

        table.replace(&key, Some(&tombstone));

        assert!(table.get(&key).is_none());
        assert!(table.routes.is_empty());
        assert_eq!(table.delete_marker(&key), Some(RouteVersion(4)));
        assert!(owner_key_for(
            &table.intern,
            &ClientRuntimeId::new("owner", ClientEpoch(1))
        )
        .is_none());
        assert!(table.owner_epochs.is_empty());
    }

    #[test]
    fn deleting_the_last_route_drops_the_owner_epoch_with_its_name() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let kept = ObjectKey::new("kept-route".to_string());
        let removed = ObjectKey::new("removed-route".to_string());
        let mut table = LocalRouteTable::default();
        table.replace(&kept, Some(&test_route(&kept, 1)));
        table.replace(&removed, Some(&test_route(&removed, 1)));
        let before = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .expect("live owner has an epoch")
            .snapshot_epoch
            .expect("snapshot returns an epoch");

        table.replace(&removed, None);
        let after = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .expect("remaining route keeps the owner")
            .snapshot_epoch
            .expect("remaining owner still has an epoch");
        assert!(after > before);

        table.replace(&kept, None);
        assert!(table.get(&kept).is_none());
        assert!(owner_key_for(&table.intern, &owner).is_none());
        assert!(table.owner_epochs.is_empty());
    }

    #[test]
    fn hard_pin_survives_unreadable_eviction_until_explicit_delete() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let pinned_key = ObjectKey::new("pinned".to_string());
        let ordinary_key = ObjectKey::new("ordinary".to_string());
        let mut pinned = test_route(&pinned_key, 1);
        pinned.storage_policy = Some(Box::new(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: Vec::new(),
            data_type: String::new(),
        }));
        let ordinary = test_route(&ordinary_key, 1);
        let mut table = LocalRouteTable::with_suspect_budget(0);
        table.replace(&pinned_key, Some(&pinned));
        table.replace(&ordinary_key, Some(&ordinary));

        let readable = ReadableOwners::default();
        let present = table
            .contains_and_evict_unreadable(&[pinned_key.clone(), ordinary_key.clone()], &readable);
        assert_eq!(present, vec![false, false]);
        assert!(table.get(&pinned_key).is_some());
        assert!(table.get(&ordinary_key).is_none());

        table.replace(&pinned_key, None);
        assert!(table.get(&pinned_key).is_none());
        assert!(owner_key_for(&table.intern, &owner).is_none());
    }

    #[test]
    fn owner_page_rejects_a_cursor_after_the_owner_is_reused() {
        let owner = ClientRuntimeId::new("owner", ClientEpoch(1));
        let key_a = ObjectKey::new("a");
        let key_b = ObjectKey::new("b");
        let mut table = LocalRouteTable::default();
        table.replace(&key_a, Some(&test_route(&key_a, 1)));
        table.replace(&key_b, Some(&test_route(&key_b, 1)));

        let first = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .expect("first owner page establishes an epoch");
        let epoch = first.snapshot_epoch.expect("first page returns an epoch");
        let cursor = first.next_cursor.expect("first page has a continuation");

        table.replace(&key_a, None);
        table.replace(&key_b, None);
        assert!(table.owner_epochs.is_empty());

        let key_c = ObjectKey::new("c");
        let key_d = ObjectKey::new("d");
        table.replace(&key_c, Some(&test_route(&key_c, 1)));
        table.replace(&key_d, Some(&test_route(&key_d, 1)));
        let current = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 1, None)
            .expect("reused owner has a fresh snapshot");
        assert!(current.snapshot_epoch.expect("fresh epoch") > epoch);

        let resumed =
            table.list_by_replica_owner_page_at_epoch(&owner, Some(&cursor), 1, Some(epoch));
        assert!(matches!(resumed, Err(StoreError::StaleEpoch(_))));
    }
}

#[cfg(test)]
mod unique_slot_tests {
    use super::AllocSlot;
    use std::sync::Arc;

    #[test]
    fn slot_returns_inline_after_the_second_to_last_route_leaves() {
        let mut slot = AllocSlot::one(Arc::from("a"));
        slot.insert(Arc::from("b"));
        slot.insert(Arc::from("a"));
        slot.insert(Arc::from("c"));
        assert!(!slot.is_inline());
        assert!(!slot.remove("missing"));
        assert!(!slot.remove("b"));
        assert!(!slot.is_inline());
        assert!(!slot.remove("a"));
        assert!(slot.is_inline());
        assert_eq!(slot.iter().next().map(|key| key.as_ref()), Some("c"));
        assert!(slot.remove("c"));
    }
}
