use super::index::Index;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::Hash;
use std::ops::Bound;
use std::sync::Arc;

use mooncake_store_core::{
    route_reuse_identity, AllocationRouteIdentity, AllocationRouteReference,
    AllocationRouteReferenceState, CasResult, ClientRuntimeId, ColdBackingState,
    CompatibilityDescriptor, NamespaceScope, ObjectKey, ObjectRoute, ReplicaRoute, Result,
    ReuseIdentity, RouteCasRequest, RouteState, RouteVersion, StoreError,
};

use super::stored::StoredRoute;
use crate::metrics::record_cas_outcome;
use crate::metrics::{record_delete_marker_event, record_delete_marker_state};
use crate::table::{DeleteMarkerSnapshot, DeleteMarkerStore, RouteGaugeSnapshot};
use crate::{RouteAuthorityPresence, RouteAuthorityRecord};
use crate::{RouteOwnerPage, DEFAULT_ROUTE_OWNER_PAGE_SIZE};

fn route_has_materialized_cold_backing(route: &StoredRoute) -> bool {
    route
        .cold_backing
        .as_ref()
        .is_some_and(|cb| cb.state == ColdBackingState::Materialized)
}

// Compare every input to route_reuse_identity, including the legacy key.
fn same_route_identity(old: &ObjectRoute, new: &ObjectRoute) -> bool {
    old.key == new.key
        && old.namespace == new.namespace
        && old.logical_key == new.logical_key
        && old.canonical_key == new.canonical_key
        && old.sharing_scope == new.sharing_scope
}

// Match AllocationRouteStart without cloning the owner or segment name.
fn same_start(a: &ReplicaRoute, b: &ReplicaRoute) -> bool {
    a.owner == b.owner && a.segment_name == b.segment_name && a.segment_offset == b.segment_offset
}

fn same_index_memberships(old: &ObjectRoute, new: &ObjectRoute) -> bool {
    same_route_identity(old, new)
        && old.replicas.len() == new.replicas.len()
        && old
            .replicas
            .iter()
            .zip(&new.replicas)
            .all(|(a, b)| same_start(a, b))
}

#[derive(Default)]
pub(crate) struct LocalRouteTable {
    // Keep large payloads out of buckets so a split moves only pointers.
    routes: Index<Arc<str>, Box<StoredRoute>>,
    // One bounded template slot; differing descriptors retain their exact values.
    last_compatibility: Option<Arc<CompatibilityDescriptor>>,
    owner_index: BTreeMap<ClientRuntimeId, BTreeSet<Arc<str>>>,
    allocation_start_index: Index<Box<AllocationRouteStart>, Members>,
    owner_epochs: BTreeMap<ClientRuntimeId, u64>,
    scope_index: Index<NamespaceScope, Members>,
    reuse_index: Index<Box<ReuseIdentity>, Members>,
    delete_markers: DeleteMarkerStore,
    gauges: RouteGaugeSnapshot,
}

// Most allocation starts and reuse identities reference a single route.
// Avoid a separate tree allocation until a second distinct member arrives.
#[derive(Default)]
enum Members {
    #[default]
    Empty,
    One(Arc<str>),
    Many(BTreeSet<Arc<str>>),
}

impl Members {
    fn insert(&mut self, key: Arc<str>) {
        match self {
            Self::Empty => *self = Self::One(key),
            Self::One(existing) if *existing != key => {
                *self = Self::Many(BTreeSet::from([existing.clone(), key]));
            }
            Self::One(_) => {}
            Self::Many(keys) => {
                keys.insert(key);
            }
        }
    }

    // The caller removes the entire group when this returns true.
    fn remove_last(&mut self, key: &str) -> bool {
        match self {
            Self::Empty => true,
            Self::One(existing) => existing.as_ref() == key,
            Self::Many(keys) => {
                keys.remove(key);
                if keys.len() == 1 {
                    *self = Self::One(keys.pop_first().unwrap());
                }
                false
            }
        }
    }

    fn iter(&self) -> impl Iterator<Item = &Arc<str>> {
        let one = if let Self::One(key) = self {
            Some(key)
        } else {
            None
        };
        let many = if let Self::Many(keys) = self {
            Some(keys)
        } else {
            None
        };
        one.into_iter().chain(many.into_iter().flatten())
    }
}

/// The reverse index intentionally omits length and generation. Any route at
/// the same physical start with a different identity must block reclamation.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
struct AllocationRouteStart {
    owner: ClientRuntimeId,
    segment_name: mooncake_store_core::SegmentName,
    offset_bytes: u64,
}

impl From<&AllocationRouteIdentity> for AllocationRouteStart {
    fn from(identity: &AllocationRouteIdentity) -> Self {
        Self {
            owner: identity.owner.clone(),
            segment_name: identity.segment_name.clone(),
            offset_bytes: identity.offset_bytes,
        }
    }
}

impl From<&ReplicaRoute> for AllocationRouteStart {
    fn from(replica: &ReplicaRoute) -> Self {
        Self {
            owner: replica.owner.clone(),
            segment_name: replica.segment_name.clone(),
            offset_bytes: replica.segment_offset,
        }
    }
}

impl LocalRouteTable {
    pub(crate) fn gauge_snapshot(&self) -> &RouteGaugeSnapshot {
        &self.gauges
    }

    pub(crate) fn with_delete_marker_budget(budget_bytes: usize) -> Self {
        Self {
            delete_markers: DeleteMarkerStore::new(budget_bytes),
            ..Self::default()
        }
    }

    pub(crate) fn get(&self, key: &ObjectKey) -> Option<ObjectRoute> {
        self.routes.get(key.0.as_str()).map(|x| x.to_route())
    }

    pub(crate) fn get_many(&self, keys: &[ObjectKey]) -> Vec<Option<ObjectRoute>> {
        if keys.len() < 8 {
            return keys.iter().map(|key| self.get(key)).collect();
        }
        self.routes
            .project_many(keys, |_, route| route.map(|x| x.to_route()))
    }

    pub(crate) fn get_record(&self, key: &ObjectKey) -> RouteAuthorityRecord {
        RouteAuthorityRecord {
            route: self.get(key),
            delete_version: self.delete_marker(key),
        }
    }

    pub(crate) fn get_records(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityRecord> {
        if keys.len() < 8 {
            return keys.iter().map(|key| self.get_record(key)).collect();
        }
        self.routes
            .project_many(keys, |key, route| RouteAuthorityRecord {
                route: route.map(|r| r.to_route()),
                delete_version: self.delete_marker(key),
            })
    }

    pub(crate) fn get_presence(&self, key: &ObjectKey) -> RouteAuthorityPresence {
        RouteAuthorityPresence {
            live_version: self.routes.get(key.0.as_str()).map(|route| route.version),
            delete_version: self.delete_marker(key),
        }
    }

    pub(crate) fn get_presence_many(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityPresence> {
        if keys.len() < 8 {
            return keys.iter().map(|key| self.get_presence(key)).collect();
        }
        self.routes
            .project_many(keys, |key, route| RouteAuthorityPresence {
                live_version: route.map(|r| r.version),
                delete_version: self.delete_marker(key),
            })
    }

    pub(crate) fn contains_many(&self, keys: &[ObjectKey]) -> Vec<bool> {
        self.routes.project_many(keys, |_, route| route.is_some())
    }

    pub(crate) fn contains_readable_many(
        &self,
        keys: &[ObjectKey],
        readable: &BTreeSet<ClientRuntimeId>,
    ) -> Vec<bool> {
        self.routes.project_many(keys, |_, route| {
            route.is_some_and(|route| {
                route.replicas.iter().any(|r| readable.contains(&r.owner))
                    || route_has_materialized_cold_backing(route)
            })
        })
    }

    pub(crate) fn evict_unreadable_routes(
        &mut self,
        keys: &[ObjectKey],
        readable: &BTreeSet<ClientRuntimeId>,
    ) {
        for key in keys {
            let dominated = self.routes.get(key.0.as_str()).is_some_and(|route| {
                !route.replicas.iter().any(|r| readable.contains(&r.owner))
                    && !route_has_materialized_cold_backing(route)
            });
            if dominated {
                self.apply_update(key, None, None);
            }
        }
    }

    pub(crate) fn delete_marker(&self, key: &ObjectKey) -> Option<RouteVersion> {
        self.delete_markers.get(key)
    }

    pub(crate) fn delete_markers(&self, keys: &[ObjectKey]) -> Vec<Option<RouteVersion>> {
        self.delete_markers.get_many(keys)
    }

    pub(crate) fn delete_marker_snapshot(&self) -> DeleteMarkerSnapshot {
        self.delete_markers.snapshot()
    }

    pub(crate) fn list_routes(&self) -> Vec<ObjectRoute> {
        let mut routes = Vec::with_capacity(self.routes.len());
        self.routes.visit(|_, route| routes.push(route.to_route()));
        routes
    }

    pub(crate) fn allocation_route_references(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        identities
            .iter()
            .map(|identity| {
                if identity.allocation_id == 0 {
                    return Ok(AllocationRouteReferenceState::Conflict);
                }
                let Some(keys) = self
                    .allocation_start_index
                    .get(&AllocationRouteStart::from(identity))
                else {
                    return Ok(AllocationRouteReferenceState::Absent);
                };
                let mut saw_exact = false;
                for key in keys.iter() {
                    let route = self.routes.get(key).ok_or_else(|| {
                        StoreError::InvalidState(format!(
                            "allocation reverse index references missing route {key}"
                        ))
                    })?;
                    let mut route_has_start = false;
                    for replica in route
                        .replicas
                        .iter()
                        .filter(|replica| identity.matches_replica_start(replica))
                    {
                        route_has_start = true;
                        if !identity.matches_replica(replica) {
                            return Ok(AllocationRouteReferenceState::Conflict);
                        }
                        saw_exact = true;
                    }
                    if !route_has_start {
                        return Err(StoreError::InvalidState(format!(
                            "allocation reverse index route {key} does not reference the indexed start"
                        )));
                    }
                }
                Ok(if saw_exact {
                    AllocationRouteReferenceState::Exact
                } else {
                    AllocationRouteReferenceState::Conflict
                })
            })
            .collect()
    }

    pub(crate) fn allocation_route_reference_keys(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        identities
            .iter()
            .map(|identity| {
                if identity.allocation_id == 0 {
                    return Ok(AllocationRouteReference::conflict());
                }
                let Some(keys) = self
                    .allocation_start_index
                    .get(&AllocationRouteStart::from(identity))
                else {
                    return Ok(AllocationRouteReference::absent());
                };
                let mut exact_key = None;
                for key in keys.iter() {
                    let route = self.routes.get(key).ok_or_else(|| {
                        StoreError::InvalidState(format!(
                            "allocation reverse index references missing route {key}"
                        ))
                    })?;
                    if route.state != RouteState::Active {
                        continue;
                    }
                    let mut route_has_start = false;
                    for replica in route
                        .replicas
                        .iter()
                        .filter(|replica| identity.matches_replica_start(replica))
                    {
                        route_has_start = true;
                        if !identity.matches_replica(replica) {
                            return Ok(AllocationRouteReference::conflict());
                        }
                    }
                    if !route_has_start {
                        return Err(StoreError::InvalidState(format!(
                            "allocation reverse index route {key} does not reference the indexed start"
                        )));
                    }
                    if exact_key.replace(ObjectKey::new(key.to_string())).is_some() {
                        return Ok(AllocationRouteReference::conflict());
                    }
                }
                Ok(match exact_key {
                    Some(key) => AllocationRouteReference::exact(key),
                    None => AllocationRouteReference::absent(),
                })
            })
            .collect()
    }

    pub(crate) fn list_by_replica_owner_page(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> RouteOwnerPage {
        self.list_by_replica_owner_page_at_epoch(owner, cursor, limit, None)
            .expect("unconditional owner page must succeed")
    }

    pub(crate) fn list_by_replica_owner_page_at_epoch(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
        expected_epoch: Option<u64>,
    ) -> Result<RouteOwnerPage> {
        let snapshot_epoch = self.owner_epochs.get(owner).copied().unwrap_or_default();
        if let Some(expected_epoch) = expected_epoch.filter(|epoch| *epoch != snapshot_epoch) {
            return Err(StoreError::StaleEpoch(format!(
                "owner-route snapshot changed for {owner}: expected epoch {expected_epoch}, current epoch {snapshot_epoch}"
            )));
        }
        let Some(keys) = self.owner_index.get(owner) else {
            return Ok(RouteOwnerPage {
                routes: Vec::new(),
                next_cursor: None,
                snapshot_epoch: Some(snapshot_epoch),
            });
        };
        let start = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let limit = if limit == 0 {
            DEFAULT_ROUTE_OWNER_PAGE_SIZE
        } else {
            limit.clamp(1, DEFAULT_ROUTE_OWNER_PAGE_SIZE)
        };
        let mut routes: Vec<ObjectRoute> = Vec::with_capacity(limit);
        for key in keys.range::<str, _>((start, Bound::Unbounded)) {
            let Some(route) = self.routes.get(key) else {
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
            routes.push(route.to_route());
        }
        Ok(RouteOwnerPage {
            routes,
            next_cursor: None,
            snapshot_epoch: Some(snapshot_epoch),
        })
    }

    pub(crate) fn list_in_scope(&self, scope: &NamespaceScope) -> Vec<ObjectRoute> {
        self.scope_index
            .get(scope)
            .into_iter()
            .flat_map(|keys| keys.iter())
            .filter_map(|key| self.routes.get(key).map(|x| x.to_route()))
            .collect()
    }

    pub(crate) fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Vec<ObjectRoute> {
        self.reuse_index
            .get(reuse)
            .into_iter()
            .flat_map(|keys| keys.iter())
            .filter_map(|key| self.routes.get(key).map(|x| x.to_route()))
            .collect()
    }

    pub(crate) fn compare_and_swap(
        &mut self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> CasResult {
        let current = self.get(key);
        let marker = self.delete_marker(key);
        let matches = match (expected, current.as_ref(), marker) {
            (None, None, _) => true,
            (Some(version), Some(route), _) => route.version == version,
            (Some(version), None, Some(marker)) => marker == version,
            _ => false,
        };
        let marker_blocked = self.delete_marker_blocks_insert(key, next);
        if !matches || marker_blocked {
            if marker_blocked {
                record_delete_marker_event("blocked_stale_route", 1);
            }
            let delete_version = if current.is_none() { marker } else { None };
            let result = CasResult {
                applied: false,
                current,
                delete_version,
                version_floor: None,
            };
            record_cas_outcome(&result);
            return result;
        }

        let applied_delete_version = self.apply_update(key, next, expected);
        let result = CasResult {
            applied: true,
            current: next
                .filter(|route| route.state != mooncake_store_core::RouteState::Tombstone)
                .cloned(),
            delete_version: applied_delete_version,
            version_floor: None,
        };
        record_cas_outcome(&result);
        result
    }

    pub(crate) fn compare_and_swap_many(&mut self, requests: &[RouteCasRequest]) -> Vec<CasResult> {
        requests
            .iter()
            .map(|request| {
                self.compare_and_swap(&request.key, request.expected, request.next.as_ref())
            })
            .collect()
    }

    pub(crate) fn replace(&mut self, key: &ObjectKey, next: Option<&ObjectRoute>) {
        if self.replace_is_stale(key, None, next) {
            if self.delete_marker_blocks_insert(key, next) {
                record_delete_marker_event("blocked_stale_route", 1);
            }
            return;
        }
        self.apply_update(key, next, None);
    }

    pub(crate) fn replace_many(&mut self, requests: &[RouteCasRequest]) {
        for request in requests {
            if self.replace_is_stale(&request.key, request.expected, request.next.as_ref()) {
                if self.delete_marker_blocks_insert(&request.key, request.next.as_ref()) {
                    record_delete_marker_event("blocked_stale_route", 1);
                }
                continue;
            }
            self.apply_update(&request.key, request.next.as_ref(), request.expected);
        }
    }

    // Asynchronous mirrors can arrive after a newer publish or delete.
    fn replace_is_stale(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> bool {
        match next {
            Some(route) => {
                if route.state == mooncake_store_core::RouteState::Tombstone {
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
        route.state != mooncake_store_core::RouteState::Tombstone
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
        let previous = self.routes.get_key_value(key.0.as_str());
        let stored_key = previous.map(|(key, _)| key.clone());
        let old = previous.map(|(_, route)| route.to_route());
        let next_live =
            next.filter(|route| route.state != mooncake_store_core::RouteState::Tombstone);
        self.gauges.update(key, old.as_ref(), next_live);
        self.bump_owner_epochs(old.as_ref(), next_live);
        let indexes_current = match (old.as_ref(), next_live, stored_key.as_ref()) {
            (Some(prev), Some(new), Some(stored)) => {
                same_index_memberships(prev, new)
                    || self.update_replica_memberships(stored, prev, new)
            }
            _ => false,
        };
        if let Some(route) = old.as_ref().filter(|_| !indexes_current) {
            self.remove_indexes(key, route);
        }
        match next {
            Some(route) if route.state == mooncake_store_core::RouteState::Tombstone => {
                self.routes.remove_if(key.0.as_str(), |_| true);
                self.record_delete_marker(key, route.version);
                return Some(route.version);
            }
            Some(route) => {
                let compatibility = self
                    .last_compatibility
                    .as_ref()
                    .filter(|existing| existing.as_ref() == &route.compatibility)
                    .cloned()
                    .unwrap_or_else(|| Arc::new(route.compatibility.clone()));
                self.last_compatibility = Some(compatibility.clone());
                let stored_key = stored_key.unwrap_or_else(|| Arc::<str>::from(key.0.as_str()));
                self.routes.insert(
                    stored_key.clone(),
                    Box::new(StoredRoute::new(route, compatibility, stored_key.clone())),
                );
                if self.delete_markers.remove_if_older(key, route.version) {
                    record_delete_marker_event("superseded", 1);
                    self.record_delete_marker_state();
                }
                if !indexes_current {
                    self.insert_indexes(&stored_key, route);
                }
            }
            None => {
                self.routes.remove_if(key.0.as_str(), |_| true);
                if let Some(version) = old
                    .as_ref()
                    .map(|route| route.version)
                    .into_iter()
                    .chain(delete_version)
                    .max()
                {
                    self.record_delete_marker(key, version);
                    return Some(version);
                }
            }
        }
        None
    }

    fn record_delete_marker(&mut self, key: &ObjectKey, version: RouteVersion) {
        let evicted_count = self.delete_markers.record(key, version);
        if evicted_count != 0 {
            record_delete_marker_event("capacity_evicted", evicted_count as u64);
        }
        self.record_delete_marker_state();
    }

    fn record_delete_marker_state(&self) {
        let snapshot = self.delete_markers.snapshot();
        record_delete_marker_state(
            snapshot.entries as u64,
            snapshot.accounted_bytes as u64,
            snapshot.budget_bytes as u64,
        );
    }

    fn bump_owner_epochs(&mut self, old: Option<&ObjectRoute>, next: Option<&ObjectRoute>) {
        if let (None, Some(route)) = (old, next) {
            if let [only] = route.replicas.as_slice() {
                let epoch = self.owner_epochs.entry(only.owner.clone()).or_default();
                *epoch = epoch.wrapping_add(1);
                return;
            }
        }
        let owners = old
            .into_iter()
            .chain(next)
            .flat_map(|route| route.replicas.iter().map(|replica| replica.owner.clone()))
            .collect::<BTreeSet<_>>();
        for owner in owners {
            let epoch = self.owner_epochs.entry(owner).or_default();
            *epoch = epoch.wrapping_add(1);
        }
    }

    // Adjust only changed memberships for small live-to-live updates.
    // The normal path still updates owner epochs, gauges and stored content.
    fn update_replica_memberships(
        &mut self,
        key: &Arc<str>,
        old: &ObjectRoute,
        new: &ObjectRoute,
    ) -> bool {
        if !same_route_identity(old, new) || old.replicas.len().max(new.replicas.len()) > 8 {
            return false;
        }
        let contains = |route: &ObjectRoute, r: &ReplicaRoute| {
            route.replicas.iter().any(|other| same_start(r, other))
        };
        for replica in &old.replicas {
            if !new
                .replicas
                .iter()
                .any(|other| other.owner == replica.owner)
            {
                remove_ordered_index_key(&mut self.owner_index, &replica.owner, key);
            }
            if !contains(new, replica) {
                let start = AllocationRouteStart::from(replica);
                remove_index_key(&mut self.allocation_start_index, &start, key);
            }
        }
        for replica in &new.replicas {
            if !old
                .replicas
                .iter()
                .any(|other| other.owner == replica.owner)
            {
                self.owner_index
                    .entry(replica.owner.clone())
                    .or_default()
                    .insert(key.clone());
            }
            if !contains(old, replica) {
                self.allocation_start_index
                    .get_or_insert_with(
                        Box::new(AllocationRouteStart::from(replica)),
                        Members::default,
                    )
                    .insert(key.clone());
            }
        }
        true
    }

    fn insert_indexes(&mut self, key: &Arc<str>, route: &ObjectRoute) {
        if let [only] = route.replicas.as_slice() {
            self.owner_index
                .entry(only.owner.clone())
                .or_default()
                .insert(key.clone());
            self.allocation_start_index
                .get_or_insert_with(Box::new(AllocationRouteStart::from(only)), Members::default)
                .insert(key.clone());
        } else {
            for owner in route
                .replicas
                .iter()
                .map(|replica| replica.owner.clone())
                .collect::<BTreeSet<_>>()
            {
                self.owner_index
                    .entry(owner)
                    .or_default()
                    .insert(key.clone());
            }
            for start in route
                .replicas
                .iter()
                .map(AllocationRouteStart::from)
                .collect::<BTreeSet<_>>()
            {
                self.allocation_start_index
                    .get_or_insert_with(Box::new(start), Members::default)
                    .insert(key.clone());
            }
        }
        if let Some(scope) = route.namespace.clone() {
            self.scope_index
                .get_or_insert_with(scope, Members::default)
                .insert(key.clone());
        }
        if let Ok(reuse) = route_reuse_identity(route) {
            self.reuse_index
                .get_or_insert_with(Box::new(reuse), Members::default)
                .insert(key.clone());
        }
    }

    fn remove_indexes(&mut self, key: &ObjectKey, route: &ObjectRoute) {
        for owner in route
            .replicas
            .iter()
            .map(|replica| replica.owner.clone())
            .collect::<BTreeSet<_>>()
        {
            remove_ordered_index_key(&mut self.owner_index, &owner, key.0.as_str());
        }
        for start in route
            .replicas
            .iter()
            .map(AllocationRouteStart::from)
            .collect::<BTreeSet<_>>()
        {
            remove_index_key(&mut self.allocation_start_index, &start, key.0.as_str());
        }
        if let Some(scope) = route.namespace.as_ref() {
            remove_index_key(&mut self.scope_index, scope, key.0.as_str());
        }
        if let Ok(reuse) = route_reuse_identity(route) {
            remove_index_key(&mut self.reuse_index, &reuse, key.0.as_str());
        }
    }
}

fn remove_ordered_index_key<K: Ord>(
    index: &mut BTreeMap<K, BTreeSet<Arc<str>>>,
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

fn remove_index_key<K, Q>(index: &mut Index<K, Members>, identity: &Q, key: &str)
where
    K: Ord + Hash + std::borrow::Borrow<Q>,
    Q: Ord + Hash + ?Sized,
{
    index.remove_if(identity, |keys| keys.remove_last(key));
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, CompatibilityDescriptor, ReplicaRoute, ReplicaTier, RouteState, SegmentName,
    };
    use std::sync::{Arc, Mutex};

    use crate::metrics::record_cas_outcome;

    use crate::{set_route_metrics_sink, RouteMetricsSink};

    static METRICS_TEST_LOCK: Mutex<()> = Mutex::new(());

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

    #[test]
    fn changed_starts_preserve_shared_members_and_invalidate_pages() {
        let mut t = LocalRouteTable::default();
        let k = ObjectKey::new("tenant::first");
        let other = ObjectKey::new("tenant::second");
        let mut a = test_route(&k, 1);
        a.replicas[0].allocation_id = Some(5);
        a.namespace = Some(NamespaceScope::new("tenant", "domain", "set"));
        a.logical_key = Some("shared".into());
        let mut b = a.clone();
        b.key = other.clone();
        let first = a.replicas[0].clone();
        a.replicas.push(first.clone());
        t.replace(&k, Some(&a));
        t.replace(&other, Some(&b));
        let old = AllocationRouteStart::from(&first);
        let epoch = t
            .list_by_replica_owner_page(&first.owner, None, 10)
            .snapshot_epoch;
        let mut moved = first.clone();
        moved.segment_offset = 8192;
        moved.offset = Some(8192);
        moved.owner = ClientRuntimeId::new("next", ClientEpoch(2));
        let start = AllocationRouteStart::from(&moved);
        a.version = RouteVersion(2);
        a.replicas = vec![moved.clone(), first.clone(), moved.clone()];
        t.replace(&k, Some(&a));
        assert_eq!(
            t.allocation_start_index.get(&old).unwrap().iter().count(),
            2
        );
        assert_eq!(
            t.allocation_start_index.get(&start).unwrap().iter().count(),
            1
        );
        assert!(t
            .list_by_replica_owner_page_at_epoch(&first.owner, None, 10, epoch)
            .is_err());
        assert_eq!(
            t.list_by_replica_owner_page(&moved.owner, None, 10).routes,
            vec![a.clone()]
        );
        a.version = RouteVersion(3);
        a.replicas = vec![moved.clone(), moved.clone()];
        t.replace(&k, Some(&a));
        assert_eq!(
            t.allocation_start_index.get(&old).unwrap().iter().count(),
            1
        );
        assert_eq!(
            t.list_by_replica_owner_page(&first.owner, None, 10).routes,
            vec![b.clone()]
        );
        let reuse = route_reuse_identity(&a).unwrap();
        assert!(t.list_reuse_candidates(&reuse).contains(&a));
        let scope = a.namespace.clone().unwrap();
        a.version = RouteVersion(4);
        a.replicas = vec![first.clone(); 9];
        t.replace(&k, Some(&a));
        assert!(t.allocation_start_index.get(&start).is_none());
        assert_eq!(
            t.allocation_start_index.get(&old).unwrap().iter().count(),
            2
        );
        a.namespace = Some(NamespaceScope::new("other", "x", "new"));
        a.logical_key = Some("renamed".into());
        a.version = RouteVersion(5);
        a.replicas = vec![moved];
        t.replace(&k, Some(&a));
        assert!(!t.list_reuse_candidates(&reuse).contains(&a));
        assert_eq!(t.list_in_scope(&scope), vec![b]);
        t.replace(&k, None);
        t.replace(&other, None);
        assert!(t.owner_index.is_empty() && t.allocation_start_index.is_empty());
    }
    #[test]
    fn stable_memberships_publish_new_contents_and_invalidate_pages() {
        let mut table = LocalRouteTable::default();
        let key = ObjectKey::new("tenant::stable");
        let mut old = test_route(&key, 1);
        old.namespace = Some(NamespaceScope::new("tenant", "domain", "set"));
        old.logical_key = Some("stable".into());
        table.replace(&key, Some(&old));
        let owner = old.replicas[0].owner.clone();
        let epoch = table
            .list_by_replica_owner_page_at_epoch(&owner, None, 10, None)
            .unwrap()
            .snapshot_epoch;
        let mut next = old.clone();
        next.version = RouteVersion(2);
        next.replicas[0].checksum = Some(99);
        next.replicas[0].allocation_id = Some(99);
        assert!(same_index_memberships(&old, &next));
        table.replace(&key, Some(&next));
        assert!(table
            .list_by_replica_owner_page_at_epoch(&owner, None, 10, epoch)
            .is_err());
        let reuse = route_reuse_identity(&next).unwrap();
        assert_eq!(table.list_reuse_candidates(&reuse), vec![next.clone()]);
        let start = AllocationRouteStart::from(&next.replicas[0]);
        let mut moved = next.clone();
        moved.version = RouteVersion(3);
        moved.replicas[0].segment_offset += 4096;
        assert!(!same_index_memberships(&next, &moved));
        table.replace(&key, Some(&moved));
        assert!(table.allocation_start_index.get(&start).is_none());
        assert_eq!(
            table.list_in_scope(moved.namespace.as_ref().unwrap()),
            vec![moved.clone()]
        );
        let mut renamed = moved.clone();
        renamed.version = RouteVersion(4);
        renamed.sharing_scope = Some("other".into());
        assert!(!same_index_memberships(&moved, &renamed));
        table.replace(&key, Some(&renamed));
        assert!(table.list_reuse_candidates(&reuse).is_empty());
        table.replace(&key, None);
        assert!(
            table.routes.is_empty()
                && table.allocation_start_index.is_empty()
                && table.reuse_index.is_empty()
        );
    }

    #[test]
    fn batched_projections_match_scalar_reads_across_boundaries() {
        let mut table = LocalRouteTable::default();
        let keys: Vec<_> = (0..65)
            .map(|i| ObjectKey::new(format!("tenant::key-{}", i % 13)))
            .collect();
        assert_eq!(table.contains_many(&keys), vec![false; keys.len()]);
        for (i, key) in keys.iter().take(11).enumerate() {
            let mut route = test_route(key, i as u64 + 1);
            if i == 1 {
                route.cold_backing = Some(mooncake_store_core::ColdBackingRoute {
                    owner: route.replicas[0].owner.clone(),
                    cold_tier_id: "cold".into(),
                    object_locator: "object".into(),
                    length: 100,
                    checksum: Some(42),
                    state: ColdBackingState::Materialized,
                    replicas: vec![],
                });
            }
            table.replace(key, Some(&route));
            if i % 3 == 2 {
                table.replace(key, None);
            }
        }
        for n in 0..=keys.len() {
            let batch = &keys[..n];
            assert_eq!(
                table.get_records(batch),
                batch
                    .iter()
                    .map(|k| table.get_record(k))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                table.contains_readable_many(batch, &BTreeSet::new()),
                batch.iter().map(|k| k == &keys[1]).collect::<Vec<_>>()
            );
            assert_eq!(
                table.get_many(batch),
                batch.iter().map(|k| table.get(k)).collect::<Vec<_>>()
            );
            assert_eq!(
                table.contains_many(batch),
                batch
                    .iter()
                    .map(|k| table.get(k).is_some())
                    .collect::<Vec<_>>()
            );
            let expected = batch
                .iter()
                .map(|k| table.get_presence(k))
                .collect::<Vec<_>>();
            assert_eq!(table.get_presence_many(batch), expected);
        }
    }

    #[test]
    fn incremental_indexes_match_rebuilding_from_live_routes() {
        let mut table = LocalRouteTable::default();
        let mut live = BTreeMap::new();
        let mut seed = 0x5eed_u64;
        let mut draw = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for version in 1..=2048 {
            let key = ObjectKey::new(format!("tenant::{}", draw() % 48));
            let mut route = live
                .remove(&key)
                .unwrap_or_else(|| test_route(&key, version));
            route.version = RouteVersion(version);
            let mut replica = route.replicas[0].clone();
            replica.allocation_id = Some(version);
            let mutation = draw() % 12;
            match mutation {
                0 => route.state = RouteState::Tombstone,
                1 => route.replicas[0].checksum = Some(version),
                2 => route.replicas[0].allocation_id = Some(version),
                3 => route.replicas[0].segment_offset = (draw() % 8) * 128,
                4 => {
                    route.replicas[0].owner = ClientRuntimeId::new("peer", ClientEpoch(draw() % 3))
                }
                5 => route
                    .replicas
                    .resize(if draw() % 2 == 0 { 8 } else { 9 }, replica),
                6 => route.replicas.truncate(1),
                7 => {
                    replica.length += 1;
                    replica.segment_name = SegmentName::new(format!("seg-{}", draw() % 3));
                    route.replicas.push(replica);
                    route.replicas.reverse();
                }
                8 => route.sharing_scope = Some(format!("share-{}", draw() % 4)),
                9 => route.canonical_key = Some(format!("alias-{}", draw() % 3)),
                10 => {
                    route.namespace = Some(NamespaceScope::new(
                        "tenant",
                        "domain",
                        format!("set-{}", draw() % 3),
                    ));
                    route.logical_key = Some(format!("item-{}", draw() % 8));
                }
                _ => {}
            }
            table.replace(&key, (mutation != 11).then_some(&route));
            if mutation > 0 && mutation != 11 {
                live.insert(key, route);
            }
            if version % 32 != 0 {
                continue;
            }
            // A fresh table only inserts, so it cannot take the incremental update path.
            let mut rebuilt = LocalRouteTable::default();
            for (key, route) in &live {
                rebuilt.replace(key, Some(route));
                assert_eq!(table.get(key).as_ref(), Some(route));
            }
            assert_eq!(table.list_routes().len(), live.len());
            assert_eq!(table.owner_index, rebuilt.owner_index);
            assert_eq!(table.gauges, rebuilt.gauges);
            for owner in rebuilt.owner_index.keys() {
                let page = |t: &LocalRouteTable| t.list_by_replica_owner_page(owner, None, 5);
                assert_eq!(page(&table).routes, page(&rebuilt).routes);
                assert_eq!(page(&table).next_cursor, page(&rebuilt).next_cursor);
            }
            fn check<K: Hash + Ord>(a: &Index<K, Members>, b: &Index<K, Members>) {
                assert_eq!(a.len(), b.len());
                b.visit(|k, keys| assert!(keys.iter().eq(a.get(k).unwrap().iter())));
            }
            check(&table.scope_index, &rebuilt.scope_index);
            check(&table.reuse_index, &rebuilt.reuse_index);
            check(
                &table.allocation_start_index,
                &rebuilt.allocation_start_index,
            );
        }
    }

    #[test]
    fn shared_members_survive_split_and_return_to_one_after_removal() {
        let mut table = LocalRouteTable::default();
        let scope = NamespaceScope::new("tenant", "domain", "set");
        let mut routes = Vec::new();
        for i in 0..4096 {
            let key = ObjectKey::new(format!("tenant::shared-{i}"));
            let mut route = test_route(&key, 1);
            route.namespace = Some(scope.clone());
            route.logical_key = Some(format!("logical-{i}"));
            route.replicas[0].segment_offset = i * 128;
            table.replace(&key, Some(&route));
            routes.push(route);
        }
        let mut alias = routes[0].clone();
        alias.key = ObjectKey::new("tenant::alias");
        let reuse = route_reuse_identity(&alias).unwrap();
        let start = AllocationRouteStart::from(&alias.replicas[0]);
        table.replace(&alias.key, Some(&alias));
        assert_eq!(table.list_in_scope(&scope).len(), routes.len() + 1);
        assert_eq!(table.list_reuse_candidates(&reuse).len(), 2);
        assert_eq!(table.allocation_start_index[&start].iter().count(), 2);
        table.replace(&alias.key, None);
        assert_eq!(table.list_reuse_candidates(&reuse), vec![routes[0].clone()]);
        assert_eq!(table.allocation_start_index[&start].iter().count(), 1);
        for route in routes {
            assert_eq!(table.get(&route.key).as_ref(), Some(&route));
            table.replace(&route.key, None);
        }
        assert!(table.scope_index.is_empty() && table.reuse_index.is_empty());
        assert!(table.allocation_start_index.is_empty() && table.routes.is_empty());
    }

    #[test]
    fn repeated_owner_scope_and_compatibility_changes_preserve_index_contracts() {
        let mut table = LocalRouteTable::default();
        let mut expected = std::collections::HashMap::<String, ObjectRoute>::new();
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
        let start = AllocationRouteStart::from(&route.replicas[0]);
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
        assert_eq!(
            table.owner_index[&owner].iter().next().unwrap().as_ptr(),
            pointer
        );
        assert_eq!(
            table.allocation_start_index[&start]
                .iter()
                .next()
                .unwrap()
                .as_ptr(),
            pointer
        );
        assert_eq!(
            table.scope_index[&scope].iter().next().unwrap().as_ptr(),
            pointer
        );
        assert_eq!(
            table.reuse_index[&reuse].iter().next().unwrap().as_ptr(),
            pointer
        );
        table.replace(&key, None);
        assert!(table.owner_index.is_empty() && table.allocation_start_index.is_empty());
        assert!(table.scope_index.is_empty() && table.reuse_index.is_empty());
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
        let stored_first = &table.routes[first_key.0.as_str()];
        let stored_second = &table.routes[second_key.0.as_str()];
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
        table.routes.visit(|key, route| {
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
        });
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
        table.evict_unreadable_routes(std::slice::from_ref(&key), &BTreeSet::new());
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
                _ => table.evict_unreadable_routes(&[key], &BTreeSet::new()),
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
        set_route_metrics_sink(sink.clone());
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
        assert!(!table.owner_index.contains_key(&owner));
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
}
