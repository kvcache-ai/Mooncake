use super::stored::StoredRoute;
use std::cmp::Reverse;
use std::collections::{hash_map::RandomState, BTreeMap, BinaryHeap};
use std::hash::BuildHasher;
use std::ops::Bound;
use std::sync::Arc;

use super::slots::{ordered, Published, SHARDS};
use crate::{RouteOwnerPage, DEFAULT_ROUTE_OWNER_PAGE_SIZE};
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState,
    ClientRuntimeId, NamespaceScope, ObjectKey, Result, ReuseIdentity, RouteState, SegmentName,
    StoreError,
};
use parking_lot::{RwLock, RwLockWriteGuard};

const LANES: usize = 8;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub(super) enum Identity {
    Allocation(ClientRuntimeId, SegmentName, u64),
    Owner(ClientRuntimeId),
    Scope(NamespaceScope),
    Reuse(ReuseIdentity),
}

impl Identity {
    fn width(&self) -> usize {
        match self {
            Self::Allocation(..) => 1,
            _ => LANES,
        }
    }
}

#[derive(Default)]
struct Members {
    routes: BTreeMap<Arc<str>, Published>,
    epoch: u64,
}

// Order offsets directly so sparse allocations need no separate hash table
// for each address page. Tree growth does not rehash the segment's contents.
type Allocations = BTreeMap<u64, AllocationUsers>;

// Project just the information consumed by GC. An allocation can appear more
// than once in a route; it is exact only if every replica at this start agrees.
struct AllocationUse {
    key: Arc<str>,
    active: bool,
    identity: Option<(u64, u64)>,
}
impl AllocationUse {
    fn from_route(
        key: &Arc<str>,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        offset: u64,
        route: &StoredRoute,
    ) -> Self {
        let mut user = Self {
            key: Arc::clone(key),
            active: false,
            identity: None,
        };
        user.update(owner, segment, offset, route);
        user
    }

    fn update(
        &mut self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        offset: u64,
        route: &StoredRoute,
    ) {
        let mut replicas = route.replicas.iter().filter(|r| {
            &r.owner == owner && &r.segment_name == segment && r.segment_offset == offset
        });
        let first = replicas
            .next()
            .expect("allocation link comes from this route");
        self.identity = first
            .allocation_id
            .filter(|&generation| {
                replicas.all(|r| r.length == first.length && r.allocation_id == Some(generation))
            })
            .map(|generation| (first.length, generation));
        self.active = route.state == RouteState::Active;
    }
}
struct AllocationUsers {
    first: AllocationUse,
    others: BTreeMap<Arc<str>, AllocationUse>,
}
impl AllocationUsers {
    fn insert(&mut self, user: AllocationUse) {
        if self.first.key == user.key {
            self.first = user;
        } else {
            self.others.insert(user.key.clone(), user);
        }
    }
    fn remove(&mut self, key: &str) -> bool {
        if self.first.key.as_ref() == key {
            if let Some((_, replacement)) = self.others.pop_first() {
                self.first = replacement;
            } else {
                return true;
            }
        } else {
            self.others.remove(key);
        }
        false
    }
}
#[derive(Default)]
struct Bucket {
    groups: BTreeMap<Identity, Members>,
    segments: BTreeMap<ClientRuntimeId, BTreeMap<SegmentName, Allocations>>,
}
impl Bucket {
    fn get_allocation(&self, id: &AllocationRouteIdentity) -> Option<&AllocationUsers> {
        self.segments
            .get(&id.owner)?
            .get(&id.segment_name)?
            .get(&id.offset_bytes)
    }
    fn insert(&mut self, id: &Identity, key: &Arc<str>, route: &Published) {
        if let Identity::Allocation(owner, seg, pos) = id {
            let user = AllocationUse::from_route(key, owner, seg, *pos, route);
            let allocations = self
                .segments
                .entry(owner.clone())
                .or_default()
                .entry(seg.clone())
                .or_default();
            match allocations.entry(*pos) {
                std::collections::btree_map::Entry::Occupied(mut e) => e.get_mut().insert(user),
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(AllocationUsers {
                        first: user,
                        others: BTreeMap::new(),
                    });
                }
            }
        } else {
            let members = self.groups.entry(id.clone()).or_default();
            members.routes.insert(Arc::clone(key), route.clone());
            if matches!(id, Identity::Owner(_)) {
                members.epoch = members.epoch.wrapping_add(1);
            }
        }
    }

    // The old and new link sets agree on membership. Keep the stored keys,
    // but refresh both the published snapshot and the GC projection: route
    // state, allocation generation and length can change at the same identity.
    fn update(&mut self, id: &Identity, key: &str, route: &Published) {
        if let Identity::Allocation(owner, segment, offset) = id {
            let users = self
                .segments
                .get_mut(owner)
                .and_then(|segments| segments.get_mut(segment))
                .and_then(|allocations| allocations.get_mut(offset))
                .expect("retained allocation link");
            let user = if users.first.key.as_ref() == key {
                &mut users.first
            } else {
                users.others.get_mut(key).expect("retained allocation user")
            };
            user.update(owner, segment, *offset, route);
        } else {
            let members = self.groups.get_mut(id).expect("retained member group");
            *members.routes.get_mut(key).expect("retained group member") = route.clone();
            if matches!(id, Identity::Owner(_)) {
                members.epoch = members.epoch.wrapping_add(1);
            }
        }
    }
    fn remove(&mut self, id: &Identity, key: &str) {
        if let Identity::Allocation(owner, seg, pos) = id {
            let segments = self.segments.get_mut(owner).expect("indexed owner");
            let allocations = segments.get_mut(seg).expect("indexed segment");
            let members = allocations.get_mut(pos).expect("indexed offset");
            if members.remove(key) {
                allocations.remove(pos);
            }
            if allocations.is_empty() {
                segments.remove(seg);
            }
            if segments.is_empty() {
                self.segments.remove(owner);
            }
        } else {
            let m = self.groups.get_mut(id).expect("indexed group");
            m.routes.remove(key);
            if matches!(id, Identity::Owner(_)) {
                m.epoch = m.epoch.wrapping_add(1);
            } else if m.routes.is_empty() {
                self.groups.remove(id);
            }
        }
    }
}
pub(super) type Links = Vec<(usize, Identity)>;

pub(super) struct Indexes {
    hash: RandomState,
    buckets: Box<[RwLock<Bucket>]>,
}
impl Default for Indexes {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            buckets: (0..SHARDS).map(|_| RwLock::default()).collect(),
        }
    }
}

impl Indexes {
    fn first(&self, id: &Identity) -> usize {
        if let Identity::Allocation(owner, segment, offset) = id {
            return self.allocation_shard(owner, segment, *offset);
        }
        (self.hash.hash_one(id) as usize % (SHARDS / id.width())) * id.width()
    }
    fn allocation_shard(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        offset: u64,
    ) -> usize {
        self.hash.hash_one((owner, segment, offset)) as usize % SHARDS
    }
    pub(super) fn links(&self, key: &str, route: &StoredRoute) -> Links {
        let mut ids = Vec::with_capacity(2 + 2 * route.replicas.len());
        for r in &route.replicas {
            ids.push(Identity::Owner(r.owner.clone()));
            ids.push(Identity::Allocation(
                r.owner.clone(),
                r.segment_name.clone(),
                r.segment_offset,
            ));
        }
        if let Some(scope) = &route.namespace {
            ids.push(Identity::Scope(scope.clone()));
        }
        if let Ok(reuse) = route.reuse_identity() {
            ids.push(Identity::Reuse(reuse));
        }
        let lane = self.hash.hash_one(key) as usize;
        ordered(
            ids.into_iter()
                .map(|id| (self.first(&id) + lane % id.width(), id))
                .collect(),
        )
    }
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.buckets.iter().all(|bucket| {
            let bucket = bucket.read();
            bucket.segments.is_empty()
                && bucket
                    .groups
                    .values()
                    .all(|members| members.routes.is_empty())
        })
    }
    #[cfg(test)]
    pub(super) fn keys_share_allocation(&self, key: &Arc<str>, links: &Links) -> bool {
        links.iter().all(|(index, identity)| {
            let bucket = self.buckets[*index].read();
            if let Identity::Allocation(owner, segment, offset) = identity {
                let users = &bucket.segments[owner][segment][offset];
                std::iter::once(&users.first)
                    .chain(users.others.values())
                    .filter(|user| user.key.as_ref() == key.as_ref())
                    .any(|user| Arc::ptr_eq(&user.key, key))
            } else {
                let members = &bucket.groups[identity];
                members
                    .routes
                    .get_key_value(key.as_ref())
                    .is_some_and(|(stored, _)| Arc::ptr_eq(stored, key))
            }
        })
    }
    pub(super) fn lock(&self, ids: Vec<usize>) -> IndexWrite<'_> {
        IndexWrite(
            ordered(ids)
                .into_iter()
                .map(|i| (i, self.buckets[i].write()))
                .collect(),
        )
    }
    pub(super) fn list(&self, id: &Identity) -> Vec<Published> {
        let start = self.first(id);
        let buckets: Vec<_> = self.buckets[start..start + id.width()]
            .iter()
            .map(RwLock::read)
            .collect();
        buckets
            .iter()
            .filter_map(|b| b.groups.get(id))
            .flat_map(|m| m.routes.values().cloned())
            .collect()
    }
    pub(super) fn owner_page(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
        expected: Option<u64>,
    ) -> Result<RouteOwnerPage> {
        let id = Identity::Owner(owner.clone());
        let start = self.first(&id);
        let limit = if limit == 0 {
            DEFAULT_ROUTE_OWNER_PAGE_SIZE
        } else {
            limit.min(DEFAULT_ROUTE_OWNER_PAGE_SIZE)
        };
        let (page, next_cursor, epoch) = {
            let buckets: Vec<_> = self.buckets[start..start + LANES]
                .iter()
                .map(RwLock::read)
                .collect();
            let mut epoch = 0u64;
            let mut streams: Vec<_> = buckets
                .iter()
                .filter_map(|b| b.groups.get(&id))
                .map(|m| {
                    epoch = epoch.wrapping_add(m.epoch);
                    m.routes.range::<str, _>((
                        cursor.map_or(Bound::Unbounded, Bound::Excluded),
                        Bound::Unbounded,
                    ))
                })
                .collect();
            if let Some(want) = expected.filter(|v| *v != epoch) {
                return Err(StoreError::StaleEpoch(format!("owner-route snapshot changed for {owner}: expected epoch {want}, current epoch {epoch}")));
            }
            let mut heads = BinaryHeap::new();
            let mut records = Vec::new();
            for (i, s) in streams.iter_mut().enumerate() {
                if let Some((k, r)) = s.next() {
                    heads.push(Reverse((k, i)));
                    records.push(Some(r));
                } else {
                    records.push(None);
                }
            }
            let mut page = Vec::with_capacity(limit);
            let mut last_key = None;
            while page.len() < limit {
                let Some(Reverse((key, i))) = heads.pop() else {
                    break;
                };
                last_key = Some(key);
                page.push(records[i].take().unwrap().clone());
                if let Some((k, r)) = streams[i].next() {
                    heads.push(Reverse((k, i)));
                    records[i] = Some(r);
                }
            }
            let next_cursor = (!heads.is_empty()).then(|| last_key.unwrap().to_string());
            (page, next_cursor, epoch)
        };
        Ok(RouteOwnerPage {
            next_cursor,
            snapshot_epoch: Some(epoch),
            routes: page.iter().map(|r| r.to_route()).collect(),
        })
    }

    fn allocations<T>(
        &self,
        ids: &[AllocationRouteIdentity],
        mut query: impl FnMut(&AllocationRouteIdentity, Option<&AllocationUsers>) -> T,
    ) -> Vec<T> {
        let targets: Vec<_> = ids
            .iter()
            .map(|id| self.allocation_shard(&id.owner, &id.segment_name, id.offset_bytes))
            .collect();
        let mut positions = [usize::MAX; SHARDS];
        for &i in &targets {
            positions[i] = 0;
        }
        let mut guards = Vec::with_capacity(targets.len().min(SHARDS));
        for (i, position) in positions.iter_mut().enumerate() {
            if *position != usize::MAX {
                *position = guards.len();
                guards.push(self.buckets[i].read());
            }
        }
        targets
            .into_iter()
            .zip(ids)
            .map(|(i, id)| query(id, guards[positions[i]].get_allocation(id)))
            .collect()
    }
    pub(super) fn states(
        &self,
        ids: &[AllocationRouteIdentity],
    ) -> Vec<AllocationRouteReferenceState> {
        self.allocations(ids, |id, users| resolve(id, users, false).0)
    }
    pub(super) fn keys(&self, ids: &[AllocationRouteIdentity]) -> Vec<AllocationRouteReference> {
        self.allocations(ids, |id, users| {
            let (state, key) = resolve(id, users, true);
            AllocationRouteReference {
                state,
                route_key: key.map(ObjectKey::new),
            }
        })
    }
}

pub(super) struct IndexWrite<'a>(Vec<(usize, RwLockWriteGuard<'a, Bucket>)>);
impl IndexWrite<'_> {
    fn bucket(&mut self, n: usize) -> &mut Bucket {
        let i = self
            .0
            .binary_search_by_key(&n, |(k, _)| *k)
            .expect("locked route index");
        &mut self.0[i].1
    }
    pub(super) fn replace(
        &mut self,
        key: &Arc<str>,
        old: &Links,
        new: &Links,
        route: Option<&Published>,
    ) {
        for (n, id) in old {
            if new
                .binary_search_by(|(i, other)| i.cmp(n).then_with(|| other.cmp(id)))
                .is_ok()
            {
                continue;
            }
            self.bucket(*n).remove(id, key);
        }
        if let Some(route) = route {
            for (n, id) in new {
                if old
                    .binary_search_by(|(i, other)| i.cmp(n).then_with(|| other.cmp(id)))
                    .is_ok()
                {
                    self.bucket(*n).update(id, key, route);
                } else {
                    self.bucket(*n).insert(id, key, route);
                }
            }
        }
    }
}

// Identity lookup and route publication share the same bucket guard. Never
// acquire object locks from here. Multiple exact keys are allowed by the state
// query; only the key-returning API requires a unique active route.
fn resolve<'a>(
    id: &AllocationRouteIdentity,
    users: Option<&'a AllocationUsers>,
    unique_active: bool,
) -> (AllocationRouteReferenceState, Option<&'a str>) {
    use AllocationRouteReferenceState::{Absent, Conflict, Exact};
    if id.allocation_id == 0 {
        return (Conflict, None);
    }
    let Some(users) = users else {
        return (Absent, None);
    };
    let mut key = None;
    for user in std::iter::once(&users.first).chain(users.others.values()) {
        if unique_active && !user.active {
            continue;
        }
        if user.identity != Some((id.length_bytes, id.allocation_id))
            || (unique_active && key.is_some())
        {
            return (Conflict, None);
        }
        key = Some(user.key.as_ref());
    }
    if key.is_some() {
        (Exact, key)
    } else {
        (Absent, None)
    }
}
