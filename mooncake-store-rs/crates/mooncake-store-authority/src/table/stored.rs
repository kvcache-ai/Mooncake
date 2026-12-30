use std::collections::{BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use super::ReadableOwners;

use mooncake_store_core::{
    route_reuse_identity, AllocationRouteIdentity, ClientEpoch, ClientRuntimeId,
    ColdBackingReplica, ColdBackingRoute, ColdBackingState, CompatibilityDescriptor,
    LogicalObjectId, NamespaceScope, NofBackingRoute, ObjectKey, ObjectRoute, ReplicaRoute,
    ReplicaTier, ReuseIdentity, RouteState, RouteVersion, SegmentName, DEFAULT_QOS_TIER,
};

const ID_NAMESPACE: u32 = 1 << 0;
const ID_LOGICAL: u32 = 1 << 1;
const ID_CANONICAL: u32 = 1 << 2;
const ID_SHARING: u32 = 1 << 3;
const ID_QOS: u32 = 1 << 4;
const REPLICA_HAS_ALLOCATION: u8 = 1 << 0;
const REPLICA_HAS_OFFSET: u8 = 1 << 1;
const REPLICA_HAS_CHECKSUM: u8 = 1 << 2;

/// Names used by live routes. A name leaves when its last route releases it,
/// and the id can be reused.
#[derive(Clone, Default)]
pub(super) struct Interner {
    to_id: HashMap<Arc<str>, u32>,
    from_id: Vec<Option<Arc<str>>>,
    refs: Vec<u32>,
    free: Vec<u32>,
}

impl Interner {
    pub(super) fn intern(&mut self, value: &str) -> u32 {
        if let Some(&id) = self.to_id.get(value) {
            self.refs[id as usize] += 1;
            return id;
        }
        let arc: Arc<str> = Arc::from(value);
        let id = match self.free.pop() {
            Some(id) => {
                self.from_id[id as usize] = Some(arc.clone());
                self.refs[id as usize] = 1;
                id
            }
            None => {
                let id = self.from_id.len() as u32;
                self.from_id.push(Some(arc.clone()));
                self.refs.push(1);
                id
            }
        };
        self.to_id.insert(arc, id);
        id
    }

    pub(super) fn release(&mut self, id: u32) {
        let slot = id as usize;
        debug_assert!(self.refs[slot] > 0, "released an unreferenced name");
        self.refs[slot] -= 1;
        if self.refs[slot] == 0 {
            if let Some(arc) = self.from_id[slot].take() {
                self.to_id.remove(arc.as_ref());
            }
            self.free.push(id);
        }
    }

    pub(super) fn id(&self, value: &str) -> Option<u32> {
        self.to_id.get(value).copied()
    }

    fn get(&self, id: u32) -> &str {
        self.from_id[id as usize]
            .as_deref()
            .expect("interned name is still referenced")
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub(super) struct OwnerKey {
    pub(super) owner_id: u32,
    pub(super) epoch: u64,
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub(super) struct AllocKey {
    pub(super) owner_id: u32,
    pub(super) segment_id: u32,
    pub(super) epoch: u64,
    pub(super) offset: u64,
}

#[derive(Clone)]
struct CompactReplica {
    owner_id: u32,
    segment_id: u32,
    epoch: u64,
    allocation_id: u64,
    offset: u64,
    segment_offset: u64,
    length: u64,
    checksum: u64,
    flags: u8,
    tier: u8,
    priority: u16,
}

#[derive(Clone)]
enum ReplicaStore {
    Empty,
    One(CompactReplica),
    Many(Vec<CompactReplica>),
}

#[derive(Clone)]
struct CompactColdReplica {
    owner_id: u32,
    epoch: u64,
    cold_tier_id: String,
    object_locator: String,
}

#[derive(Clone)]
struct CompactCold {
    owner_id: u32,
    epoch: u64,
    cold_tier_id: String,
    object_locator: String,
    length: u64,
    checksum: u64,
    has_checksum: bool,
    state: ColdBackingState,
    replicas: Vec<CompactColdReplica>,
}

#[derive(Clone, Default)]
struct StoredIdentity {
    namespace: Option<NamespaceScope>,
    logical_key: Option<String>,
    canonical_key: Option<String>,
    sharing_scope: Option<String>,
    qos_tier: Option<String>,
}

struct DerivedIdentity {
    scope: NamespaceScope,
    logical_key: String,
    canonical_key: String,
    sharing_scope: String,
}

fn derive_identity(map_key: &str) -> Option<DerivedIdentity> {
    let (tenant, logical_key) = map_key.split_once("::")?;
    if tenant.is_empty() || logical_key.is_empty() {
        return None;
    }
    let scope = NamespaceScope::with_defaults(Some(tenant), None, None);
    let canonical_key = LogicalObjectId::new(scope.clone(), logical_key).canonical_key();
    Some(DerivedIdentity {
        scope,
        logical_key: logical_key.to_string(),
        canonical_key,
        sharing_scope: tenant.to_string(),
    })
}

fn tier_to_u8(tier: ReplicaTier) -> u8 {
    match tier {
        ReplicaTier::Dram => 0,
        ReplicaTier::Nvme => 1,
        ReplicaTier::File => 2,
        ReplicaTier::Unknown => 3,
    }
}

fn tier_from_u8(tier: u8) -> ReplicaTier {
    match tier {
        0 => ReplicaTier::Dram,
        1 => ReplicaTier::Nvme,
        2 => ReplicaTier::File,
        _ => ReplicaTier::Unknown,
    }
}

pub(super) fn reuse_fingerprint(reuse: &ReuseIdentity) -> u128 {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut fnv = OFFSET;
    for part in [
        reuse.tenant.as_str(),
        reuse.domain.as_str(),
        reuse.sharing_scope.as_str(),
        reuse.canonical_key.as_str(),
    ] {
        for byte in part.as_bytes() {
            fnv ^= u64::from(*byte);
            fnv = fnv.wrapping_mul(PRIME);
        }
        fnv ^= 0xff;
        fnv = fnv.wrapping_mul(PRIME);
    }
    let mut sip = std::collections::hash_map::DefaultHasher::new();
    reuse.tenant.hash(&mut sip);
    reuse.domain.hash(&mut sip);
    reuse.sharing_scope.hash(&mut sip);
    reuse.canonical_key.hash(&mut sip);
    (u128::from(sip.finish()) << 64) | u128::from(fnv)
}

pub(super) struct StoredRoute {
    pub(super) key: Arc<str>,
    pub(super) version: RouteVersion,
    pub(super) state: RouteState,
    flags: u32,
    compat: Option<Box<CompatibilityDescriptor>>,
    replicas: ReplicaStore,
    cold: Option<Box<CompactCold>>,
    nof: Option<Box<NofBackingRoute>>,
    identity: Option<Box<StoredIdentity>>,
    reuse_fingerprint: Option<u128>,
    storage_policy: Option<Box<mooncake_store_core::ObjectStoragePolicy>>,
}

impl StoredRoute {
    pub(super) fn cold_devices(&self) -> impl Iterator<Item = &str> {
        self.cold.iter().flat_map(|cold| {
            std::iter::once(cold.cold_tier_id.as_str()).chain(
                cold.replicas
                    .iter()
                    .map(|replica| replica.cold_tier_id.as_str()),
            )
        })
    }

    /// One write captures the resident bytes and the keys later updates use.
    pub(super) fn commit(intern: &mut Interner, map_key: &Arc<str>, route: &ObjectRoute) -> Self {
        let mut flags = 0u32;
        let compat = if route.compatibility == CompatibilityDescriptor::default() {
            None
        } else {
            Some(Box::new(route.compatibility.clone()))
        };
        let replicas = pack_replicas(intern, &route.replicas);
        let cold = route.cold_backing.as_ref().map(|cold| {
            Box::new(CompactCold {
                owner_id: intern.intern(cold.owner.stable_id.0.as_str()),
                epoch: cold.owner.epoch.0,
                cold_tier_id: cold.cold_tier_id.clone(),
                object_locator: cold.object_locator.clone(),
                length: cold.length,
                checksum: cold.checksum.unwrap_or_default(),
                has_checksum: cold.checksum.is_some(),
                state: cold.state,
                replicas: cold
                    .replicas
                    .iter()
                    .map(|replica| CompactColdReplica {
                        owner_id: intern.intern(replica.owner.stable_id.0.as_str()),
                        epoch: replica.owner.epoch.0,
                        cold_tier_id: replica.cold_tier_id.clone(),
                        object_locator: replica.object_locator.clone(),
                    })
                    .collect(),
            })
        });
        let derived = derive_identity(map_key.as_ref());
        let mut stored = StoredIdentity::default();
        keep_scope(
            route.namespace.as_ref(),
            derived.as_ref().map(|item| &item.scope),
            ID_NAMESPACE,
            &mut flags,
            &mut stored.namespace,
        );
        keep_string(
            route.logical_key.as_deref(),
            derived.as_ref().map(|item| item.logical_key.as_str()),
            ID_LOGICAL,
            &mut flags,
            &mut stored.logical_key,
        );
        keep_string(
            route.canonical_key.as_deref(),
            derived.as_ref().map(|item| item.canonical_key.as_str()),
            ID_CANONICAL,
            &mut flags,
            &mut stored.canonical_key,
        );
        keep_string(
            route.sharing_scope.as_deref(),
            derived.as_ref().map(|item| item.sharing_scope.as_str()),
            ID_SHARING,
            &mut flags,
            &mut stored.sharing_scope,
        );
        keep_string(
            route.qos_tier.as_deref(),
            derived.as_ref().map(|_| DEFAULT_QOS_TIER),
            ID_QOS,
            &mut flags,
            &mut stored.qos_tier,
        );
        Self {
            key: if route.key.0 == map_key.as_ref() {
                map_key.clone()
            } else {
                Arc::from(route.key.0.as_str())
            },
            version: route.version,
            state: route.state,
            flags,
            compat,
            replicas,
            cold,
            nof: route.nof_backing.clone().map(Box::new),
            identity: has_identity(&stored).then(|| Box::new(stored)),
            reuse_fingerprint: route_reuse_identity(route)
                .ok()
                .map(|reuse| reuse_fingerprint(&reuse)),
            storage_policy: route.storage_policy.clone(),
        }
    }

    pub(super) fn to_route(&self, intern: &Interner, map_key: &str) -> ObjectRoute {
        let derived = identity_needs_derived(self.flags)
            .then(|| derive_identity(map_key))
            .flatten();
        let stored = self.identity.as_deref();
        ObjectRoute {
            storage_policy: self.storage_policy.clone(),
            key: ObjectKey::new(self.key.to_string()),
            namespace: restore_scope(self.flags, stored, derived.as_ref()),
            logical_key: restore_string(
                self.flags,
                ID_LOGICAL,
                stored.and_then(|item| item.logical_key.clone()),
                derived.as_ref().map(|item| item.logical_key.clone()),
            ),
            canonical_key: restore_string(
                self.flags,
                ID_CANONICAL,
                stored.and_then(|item| item.canonical_key.clone()),
                derived.as_ref().map(|item| item.canonical_key.clone()),
            ),
            sharing_scope: restore_string(
                self.flags,
                ID_SHARING,
                stored.and_then(|item| item.sharing_scope.clone()),
                derived.as_ref().map(|item| item.sharing_scope.clone()),
            ),
            qos_tier: restore_string(
                self.flags,
                ID_QOS,
                stored.and_then(|item| item.qos_tier.clone()),
                derived.as_ref().map(|_| DEFAULT_QOS_TIER.to_string()),
            ),
            version: self.version,
            state: self.state,
            compatibility: self
                .compat
                .as_deref()
                .cloned()
                .unwrap_or_else(CompatibilityDescriptor::default),
            replicas: self
                .replica_slice()
                .iter()
                .map(|replica| unpack_replica(intern, replica))
                .collect(),
            cold_backing: self.cold.as_ref().map(|cold| unpack_cold(intern, cold)),
            nof_backing: self.nof.as_ref().map(|item| item.as_ref().clone()),
        }
    }

    pub(super) fn has_readable_owner(&self, intern: &Interner, readable: &ReadableOwners) -> bool {
        self.replica_slice()
            .iter()
            .any(|replica| readable.contains(intern.get(replica.owner_id), replica.epoch))
    }

    pub(super) fn has_readable_replica(
        &self,
        intern: &Interner,
        readable: &ReadableOwners,
    ) -> bool {
        if self.state != RouteState::Active {
            return false;
        }
        if self.has_readable_owner(intern, readable) {
            return true;
        }
        // Materialized NoF backings are readable independent of the descriptor owner's lease.
        if self
            .nof
            .as_ref()
            .is_some_and(|nof| nof.state == ColdBackingState::Materialized)
        {
            return true;
        }
        let Some(cold) = self.cold.as_ref() else {
            return false;
        };
        cold.state == ColdBackingState::Materialized
            && (self.cold_owner_readable(intern, readable, cold.owner_id, cold.epoch)
                || cold.replicas.iter().any(|replica| {
                    self.cold_owner_readable(intern, readable, replica.owner_id, replica.epoch)
                }))
    }

    fn cold_owner_readable(
        &self,
        intern: &Interner,
        readable: &ReadableOwners,
        owner_id: u32,
        epoch: u64,
    ) -> bool {
        readable.contains_at_or_after(intern.get(owner_id), epoch)
    }

    pub(super) fn owner_keys(&self) -> BTreeSet<OwnerKey> {
        self.replica_slice()
            .iter()
            .map(|replica| OwnerKey {
                owner_id: replica.owner_id,
                epoch: replica.epoch,
            })
            .collect()
    }

    pub(super) fn alloc_keys(&self) -> BTreeSet<AllocKey> {
        self.replica_slice()
            .iter()
            .map(|replica| AllocKey {
                owner_id: replica.owner_id,
                segment_id: replica.segment_id,
                epoch: replica.epoch,
                offset: replica.segment_offset,
            })
            .collect()
    }

    pub(super) fn scope_key(&self, map_key: &str) -> Option<NamespaceScope> {
        if self.flags & ID_NAMESPACE == 0 {
            return None;
        }
        self.identity
            .as_ref()
            .and_then(|item| item.namespace.clone())
            .or_else(|| derive_identity(map_key).map(|item| item.scope))
    }

    pub(super) fn reuse_fingerprint(&self) -> Option<u128> {
        self.reuse_fingerprint
    }

    pub(super) fn gauge_replicas(&self, intern: &Interner) -> Vec<(ClientRuntimeId, ReplicaTier)> {
        self.replica_slice()
            .iter()
            .map(|replica| {
                (
                    runtime_id(intern, replica.owner_id, replica.epoch),
                    tier_from_u8(replica.tier),
                )
            })
            .collect()
    }

    pub(super) fn allocation_match(
        &self,
        intern: &Interner,
        identity: &AllocationRouteIdentity,
    ) -> AllocationMatch {
        let mut saw_start = false;
        for replica in self.replica_slice() {
            if !matches_start(intern, replica, identity) {
                continue;
            }
            saw_start = true;
            if !matches_allocation(replica, identity) {
                return AllocationMatch::Conflict;
            }
        }
        if saw_start {
            AllocationMatch::Exact
        } else {
            AllocationMatch::MissingStart
        }
    }

    pub(super) fn release_names(&self, intern: &mut Interner) {
        for replica in self.replica_slice() {
            intern.release(replica.owner_id);
            intern.release(replica.segment_id);
        }
        if let Some(cold) = &self.cold {
            intern.release(cold.owner_id);
            for replica in &cold.replicas {
                intern.release(replica.owner_id);
            }
        }
    }

    fn replica_slice(&self) -> &[CompactReplica] {
        match &self.replicas {
            ReplicaStore::Empty => &[],
            ReplicaStore::One(replica) => std::slice::from_ref(replica),
            ReplicaStore::Many(replicas) => replicas,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AllocationMatch {
    Exact,
    Conflict,
    MissingStart,
}

pub(super) fn owner_key_for(intern: &Interner, owner: &ClientRuntimeId) -> Option<OwnerKey> {
    Some(OwnerKey {
        owner_id: intern.id(owner.stable_id.0.as_str())?,
        epoch: owner.epoch.0,
    })
}

pub(super) fn alloc_key_for(
    intern: &Interner,
    identity: &AllocationRouteIdentity,
) -> Option<AllocKey> {
    Some(AllocKey {
        owner_id: intern.id(identity.owner.stable_id.0.as_str())?,
        segment_id: intern.id(identity.segment_name.0.as_str())?,
        epoch: identity.owner.epoch.0,
        offset: identity.offset_bytes,
    })
}

fn runtime_id(intern: &Interner, owner_id: u32, epoch: u64) -> ClientRuntimeId {
    ClientRuntimeId::new(intern.get(owner_id), ClientEpoch(epoch))
}

fn matches_start(
    intern: &Interner,
    replica: &CompactReplica,
    identity: &AllocationRouteIdentity,
) -> bool {
    replica.epoch == identity.owner.epoch.0
        && replica.segment_offset == identity.offset_bytes
        && intern.get(replica.owner_id) == identity.owner.stable_id.0.as_str()
        && intern.get(replica.segment_id) == identity.segment_name.0.as_str()
}

fn matches_allocation(replica: &CompactReplica, identity: &AllocationRouteIdentity) -> bool {
    replica.length == identity.length_bytes
        && replica.flags & REPLICA_HAS_ALLOCATION != 0
        && replica.allocation_id == identity.allocation_id
}

fn pack_replicas(intern: &mut Interner, replicas: &[ReplicaRoute]) -> ReplicaStore {
    match replicas {
        [] => ReplicaStore::Empty,
        [replica] => ReplicaStore::One(pack_replica(intern, replica)),
        replicas => ReplicaStore::Many(
            replicas
                .iter()
                .map(|replica| pack_replica(intern, replica))
                .collect(),
        ),
    }
}

fn pack_replica(intern: &mut Interner, replica: &ReplicaRoute) -> CompactReplica {
    let mut flags = 0u8;
    if replica.allocation_id.is_some() {
        flags |= REPLICA_HAS_ALLOCATION;
    }
    if replica.offset.is_some() {
        flags |= REPLICA_HAS_OFFSET;
    }
    if replica.checksum.is_some() {
        flags |= REPLICA_HAS_CHECKSUM;
    }
    CompactReplica {
        owner_id: intern.intern(replica.owner.stable_id.0.as_str()),
        segment_id: intern.intern(replica.segment_name.0.as_str()),
        epoch: replica.owner.epoch.0,
        allocation_id: replica.allocation_id.unwrap_or_default(),
        offset: replica.offset.unwrap_or_default(),
        segment_offset: replica.segment_offset,
        length: replica.length,
        checksum: replica.checksum.unwrap_or_default(),
        flags,
        tier: tier_to_u8(replica.tier),
        priority: replica.priority,
    }
}

fn unpack_replica(intern: &Interner, replica: &CompactReplica) -> ReplicaRoute {
    ReplicaRoute {
        owner: runtime_id(intern, replica.owner_id, replica.epoch),
        segment_name: SegmentName::new(intern.get(replica.segment_id).to_string()),
        allocation_id: (replica.flags & REPLICA_HAS_ALLOCATION != 0)
            .then_some(replica.allocation_id),
        offset: (replica.flags & REPLICA_HAS_OFFSET != 0).then_some(replica.offset),
        segment_offset: replica.segment_offset,
        length: replica.length,
        checksum: (replica.flags & REPLICA_HAS_CHECKSUM != 0).then_some(replica.checksum),
        tier: tier_from_u8(replica.tier),
        priority: replica.priority,
    }
}

fn unpack_cold(intern: &Interner, cold: &CompactCold) -> ColdBackingRoute {
    ColdBackingRoute {
        owner: runtime_id(intern, cold.owner_id, cold.epoch),
        cold_tier_id: cold.cold_tier_id.clone(),
        object_locator: cold.object_locator.clone(),
        length: cold.length,
        checksum: cold.has_checksum.then_some(cold.checksum),
        state: cold.state,
        replicas: cold
            .replicas
            .iter()
            .map(|replica| ColdBackingReplica {
                owner: runtime_id(intern, replica.owner_id, replica.epoch),
                cold_tier_id: replica.cold_tier_id.clone(),
                object_locator: replica.object_locator.clone(),
            })
            .collect(),
    }
}

fn keep_scope(
    value: Option<&NamespaceScope>,
    derived: Option<&NamespaceScope>,
    flag: u32,
    flags: &mut u32,
    slot: &mut Option<NamespaceScope>,
) {
    let Some(value) = value else {
        return;
    };
    *flags |= flag;
    if derived != Some(value) {
        *slot = Some(value.clone());
    }
}

fn keep_string(
    value: Option<&str>,
    derived: Option<&str>,
    flag: u32,
    flags: &mut u32,
    slot: &mut Option<String>,
) {
    let Some(value) = value else {
        return;
    };
    *flags |= flag;
    if derived != Some(value) {
        *slot = Some(value.to_string());
    }
}

fn has_identity(stored: &StoredIdentity) -> bool {
    stored.namespace.is_some()
        || stored.logical_key.is_some()
        || stored.canonical_key.is_some()
        || stored.sharing_scope.is_some()
        || stored.qos_tier.is_some()
}

fn identity_needs_derived(flags: u32) -> bool {
    flags & (ID_NAMESPACE | ID_LOGICAL | ID_CANONICAL | ID_SHARING | ID_QOS) != 0
}

fn restore_scope(
    flags: u32,
    stored: Option<&StoredIdentity>,
    derived: Option<&DerivedIdentity>,
) -> Option<NamespaceScope> {
    if flags & ID_NAMESPACE == 0 {
        return None;
    }
    stored
        .and_then(|item| item.namespace.clone())
        .or_else(|| derived.map(|item| item.scope.clone()))
}

fn restore_string(
    flags: u32,
    flag: u32,
    stored: Option<String>,
    derived: Option<String>,
) -> Option<String> {
    if flags & flag == 0 {
        None
    } else {
        stored.or(derived)
    }
}
