use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use mooncake_store_core::{
    AllocationRouteIdentity, ClientEpoch, ClientRuntimeId, ColdBackingReplica, ColdBackingRoute,
    ColdBackingState, CompatibilityDescriptor, NamespaceScope, NofBackingRoute, ObjectKey,
    ObjectRoute, ReplicaRoute, ReplicaTier, ReuseIdentity, RouteState, RouteVersion, SegmentName,
    DEFAULT_DOMAIN, DEFAULT_OBJECT_SET, DEFAULT_QOS_TIER,
};

use super::ReadableOwners;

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

    pub(super) fn get(&self, id: u32) -> &str {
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

#[derive(Clone, Copy, Eq, PartialEq)]
struct NamespaceScopeRef<'a> {
    tenant: &'a str,
    domain: &'a str,
    object_set: &'a str,
}

impl<'a> NamespaceScopeRef<'a> {
    fn from_scope(scope: &'a NamespaceScope) -> Self {
        Self {
            tenant: scope.tenant.as_str(),
            domain: scope.domain.as_str(),
            object_set: scope.object_set.as_str(),
        }
    }

    fn from_legacy_tenant(tenant: &'a str) -> Self {
        Self {
            tenant,
            domain: DEFAULT_DOMAIN,
            object_set: DEFAULT_OBJECT_SET,
        }
    }

    fn to_owned(self) -> NamespaceScope {
        NamespaceScope::new(self.tenant, self.domain, self.object_set)
    }
}

#[derive(Clone)]
pub(super) struct CompactReplica {
    pub(super) owner_id: u32,
    pub(super) segment_id: u32,
    pub(super) epoch: u64,
    allocation_id: u64,
    offset: u64,
    pub(super) segment_offset: u64,
    length: u64,
    checksum: u64,
    flags: u8,
    pub(super) tier: u8,
    priority: u16,
}

#[derive(Clone)]
enum ReplicaStore {
    Empty,
    One(CompactReplica),
    Many(Vec<CompactReplica>),
}

#[derive(Clone)]
pub(super) struct CompactColdReplica {
    owner_id: u32,
    epoch: u64,
    pub(super) cold_tier_id: Arc<str>,
    object_locator: Arc<str>,
}

#[derive(Clone)]
pub(super) struct CompactCold {
    owner_id: u32,
    epoch: u64,
    pub(super) cold_tier_id: Arc<str>,
    object_locator: Arc<str>,
    length: u64,
    checksum: u64,
    has_checksum: bool,
    state: ColdBackingState,
    pub(super) replicas: Vec<CompactColdReplica>,
}

#[derive(Clone, Default, Eq, PartialEq)]
struct StoredIdentity {
    namespace: Option<NamespaceScope>,
    logical_key: Option<String>,
    canonical_key: Option<String>,
    sharing_scope: Option<String>,
    qos_tier: Option<String>,
}

fn parse_legacy_scope_parts(map_key: &str) -> Option<(&str, &str)> {
    let (tenant, logical_key) = map_key.split_once("::")?;
    if tenant.is_empty() || logical_key.is_empty() {
        return None;
    }
    Some((tenant, logical_key))
}

fn matches_derived_scope(scope: &NamespaceScope, tenant: &str) -> bool {
    scope.tenant == tenant
        && scope.domain == DEFAULT_DOMAIN
        && scope.object_set == DEFAULT_OBJECT_SET
}

fn matches_derived_canonical_key(value: &str, tenant: &str, logical_key: &str) -> bool {
    let Some(rest) = value.strip_prefix(tenant) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(DEFAULT_DOMAIN) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(DEFAULT_OBJECT_SET) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    rest == logical_key
}

fn format_canonical_key(tenant: &str, domain: &str, object_set: &str, logical_key: &str) -> String {
    let mut out = String::with_capacity(
        tenant.len() + 1 + domain.len() + 1 + object_set.len() + 1 + logical_key.len(),
    );
    out.push_str(tenant);
    out.push('/');
    out.push_str(domain);
    out.push('/');
    out.push_str(object_set);
    out.push('/');
    out.push_str(logical_key);
    out
}

pub(super) fn tier_to_u8(tier: ReplicaTier) -> u8 {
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

fn hash_str_fnv(fnv: &mut u64, bytes: &[u8]) {
    const PRIME: u64 = 0x100000001b3;
    for byte in bytes {
        *fnv ^= u64::from(*byte);
        *fnv = fnv.wrapping_mul(PRIME);
    }
}

fn finish_reuse_fingerprint(fnv: u64, sip: std::collections::hash_map::DefaultHasher) -> u128 {
    (u128::from(sip.finish()) << 64) | u128::from(fnv)
}

fn feed_canonical_key_parts(
    fnv: &mut u64,
    sip: &mut std::collections::hash_map::DefaultHasher,
    tenant: &str,
    domain: &str,
    object_set: &str,
    logical_key: &str,
) {
    hash_str_fnv(fnv, tenant.as_bytes());
    hash_str_fnv(fnv, b"/");
    hash_str_fnv(fnv, domain.as_bytes());
    hash_str_fnv(fnv, b"/");
    hash_str_fnv(fnv, object_set.as_bytes());
    hash_str_fnv(fnv, b"/");
    hash_str_fnv(fnv, logical_key.as_bytes());

    sip.write(tenant.as_bytes());
    sip.write(b"/");
    sip.write(domain.as_bytes());
    sip.write(b"/");
    sip.write(object_set.as_bytes());
    sip.write(b"/");
    sip.write(logical_key.as_bytes());
    sip.write_u8(0xff);
}

fn is_default_compatibility(compat: &CompatibilityDescriptor) -> bool {
    static DEFAULT_COMPAT: std::sync::OnceLock<CompatibilityDescriptor> =
        std::sync::OnceLock::new();
    compat == DEFAULT_COMPAT.get_or_init(CompatibilityDescriptor::default)
}

fn reuse_fingerprint_parts(
    tenant: &str,
    domain: &str,
    sharing_scope: &str,
    canonical_key: &str,
) -> u128 {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut fnv = OFFSET;
    for part in [tenant, domain, sharing_scope, canonical_key] {
        hash_str_fnv(&mut fnv, part.as_bytes());
        fnv ^= 0xff;
        fnv = fnv.wrapping_mul(PRIME);
    }
    let mut sip = std::collections::hash_map::DefaultHasher::new();
    tenant.hash(&mut sip);
    domain.hash(&mut sip);
    sharing_scope.hash(&mut sip);
    canonical_key.hash(&mut sip);
    finish_reuse_fingerprint(fnv, sip)
}

pub(super) fn reuse_fingerprint(reuse: &ReuseIdentity) -> u128 {
    reuse_fingerprint_parts(
        reuse.tenant.as_str(),
        reuse.domain.as_str(),
        reuse.sharing_scope.as_str(),
        reuse.canonical_key.as_str(),
    )
}

/// Computes the exact same 128-bit fingerprint as
/// `route_reuse_identity(route).ok().map(reuse_fingerprint)` without allocating.
pub(super) fn route_reuse_fingerprint(route: &ObjectRoute) -> Option<u128> {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;

    let (tenant, domain, object_set, logical_key) = match (&route.namespace, &route.logical_key) {
        (Some(namespace), Some(logical_key)) => (
            namespace.tenant.as_str(),
            namespace.domain.as_str(),
            namespace.object_set.as_str(),
            logical_key.as_str(),
        ),
        _ => {
            let (tenant, logical_key) = parse_legacy_scope_parts(route.key.0.as_str())?;
            (tenant, DEFAULT_DOMAIN, DEFAULT_OBJECT_SET, logical_key)
        }
    };
    let sharing_scope = route.sharing_scope.as_deref().unwrap_or(object_set);

    let mut fnv = OFFSET;
    let mut sip = std::collections::hash_map::DefaultHasher::new();

    hash_str_fnv(&mut fnv, tenant.as_bytes());
    fnv ^= 0xff;
    fnv = fnv.wrapping_mul(PRIME);

    hash_str_fnv(&mut fnv, domain.as_bytes());
    fnv ^= 0xff;
    fnv = fnv.wrapping_mul(PRIME);

    hash_str_fnv(&mut fnv, sharing_scope.as_bytes());
    fnv ^= 0xff;
    fnv = fnv.wrapping_mul(PRIME);

    tenant.hash(&mut sip);
    domain.hash(&mut sip);
    sharing_scope.hash(&mut sip);

    match route.canonical_key.as_deref() {
        Some(canonical_key) => {
            hash_str_fnv(&mut fnv, canonical_key.as_bytes());
            fnv ^= 0xff;
            fnv = fnv.wrapping_mul(PRIME);
            canonical_key.hash(&mut sip);
        }
        None => {
            feed_canonical_key_parts(&mut fnv, &mut sip, tenant, domain, object_set, logical_key);
            fnv ^= 0xff;
            fnv = fnv.wrapping_mul(PRIME);
        }
    }

    Some(finish_reuse_fingerprint(fnv, sip))
}

pub(super) struct StoredRoute {
    pub(super) key: Arc<str>,
    pub(super) version: RouteVersion,
    pub(super) state: RouteState,
    flags: u32,
    compat: Option<Arc<CompatibilityDescriptor>>,
    replicas: ReplicaStore,
    pub(super) cold: Option<Box<CompactCold>>,
    pub(super) nof: Option<Arc<NofBackingRoute>>,
    identity: Option<Box<StoredIdentity>>,
    reuse_fingerprint: Option<u128>,
    storage_policy: Option<Arc<mooncake_store_core::ObjectStoragePolicy>>,
}

impl StoredRoute {
    pub(super) fn cold_devices(&self) -> impl Iterator<Item = &str> {
        self.cold.iter().flat_map(|cold| {
            std::iter::once(cold.cold_tier_id.as_ref()).chain(
                cold.replicas
                    .iter()
                    .map(|replica| replica.cold_tier_id.as_ref()),
            )
        })
    }

    pub(super) fn replica_slice(&self) -> &[CompactReplica] {
        match &self.replicas {
            ReplicaStore::Empty => &[],
            ReplicaStore::One(replica) => std::slice::from_ref(replica),
            ReplicaStore::Many(replicas) => replicas,
        }
    }

    pub(super) fn is_hard_pinned(&self) -> bool {
        self.storage_policy
            .as_deref()
            .is_some_and(|policy| policy.with_hard_pin)
    }

    /// One write captures the resident bytes and the keys later updates use.
    pub(super) fn commit(
        intern: &mut Interner,
        map_key: &Arc<str>,
        route: &ObjectRoute,
        reuse_fp: Option<u128>,
        prev: Option<&StoredRoute>,
        compat_cache: &mut Option<Arc<CompatibilityDescriptor>>,
    ) -> Self {
        let compat = if is_default_compatibility(&route.compatibility) {
            None
        } else if let Some(prev_compat) = prev
            .and_then(|p| p.compat.as_ref())
            .filter(|c| ***c == route.compatibility)
        {
            Some(Arc::clone(prev_compat))
        } else if let Some(cached) = compat_cache
            .as_ref()
            .filter(|c| ***c == route.compatibility)
        {
            Some(Arc::clone(cached))
        } else {
            let arc = Arc::new(route.compatibility.clone());
            *compat_cache = Some(Arc::clone(&arc));
            Some(arc)
        };

        let replicas = pack_replicas(intern, &route.replicas);
        let cold = route.cold_backing.as_ref().map(|cold| {
            let prev_cold = prev.and_then(|p| p.cold.as_deref());
            let cold_tier_id = match prev_cold {
                Some(pc) if pc.cold_tier_id.as_ref() == cold.cold_tier_id.as_str() => {
                    Arc::clone(&pc.cold_tier_id)
                }
                _ => Arc::from(cold.cold_tier_id.as_str()),
            };
            let object_locator = match prev_cold {
                Some(pc) if pc.object_locator.as_ref() == cold.object_locator.as_str() => {
                    Arc::clone(&pc.object_locator)
                }
                _ => Arc::from(cold.object_locator.as_str()),
            };
            let replicas = cold
                .replicas
                .iter()
                .enumerate()
                .map(|(idx, replica)| {
                    let prev_rep = prev_cold.and_then(|pc| pc.replicas.get(idx));
                    let rep_tier = match prev_rep {
                        Some(pr) if pr.cold_tier_id.as_ref() == replica.cold_tier_id.as_str() => {
                            Arc::clone(&pr.cold_tier_id)
                        }
                        _ => Arc::from(replica.cold_tier_id.as_str()),
                    };
                    let rep_loc = match prev_rep {
                        Some(pr)
                            if pr.object_locator.as_ref() == replica.object_locator.as_str() =>
                        {
                            Arc::clone(&pr.object_locator)
                        }
                        _ => Arc::from(replica.object_locator.as_str()),
                    };
                    CompactColdReplica {
                        owner_id: intern.intern(replica.owner.stable_id.0.as_str()),
                        epoch: replica.owner.epoch.0,
                        cold_tier_id: rep_tier,
                        object_locator: rep_loc,
                    }
                })
                .collect();
            Box::new(CompactCold {
                owner_id: intern.intern(cold.owner.stable_id.0.as_str()),
                epoch: cold.owner.epoch.0,
                cold_tier_id,
                object_locator,
                length: cold.length,
                checksum: cold.checksum.unwrap_or_default(),
                has_checksum: cold.checksum.is_some(),
                state: cold.state,
                replicas,
            })
        });

        let mut flags = 0u32;
        let mut stored = StoredIdentity::default();
        let has_any_identity = route.namespace.is_some()
            || route.logical_key.is_some()
            || route.canonical_key.is_some()
            || route.sharing_scope.is_some()
            || route.qos_tier.is_some();
        if has_any_identity {
            let derived = parse_legacy_scope_parts(map_key.as_ref());
            if let Some(scope) = route.namespace.as_ref() {
                flags |= ID_NAMESPACE;
                let is_derived =
                    derived.is_some_and(|(tenant, _)| matches_derived_scope(scope, tenant));
                if !is_derived {
                    stored.namespace = Some(scope.clone());
                }
            }
            if let Some(logical) = route.logical_key.as_deref() {
                flags |= ID_LOGICAL;
                if derived.map(|(_, lk)| lk) != Some(logical) {
                    stored.logical_key = Some(logical.to_string());
                }
            }
            if let Some(canonical) = route.canonical_key.as_deref() {
                flags |= ID_CANONICAL;
                let is_derived = derived.is_some_and(|(tenant, logical_key)| {
                    matches_derived_canonical_key(canonical, tenant, logical_key)
                });
                if !is_derived {
                    stored.canonical_key = Some(canonical.to_string());
                }
            }
            if let Some(sharing) = route.sharing_scope.as_deref() {
                flags |= ID_SHARING;
                if derived.map(|(tenant, _)| tenant) != Some(sharing) {
                    stored.sharing_scope = Some(sharing.to_string());
                }
            }
            if let Some(qos) = route.qos_tier.as_deref() {
                flags |= ID_QOS;
                if qos != DEFAULT_QOS_TIER {
                    stored.qos_tier = Some(qos.to_string());
                }
            }
        }
        let has_stored_identity = has_identity(&stored);
        let identity = if !has_stored_identity {
            None
        } else if let Some(prev_id) = prev
            .filter(|p| p.flags == flags)
            .and_then(|p| p.identity.as_ref())
            .filter(|pid| pid.as_ref() == &stored)
        {
            Some(Box::clone(prev_id))
        } else {
            Some(Box::new(stored))
        };

        let nof = match (&route.nof_backing, prev.and_then(|p| p.nof.as_ref())) {
            (None, _) => None,
            (Some(next_nof), Some(prev_nof)) if **prev_nof == *next_nof => {
                Some(Arc::clone(prev_nof))
            }
            (Some(next_nof), _) => Some(Arc::new(next_nof.clone())),
        };
        let storage_policy = match (
            &route.storage_policy,
            prev.and_then(|p| p.storage_policy.as_ref()),
        ) {
            (None, _) => None,
            (Some(next_pol), Some(prev_pol)) if **prev_pol == **next_pol => {
                Some(Arc::clone(prev_pol))
            }
            (Some(next_pol), _) => Some(Arc::new((**next_pol).clone())),
        };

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
            nof,
            identity,
            reuse_fingerprint: reuse_fp,
            storage_policy,
        }
    }

    fn resolved_scope<'a>(&'a self, map_key: &'a str) -> Option<NamespaceScopeRef<'a>> {
        if self.flags & ID_NAMESPACE == 0 {
            return None;
        }
        if let Some(scope) = self
            .identity
            .as_deref()
            .and_then(|item| item.namespace.as_ref())
        {
            return Some(NamespaceScopeRef::from_scope(scope));
        }
        let (tenant, _) = parse_legacy_scope_parts(map_key)?;
        Some(NamespaceScopeRef::from_legacy_tenant(tenant))
    }

    fn resolved_logical_key<'a>(&'a self, map_key: &'a str) -> Option<&'a str> {
        if self.flags & ID_LOGICAL == 0 {
            return None;
        }
        if let Some(logical) = self
            .identity
            .as_deref()
            .and_then(|item| item.logical_key.as_deref())
        {
            return Some(logical);
        }
        parse_legacy_scope_parts(map_key).map(|(_, logical_key)| logical_key)
    }

    fn resolved_sharing_scope<'a>(&'a self, map_key: &'a str) -> Option<&'a str> {
        if self.flags & ID_SHARING == 0 {
            return None;
        }
        if let Some(sharing) = self
            .identity
            .as_deref()
            .and_then(|item| item.sharing_scope.as_deref())
        {
            return Some(sharing);
        }
        parse_legacy_scope_parts(map_key).map(|(tenant, _)| tenant)
    }

    fn resolved_qos_tier(&self) -> Option<&str> {
        if self.flags & ID_QOS == 0 {
            return None;
        }
        Some(
            self.identity
                .as_deref()
                .and_then(|item| item.qos_tier.as_deref())
                .unwrap_or(DEFAULT_QOS_TIER),
        )
    }

    fn matches_canonical_key(&self, map_key: &str, candidate: &str) -> bool {
        if let Some(stored) = self
            .identity
            .as_deref()
            .and_then(|item| item.canonical_key.as_deref())
        {
            return stored == candidate;
        }
        parse_legacy_scope_parts(map_key).is_some_and(|(tenant, logical_key)| {
            matches_derived_canonical_key(candidate, tenant, logical_key)
        })
    }

    pub(super) fn to_route(&self, intern: &Interner, map_key: &str) -> ObjectRoute {
        let stored = self.identity.as_deref();
        let stored_ns = stored.and_then(|item| item.namespace.as_ref());
        let stored_lk = stored.and_then(|item| item.logical_key.as_ref());
        let stored_ck = stored.and_then(|item| item.canonical_key.as_ref());
        let stored_ss = stored.and_then(|item| item.sharing_scope.as_ref());
        let stored_qos = stored.and_then(|item| item.qos_tier.as_ref());

        let needs_ns = self.flags & ID_NAMESPACE != 0 && stored_ns.is_none();
        let needs_lk = self.flags & ID_LOGICAL != 0 && stored_lk.is_none();
        let needs_ck = self.flags & ID_CANONICAL != 0 && stored_ck.is_none();
        let needs_ss = self.flags & ID_SHARING != 0 && stored_ss.is_none();
        let needs_any_derived = needs_ns || needs_lk || needs_ck || needs_ss;

        let (namespace, logical_key, canonical_key, sharing_scope) = if needs_any_derived {
            let parts = parse_legacy_scope_parts(map_key);
            let namespace = if !needs_ns {
                stored_ns.cloned()
            } else {
                parts.map(|(tenant, _)| NamespaceScope::with_defaults(Some(tenant), None, None))
            };
            let logical_key = if !needs_lk {
                stored_lk.cloned()
            } else {
                parts.map(|(_, lk)| lk.to_string())
            };
            let canonical_key = if !needs_ck {
                stored_ck.cloned()
            } else {
                parts.map(|(tenant, lk)| {
                    format_canonical_key(tenant, DEFAULT_DOMAIN, DEFAULT_OBJECT_SET, lk)
                })
            };
            let sharing_scope = if !needs_ss {
                stored_ss.cloned()
            } else {
                parts.map(|(tenant, _)| tenant.to_string())
            };
            (namespace, logical_key, canonical_key, sharing_scope)
        } else {
            (
                stored_ns.cloned(),
                stored_lk.cloned(),
                stored_ck.cloned(),
                stored_ss.cloned(),
            )
        };

        let qos_tier = if self.flags & ID_QOS == 0 {
            None
        } else {
            Some(
                stored_qos
                    .cloned()
                    .unwrap_or_else(|| DEFAULT_QOS_TIER.to_string()),
            )
        };

        let replica_slice = self.replica_slice();
        let mut replicas = Vec::with_capacity(replica_slice.len());
        for replica in replica_slice {
            replicas.push(unpack_replica(intern, replica));
        }

        ObjectRoute {
            storage_policy: self.storage_policy.as_deref().cloned().map(Box::new),
            key: ObjectKey::new(self.key.to_string()),
            namespace,
            logical_key,
            canonical_key,
            sharing_scope,
            qos_tier,
            version: self.version,
            state: self.state,
            compatibility: self
                .compat
                .as_deref()
                .cloned()
                .unwrap_or_else(CompatibilityDescriptor::default),
            replicas,
            cold_backing: self.cold.as_ref().map(|cold| unpack_cold(intern, cold)),
            nof_backing: self.nof.as_ref().map(|item| item.as_ref().clone()),
        }
    }

    fn matches_identity(&self, map_key: &str, route: &ObjectRoute) -> bool {
        let expected_flags = (u32::from(route.namespace.is_some()) * ID_NAMESPACE)
            | (u32::from(route.logical_key.is_some()) * ID_LOGICAL)
            | (u32::from(route.canonical_key.is_some()) * ID_CANONICAL)
            | (u32::from(route.sharing_scope.is_some()) * ID_SHARING)
            | (u32::from(route.qos_tier.is_some()) * ID_QOS);
        if self.flags != expected_flags {
            return false;
        }
        if expected_flags == 0 {
            return true;
        }
        if let Some(ns) = route.namespace.as_ref() {
            if self.resolved_scope(map_key) != Some(NamespaceScopeRef::from_scope(ns)) {
                return false;
            }
        }
        if let Some(lk) = route.logical_key.as_deref() {
            if self.resolved_logical_key(map_key) != Some(lk) {
                return false;
            }
        }
        if let Some(ck) = route.canonical_key.as_deref() {
            if !self.matches_canonical_key(map_key, ck) {
                return false;
            }
        }
        if let Some(ss) = route.sharing_scope.as_deref() {
            if self.resolved_sharing_scope(map_key) != Some(ss) {
                return false;
            }
        }
        if let Some(qos) = route.qos_tier.as_deref() {
            if self.resolved_qos_tier() != Some(qos) {
                return false;
            }
        }
        true
    }

    /// Returns true when `self` and `route` have the exact same reuse identity
    /// (and therefore the same `reuse_fingerprint`), without allocating.
    pub(super) fn same_reuse_inputs(&self, map_key: &str, route: &ObjectRoute) -> bool {
        const REUSE_FLAGS_MASK: u32 = ID_NAMESPACE | ID_LOGICAL | ID_CANONICAL | ID_SHARING;
        let expected_flags = (u32::from(route.namespace.is_some()) * ID_NAMESPACE)
            | (u32::from(route.logical_key.is_some()) * ID_LOGICAL)
            | (u32::from(route.canonical_key.is_some()) * ID_CANONICAL)
            | (u32::from(route.sharing_scope.is_some()) * ID_SHARING)
            | (u32::from(route.qos_tier.is_some()) * ID_QOS);
        if (self.flags & REUSE_FLAGS_MASK) != (expected_flags & REUSE_FLAGS_MASK) {
            return false;
        }
        if self.flags & REUSE_FLAGS_MASK == 0 {
            return true;
        }
        if let Some(ns) = route.namespace.as_ref() {
            if self.resolved_scope(map_key) != Some(NamespaceScopeRef::from_scope(ns)) {
                return false;
            }
        }
        if let Some(lk) = route.logical_key.as_deref() {
            if self.resolved_logical_key(map_key) != Some(lk) {
                return false;
            }
        }
        if let Some(ck) = route.canonical_key.as_deref() {
            if !self.matches_canonical_key(map_key, ck) {
                return false;
            }
        }
        if let Some(ss) = route.sharing_scope.as_deref() {
            if self.resolved_sharing_scope(map_key) != Some(ss) {
                return false;
            }
        }
        true
    }

    /// Zero-allocation structural equality check against a materialized `ObjectRoute`.
    pub(super) fn matches_route(
        &self,
        intern: &Interner,
        map_key: &str,
        route: &ObjectRoute,
    ) -> bool {
        if self.version != route.version
            || self.state != route.state
            || self.key.as_ref() != route.key.0.as_str()
        {
            return false;
        }
        if !self.matches_identity(map_key, route) {
            return false;
        }

        let compat_matches = match self.compat.as_deref() {
            Some(c) => c == &route.compatibility,
            None => is_default_compatibility(&route.compatibility),
        };
        if !compat_matches {
            return false;
        }

        let stored_replicas = self.replica_slice();
        if stored_replicas.len() != route.replicas.len() {
            return false;
        }
        for (sr, rr) in stored_replicas.iter().zip(route.replicas.iter()) {
            if !replica_matches(intern, sr, rr) {
                return false;
            }
        }

        match (self.cold.as_deref(), route.cold_backing.as_ref()) {
            (None, None) => {}
            (Some(sc), Some(rc)) => {
                if !cold_matches(intern, sc, rc) {
                    return false;
                }
            }
            _ => return false,
        }

        if self.nof.as_deref() != route.nof_backing.as_ref() {
            return false;
        }
        if self.storage_policy.as_deref() != route.storage_policy.as_deref() {
            return false;
        }

        true
    }

    /// Zero-allocation reuse-identity equality check used by `list_reuse_candidates`.
    pub(super) fn matches_reuse(&self, map_key: &str, reuse: &ReuseIdentity) -> bool {
        let Some(fp) = self.reuse_fingerprint else {
            return false;
        };
        if fp != reuse_fingerprint(reuse) {
            return false;
        }

        let stored = self.identity.as_deref();
        let (tenant, domain, object_set, logical_key): (
            Cow<'_, str>,
            Cow<'_, str>,
            Cow<'_, str>,
            Cow<'_, str>,
        ) = if self.flags & (ID_NAMESPACE | ID_LOGICAL) == (ID_NAMESPACE | ID_LOGICAL) {
            let ns = match stored.and_then(|item| item.namespace.as_ref()) {
                Some(ns) => (
                    ns.tenant.as_str(),
                    ns.domain.as_str(),
                    ns.object_set.as_str(),
                ),
                None => match parse_legacy_scope_parts(map_key) {
                    Some((t, _)) => (t, DEFAULT_DOMAIN, DEFAULT_OBJECT_SET),
                    None => {
                        let def = NamespaceScope::default();
                        return self.matches_reuse_slow(map_key, &def, reuse);
                    }
                },
            };
            let lk = match stored.and_then(|item| item.logical_key.as_deref()) {
                Some(lk) => lk,
                None => match parse_legacy_scope_parts(map_key) {
                    Some((_, lk)) => lk,
                    None => return false,
                },
            };
            (
                Cow::Borrowed(ns.0),
                Cow::Borrowed(ns.1),
                Cow::Borrowed(ns.2),
                Cow::Borrowed(lk),
            )
        } else {
            let Some((tenant, logical_key)) = parse_legacy_scope_parts(map_key) else {
                return false;
            };
            (
                Cow::Borrowed(tenant),
                Cow::Borrowed(DEFAULT_DOMAIN),
                Cow::Borrowed(DEFAULT_OBJECT_SET),
                Cow::Borrowed(logical_key),
            )
        };

        if tenant.as_ref() != reuse.tenant.as_str() || domain.as_ref() != reuse.domain.as_str() {
            return false;
        }
        let sharing_scope = if self.flags & ID_SHARING != 0 {
            stored
                .and_then(|item| item.sharing_scope.as_deref())
                .unwrap_or(tenant.as_ref())
        } else {
            object_set.as_ref()
        };
        if sharing_scope != reuse.sharing_scope.as_str() {
            return false;
        }
        if let Some(ck) = stored.and_then(|item| item.canonical_key.as_deref()) {
            return ck == reuse.canonical_key.as_str();
        }
        matches_derived_canonical_key_parts(
            reuse.canonical_key.as_str(),
            tenant.as_ref(),
            domain.as_ref(),
            object_set.as_ref(),
            logical_key.as_ref(),
        )
    }

    #[cold]
    fn matches_reuse_slow(
        &self,
        map_key: &str,
        _fallback_scope: &NamespaceScope,
        reuse: &ReuseIdentity,
    ) -> bool {
        // Only reachable if ID_NAMESPACE is set on a non-legacy key with no stored namespace,
        // which commit() never produces, but handle identically to materialize + route_reuse_identity.
        let mut stored = self.identity.as_deref().cloned().unwrap_or_default();
        if self.flags & ID_NAMESPACE != 0 && stored.namespace.is_none() {
            stored.namespace = Some(NamespaceScope::default());
        }
        let ns = stored.namespace.unwrap_or_else(|| {
            parse_legacy_scope_parts(map_key)
                .map(|(t, _)| NamespaceScope::with_defaults(Some(t), None, None))
                .unwrap_or_default()
        });
        let lk = stored
            .logical_key
            .as_deref()
            .or_else(|| parse_legacy_scope_parts(map_key).map(|(_, lk)| lk));
        let Some(lk) = lk else {
            return false;
        };
        if ns.tenant != reuse.tenant || ns.domain != reuse.domain {
            return false;
        }
        let sharing = stored
            .sharing_scope
            .as_deref()
            .unwrap_or(ns.object_set.as_str());
        if sharing != reuse.sharing_scope {
            return false;
        }
        if let Some(ck) = stored.canonical_key.as_deref() {
            return ck == reuse.canonical_key;
        }
        if self.flags & ID_CANONICAL != 0 {
            matches_derived_canonical_key(reuse.canonical_key.as_str(), ns.tenant.as_str(), lk)
        } else {
            matches_derived_canonical_key_parts(
                reuse.canonical_key.as_str(),
                ns.tenant.as_str(),
                ns.domain.as_str(),
                ns.object_set.as_str(),
                lk,
            )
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

    pub(super) fn scope_key(&self, map_key: &str) -> Option<NamespaceScope> {
        self.resolved_scope(map_key)
            .map(NamespaceScopeRef::to_owned)
    }

    pub(super) fn same_scope_as(&self, other: &StoredRoute, map_key: &str) -> bool {
        self.resolved_scope(map_key) == other.resolved_scope(map_key)
    }

    pub(super) fn reuse_fingerprint(&self) -> Option<u128> {
        self.reuse_fingerprint
    }

    #[cfg(test)]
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
}

fn matches_derived_canonical_key_parts(
    value: &str,
    tenant: &str,
    domain: &str,
    object_set: &str,
    logical_key: &str,
) -> bool {
    let Some(rest) = value.strip_prefix(tenant) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(domain) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(object_set) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('/') else {
        return false;
    };
    rest == logical_key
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

fn replica_matches(intern: &Interner, stored: &CompactReplica, route: &ReplicaRoute) -> bool {
    stored.epoch == route.owner.epoch.0
        && stored.length == route.length
        && stored.segment_offset == route.segment_offset
        && stored.offset == route.offset.unwrap_or_default()
        && (stored.flags & REPLICA_HAS_OFFSET != 0) == route.offset.is_some()
        && stored.allocation_id == route.allocation_id.unwrap_or_default()
        && (stored.flags & REPLICA_HAS_ALLOCATION != 0) == route.allocation_id.is_some()
        && stored.checksum == route.checksum.unwrap_or_default()
        && (stored.flags & REPLICA_HAS_CHECKSUM != 0) == route.checksum.is_some()
        && stored.tier == tier_to_u8(route.tier)
        && stored.priority == route.priority
        && intern.get(stored.owner_id) == route.owner.stable_id.0.as_str()
        && intern.get(stored.segment_id) == route.segment_name.0.as_str()
}

fn cold_matches(intern: &Interner, stored: &CompactCold, route: &ColdBackingRoute) -> bool {
    stored.epoch == route.owner.epoch.0
        && stored.length == route.length
        && stored.checksum == route.checksum.unwrap_or_default()
        && stored.has_checksum == route.checksum.is_some()
        && stored.state == route.state
        && stored.cold_tier_id.as_ref() == route.cold_tier_id.as_str()
        && stored.object_locator.as_ref() == route.object_locator.as_str()
        && intern.get(stored.owner_id) == route.owner.stable_id.0.as_str()
        && stored.replicas.len() == route.replicas.len()
        && stored
            .replicas
            .iter()
            .zip(route.replicas.iter())
            .all(|(sr, rr)| {
                sr.epoch == rr.owner.epoch.0
                    && intern.get(sr.owner_id) == rr.owner.stable_id.0.as_str()
                    && sr.cold_tier_id.as_ref() == rr.cold_tier_id.as_str()
                    && sr.object_locator.as_ref() == rr.object_locator.as_str()
            })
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
        cold_tier_id: cold.cold_tier_id.to_string(),
        object_locator: cold.object_locator.to_string(),
        length: cold.length,
        checksum: cold.has_checksum.then_some(cold.checksum),
        state: cold.state,
        replicas: cold
            .replicas
            .iter()
            .map(|replica| ColdBackingReplica {
                owner: runtime_id(intern, replica.owner_id, replica.epoch),
                cold_tier_id: replica.cold_tier_id.to_string(),
                object_locator: replica.object_locator.to_string(),
            })
            .collect(),
    }
}

fn has_identity(stored: &StoredIdentity) -> bool {
    stored.namespace.is_some()
        || stored.logical_key.is_some()
        || stored.canonical_key.is_some()
        || stored.sharing_scope.is_some()
        || stored.qos_tier.is_some()
}

pub(super) fn owner_key_of(replica: &CompactReplica) -> OwnerKey {
    OwnerKey {
        owner_id: replica.owner_id,
        epoch: replica.epoch,
    }
}

pub(super) fn alloc_key_of(replica: &CompactReplica) -> AllocKey {
    AllocKey {
        owner_id: replica.owner_id,
        segment_id: replica.segment_id,
        epoch: replica.epoch,
        offset: replica.segment_offset,
    }
}
