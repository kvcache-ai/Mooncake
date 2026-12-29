mod replication;
pub use replication::{ReplicationPolicy, ResolvedReplicationPolicy};

use mooncake_store_core::MetadataBackend;
use mooncake_store_lifecycle::NodeRegistry;
use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use mooncake_store_core::{
    ClientLease, ClientLifecycleState, ClientRuntimeId, Result, StoreError, DEFAULT_DOMAIN,
    DEFAULT_OBJECT_SET, DEFAULT_QOS_TIER,
};

const SMALL_TOP_K_THRESHOLD: usize = 8;

#[derive(Clone, Copy, Debug)]
pub struct ObjectRef<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
}

impl<'a> ObjectRef<'a> {
    pub fn new(key: &'a str) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementChoice {
    pub tenant: String,
    pub domain: String,
    pub object_set: String,
    pub qos_tier: String,
    pub key: String,
    pub owners: Vec<ClientRuntimeId>,
}

#[derive(Clone)]
pub struct PlacementPlanner {
    nodes: NodeRegistry,
    scope_label_key: String,
    required_labels: BTreeMap<String, String>,
}

pub struct IndexedPlacementBatch {
    pub runtimes: Vec<ClientRuntimeId>,
    pub rankings: Vec<usize>,
}

impl IndexedPlacementBatch {
    pub fn row(&self, object_index: usize) -> &[usize] {
        let stride = self.runtimes.len();
        if stride == 0 {
            return &[];
        }
        let start = object_index * stride;
        &self.rankings[start..start + stride]
    }
}

struct PreparedCandidate<'a> {
    runtime: &'a ClientRuntimeId,
    domain: Option<&'a str>,
    object_set: Option<&'a str>,
    qos_tier: Option<&'a str>,
}

struct PreparedCandidates<'a> {
    items: Vec<PreparedCandidate<'a>>,
    has_locality_labels: bool,
}

impl<'a> PreparedCandidates<'a> {
    fn from_leases(candidates: &'a [ClientLease]) -> Self {
        let mut has_locality_labels = false;
        let items = candidates
            .iter()
            .map(|candidate| {
                let labels = &candidate.endpoints.labels;
                let domain = labels.get("domain").map(String::as_str);
                let object_set = labels.get("object_set").map(String::as_str);
                let qos_tier = labels.get("qos_tier").map(String::as_str);
                if domain.is_some() || object_set.is_some() || qos_tier.is_some() {
                    has_locality_labels = true;
                }
                PreparedCandidate {
                    runtime: &candidate.runtime,
                    domain,
                    object_set,
                    qos_tier,
                }
            })
            .collect();
        Self {
            items,
            has_locality_labels,
        }
    }

    fn len(&self) -> usize {
        self.items.len()
    }
}

#[derive(Default)]
struct ScopeHasherCache<'a> {
    last_scope: Option<(&'a str, &'a str, &'a str, &'a str)>,
    hasher: DefaultHasher,
}

impl<'a> ScopeHasherCache<'a> {
    fn key_hasher(
        &mut self,
        tenant: &'a str,
        domain: &'a str,
        object_set: &'a str,
        qos_tier: &'a str,
        key: &str,
    ) -> DefaultHasher {
        let scope = (tenant, domain, object_set, qos_tier);
        if self.last_scope != Some(scope) {
            let mut hasher = DefaultHasher::new();
            tenant.hash(&mut hasher);
            domain.hash(&mut hasher);
            object_set.hash(&mut hasher);
            qos_tier.hash(&mut hasher);
            self.hasher = hasher;
            self.last_scope = Some(scope);
        }
        let mut key_hasher = self.hasher.clone();
        key.hash(&mut key_hasher);
        key_hasher
    }
}

impl PlacementPlanner {
    pub fn new(metadata: Arc<dyn MetadataBackend>) -> Self {
        Self::from_registry(NodeRegistry::new(metadata))
    }

    pub fn from_registry(nodes: NodeRegistry) -> Self {
        Self {
            nodes,
            scope_label_key: "pool".to_string(),
            required_labels: BTreeMap::new(),
        }
    }

    pub fn scope_label(mut self, key: impl Into<String>) -> Self {
        self.scope_label_key = key.into();
        self
    }

    pub fn require_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.required_labels.insert(key.into(), value.into());
        self
    }

    /// Direct lease-based planning may see expired or incompatible records.
    pub fn candidates_from_lease(&self, observer: &ClientLease) -> Result<Vec<ClientLease>> {
        let leases = self.nodes.list_live_clients()?;
        Ok(self.filter_snapshot(
            observer,
            leases
                .into_iter()
                .filter(is_present_lease)
                .filter(|lease| is_compatible(observer, lease)),
        ))
    }

    /// The live snapshot already excludes incompatible and suspect members.
    pub fn filter_snapshot(
        &self,
        observer: &ClientLease,
        leases: impl IntoIterator<Item = ClientLease>,
    ) -> Vec<ClientLease> {
        let pool = observer.endpoints.labels.get(&self.scope_label_key);
        let mut candidates: Vec<_> = leases
            .into_iter()
            .filter(|lease| lease.state == ClientLifecycleState::Active)
            .filter(|lease| {
                pool.is_none_or(|pool| {
                    lease.endpoints.labels.get(&self.scope_label_key) == Some(pool)
                })
            })
            .filter(|lease| {
                self.required_labels
                    .iter()
                    .all(|(key, value)| lease.endpoints.labels.get(key) == Some(value))
            })
            .collect();
        candidates.sort_by(|left, right| left.runtime.cmp(&right.runtime));
        candidates
    }

    pub fn plan_with_candidates(
        &self,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        replica_count: usize,
        candidates: &[ClientLease],
    ) -> Result<Vec<PlacementChoice>> {
        if replica_count == 0 {
            return Err(StoreError::InvalidState(
                "replica_count must be greater than zero".to_string(),
            ));
        }
        if candidates.len() < replica_count {
            return Err(StoreError::InvalidState(format!(
                "not enough active placement candidates: have={} need={replica_count}",
                candidates.len()
            )));
        }
        Ok(Self::rank_batch(
            default_tenant,
            objects,
            replica_count,
            candidates,
        ))
    }

    fn rank_batch(
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        replica_count: usize,
        candidates: &[ClientLease],
    ) -> Vec<PlacementChoice> {
        let prepared = PreparedCandidates::from_leases(candidates);
        let mut scope_cache = ScopeHasherCache::default();
        let mut scratch = Vec::with_capacity(if replica_count <= SMALL_TOP_K_THRESHOLD {
            replica_count
        } else {
            candidates.len()
        });
        let mut plans = Vec::with_capacity(objects.len());
        for object in objects {
            let (tenant, domain, object_set, qos_tier) = placement_scope(default_tenant, object);
            let key_hasher =
                scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
            select_top_k_indices(&prepared, object, &key_hasher, replica_count, &mut scratch);
            plans.push(PlacementChoice {
                tenant: tenant.to_string(),
                domain: domain.to_string(),
                object_set: object_set.to_string(),
                qos_tier: qos_tier.to_string(),
                key: object.key.to_string(),
                owners: scratch
                    .iter()
                    .map(|&(_, idx)| prepared.items[idx].runtime.clone())
                    .collect(),
            });
        }
        plans
    }

    pub fn rank_many_with_candidates(
        &self,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        candidates: &[ClientLease],
    ) -> Vec<PlacementChoice> {
        Self::rank_batch(default_tenant, objects, candidates.len(), candidates)
    }

    pub fn ranked_candidates_with_candidates(
        &self,
        default_tenant: &str,
        object: &ObjectRef<'_>,
        candidates: &[ClientLease],
    ) -> Vec<ClientRuntimeId> {
        let (tenant, domain, object_set, qos_tier) = placement_scope(default_tenant, object);
        let prepared = PreparedCandidates::from_leases(candidates);
        let mut scope_cache = ScopeHasherCache::default();
        let key_hasher = scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
        let mut scratch = Vec::with_capacity(candidates.len());
        select_top_k_indices(
            &prepared,
            object,
            &key_hasher,
            candidates.len(),
            &mut scratch,
        );
        scratch
            .iter()
            .map(|&(_, idx)| prepared.items[idx].runtime.clone())
            .collect()
    }

    pub fn rank_many_indexed_with_candidates(
        &self,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        candidates: Vec<ClientLease>,
    ) -> IndexedPlacementBatch {
        let stride = candidates.len();
        let mut rankings = Vec::with_capacity(objects.len().saturating_mul(stride));
        if stride != 0 && !objects.is_empty() {
            let prepared = PreparedCandidates::from_leases(&candidates);
            let mut scope_cache = ScopeHasherCache::default();
            let mut scratch = Vec::with_capacity(stride);
            for object in objects {
                let (tenant, domain, object_set, qos_tier) =
                    placement_scope(default_tenant, object);
                let key_hasher =
                    scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
                select_top_k_indices(&prepared, object, &key_hasher, stride, &mut scratch);
                rankings.extend(scratch.iter().map(|&(_, idx)| idx));
            }
        }
        IndexedPlacementBatch {
            runtimes: candidates
                .into_iter()
                .map(|candidate| candidate.runtime)
                .collect(),
            rankings,
        }
    }
}

fn is_present_lease(lease: &ClientLease) -> bool {
    lease.expires_at_ms
        >= std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time should advance")
            .as_millis() as u64
}

fn is_compatible(left: &ClientLease, right: &ClientLease) -> bool {
    left.compatibility.is_compatible_with(&right.compatibility)
}

fn placement_scope<'a>(
    default_tenant: &'a str,
    object: &'a ObjectRef<'a>,
) -> (&'a str, &'a str, &'a str, &'a str) {
    (
        object.tenant.unwrap_or(default_tenant),
        object.domain.unwrap_or(DEFAULT_DOMAIN),
        object.object_set.unwrap_or(DEFAULT_OBJECT_SET),
        object.qos_tier.unwrap_or(DEFAULT_QOS_TIER),
    )
}

#[inline]
fn cmp_scored_candidate(
    candidates: &[PreparedCandidate<'_>],
    left: (u64, usize),
    right: (u64, usize),
) -> Ordering {
    right
        .0
        .cmp(&left.0)
        .then_with(|| candidates[left.1].runtime.cmp(candidates[right.1].runtime))
        .then_with(|| left.1.cmp(&right.1))
}

#[inline]
fn score_prepared_candidate(
    key_hasher: &DefaultHasher,
    candidate: &PreparedCandidate<'_>,
    object: &ObjectRef<'_>,
    check_locality: bool,
) -> u64 {
    let mut hasher = key_hasher.clone();
    candidate.runtime.hash(&mut hasher);
    let base = hasher.finish();
    if check_locality {
        base.saturating_add(prepared_locality_bonus(candidate, object))
    } else {
        base
    }
}

#[inline]
fn prepared_locality_bonus(candidate: &PreparedCandidate<'_>, object: &ObjectRef<'_>) -> u64 {
    let mut bonus = 0u64;
    if let Some(domain) = object.domain {
        if candidate.domain == Some(domain) {
            bonus = bonus.saturating_add(1 << 62);
        }
    }
    if let Some(object_set) = object.object_set {
        if candidate.object_set == Some(object_set) {
            bonus = bonus.saturating_add(1 << 61);
        }
    }
    if let Some(qos_tier) = object.qos_tier {
        if candidate.qos_tier == Some(qos_tier) {
            bonus = bonus.saturating_add(1 << 60);
        }
    }
    bonus
}

fn select_top_k_indices(
    prepared: &PreparedCandidates<'_>,
    object: &ObjectRef<'_>,
    key_hasher: &DefaultHasher,
    k: usize,
    scratch: &mut Vec<(u64, usize)>,
) {
    scratch.clear();
    let count = prepared.len();
    let take = k.min(count);
    if take == 0 {
        return;
    }
    let check_locality = prepared.has_locality_labels
        && (object.domain.is_some() || object.object_set.is_some() || object.qos_tier.is_some());
    let items = &prepared.items;

    if take == 1 {
        let mut best = (
            score_prepared_candidate(key_hasher, &items[0], object, check_locality),
            0usize,
        );
        for (idx, candidate) in items.iter().enumerate().skip(1) {
            let entry = (
                score_prepared_candidate(key_hasher, candidate, object, check_locality),
                idx,
            );
            if cmp_scored_candidate(items, entry, best).is_lt() {
                best = entry;
            }
        }
        scratch.push(best);
        return;
    }

    if take <= SMALL_TOP_K_THRESHOLD && take < count {
        for (idx, candidate) in items.iter().enumerate() {
            let entry = (
                score_prepared_candidate(key_hasher, candidate, object, check_locality),
                idx,
            );
            if scratch.len() == take
                && !cmp_scored_candidate(items, entry, scratch[take - 1]).is_lt()
            {
                continue;
            }
            let pos = scratch
                .iter()
                .position(|&existing| cmp_scored_candidate(items, entry, existing).is_lt())
                .unwrap_or(scratch.len());
            if pos < take {
                if scratch.len() == take {
                    scratch.pop();
                }
                scratch.insert(pos, entry);
            }
        }
        return;
    }

    scratch.extend(items.iter().enumerate().map(|(idx, candidate)| {
        (
            score_prepared_candidate(key_hasher, candidate, object, check_locality),
            idx,
        )
    }));
    if take < count {
        scratch.select_nth_unstable_by(take, |&left, &right| {
            cmp_scored_candidate(items, left, right)
        });
        scratch.truncate(take);
    }
    scratch.sort_unstable_by(|&left, &right| cmp_scored_candidate(items, left, right));
}

/// Shared deterministic score for stable, minimally disruptive placement.
///
/// Callers choose which candidate identity participates in the hash. Object
/// placement uses the full runtime epoch; long-lived resource ownership may
/// use only the stable client identity.
pub fn stable_rendezvous_score<T: Hash + ?Sized>(parts: &[&str], candidate: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    for part in parts {
        part.hash(&mut hasher);
    }
    candidate.hash(&mut hasher);
    hasher.finish()
}
