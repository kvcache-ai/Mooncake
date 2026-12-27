use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use mooncake_store_core::{
    ClientLease, ClientLifecycleState, ClientRuntimeId, MetadataBackend, Result, StoreError,
};

use crate::{ObjectRef, StoreClient};

const DEFAULT_SCOPE_LABEL: &str = "pool";
const SMALL_TOP_K_THRESHOLD: usize = 8;

fn is_present_lease(lease: &ClientLease) -> bool {
    lease.expires_at_ms
        >= std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time should advance")
            .as_millis() as u64
}

pub(crate) struct IndexedPlacementBatch {
    pub(crate) runtimes: Vec<ClientRuntimeId>,
    pub(crate) rankings: Vec<usize>,
}

impl IndexedPlacementBatch {
    pub(crate) fn row(&self, object_index: usize) -> &[usize] {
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
    metadata: Arc<dyn MetadataBackend>,
    scope_label_key: String,
    required_labels: BTreeMap<String, String>,
}

impl PlacementPlanner {
    pub fn new(metadata: Arc<dyn MetadataBackend>) -> Self {
        Self {
            metadata: crate::observability::observe_metadata_backend(metadata),
            scope_label_key: DEFAULT_SCOPE_LABEL.to_string(),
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

    pub fn plan(
        &self,
        observer: &StoreClient,
        objects: &[ObjectRef<'_>],
        replica_count: usize,
    ) -> Result<Vec<PlacementChoice>> {
        if replica_count == 0 {
            return Err(StoreError::InvalidState(
                "replica_count must be greater than zero".to_string(),
            ));
        }
        let candidates = self.candidates_for_client(observer, replica_count)?;
        self.plan_with_candidates(
            observer.default_tenant(),
            objects,
            replica_count,
            &candidates,
        )
    }

    pub fn ranked_candidates(
        &self,
        observer: &StoreClient,
        object: &ObjectRef<'_>,
    ) -> Result<Vec<ClientRuntimeId>> {
        let tenant = object.tenant.unwrap_or(observer.default_tenant());
        let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
        let object_set = object
            .object_set
            .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
        let qos_tier = object
            .qos_tier
            .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
        let candidates = self.candidates_for_client(observer, 1)?;
        Ok(self.rank_candidates(object, tenant, domain, object_set, qos_tier, &candidates))
    }

    pub fn rank_many(
        &self,
        observer: &StoreClient,
        objects: &[ObjectRef<'_>],
    ) -> Result<Vec<PlacementChoice>> {
        let candidates = self.candidates_for_client(observer, 1)?;
        self.rank_many_with_candidates(observer.default_tenant(), objects, &candidates)
    }

    pub(crate) fn rank_many_indexed(
        &self,
        observer: &StoreClient,
        objects: &[ObjectRef<'_>],
    ) -> Result<IndexedPlacementBatch> {
        let candidates = self.candidates_for_client(observer, 1)?;
        let default_tenant = observer.default_tenant();
        let stride = candidates.len();
        let mut rankings = Vec::with_capacity(objects.len().saturating_mul(stride));
        if stride != 0 && !objects.is_empty() {
            let prepared = PreparedCandidates::from_leases(&candidates);
            let mut scope_cache = ScopeHasherCache::default();
            let mut scratch = Vec::with_capacity(stride);
            for object in objects {
                let tenant = object.tenant.unwrap_or(default_tenant);
                let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
                let object_set = object
                    .object_set
                    .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
                let qos_tier = object
                    .qos_tier
                    .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
                let key_hasher =
                    scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
                select_top_k_indices(&prepared, object, &key_hasher, stride, &mut scratch);
                rankings.extend(scratch.iter().map(|&(_, idx)| idx));
            }
        }
        let runtimes = candidates
            .into_iter()
            .map(|candidate| candidate.runtime)
            .collect();
        Ok(IndexedPlacementBatch { runtimes, rankings })
    }

    pub fn plan_from_lease(
        &self,
        observer: &ClientLease,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        replica_count: usize,
    ) -> Result<Vec<PlacementChoice>> {
        if replica_count == 0 {
            return Err(StoreError::InvalidState(
                "replica_count must be greater than zero".to_string(),
            ));
        }
        let candidates = self.candidates(observer)?;
        self.plan_with_candidates(default_tenant, objects, replica_count, &candidates)
    }

    pub fn ranked_candidates_from_lease(
        &self,
        observer: &ClientLease,
        default_tenant: &str,
        object: &ObjectRef<'_>,
    ) -> Result<Vec<ClientRuntimeId>> {
        let tenant = object.tenant.unwrap_or(default_tenant);
        let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
        let object_set = object
            .object_set
            .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
        let qos_tier = object
            .qos_tier
            .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
        let candidates = self.candidates(observer)?;
        Ok(self.rank_candidates(object, tenant, domain, object_set, qos_tier, &candidates))
    }

    pub fn rank_many_from_lease(
        &self,
        observer: &ClientLease,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
    ) -> Result<Vec<PlacementChoice>> {
        let candidates = self.candidates(observer)?;
        self.rank_many_with_candidates(default_tenant, objects, &candidates)
    }

    fn candidates_for_client(
        &self,
        observer: &StoreClient,
        _minimum: usize,
    ) -> Result<Vec<ClientLease>> {
        observer.placement_candidates_snapshot(&self.scope_label_key, &self.required_labels, false)
    }

    fn candidates(&self, observer: &ClientLease) -> Result<Vec<ClientLease>> {
        let pool = observer
            .endpoints
            .labels
            .get(&self.scope_label_key)
            .cloned();
        let mut candidates = self
            .metadata
            .list_live_clients()?
            .into_iter()
            .filter(is_present_lease)
            .filter(|lease| lease.state == ClientLifecycleState::Active)
            .filter(|lease| is_compatible(observer, lease))
            .filter(|lease| {
                pool.as_ref().is_none_or(|pool| {
                    lease
                        .endpoints
                        .labels
                        .get(&self.scope_label_key)
                        .is_some_and(|value| value == pool)
                })
            })
            .filter(|lease| {
                self.required_labels.iter().all(|(key, value)| {
                    lease
                        .endpoints
                        .labels
                        .get(key)
                        .is_some_and(|candidate| candidate == value)
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| left.runtime.cmp(&right.runtime));
        Ok(candidates)
    }

    fn rank_candidates(
        &self,
        object: &ObjectRef<'_>,
        tenant: &str,
        domain: &str,
        object_set: &str,
        qos_tier: &str,
        candidates: &[ClientLease],
    ) -> Vec<ClientRuntimeId> {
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

    fn plan_with_candidates(
        &self,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        replica_count: usize,
        candidates: &[ClientLease],
    ) -> Result<Vec<PlacementChoice>> {
        if candidates.len() < replica_count {
            return Err(StoreError::InvalidState(format!(
                "not enough active placement candidates: have={} need={replica_count}",
                candidates.len()
            )));
        }
        let prepared = PreparedCandidates::from_leases(candidates);
        let mut scope_cache = ScopeHasherCache::default();
        let mut scratch = Vec::with_capacity(if replica_count <= SMALL_TOP_K_THRESHOLD {
            replica_count
        } else {
            candidates.len()
        });
        let mut plans = Vec::with_capacity(objects.len());
        for object in objects {
            let tenant = object.tenant.unwrap_or(default_tenant);
            let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
            let object_set = object
                .object_set
                .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
            let qos_tier = object
                .qos_tier
                .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
            let key_hasher =
                scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
            select_top_k_indices(&prepared, object, &key_hasher, replica_count, &mut scratch);
            let owners = scratch
                .iter()
                .map(|&(_, idx)| prepared.items[idx].runtime.clone())
                .collect();
            plans.push(PlacementChoice {
                tenant: tenant.to_string(),
                domain: domain.to_string(),
                object_set: object_set.to_string(),
                qos_tier: qos_tier.to_string(),
                key: object.key.to_string(),
                owners,
            });
        }
        Ok(plans)
    }

    fn rank_many_with_candidates(
        &self,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
        candidates: &[ClientLease],
    ) -> Result<Vec<PlacementChoice>> {
        let prepared = PreparedCandidates::from_leases(candidates);
        let mut scope_cache = ScopeHasherCache::default();
        let mut scratch = Vec::with_capacity(candidates.len());
        let mut plans = Vec::with_capacity(objects.len());
        for object in objects {
            let tenant = object.tenant.unwrap_or(default_tenant);
            let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
            let object_set = object
                .object_set
                .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
            let qos_tier = object
                .qos_tier
                .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
            let key_hasher =
                scope_cache.key_hasher(tenant, domain, object_set, qos_tier, object.key);
            select_top_k_indices(
                &prepared,
                object,
                &key_hasher,
                candidates.len(),
                &mut scratch,
            );
            let owners = scratch
                .iter()
                .map(|&(_, idx)| prepared.items[idx].runtime.clone())
                .collect();
            plans.push(PlacementChoice {
                tenant: tenant.to_string(),
                domain: domain.to_string(),
                object_set: object_set.to_string(),
                qos_tier: qos_tier.to_string(),
                key: object.key.to_string(),
                owners,
            });
        }
        Ok(plans)
    }
}

fn is_compatible(left: &ClientLease, right: &ClientLease) -> bool {
    left.compatibility.is_compatible_with(&right.compatibility)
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
pub(crate) fn stable_rendezvous_score<T: Hash + ?Sized>(parts: &[&str], candidate: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    for part in parts {
        part.hash(&mut hasher);
    }
    candidate.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mooncake_store_core::{
        ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId,
        CompatibilityDescriptor, MetadataBackend, SegmentName,
    };
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    use super::PlacementPlanner;
    use crate::ObjectRef;

    #[test]
    fn planner_filters_to_active_storage_nodes_in_same_pool() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        publish_client(
            metadata.as_ref(),
            "writer",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "false",
        );
        publish_client(
            metadata.as_ref(),
            "storage-a",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
        );
        publish_client(
            metadata.as_ref(),
            "storage-b",
            1,
            ClientLifecycleState::Standby,
            "pool-a",
            "true",
        );
        publish_client(
            metadata.as_ref(),
            "storage-c",
            1,
            ClientLifecycleState::Active,
            "pool-b",
            "true",
        );

        let observer = metadata
            .list_live_clients()
            .expect("list should work")
            .into_iter()
            .find(|lease| lease.runtime.stable_id.0 == "writer")
            .expect("writer should exist");

        let planner = PlacementPlanner::new(metadata).require_label("storage", "true");
        let plans = planner
            .plan_from_lease(
                &observer,
                "tenant-a",
                &[ObjectRef::new("key-1").tenant("tenant-a")],
                1,
            )
            .expect("plan should work");

        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].owners.len(), 1);
        assert_eq!(plans[0].owners[0].stable_id.0, "storage-a");
    }

    #[test]
    fn planner_spreads_keys_across_active_nodes() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        publish_client(
            metadata.as_ref(),
            "writer",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "false",
        );
        publish_client(
            metadata.as_ref(),
            "storage-a",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
        );
        publish_client(
            metadata.as_ref(),
            "storage-b",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
        );

        let observer = metadata
            .list_live_clients()
            .expect("list should work")
            .into_iter()
            .find(|lease| lease.runtime.stable_id.0 == "writer")
            .expect("writer should exist");
        let planner = PlacementPlanner::new(metadata).require_label("storage", "true");
        let refs = (0..64)
            .map(|index| {
                ObjectRef::new(Box::leak(format!("key-{index}").into_boxed_str()))
                    .tenant("tenant-a")
            })
            .collect::<Vec<_>>();
        let plans = planner
            .plan_from_lease(&observer, "tenant-a", &refs, 1)
            .expect("plan should work");

        let mut owners = std::collections::BTreeMap::<String, usize>::new();
        for plan in plans {
            *owners
                .entry(plan.owners[0].stable_id.0.clone())
                .or_default() += 1;
        }
        assert_eq!(owners.len(), 2);
    }

    #[test]
    fn planner_filters_incompatible_storage_nodes() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        publish_client(
            metadata.as_ref(),
            "writer",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "false",
        );
        publish_client_with_compat(
            metadata.as_ref(),
            "storage-a",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
            CompatibilityDescriptor::default(),
        );
        let incompatible = CompatibilityDescriptor {
            transport_api_version: 2,
            ..CompatibilityDescriptor::default()
        };
        publish_client_with_compat(
            metadata.as_ref(),
            "storage-b",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
            incompatible,
        );

        let observer = metadata
            .list_live_clients()
            .expect("list should work")
            .into_iter()
            .find(|lease| lease.runtime.stable_id.0 == "writer")
            .expect("writer should exist");
        let planner = PlacementPlanner::new(metadata).require_label("storage", "true");

        let error = planner
            .plan_from_lease(
                &observer,
                "tenant-a",
                &[ObjectRef::new("key-1").tenant("tenant-a")],
                2,
            )
            .expect_err("incompatible node should not count as a candidate");
        assert!(error
            .to_string()
            .contains("not enough active placement candidates"));
    }

    #[test]
    fn planner_prefers_matching_namespace_labels() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        publish_client(
            metadata.as_ref(),
            "writer",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "false",
        );
        publish_labeled_client(
            metadata.as_ref(),
            "storage-a",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
            Some("domain-a"),
            Some("set-a"),
            Some("gold"),
        );
        publish_labeled_client(
            metadata.as_ref(),
            "storage-b",
            1,
            ClientLifecycleState::Active,
            "pool-a",
            "true",
            Some("domain-b"),
            Some("set-b"),
            Some("silver"),
        );

        let observer = metadata
            .list_live_clients()
            .expect("list should work")
            .into_iter()
            .find(|lease| lease.runtime.stable_id.0 == "writer")
            .expect("writer should exist");
        let planner = PlacementPlanner::new(metadata).require_label("storage", "true");
        let owners = planner
            .ranked_candidates_from_lease(
                &observer,
                "tenant-a",
                &ObjectRef::new("key-1")
                    .tenant("tenant-a")
                    .domain("domain-a")
                    .object_set("set-a")
                    .qos_tier("gold"),
            )
            .expect("ranking should work");
        assert_eq!(owners[0].stable_id.0, "storage-a");
    }

    fn reference_locality_bonus(candidate: &ClientLease, object: &ObjectRef<'_>) -> u64 {
        let mut bonus = 0u64;
        if object.domain.is_some_and(|domain| {
            candidate
                .endpoints
                .labels
                .get("domain")
                .is_some_and(|value| value == domain)
        }) {
            bonus = bonus.saturating_add(1 << 62);
        }
        if object.object_set.is_some_and(|object_set| {
            candidate
                .endpoints
                .labels
                .get("object_set")
                .is_some_and(|value| value == object_set)
        }) {
            bonus = bonus.saturating_add(1 << 61);
        }
        if object.qos_tier.is_some_and(|qos_tier| {
            candidate
                .endpoints
                .labels
                .get("qos_tier")
                .is_some_and(|value| value == qos_tier)
        }) {
            bonus = bonus.saturating_add(1 << 60);
        }
        bonus
    }

    fn reference_rank(
        object: &ObjectRef<'_>,
        default_tenant: &str,
        candidates: &[ClientLease],
    ) -> Vec<ClientRuntimeId> {
        let tenant = object.tenant.unwrap_or(default_tenant);
        let domain = object.domain.unwrap_or(mooncake_store_core::DEFAULT_DOMAIN);
        let object_set = object
            .object_set
            .unwrap_or(mooncake_store_core::DEFAULT_OBJECT_SET);
        let qos_tier = object
            .qos_tier
            .unwrap_or(mooncake_store_core::DEFAULT_QOS_TIER);
        let mut scored = candidates
            .iter()
            .map(|candidate| {
                (
                    super::stable_rendezvous_score(
                        &[tenant, domain, object_set, qos_tier, object.key],
                        &candidate.runtime,
                    )
                    .saturating_add(reference_locality_bonus(candidate, object)),
                    candidate.runtime.clone(),
                )
            })
            .collect::<Vec<_>>();
        scored.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
        scored.into_iter().map(|(_, runtime)| runtime).collect()
    }

    #[test]
    fn optimized_placement_matches_reference_algorithm_bit_for_bit() {
        let domains = [None, Some("dom-a"), Some("dom-b")];
        let sets = [None, Some("set-0"), Some("set-1")];
        let tiers = [None, Some("gold"), Some("silver")];

        for &node_count in &[1usize, 2, 7, 8, 9, 16, 40] {
            let metadata = Arc::new(InMemoryMetadataBackend::new());
            publish_client(
                metadata.as_ref(),
                "writer",
                1,
                ClientLifecycleState::Active,
                "pool-a",
                "false",
            );
            for i in 0..node_count {
                publish_labeled_client(
                    metadata.as_ref(),
                    &format!("storage-{i:03}"),
                    (i % 3) as u64 + 1,
                    ClientLifecycleState::Active,
                    "pool-a",
                    "true",
                    domains[i % domains.len()],
                    sets[(i / 2) % sets.len()],
                    tiers[(i / 3) % tiers.len()],
                );
            }
            let observer = metadata
                .list_live_clients()
                .expect("list should work")
                .into_iter()
                .find(|lease| lease.runtime.stable_id.0 == "writer")
                .expect("writer should exist");
            let planner = PlacementPlanner::new(metadata).require_label("storage", "true");
            let candidates = planner.candidates(&observer).expect("candidates");

            let keys: Vec<String> = (0..32)
                .map(|i| format!("diff-key-{node_count}-{i}"))
                .collect();
            let objects: Vec<ObjectRef<'_>> = keys
                .iter()
                .enumerate()
                .map(|(i, k)| {
                    let mut obj = ObjectRef::new(k.as_str());
                    if i % 3 == 0 {
                        obj = obj.tenant("tenant-b");
                    }
                    if let Some(d) = domains[(i + 1) % domains.len()] {
                        obj = obj.domain(d);
                    }
                    if let Some(s) = sets[(i + 2) % sets.len()] {
                        obj = obj.object_set(s);
                    }
                    if let Some(t) = tiers[i % tiers.len()] {
                        obj = obj.qos_tier(t);
                    }
                    obj
                })
                .collect();

            let expected_full: Vec<Vec<ClientRuntimeId>> = objects
                .iter()
                .map(|obj| reference_rank(obj, "tenant-a", &candidates))
                .collect();

            let ranked = planner
                .rank_many_from_lease(&observer, "tenant-a", &objects)
                .expect("rank_many should succeed");
            for (choice, expected) in ranked.iter().zip(expected_full.iter()) {
                assert_eq!(&choice.owners, expected);
            }

            for (obj, expected) in objects.iter().take(6).zip(expected_full.iter()) {
                let single = planner
                    .ranked_candidates_from_lease(&observer, "tenant-a", obj)
                    .expect("ranked_candidates should succeed");
                assert_eq!(&single, expected);
            }

            for &replica_count in &[1usize, 2, 3, 8, 9, 12, node_count] {
                if replica_count > node_count {
                    continue;
                }
                let planned = planner
                    .plan_from_lease(&observer, "tenant-a", &objects, replica_count)
                    .expect("plan should succeed");
                for (choice, expected) in planned.iter().zip(expected_full.iter()) {
                    assert_eq!(
                        choice.owners.as_slice(),
                        &expected[..replica_count],
                        "mismatch for node_count={node_count} replica_count={replica_count} key={}",
                        choice.key
                    );
                }
            }
        }
    }

    #[test]
    fn select_top_k_breaks_ties_identically_for_sorted_and_unsorted_candidates() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        for (id, epoch) in [("node-c", 1), ("node-a", 1), ("node-a", 2), ("node-b", 1)] {
            publish_labeled_client(
                metadata.as_ref(),
                id,
                epoch,
                ClientLifecycleState::Active,
                "pool-a",
                "true",
                Some("dom-a"),
                Some("set-a"),
                Some("gold"),
            );
        }
        let mut leases = metadata.list_live_clients().expect("list should work");
        leases.sort_by(|l, r| r.runtime.cmp(&l.runtime));

        let object = ObjectRef::new("tie-key")
            .tenant("tenant-a")
            .domain("dom-a")
            .object_set("set-a")
            .qos_tier("gold");
        let expected = reference_rank(&object, "tenant-a", &leases);

        let prepared = super::PreparedCandidates::from_leases(&leases);
        let mut cache = super::ScopeHasherCache::default();
        let key_hasher = cache.key_hasher("tenant-a", "dom-a", "set-a", "gold", "tie-key");
        let mut scratch = Vec::new();

        for k in 1..=leases.len() {
            super::select_top_k_indices(&prepared, &object, &key_hasher, k, &mut scratch);
            let actual: Vec<ClientRuntimeId> = scratch
                .iter()
                .map(|&(_, idx)| prepared.items[idx].runtime.clone())
                .collect();
            assert_eq!(actual.as_slice(), &expected[..k], "k={k}");
        }
    }

    fn publish_client(
        metadata: &InMemoryMetadataBackend,
        stable_id: &str,
        epoch: u64,
        state: ClientLifecycleState,
        pool: &str,
        storage: &str,
    ) {
        publish_client_with_compat(
            metadata,
            stable_id,
            epoch,
            state,
            pool,
            storage,
            CompatibilityDescriptor::default(),
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_labeled_client(
        metadata: &InMemoryMetadataBackend,
        stable_id: &str,
        epoch: u64,
        state: ClientLifecycleState,
        pool: &str,
        storage: &str,
        domain: Option<&str>,
        object_set: Option<&str>,
        qos_tier: Option<&str>,
    ) {
        let runtime = ClientRuntimeId::new(stable_id, ClientEpoch(epoch));
        let mut endpoints = ClientEndpointSet {
            rpc_address: "127.0.0.1:0".to_string(),
            segment_name: Some(SegmentName::new(format!("{stable_id}-segment"))),
            labels: Default::default(),
        };
        endpoints
            .labels
            .insert("pool".to_string(), pool.to_string());
        endpoints
            .labels
            .insert("storage".to_string(), storage.to_string());
        if let Some(domain) = domain {
            endpoints
                .labels
                .insert("domain".to_string(), domain.to_string());
        }
        if let Some(object_set) = object_set {
            endpoints
                .labels
                .insert("object_set".to_string(), object_set.to_string());
        }
        if let Some(qos_tier) = qos_tier {
            endpoints
                .labels
                .insert("qos_tier".to_string(), qos_tier.to_string());
        }
        metadata
            .upsert_client_lease(&ClientLease {
                runtime,
                state,
                compatibility: CompatibilityDescriptor::default(),
                endpoints,
                expires_at_ms: u64::MAX,
            })
            .expect("lease should upsert");
    }

    fn publish_client_with_compat(
        metadata: &InMemoryMetadataBackend,
        stable_id: &str,
        epoch: u64,
        state: ClientLifecycleState,
        pool: &str,
        storage: &str,
        compatibility: CompatibilityDescriptor,
    ) {
        let runtime = ClientRuntimeId::new(stable_id, ClientEpoch(epoch));
        let mut endpoints = ClientEndpointSet {
            rpc_address: "127.0.0.1:0".to_string(),
            segment_name: Some(SegmentName::new(format!("{stable_id}-segment"))),
            labels: Default::default(),
        };
        endpoints
            .labels
            .insert("pool".to_string(), pool.to_string());
        endpoints
            .labels
            .insert("storage".to_string(), storage.to_string());
        metadata
            .upsert_client_lease(&ClientLease {
                runtime,
                state,
                compatibility,
                endpoints,
                expires_at_ms: u64::MAX,
            })
            .expect("lease should upsert");
    }
}
