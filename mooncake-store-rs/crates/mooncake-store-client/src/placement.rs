use std::sync::Arc;

use mooncake_store_core::{ClientLease, ClientRuntimeId, MetadataBackend, Result, StoreError};
pub use mooncake_store_route::placement::PlacementChoice;
use mooncake_store_route::placement::{
    IndexedPlacementBatch, ObjectRef, PlacementPlanner as RoutePlacementPlanner,
};

use crate::StoreClient;

#[derive(Clone)]
pub struct PlacementPlanner {
    route: RoutePlacementPlanner,
}

impl PlacementPlanner {
    pub fn new(metadata: Arc<dyn MetadataBackend>) -> Self {
        Self {
            route: RoutePlacementPlanner::new(crate::observability::observe_metadata_backend(
                metadata,
            )),
        }
    }

    pub(crate) fn from_registry(nodes: mooncake_store_lifecycle::NodeRegistry) -> Self {
        Self {
            route: RoutePlacementPlanner::from_registry(nodes),
        }
    }

    pub fn scope_label(mut self, key: impl Into<String>) -> Self {
        self.route = self.route.scope_label(key);
        self
    }

    pub fn require_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.route = self.route.require_label(key, value);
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
        let candidates = self.candidates_for_client(observer)?;
        self.route.plan_with_candidates(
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
        let candidates = self.candidates_for_client(observer)?;
        Ok(self.route.ranked_candidates_with_candidates(
            observer.default_tenant(),
            object,
            &candidates,
        ))
    }

    pub fn rank_many(
        &self,
        observer: &StoreClient,
        objects: &[ObjectRef<'_>],
    ) -> Result<Vec<PlacementChoice>> {
        let candidates = self.candidates_for_client(observer)?;
        Ok(self
            .route
            .rank_many_with_candidates(observer.default_tenant(), objects, &candidates))
    }

    pub(crate) fn rank_many_indexed(
        &self,
        observer: &StoreClient,
        objects: &[ObjectRef<'_>],
    ) -> Result<IndexedPlacementBatch> {
        let candidates = self.candidates_for_client(observer)?;
        Ok(self.route.rank_many_indexed_with_candidates(
            observer.default_tenant(),
            objects,
            candidates,
        ))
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
        let candidates = self.route.candidates_from_lease(observer)?;
        self.route
            .plan_with_candidates(default_tenant, objects, replica_count, &candidates)
    }

    pub fn ranked_candidates_from_lease(
        &self,
        observer: &ClientLease,
        default_tenant: &str,
        object: &ObjectRef<'_>,
    ) -> Result<Vec<ClientRuntimeId>> {
        let candidates = self.route.candidates_from_lease(observer)?;
        Ok(self
            .route
            .ranked_candidates_with_candidates(default_tenant, object, &candidates))
    }

    pub fn rank_many_from_lease(
        &self,
        observer: &ClientLease,
        default_tenant: &str,
        objects: &[ObjectRef<'_>],
    ) -> Result<Vec<PlacementChoice>> {
        let candidates = self.route.candidates_from_lease(observer)?;
        Ok(self
            .route
            .rank_many_with_candidates(default_tenant, objects, &candidates))
    }

    fn candidates_for_client(&self, observer: &StoreClient) -> Result<Vec<ClientLease>> {
        observer.placement_candidates_snapshot(&self.route)
    }
}

pub(crate) use mooncake_store_route::placement::stable_rendezvous_score;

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
            let candidates = planner
                .route
                .candidates_from_lease(&observer)
                .expect("candidates");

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

            let indexed = planner.route.rank_many_indexed_with_candidates(
                "tenant-a",
                &objects,
                candidates.clone(),
            );
            for (i, expected) in expected_full.iter().enumerate() {
                let owners = indexed
                    .row(i)
                    .iter()
                    .map(|&idx| indexed.runtimes[idx].clone())
                    .collect::<Vec<_>>();
                assert_eq!(&owners, expected);
            }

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

        let planner = mooncake_store_route::placement::PlacementPlanner::new(metadata);
        for k in 1..=leases.len() {
            let plan = planner
                .plan_with_candidates("tenant-a", &[object], k, &leases)
                .unwrap();
            assert_eq!(plan[0].owners.as_slice(), &expected[..k], "k={k}");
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
