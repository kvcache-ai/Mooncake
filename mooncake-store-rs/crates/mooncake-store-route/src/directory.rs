use mooncake_store_core::{
    ClientLease, ClientRuntimeId, ColdBackingRouteFilter, MetadataBackend, NamespaceScope,
    ObjectKey, ObjectRoute, ReplicaRoute, Result, ReuseIdentity, RouteState, RouteVersion,
    StoreError,
};
use mooncake_store_core::{RouteUpdate, RouteUpdateResult};

/// Result of an exact replica-reference confirmation for one object key.
///
/// `Absent` is only valid when the directory has checked every authority that
/// can currently serve the key. Callers must treat a directory error as an
/// indeterminate result and retain the local allocation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteReplicaReference {
    Referenced(Box<ObjectRoute>),
    Absent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RouteOwnerScanStatus {
    Complete,
    Incomplete,
}

pub trait RouteDirectory: Send + Sync {
    fn get_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>>;

    fn get_object_routes(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        keys.iter()
            .map(|key| self.get_object_route(observer, key))
            .collect()
    }

    /// Looks up routes without exhaustive fallback probing.
    ///
    /// Hot existence checks use this path because a miss is common and must not
    /// fan out to every route authority in the cluster.
    fn get_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        self.get_object_routes(observer, keys)
    }

    fn contains_object_route(&self, observer: &ClientLease, key: &ObjectKey) -> Result<bool> {
        Ok(self
            .get_object_route(observer, key)?
            .is_some_and(|route| route.state == RouteState::Active))
    }

    fn contains_object_routes_bounded(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Result<Vec<bool>> {
        Ok(self
            .get_object_routes_bounded(observer, keys)?
            .into_iter()
            .map(|route| route.is_some_and(|route| route.state == RouteState::Active))
            .collect())
    }

    /// Proves whether any currently serving authority still references the
    /// exact replica. The default is deliberately unsupported: a canonical
    /// route read cannot prove absence when authorities may diverge.
    fn confirm_replica_reference(
        &self,
        _observer: &ClientLease,
        _key: &ObjectKey,
        _replica: &ReplicaRoute,
    ) -> Result<RouteReplicaReference> {
        Err(StoreError::Unsupported(
            "route directory does not support exact replica confirmation".to_string(),
        ))
    }

    /// Classifies allocator candidates across all currently serving route
    /// authorities. `Absent` is returned only when every authority agrees;
    /// transport errors, membership changes, and divergent answers fail closed.
    fn get_allocation_route_references_consistent(
        &self,
        _observer: &ClientLease,
        _identities: &[mooncake_store_core::AllocationRouteIdentity],
    ) -> Result<Vec<mooncake_store_core::AllocationRouteReferenceState>> {
        Err(StoreError::Unsupported(
            "route directory does not provide allocation reference queries".to_string(),
        ))
    }

    /// Returns exact route keys for lifecycle recovery. This is intentionally a
    /// separate background-only query so normal allocator reserve stays key-free.
    fn get_allocation_route_reference_keys_consistent(
        &self,
        _observer: &ClientLease,
        _identities: &[mooncake_store_core::AllocationRouteIdentity],
    ) -> Result<Vec<mooncake_store_core::AllocationRouteReference>> {
        Err(StoreError::Unsupported(
            "route directory does not provide allocation reference key queries".to_string(),
        ))
    }

    fn compare_and_swap_object_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteUpdateResult>;

    /// Remove exactly the observed route. Embedded directories also fence stale mirrors.
    fn remove_route(
        &self,
        observer: &ClientLease,
        current: &ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_object_route(observer, &current.key, Some(current.version), None)
    }

    fn next_route_version(
        &self,
        _observer: &ClientLease,
        current: Option<&ObjectRoute>,
        _key: &ObjectKey,
    ) -> RouteVersion {
        current.map_or(RouteVersion(1), |route| route.version.next())
    }

    fn next_route_versions(
        &self,
        observer: &ClientLease,
        current: &[Option<ObjectRoute>],
        keys: &[ObjectKey],
    ) -> Vec<RouteVersion> {
        debug_assert_eq!(current.len(), keys.len());
        current
            .iter()
            .zip(keys)
            .map(|(route, key)| self.next_route_version(observer, route.as_ref(), key))
            .collect()
    }

    fn metadata(&self) -> &dyn MetadataBackend;

    fn compare_and_swap_object_routes(
        &self,
        observer: &ClientLease,
        requests: &[RouteUpdate],
    ) -> Result<Vec<Result<RouteUpdateResult>>> {
        Ok(requests
            .iter()
            .map(|request| {
                self.compare_and_swap_object_route(
                    observer,
                    &request.key,
                    request.expected,
                    request.next.as_ref(),
                )
            })
            .collect())
    }

    fn get_route_for_recovery(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        self.get_object_route(observer, key)
    }

    /// A centralized store has no separate recovery index to consult on a miss.
    fn recovery_hint(&self, _key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Ok(None)
    }

    fn publish_recovered_route(
        &self,
        observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: &ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_object_route(observer, key, expected, Some(next))
    }

    fn list_routes_by_replica_owner(
        &self,
        _observer: &ClientLease,
        _owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>> {
        Err(StoreError::Unsupported(
            "route directory does not support list_routes_by_replica_owner".to_string(),
        ))
    }

    /// Visits owner routes page by page without retaining the complete result.
    fn visit_routes_by_replica_owner(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<()> {
        const MAX_COMPAT_OWNER_ROUTES: usize = 256;
        let routes = self.list_routes_by_replica_owner(observer, owner)?;
        if routes.len() > MAX_COMPAT_OWNER_ROUTES {
            return Err(StoreError::Unsupported(
                "owner-route listing exceeds the bounded compatibility page".to_string(),
            ));
        }
        for route in routes {
            visitor(route)?;
        }
        Ok(())
    }

    /// Visits an owner route set only when the directory's ownership listing is
    /// complete. Callers that release storage or replace derived state must use
    /// this variant instead of the best-effort streaming visitor above.
    ///
    /// Direct metadata directories expose an all-or-error owner listing and
    /// inherit this implementation. Paged remote directories must override it
    /// to validate their continuation snapshot before callers commit
    /// irreversible reclamation. The visitor may accumulate provisional state,
    /// but must defer side effects until this method returns `Ok(())`.
    fn visit_routes_by_replica_owner_consistent(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<()> {
        for route in self.list_routes_by_replica_owner(observer, owner)? {
            visitor(route)?;
        }
        Ok(())
    }

    /// Visits owner routes and reports whether every authority was scanned.
    ///
    /// Implementations that can query mirrored authorities should return
    /// [`RouteOwnerScanStatus::Incomplete`] when any authority failed while
    /// still delivering routes from the authorities that responded.
    fn visit_routes_by_replica_owner_with_status(
        &self,
        observer: &ClientLease,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<RouteOwnerScanStatus> {
        self.visit_routes_by_replica_owner(observer, owner, visitor)?;
        Ok(RouteOwnerScanStatus::Complete)
    }

    /// Look up the stored record without changing its version or replica list.
    fn cold_backing_route(&self, _key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Err(StoreError::Unsupported(
            "cold backing check requires a route store".into(),
        ))
    }

    fn list_routes_by_cold_backing(
        &self,
        _observer: &ClientLease,
        _filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        Err(StoreError::Unsupported(
            "cold backing queries require a route store".into(),
        ))
    }

    fn list_routes_by_cold_backing_page(
        &self,
        _observer: &ClientLease,
        _device_id: &str,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        Err(StoreError::Unsupported(
            "cold device index pagination is unavailable".into(),
        ))
    }

    fn list_routes_in_scope(
        &self,
        _observer: &ClientLease,
        _scope: &NamespaceScope,
    ) -> Result<Vec<ObjectRoute>> {
        Err(StoreError::Unsupported(
            "route directory does not support list_routes_in_scope".to_string(),
        ))
    }

    fn list_reuse_candidates(
        &self,
        _observer: &ClientLease,
        _reuse: &ReuseIdentity,
    ) -> Result<Vec<ObjectRoute>> {
        Err(StoreError::Unsupported(
            "route directory does not support list_reuse_candidates".to_string(),
        ))
    }

    fn get_version_floor(&self, _observer: &ClientLease, _key: &ObjectKey) -> Option<RouteVersion> {
        None
    }

    fn get_version_floors(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Vec<Option<RouteVersion>> {
        keys.iter()
            .map(|key| self.get_version_floor(observer, key))
            .collect()
    }

    fn get_delete_marker(&self, _observer: &ClientLease, _key: &ObjectKey) -> Option<RouteVersion> {
        None
    }

    fn get_delete_markers(
        &self,
        observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Vec<Option<RouteVersion>> {
        keys.iter()
            .map(|key| self.get_delete_marker(observer, key))
            .collect()
    }

    /// Best-effort flush of locally-held authority routes to peer authorities.
    ///
    /// Called during graceful shutdown to ensure routes are not lost if
    /// async mirror messages were dropped (channel-full scenarios).
    /// The default implementation is a no-op.
    fn flush_pending_route_mirrors(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEndpointSet, ClientEpoch, ClientLifecycleState, ClientStableId, ColdTierDeviceFilter,
        ColdTierDeviceRecord, ColdTierDeviceUpdate, ColdTierPutDeviceResult, ColdTierUsageDelta,
        CompatibilityDescriptor, HandoffPlan, ReplicaTier, RoutePolicy, RoutePolicyDomain,
        RouteState, SegmentAnnouncement, SegmentLifecycleState, SegmentName,
        TenantObjectAccounting, TenantPolicy, TenantPolicyScope, TenantQuotaAbortOutcome,
        TenantQuotaFinalizeOutcome, TenantQuotaFinalizeRequest, TenantQuotaReservation,
        TenantQuotaReservationOutcome, TenantQuotaReservationRequest, TenantQuotaState,
    };

    struct TestRouteDirectory;

    static TEST_METADATA: TestMetadataBackend = TestMetadataBackend;

    struct TestMetadataBackend;

    impl MetadataBackend for TestMetadataBackend {
        fn route_namespace(&self) -> String {
            "test".to_string()
        }
        fn upsert_client_lease(&self, _lease: &ClientLease) -> Result<()> {
            Ok(())
        }
        fn allocate_client_lease(&self, template: &ClientLease) -> Result<ClientRuntimeId> {
            Ok(template.runtime.clone())
        }
        fn update_client_state(
            &self,
            _runtime: &ClientRuntimeId,
            _next: ClientLifecycleState,
        ) -> Result<()> {
            Ok(())
        }
        fn list_live_clients(&self) -> Result<Vec<ClientLease>> {
            Ok(Vec::new())
        }
        fn publish_segment(&self, _segment: &SegmentAnnouncement) -> Result<()> {
            Ok(())
        }
        fn unpublish_segment(
            &self,
            _owner: &ClientRuntimeId,
            _segment: &SegmentName,
        ) -> Result<()> {
            Ok(())
        }
        fn list_segments(
            &self,
            _owner: Option<&ClientRuntimeId>,
        ) -> Result<Vec<SegmentAnnouncement>> {
            Ok(Vec::new())
        }
        fn update_segment_state(
            &self,
            _owner: &ClientRuntimeId,
            _segment: &SegmentName,
            _next: SegmentLifecycleState,
        ) -> Result<()> {
            Ok(())
        }
        fn put_cold_tier_device_if_absent(
            &self,
            device: &ColdTierDeviceRecord,
        ) -> Result<ColdTierPutDeviceResult> {
            Ok(ColdTierPutDeviceResult::Created(device.clone()))
        }
        fn get_cold_tier_device(&self, _device_id: &str) -> Result<Option<ColdTierDeviceRecord>> {
            Ok(None)
        }
        fn list_cold_tier_devices(
            &self,
            _filter: &ColdTierDeviceFilter,
        ) -> Result<Vec<ColdTierDeviceRecord>> {
            Ok(Vec::new())
        }
        fn update_cold_tier_device(
            &self,
            _device_id: &str,
            _update: ColdTierDeviceUpdate,
        ) -> Result<ColdTierDeviceRecord> {
            Err(StoreError::Unsupported("test".to_string()))
        }
        fn apply_cold_tier_usage_delta(
            &self,
            _device_id: &str,
            _delta: ColdTierUsageDelta,
            _updated_at_ms: u64,
        ) -> Result<ColdTierDeviceRecord> {
            Err(StoreError::Unsupported("test".to_string()))
        }
        fn get_route_policy(&self, _domain: &RoutePolicyDomain) -> Result<Option<RoutePolicy>> {
            Ok(None)
        }
        fn put_route_policy_if_absent(
            &self,
            _domain: &RoutePolicyDomain,
            _policy: &RoutePolicy,
        ) -> Result<bool> {
            Ok(true)
        }
        fn put_route_policy(
            &self,
            _domain: &RoutePolicyDomain,
            _policy: &RoutePolicy,
        ) -> Result<()> {
            Ok(())
        }
        fn delete_route_policy(&self, _domain: &RoutePolicyDomain) -> Result<bool> {
            Ok(false)
        }
        fn list_route_policies(&self) -> Result<Vec<(RoutePolicyDomain, RoutePolicy)>> {
            Ok(Vec::new())
        }
        fn get_tenant_policy(&self, _scope: &TenantPolicyScope) -> Result<Option<TenantPolicy>> {
            Ok(None)
        }
        fn list_tenant_policies(&self, _tenant: Option<&str>) -> Result<Vec<TenantPolicy>> {
            Ok(Vec::new())
        }
        fn put_tenant_policy(
            &self,
            policy: &TenantPolicy,
            _expected_version: Option<u64>,
        ) -> Result<TenantPolicy> {
            Ok(policy.clone())
        }
        fn delete_tenant_policy(
            &self,
            _scope: &TenantPolicyScope,
            _expected_version: Option<u64>,
        ) -> Result<bool> {
            Ok(false)
        }
        fn get_tenant_quota_state(
            &self,
            _scope: &TenantPolicyScope,
        ) -> Result<Option<TenantQuotaState>> {
            Ok(None)
        }
        fn get_tenant_object_accounting(
            &self,
            _key: &ObjectKey,
        ) -> Result<Option<TenantObjectAccounting>> {
            Ok(None)
        }
        fn get_tenant_quota_reservation(
            &self,
            _reservation_id: &str,
        ) -> Result<Option<TenantQuotaReservation>> {
            Ok(None)
        }
        fn list_tenant_eviction_candidates(
            &self,
            _scope: &TenantPolicyScope,
            _limit: usize,
        ) -> Result<Vec<TenantObjectAccounting>> {
            Ok(Vec::new())
        }
        fn list_tenant_quota_reservations(
            &self,
            _scope: &TenantPolicyScope,
        ) -> Result<Vec<TenantQuotaReservation>> {
            Ok(Vec::new())
        }
        fn reserve_tenant_quota(
            &self,
            _request: &TenantQuotaReservationRequest,
        ) -> Result<TenantQuotaReservationOutcome> {
            Err(StoreError::Unsupported("test".to_string()))
        }
        fn finalize_tenant_quota(
            &self,
            _request: &TenantQuotaFinalizeRequest,
        ) -> Result<TenantQuotaFinalizeOutcome> {
            Err(StoreError::Unsupported("test".to_string()))
        }
        fn abort_tenant_quota(&self, _reservation_id: &str) -> Result<TenantQuotaAbortOutcome> {
            Err(StoreError::Unsupported("test".to_string()))
        }
        fn put_handoff(&self, _handoff: &HandoffPlan) -> Result<()> {
            Ok(())
        }
        fn get_handoff(&self, _stable_id: &ClientStableId) -> Result<Option<HandoffPlan>> {
            Ok(None)
        }
    }

    impl RouteDirectory for TestRouteDirectory {
        fn metadata(&self) -> &dyn MetadataBackend {
            &TEST_METADATA
        }

        fn get_object_route(
            &self,
            _observer: &ClientLease,
            key: &ObjectKey,
        ) -> Result<Option<ObjectRoute>> {
            Ok((key.0 != "missing").then(|| sample_route(key.0.as_str())))
        }

        fn compare_and_swap_object_route(
            &self,
            _observer: &ClientLease,
            key: &ObjectKey,
            expected: Option<RouteVersion>,
            next: Option<&ObjectRoute>,
        ) -> Result<RouteUpdateResult> {
            Ok(RouteUpdateResult {
                applied: expected == Some(RouteVersion(7)),
                current: next.cloned().or_else(|| Some(sample_route(key.0.as_str()))),
                delete_version: None,
                version_floor: None,
            })
        }
    }

    fn sample_observer() -> ClientLease {
        ClientLease {
            runtime: ClientRuntimeId::new("observer", ClientEpoch(3)),
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints: ClientEndpointSet::default(),
            expires_at_ms: 1_000,
        }
    }

    fn sample_route(key: &str) -> ObjectRoute {
        ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new(key),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(7),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
                segment_name: SegmentName::new("seg-a"),
                allocation_id: None,
                offset: Some(64),
                segment_offset: 64,
                length: 8,
                checksum: Some(9),
                tier: ReplicaTier::Dram,
                priority: 1,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    #[test]
    fn route_directory_default_batch_get_uses_single_lookup() {
        let observer = sample_observer();
        let directory = TestRouteDirectory;
        let routes = directory
            .get_object_routes(
                &observer,
                &[ObjectKey::new("alpha"), ObjectKey::new("missing")],
            )
            .expect("batch get should succeed");

        assert_eq!(routes.len(), 2);
        assert_eq!(
            routes[0].as_ref().map(|route| route.key.0.as_str()),
            Some("alpha")
        );
        assert!(routes[1].is_none());
    }

    #[test]
    fn route_directory_default_batch_cas_preserves_per_item_results() {
        let observer = sample_observer();
        let directory = TestRouteDirectory;
        let replacement = sample_route("beta");
        let results = directory
            .compare_and_swap_object_routes(
                &observer,
                &[
                    RouteUpdate {
                        key: ObjectKey::new("alpha"),
                        expected: Some(RouteVersion(7)),
                        next: Some(sample_route("alpha")),
                    },
                    RouteUpdate {
                        key: ObjectKey::new("beta"),
                        expected: Some(RouteVersion(1)),
                        next: Some(replacement.clone()),
                    },
                ],
            )
            .expect("batch cas should succeed");

        assert_eq!(results.len(), 2);
        assert!(
            results[0]
                .as_ref()
                .expect("first cas should succeed")
                .applied
        );
        assert!(
            !results[1]
                .as_ref()
                .expect("second cas should succeed")
                .applied
        );
        assert_eq!(
            results[1]
                .as_ref()
                .expect("second cas should succeed")
                .current
                .as_ref()
                .map(|route| route.key.0.as_str()),
            Some("beta")
        );
    }
}
