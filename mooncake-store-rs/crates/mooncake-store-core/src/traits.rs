use std::sync::Arc;

use crate::{
    ClientLease, ClientLifecycleState, ClientRuntimeId, ClientStableId, ColdTierDeviceFilter,
    ColdTierDeviceRecord, ColdTierDeviceUpdate, ColdTierPutDeviceResult, ColdTierUsageDelta,
    HandoffPlan, ObjectKey, Result, RoutePolicy, RoutePolicyDomain, SegmentAnnouncement,
    SegmentLifecycleState, SegmentName, StoreError, TenantObjectAccounting, TenantPolicy,
    TenantPolicyScope, TenantQuotaAbortOutcome, TenantQuotaFinalizeOutcome,
    TenantQuotaFinalizeRequest, TenantQuotaReservation, TenantQuotaReservationOutcome,
    TenantQuotaReservationRequest, TenantQuotaState,
};

/// Metadata operations shared by the control plane and storage backends.
pub trait MetadataBackend: Send + Sync {
    fn route_namespace(&self) -> String;

    /// Returns the tenant whose control-plane keyspace this backend is bound to.
    ///
    /// An unbound backend returns `None` and may be used by administrative
    /// callers to select a tenant with [`Self::for_tenant`]. Operations whose
    /// explicit tenant selects the control-plane keyspace must reject a tenant
    /// different from this binding.
    fn bound_tenant(&self) -> Option<&str> {
        None
    }

    fn for_tenant(&self, _tenant: &str) -> Option<Arc<dyn MetadataBackend>> {
        None
    }

    /// Low-cardinality backend label for Store-RS metadata metrics.
    fn backend_kind(&self) -> &'static str {
        "unknown"
    }

    #[doc(hidden)]
    fn metrics_observed(&self) -> bool {
        false
    }

    /// Republishes a client lease at an already-assigned `(stable_id, epoch)`.
    ///
    /// This path is for heartbeat refresh, lifecycle-state updates, and low-level
    /// test setup. Implementations MUST reject writes whose `lease.runtime.epoch`
    /// is not strictly greater than every epoch ever observed for the same
    /// `lease.runtime.stable_id` unless the lease key already exists (refresh).
    ///
    /// If the exact lease key disappeared after expiry, implementations MAY also
    /// accept a same-epoch reclaim for the current historical high-water-mark
    /// epoch when no higher live epoch for that stable id exists. This keeps
    /// heartbeat repair and predecessor drain pinning from spuriously failing
    /// after a lease TTL gap while preserving monotonic epoch assignment.
    ///
    /// Other stale writes must be rejected with `StoreError::StaleEpoch`.
    ///
    /// Normal registration goes through [`Self::allocate_client_lease`]; callers
    /// SHOULD NOT invent new epoch values here.
    fn upsert_client_lease(&self, lease: &ClientLease) -> Result<()>;

    /// Atomically allocates the next epoch for `template.runtime.stable_id` and
    /// publishes the lease under that epoch.
    ///
    /// The epoch field of `template.runtime` is ignored. Implementations compute
    /// `new_epoch = max(active epochs for stable_id, historical HWM) + 1`, mutate
    /// the serialized lease to carry `new_epoch`, and commit the lease key, the
    /// per-stable-id active-epoch index, and the HWM in a single atomic step.
    ///
    /// Returns the assigned `ClientRuntimeId`. Callers should use the returned
    /// runtime for subsequent [`Self::update_client_state`] and refresh calls.
    fn allocate_client_lease(&self, template: &ClientLease) -> Result<ClientRuntimeId>;

    fn update_client_state(
        &self,
        runtime: &ClientRuntimeId,
        next: ClientLifecycleState,
    ) -> Result<()>;

    /// Looks up a live client lease by runtime id.
    ///
    /// # Performance
    /// The default implementation scans `list_live_clients()` in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// an indexed implementation.
    fn get_client_lease(&self, runtime: &ClientRuntimeId) -> Result<Option<ClientLease>> {
        Ok(self
            .list_live_clients()?
            .into_iter()
            .find(|lease| lease.runtime == *runtime))
    }

    /// Looks up a live client lease by stable id.
    ///
    /// # Performance
    /// The default implementation scans `list_live_clients()` in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// an indexed implementation.
    fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &ClientStableId,
    ) -> Result<Option<ClientLease>> {
        Ok(self
            .list_live_clients()?
            .into_iter()
            .find(|lease| lease.runtime.stable_id == *stable_id))
    }

    fn list_live_clients(&self) -> Result<Vec<ClientLease>>;

    /// Returns at most the requested number of live leases. Implementations
    /// return an error when the bounded query would exceed the limit.
    fn list_live_clients_bounded(&self, _limit: usize) -> Result<Vec<ClientLease>> {
        Err(crate::StoreError::Unsupported(
            "bounded live-client listing is not implemented".to_string(),
        ))
    }

    /// Read one index page. An empty page may still have a continuation.
    fn list_live_clients_page(
        &self,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<ClientLease>, Option<String>)> {
        Err(crate::StoreError::Unsupported(
            "list_live_clients_page is not available".into(),
        ))
    }

    fn publish_segment(&self, segment: &SegmentAnnouncement) -> Result<()>;

    fn unpublish_segment(&self, owner: &ClientRuntimeId, segment: &SegmentName) -> Result<()>;

    /// Looks up a segment by owner and segment name.
    ///
    /// # Performance
    /// The default implementation scans `list_segments()` in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// an indexed implementation.
    fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> Result<Option<SegmentAnnouncement>> {
        Ok(self
            .list_segments(Some(owner))?
            .into_iter()
            .find(|entry| entry.segment_name == *segment))
    }

    fn list_segments(&self, owner: Option<&ClientRuntimeId>) -> Result<Vec<SegmentAnnouncement>>;

    fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> Result<()>;

    fn put_cold_tier_device_if_absent(
        &self,
        _device: &ColdTierDeviceRecord,
    ) -> Result<ColdTierPutDeviceResult> {
        Err(StoreError::Unsupported(
            "metadata backend does not support put_cold_tier_device_if_absent".to_string(),
        ))
    }

    fn get_cold_tier_device(&self, _device_id: &str) -> Result<Option<ColdTierDeviceRecord>> {
        Err(StoreError::Unsupported(
            "metadata backend does not support get_cold_tier_device".to_string(),
        ))
    }

    fn list_cold_tier_devices(
        &self,
        _filter: &ColdTierDeviceFilter,
    ) -> Result<Vec<ColdTierDeviceRecord>> {
        Err(StoreError::Unsupported(
            "metadata backend does not support list_cold_tier_devices".to_string(),
        ))
    }

    fn update_cold_tier_device(
        &self,
        _device_id: &str,
        _update: ColdTierDeviceUpdate,
    ) -> Result<ColdTierDeviceRecord> {
        Err(StoreError::Unsupported(
            "metadata backend does not support update_cold_tier_device".to_string(),
        ))
    }

    fn apply_cold_tier_usage_delta(
        &self,
        _device_id: &str,
        _delta: ColdTierUsageDelta,
        _updated_at_ms: u64,
    ) -> Result<ColdTierDeviceRecord> {
        Err(StoreError::Unsupported(
            "metadata backend does not support apply_cold_tier_usage_delta".to_string(),
        ))
    }

    fn get_route_policy(&self, domain: &RoutePolicyDomain) -> Result<Option<RoutePolicy>>;

    fn put_route_policy_if_absent(
        &self,
        domain: &RoutePolicyDomain,
        policy: &RoutePolicy,
    ) -> Result<bool>;

    fn put_route_policy(&self, domain: &RoutePolicyDomain, policy: &RoutePolicy) -> Result<()>;

    fn delete_route_policy(&self, domain: &RoutePolicyDomain) -> Result<bool>;

    fn list_route_policies(&self) -> Result<Vec<(RoutePolicyDomain, RoutePolicy)>>;

    fn get_tenant_policy(&self, scope: &TenantPolicyScope) -> Result<Option<TenantPolicy>>;

    /// Looks up tenant policies by exact scopes.
    ///
    /// # Performance
    /// The default implementation performs one exact lookup per scope and is
    /// intended for tests or small batches. Production backends should
    /// override this when they can batch exact reads without falling back to
    /// scans.
    fn get_tenant_policies(
        &self,
        scopes: &[TenantPolicyScope],
    ) -> Result<Vec<Option<TenantPolicy>>> {
        scopes
            .iter()
            .map(|scope| self.get_tenant_policy(scope))
            .collect()
    }

    /// Lists tenants known to the metadata backend using a maintained index.
    fn list_tenants(&self) -> Result<Vec<String>> {
        Err(StoreError::Unsupported(
            "metadata backend does not support list_tenants".to_string(),
        ))
    }

    /// Read one index page. An empty page may still have a continuation.
    fn list_tenants_page(
        &self,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<String>, Option<String>)> {
        Err(crate::StoreError::Unsupported(
            "list_tenants_page is not available".into(),
        ))
    }

    fn list_tenant_policies(&self, tenant: Option<&str>) -> Result<Vec<TenantPolicy>>;

    fn put_tenant_policy(
        &self,
        policy: &TenantPolicy,
        expected_version: Option<u64>,
    ) -> Result<TenantPolicy>;

    fn delete_tenant_policy(
        &self,
        scope: &TenantPolicyScope,
        expected_version: Option<u64>,
    ) -> Result<bool>;

    fn get_tenant_quota_state(&self, scope: &TenantPolicyScope)
        -> Result<Option<TenantQuotaState>>;

    fn get_tenant_object_accounting(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<TenantObjectAccounting>>;

    fn get_tenant_quota_reservation(
        &self,
        reservation_id: &str,
    ) -> Result<Option<TenantQuotaReservation>>;

    fn list_tenant_eviction_candidates(
        &self,
        scope: &TenantPolicyScope,
        limit: usize,
    ) -> Result<Vec<TenantObjectAccounting>>;

    fn list_tenant_quota_reservations(
        &self,
        scope: &TenantPolicyScope,
    ) -> Result<Vec<TenantQuotaReservation>>;

    fn reserve_tenant_quota(
        &self,
        request: &TenantQuotaReservationRequest,
    ) -> Result<TenantQuotaReservationOutcome>;

    fn finalize_tenant_quota(
        &self,
        request: &TenantQuotaFinalizeRequest,
    ) -> Result<TenantQuotaFinalizeOutcome>;

    fn abort_tenant_quota(&self, reservation_id: &str) -> Result<TenantQuotaAbortOutcome>;

    fn put_handoff(&self, handoff: &HandoffPlan) -> Result<()>;

    fn get_handoff(&self, stable_id: &ClientStableId) -> Result<Option<HandoffPlan>>;
}

pub trait PlacementStrategy: Send + Sync {
    fn select_write_targets(
        &self,
        local: &ClientRuntimeId,
        live_clients: &[ClientLease],
        replica_count: usize,
    ) -> Result<Vec<ClientRuntimeId>>;
}
