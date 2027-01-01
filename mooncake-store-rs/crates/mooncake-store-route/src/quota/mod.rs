//! Tenant accounting across route publication and deletion.
//! The client supplies the I/O needed to evict a victim. Quota retries never hold a cache lock.

mod cache;

use std::collections::{BTreeSet, VecDeque};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{SystemTime, UNIX_EPOCH};

pub use cache::QuotaPolicyCache;
use mooncake_store_core::{
    ClientRuntimeId, LogicalObjectId, MetadataBackend, ObjectKey, ObjectRoute, Result, StoreError,
    TenantObjectAccountingState, TenantPolicyScope, TenantQuotaFinalizeRequest, TenantQuotaPolicy,
    TenantQuotaReservationRequest,
};

const RESERVATION_TTL_MS: u64 = 60_000;
const EVICTION_BATCH_SIZE: usize = 32;

pub enum QuotaOperation {
    Reserve,
    Finalize,
    Abort,
    Evict,
}

/// Per-writer quota state. All handles for one runtime share its reservation sequence.
pub struct TenantQuota {
    metadata: Arc<dyn MetadataBackend>,
    policies: Arc<QuotaPolicyCache>,
    fallback: Option<TenantQuotaPolicy>,
    writer: ClientRuntimeId,
    sequence: AtomicU64,
    record: fn(QuotaOperation, &'static str),
}

fn tenant_scope(tenant: &str) -> TenantPolicyScope {
    TenantPolicyScope::new(tenant, None::<String>, None::<String>)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should advance")
        .as_millis() as u64
}

impl TenantQuota {
    pub fn new(
        metadata: Arc<dyn MetadataBackend>,
        policies: Arc<QuotaPolicyCache>,
        fallback: Option<TenantQuotaPolicy>,
        writer: ClientRuntimeId,
        record: fn(QuotaOperation, &'static str),
    ) -> Self {
        Self {
            metadata,
            policies,
            fallback,
            writer,
            sequence: AtomicU64::new(1),
            record,
        }
    }

    pub fn due_policy_refreshes(&self, now: u64) -> Vec<String> {
        self.policies.due_tenants(now)
    }

    pub fn refresh_policies(&self, tenants: &[String], now: u64) -> Result<()> {
        self.policies
            .fetch(self.metadata.as_ref(), tenants, now)
            .map(|_| ())
    }

    pub fn requires_current_routes<'a>(
        &self,
        tenants: impl Iterator<Item = &'a str>,
    ) -> Result<bool> {
        if self.fallback.is_some() {
            return Ok(true);
        }
        let tenants = tenants.collect::<BTreeSet<_>>();
        self.policies
            .any_limit(self.metadata.as_ref(), tenants, now_ms())
    }

    fn prepare(
        &self,
        tenant: &str,
        key: &ObjectKey,
        new_length: Option<usize>,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let limit = self
            .policies
            .load(self.metadata.as_ref(), tenant, now_ms())?
            .or_else(|| self.fallback.clone());
        let Some(limit) = limit else { return Ok(None) };
        let accounting = self.metadata.get_tenant_object_accounting(key)?;
        if new_length.is_none() && accounting.is_none() {
            return Ok(None);
        }
        let previous = accounting
            .as_ref()
            .map(|object| object.committed_length)
            .unwrap_or(0);
        let created_at_ms = now_ms();
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        let (delta_bytes, delta_objects) = match new_length {
            Some(length) => (
                length as i64 - previous as i64,
                i64::from(accounting.is_none()),
            ),
            None => (-(previous as i64), -1),
        };
        Ok(Some(TenantQuotaReservationRequest {
            reservation_id: format!(
                "{}:{}:{tenant}:{seq}",
                self.writer.stable_id.0, self.writer.epoch.0
            ),
            scope: tenant_scope(tenant),
            key: key.clone(),
            expected_object_version: accounting.as_ref().map(|object| object.version),
            delta_bytes,
            delta_objects,
            limit,
            expires_at_ms: created_at_ms.saturating_add(RESERVATION_TTL_MS),
            created_at_ms,
            writer_runtime: self.writer.clone(),
        }))
    }

    fn reserve(&self, request: &TenantQuotaReservationRequest) -> Result<()> {
        let result = self.metadata.reserve_tenant_quota(request);
        (self.record)(
            QuotaOperation::Reserve,
            match &result {
                Ok(_) => "ok",
                Err(StoreError::Conflict(_) | StoreError::QuotaExceeded { .. }) => "conflict",
                Err(_) => "error",
            },
        );
        result.map(|_| ())
    }

    pub fn reserve_delete(
        &self,
        object_id: &LogicalObjectId,
        key: &ObjectKey,
        _route: &ObjectRoute,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let request = self.prepare(&object_id.scope.tenant, key, None)?;
        if let Some(request) = &request {
            self.reserve(request)?;
        }
        Ok(request)
    }

    pub fn reserve_put(
        &self,
        object_id: &LogicalObjectId,
        key: &ObjectKey,
        _current: Option<&ObjectRoute>,
        value_len: usize,
        mut load: impl FnMut(&ObjectKey) -> Result<Option<ObjectRoute>>,
        mut remove: impl FnMut(&LogicalObjectId, &ObjectKey) -> Result<()>,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let Some(mut request) = self.prepare(&object_id.scope.tenant, key, Some(value_len))? else {
            return Ok(None);
        };
        let exceeds_limit = request
            .limit
            .max_bytes
            .is_some_and(|max| request.delta_bytes.max(0) as u64 > max)
            || request
                .limit
                .max_objects
                .is_some_and(|max| request.delta_objects.max(0) as usize > max);
        let mut candidates = VecDeque::new();
        let mut attempted = BTreeSet::new();
        for _ in 0..self.tenant_local_eviction_budget(&request)? {
            let error = match self.reserve(&request) {
                Ok(()) => return Ok(Some(request)),
                Err(error) => error,
            };
            let over_quota = matches!(&error, StoreError::QuotaExceeded { .. })
                || matches!(&error, StoreError::Conflict(message)
                    if message.contains("tenant quota bytes exceeded") || message.contains("tenant quota objects exceeded"));
            if !over_quota || exceeds_limit {
                return Err(error);
            }
            if !self.evict_one(
                &request,
                &mut candidates,
                &mut attempted,
                &mut load,
                &mut remove,
            )? {
                (self.record)(QuotaOperation::Evict, "miss");
                return Err(error);
            }
            (self.record)(QuotaOperation::Evict, "ok");
            request.expected_object_version = self
                .metadata
                .get_tenant_object_accounting(key)?
                .map(|object| object.version);
        }
        Err(StoreError::Conflict(format!(
            "tenant-local quota eviction exhausted retries for {}",
            key.0
        )))
    }

    fn evict_one(
        &self,
        request: &TenantQuotaReservationRequest,
        candidates: &mut VecDeque<(ObjectKey, LogicalObjectId)>,
        attempted: &mut BTreeSet<ObjectKey>,
        load: &mut impl FnMut(&ObjectKey) -> Result<Option<ObjectRoute>>,
        remove: &mut impl FnMut(&LogicalObjectId, &ObjectKey) -> Result<()>,
    ) -> Result<bool> {
        loop {
            if candidates.is_empty() {
                for candidate in self
                    .metadata
                    .list_tenant_eviction_candidates(&request.scope, EVICTION_BATCH_SIZE)?
                {
                    if candidate.key == request.key
                        || candidate.state != TenantObjectAccountingState::Active
                        || attempted.contains(&candidate.key)
                    {
                        continue;
                    }
                    let Some(route) = load(&candidate.key)? else {
                        attempted.insert(candidate.key);
                        continue;
                    };
                    let victim = mooncake_store_core::route_logical_object_id(&route)?;
                    if victim.scope.tenant == request.scope.tenant {
                        candidates.push_back((candidate.key, victim));
                    }
                }
                if candidates.is_empty() {
                    return Ok(false);
                }
            }
            while let Some((victim_key, victim)) = candidates.pop_front() {
                attempted.insert(victim_key.clone());
                // Another writer may already have removed this candidate. Try each key once.
                if remove(&victim, &victim_key).is_ok() {
                    return Ok(true);
                }
            }
        }
    }

    pub fn finalize_put(
        &self,
        reservation: Option<&TenantQuotaReservationRequest>,
        route: &ObjectRoute,
        length: usize,
    ) -> Result<()> {
        self.finalize(reservation, Some((route.version, length as u64)))
    }

    pub fn finalize_delete(
        &self,
        reservation: Option<&TenantQuotaReservationRequest>,
    ) -> Result<()> {
        self.finalize(reservation, None)
    }

    fn finalize(
        &self,
        reservation: Option<&TenantQuotaReservationRequest>,
        committed: Option<(mooncake_store_core::RouteVersion, u64)>,
    ) -> Result<()> {
        let Some(reservation) = reservation else {
            return Ok(());
        };
        let result = self
            .metadata
            .finalize_tenant_quota(&TenantQuotaFinalizeRequest {
                reservation_id: reservation.reservation_id.clone(),
                expected_object_version: reservation.expected_object_version,
                committed_length: committed.map(|(_, length)| length),
                route_version: committed.map(|(version, _)| version),
                state: if committed.is_some() {
                    TenantObjectAccountingState::Active
                } else {
                    TenantObjectAccountingState::Deleted
                },
                updated_at_ms: now_ms(),
                updated_by: self.writer.to_string(),
            });
        (self.record)(
            QuotaOperation::Finalize,
            match &result {
                Ok(_) => "ok",
                Err(StoreError::Conflict(_)) => "conflict",
                Err(_) => "error",
            },
        );
        result.map(|_| ())
    }

    fn tenant_local_eviction_budget(
        &self,
        request: &TenantQuotaReservationRequest,
    ) -> Result<usize> {
        let state = self.metadata.get_tenant_quota_state(&request.scope)?;
        let active_objects = state
            .map(|state| {
                state
                    .used_objects
                    .saturating_add(state.pending_reserved_objects)
                    .saturating_add(request.delta_objects.max(0) as u64)
            })
            .unwrap_or_else(|| request.delta_objects.max(0) as u64);
        Ok(active_objects.max(1).min(usize::MAX as u64) as usize)
    }

    pub fn abort(
        &self,
        reservation: Option<&TenantQuotaReservationRequest>,
        context: &str,
    ) -> Result<()> {
        let Some(reservation) = reservation else {
            return Ok(());
        };
        let abort_result = self
            .metadata
            .abort_tenant_quota(&reservation.reservation_id);
        (self.record)(
            QuotaOperation::Abort,
            match &abort_result {
                Ok(_) => "ok",
                Err(StoreError::Conflict(_)) => "conflict",
                Err(_) => "error",
            },
        );
        abort_result.map(|_| ()).map_err(|error| {
            StoreError::InvalidState(format!(
                "failed to abort tenant quota reservation {} after {context}: {error}",
                reservation.reservation_id
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, CompatibilityDescriptor, NamespaceScope, ReplicaRoute, ReplicaTier,
        RouteState, RouteStore, RouteVersion, SegmentName, TenantPolicy, TenantPolicySpec,
    };
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    fn noop_record(_: QuotaOperation, _: &'static str) {}

    fn sample_route(key: &ObjectKey, version: u64, length: u64) -> ObjectRoute {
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
                segment_name: SegmentName::new("seg-a"),
                allocation_id: Some(1),
                offset: Some(0),
                segment_offset: 0,
                length,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    fn install_quota_policy(
        metadata: &InMemoryMetadataBackend,
        tenant: &str,
        max_bytes: Option<u64>,
        max_objects: Option<usize>,
    ) {
        metadata
            .put_tenant_policy(
                &TenantPolicy {
                    scope: tenant_scope(tenant),
                    spec: TenantPolicySpec {
                        quota: Some(TenantQuotaPolicy {
                            max_bytes,
                            max_objects,
                        }),
                        ..TenantPolicySpec::default()
                    },
                    version: 0,
                    updated_at_ms: 0,
                    updated_by: "quota-test".to_string(),
                },
                None,
            )
            .expect("install tenant quota policy");
    }

    fn make_quota(metadata: &Arc<InMemoryMetadataBackend>) -> TenantQuota {
        TenantQuota::new(
            metadata.clone(),
            Arc::new(QuotaPolicyCache::default()),
            None,
            ClientRuntimeId::new("writer", ClientEpoch(1)),
            noop_record,
        )
    }

    #[test]
    fn pre_quota_delete_does_not_underflow_or_leak_reservation() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let tenant = "tenant-pre-quota-delete";
        let object_id = LogicalObjectId::new(
            NamespaceScope::with_defaults(Some(tenant), None, None),
            "legacy-key",
        );
        let key = ObjectKey::from_logical_id(&object_id);
        let route = sample_route(&key, 1, 4096);
        metadata
            .compare_exchange(&key, None, Some(&route))
            .expect("publish pre-quota route");

        install_quota_policy(&metadata, tenant, Some(8192), Some(10));
        let quota = make_quota(&metadata);

        let reservation = quota
            .reserve_delete(&object_id, &key, &route)
            .expect("pre-quota delete reservation should succeed");
        assert!(reservation.is_none());
        quota
            .finalize_delete(reservation.as_ref())
            .expect("pre-quota delete finalize should succeed");

        let scope = tenant_scope(tenant);
        assert!(metadata
            .list_tenant_quota_reservations(&scope)
            .expect("list reservations")
            .is_empty());
        let state = metadata
            .get_tenant_quota_state(&scope)
            .expect("get quota state");
        assert!(state.is_none());
    }

    #[test]
    fn pre_quota_shrinking_overwrite_accounts_new_object_without_underflow() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let tenant = "tenant-pre-quota-shrink";
        let object_id = LogicalObjectId::new(
            NamespaceScope::with_defaults(Some(tenant), None, None),
            "legacy-key",
        );
        let key = ObjectKey::from_logical_id(&object_id);
        let old_route = sample_route(&key, 1, 4096);
        metadata
            .compare_exchange(&key, None, Some(&old_route))
            .expect("publish pre-quota route");

        install_quota_policy(&metadata, tenant, Some(2048), Some(10));
        let quota = make_quota(&metadata);

        let reservation = quota
            .reserve_put(
                &object_id,
                &key,
                Some(&old_route),
                1024,
                |_| Ok(None),
                |_, _| Ok(()),
            )
            .expect("shrinking overwrite reservation should succeed");
        let new_route = sample_route(&key, 2, 1024);
        quota
            .finalize_put(reservation.as_ref(), &new_route, 1024)
            .expect("shrinking overwrite finalize should succeed without underflow");

        let scope = tenant_scope(tenant);
        let state = metadata
            .get_tenant_quota_state(&scope)
            .expect("get quota state")
            .expect("quota state should exist");
        assert_eq!(state.used_bytes, 1024);
        assert_eq!(state.used_objects, 1);

        let delete_res = quota
            .reserve_delete(&object_id, &key, &new_route)
            .expect("subsequent delete reservation should succeed");
        quota
            .finalize_delete(delete_res.as_ref())
            .expect("subsequent delete finalize should succeed");
        let state = metadata
            .get_tenant_quota_state(&scope)
            .expect("get quota state")
            .expect("quota state should exist");
        assert_eq!(state.used_bytes, 0);
        assert_eq!(state.used_objects, 0);
    }

    #[test]
    fn pre_quota_growing_overwrite_then_delete_does_not_underflow() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let tenant = "tenant-pre-quota-grow";
        let object_id = LogicalObjectId::new(
            NamespaceScope::with_defaults(Some(tenant), None, None),
            "legacy-key",
        );
        let key = ObjectKey::from_logical_id(&object_id);
        let old_route = sample_route(&key, 1, 1024);
        metadata
            .compare_exchange(&key, None, Some(&old_route))
            .expect("publish pre-quota route");

        install_quota_policy(&metadata, tenant, Some(8192), Some(10));
        let quota = make_quota(&metadata);

        let put_res = quota
            .reserve_put(
                &object_id,
                &key,
                Some(&old_route),
                2048,
                |_| Ok(None),
                |_, _| Ok(()),
            )
            .expect("growing overwrite reservation should succeed");
        let new_route = sample_route(&key, 2, 2048);
        quota
            .finalize_put(put_res.as_ref(), &new_route, 2048)
            .expect("growing overwrite finalize should succeed");

        let scope = tenant_scope(tenant);
        let state = metadata
            .get_tenant_quota_state(&scope)
            .expect("get quota state")
            .expect("quota state should exist");
        assert_eq!(state.used_bytes, 2048);
        assert_eq!(state.used_objects, 1);

        let delete_res = quota
            .reserve_delete(&object_id, &key, &new_route)
            .expect("delete after growing overwrite should reserve");
        quota
            .finalize_delete(delete_res.as_ref())
            .expect("delete after growing overwrite should finalize without underflow");
        let state = metadata
            .get_tenant_quota_state(&scope)
            .expect("get quota state")
            .expect("quota state should exist");
        assert_eq!(state.used_bytes, 0);
        assert_eq!(state.used_objects, 0);
    }

    #[test]
    fn zero_byte_accounted_object_overwrite_does_not_double_count_objects() {
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let tenant = "tenant-zero-byte-overwrite";
        let object_id = LogicalObjectId::new(
            NamespaceScope::with_defaults(Some(tenant), None, None),
            "empty-key",
        );
        let key = ObjectKey::from_logical_id(&object_id);
        install_quota_policy(&metadata, tenant, Some(1024), Some(1));
        let quota = make_quota(&metadata);

        let initial_res = quota
            .reserve_put(&object_id, &key, None, 0, |_| Ok(None), |_, _| Ok(()))
            .expect("zero-byte put reservation should succeed");
        let route_v1 = sample_route(&key, 1, 0);
        quota
            .finalize_put(initial_res.as_ref(), &route_v1, 0)
            .expect("zero-byte put finalize should succeed");

        let overwrite_res = quota
            .reserve_put(
                &object_id,
                &key,
                Some(&route_v1),
                16,
                |_| Ok(None),
                |_, _| Ok(()),
            )
            .expect("overwrite of accounted zero-byte object should fit within max_objects=1");
        let route_v2 = sample_route(&key, 2, 16);
        quota
            .finalize_put(overwrite_res.as_ref(), &route_v2, 16)
            .expect("overwrite finalize should succeed");

        let state = metadata
            .get_tenant_quota_state(&tenant_scope(tenant))
            .expect("get quota state")
            .expect("quota state should exist");
        assert_eq!(state.used_objects, 1);
        assert_eq!(state.used_bytes, 16);
    }
}
