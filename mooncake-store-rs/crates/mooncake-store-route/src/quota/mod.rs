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
        current: Option<&ObjectRoute>,
        new_length: Option<usize>,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let limit = self
            .policies
            .load(self.metadata.as_ref(), tenant, now_ms())?
            .or_else(|| self.fallback.clone());
        let Some(limit) = limit else { return Ok(None) };
        let accounting = self.metadata.get_tenant_object_accounting(key)?;
        let previous = accounting
            .as_ref()
            .map(|object| object.committed_length)
            .unwrap_or_else(|| Self::route_committed_length(current));
        let created_at_ms = now_ms();
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        let (delta_bytes, delta_objects) = match new_length {
            Some(length) => (length as i64 - previous as i64, i64::from(previous == 0)),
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
        route: &ObjectRoute,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let request = self.prepare(&object_id.scope.tenant, key, Some(route), None)?;
        if let Some(request) = &request {
            self.reserve(request)?;
        }
        Ok(request)
    }

    pub fn reserve_put(
        &self,
        object_id: &LogicalObjectId,
        key: &ObjectKey,
        current: Option<&ObjectRoute>,
        value_len: usize,
        mut load: impl FnMut(&ObjectKey) -> Result<Option<ObjectRoute>>,
        mut remove: impl FnMut(&LogicalObjectId, &ObjectKey) -> Result<()>,
    ) -> Result<Option<TenantQuotaReservationRequest>> {
        let Some(mut request) =
            self.prepare(&object_id.scope.tenant, key, current, Some(value_len))?
        else {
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

    fn route_committed_length(route: Option<&ObjectRoute>) -> u64 {
        route
            .and_then(|current| {
                current
                    .replicas
                    .iter()
                    .min_by_key(|replica| replica.priority)
            })
            .map(|replica| replica.length)
            .unwrap_or(0)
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
