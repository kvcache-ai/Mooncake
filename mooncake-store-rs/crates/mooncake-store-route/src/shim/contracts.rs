//! Public integration contracts for the route table shim.

use std::time::Instant;

use mooncake_store_authority::{CasResult, RouteCasRequest};
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, ClientLease,
    ClientRuntimeId, ClientStableId, ObjectKey, ObjectRoute, Result, RouteVersion, StoreError,
};

pub use mooncake_store_authority::{RouteAuthorityPresence, RouteAuthorityRecord, RouteOwnerPage};

pub const DEFAULT_ROUTE_OWNER_PAGE_SIZE: usize = RouteOwnerPage::DEFAULT_PAGE_SIZE;

/// Parameters for one bounded owner-route page request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteOwnerPageQuery {
    pub owner: ClientRuntimeId,
    pub cursor: Option<String>,
    pub snapshot_epoch: Option<u64>,
    pub limit: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteColdBackingPageQuery {
    pub cold_tier_id: String,
    pub cursor: Option<String>,
    pub limit: usize,
}

pub(crate) trait RouteAuthorityClient: Send + Sync {
    fn batch_get_routes_many(
        &self,
        namespace: &str,
        batches: &[(&ClientLease, &[ObjectKey])],
    ) -> Vec<Result<Vec<Result<RouteAuthorityRecord>>>> {
        batches
            .iter()
            .map(|(lease, keys)| {
                self.batch_get_routes(lease, namespace, &lease.runtime.stable_id, keys)
            })
            .collect()
    }

    fn batch_get_route_presence_many(
        &self,
        namespace: &str,
        batches: &[(&ClientLease, &[ObjectKey])],
    ) -> Vec<Result<Vec<Result<RouteAuthorityPresence>>>> {
        batches
            .iter()
            .map(|(lease, keys)| {
                self.batch_get_route_presence(lease, namespace, &lease.runtime.stable_id, keys)
            })
            .collect()
    }

    fn batch_contains_routes_many(
        &self,
        namespace: &str,
        batches: &[(&ClientLease, &[ObjectKey])],
    ) -> Vec<Result<Vec<Result<bool>>>> {
        batches
            .iter()
            .map(|(lease, keys)| {
                self.batch_contains_routes(lease, namespace, &lease.runtime.stable_id, keys)
            })
            .collect()
    }

    fn batch_get_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Result<Vec<Result<RouteAuthorityRecord>>>;

    fn batch_get_route_presence(
        &self,
        _lease: &ClientLease,
        _namespace: &str,
        _authority: &ClientStableId,
        _keys: &[ObjectKey],
    ) -> Result<Vec<Result<RouteAuthorityPresence>>> {
        Err(StoreError::Unsupported(
            "route authority client does not support route presence queries".to_string(),
        ))
    }

    fn batch_contains_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Result<Vec<Result<bool>>>;

    fn batch_compare_and_swap_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Result<Vec<Result<CasResult>>>;

    fn batch_replace_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Result<Vec<Result<()>>>;

    fn list_routes_by_replica_owner_page(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        query: &RouteOwnerPageQuery,
    ) -> Result<RouteOwnerPage>;

    fn list_routes_by_cold_backing_page(
        &self,
        _lease: &ClientLease,
        _namespace: &str,
        _authority: &ClientStableId,
        _query: &RouteColdBackingPageQuery,
    ) -> Result<RouteOwnerPage> {
        Err(StoreError::Unsupported(
            "cold device index pagination is unavailable".into(),
        ))
    }

    fn get_allocation_route_references(
        &self,
        _lease: &ClientLease,
        _namespace: &str,
        _authority: &ClientStableId,
        _identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        Err(StoreError::Unsupported(
            "route authority client does not support allocation reference queries".to_string(),
        ))
    }

    fn get_allocation_route_reference_keys(
        &self,
        _lease: &ClientLease,
        _namespace: &str,
        _authority: &ClientStableId,
        _identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        Err(StoreError::Unsupported(
            "route authority client does not support allocation reference key queries".to_string(),
        ))
    }
}

pub trait RouteAuthorityService: Send + Sync {
    fn get_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>>;

    fn get_route_record(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<RouteAuthorityRecord> {
        self.get_route(namespace, authority, key)
            .map(|route| RouteAuthorityRecord {
                route,
                delete_version: None,
            })
    }

    fn batch_get_route_presence(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<RouteAuthorityPresence>> {
        keys.iter()
            .map(|_| {
                Err(StoreError::Unsupported(
                    "route authority does not implement route presence queries".to_string(),
                ))
            })
            .collect()
    }

    fn list_routes_by_replica_owner(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>>;

    fn list_routes_by_replica_owner_page(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        snapshot_epoch: Option<u64>,
        limit: usize,
    ) -> Result<RouteOwnerPage> {
        let _ = (namespace, authority, owner, cursor, snapshot_epoch, limit);
        Err(StoreError::Unsupported(
            "route authority does not implement bounded owner-route pagination".to_string(),
        ))
    }

    fn list_routes_by_cold_backing_page(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        _cold_tier_id: &str,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<RouteOwnerPage> {
        Err(StoreError::Unsupported(
            "route authority does not implement cold-backing pagination".into(),
        ))
    }

    fn get_allocation_route_references(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        _identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        Err(StoreError::Unsupported(
            "route authority does not implement allocation reference queries".to_string(),
        ))
    }

    fn get_allocation_route_reference_keys(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        _identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        Err(StoreError::Unsupported(
            "route authority does not implement allocation reference key queries".to_string(),
        ))
    }

    fn compare_and_swap_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult>;

    fn replace_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
        next: Option<&ObjectRoute>,
    ) -> Result<()>;

    fn contains_route(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<bool> {
        Ok(self.get_route(namespace, authority, key)?.is_some())
    }

    fn batch_contains_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<bool>> {
        keys.iter()
            .map(|key| self.contains_route(namespace, authority, key))
            .collect()
    }

    fn batch_get_route_records(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<RouteAuthorityRecord>> {
        self.batch_get_routes(namespace, authority, keys)
            .into_iter()
            .map(|result| {
                result.map(|route| RouteAuthorityRecord {
                    route,
                    delete_version: None,
                })
            })
            .collect()
    }

    fn batch_get_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<Result<Option<ObjectRoute>>> {
        keys.iter()
            .map(|key| self.get_route(namespace, authority, key))
            .collect()
    }

    fn batch_compare_and_swap_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Vec<Result<CasResult>> {
        requests
            .iter()
            .map(|request| {
                self.compare_and_swap_route(
                    namespace,
                    authority,
                    &request.key,
                    request.expected,
                    request.next.as_ref(),
                )
            })
            .collect()
    }

    fn batch_replace_routes(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Vec<Result<()>> {
        requests
            .iter()
            .map(|request| {
                if <dyn mooncake_store_authority::RouteCas>::is_versioned_delete(request) {
                    return Err(StoreError::Unsupported(
                        "route authority must implement versioned delete marker replacement"
                            .to_string(),
                    ));
                }
                self.replace_route(namespace, authority, &request.key, request.next.as_ref())
            })
            .collect()
    }
}

pub trait RouteMembershipProvider: Send + Sync {
    fn live_clients(
        &self,
        force_refresh: bool,
        operation: &'static str,
    ) -> Result<Vec<ClientLease>>;

    fn retained_live_clients(&self, operation: &'static str) -> Result<Vec<ClientLease>> {
        self.live_clients(false, operation)
    }

    fn reconcile_suspects(&self, leases: &[ClientLease]);

    fn is_suspect(&self, runtime: &ClientRuntimeId) -> bool;

    fn mark_suspect(
        &self,
        runtime: ClientRuntimeId,
        quarantine_until: Instant,
        observed: Option<&ClientLease>,
    );

    fn clear_suspect(&self, runtime: &ClientRuntimeId);
}
