use std::sync::Arc;
use std::time::Instant;

use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, ClientLease,
    ClientRuntimeId, ClientStableId, MetadataBackend, ObjectKey, ObjectRoute, Result,
    RouteControlMode, RouteUpdate as RouteCasRequest, RouteUpdateResult as CasResult, RouteVersion,
};
use mooncake_store_route::RouteDirectory;
use mooncake_store_route::{
    set_route_metrics_sink, LocalRouteAuthority, RouteAuthorityPresence, RouteAuthorityRecord,
    RouteAuthorityService, RouteMembershipProvider, RouteMetricsSink, RouteOwnerPage,
};

use crate::client::{
    cached_live_client_snapshot, cached_retained_live_client_snapshot, refresh_live_client_cache,
    SharedLiveClientCache, SharedSuspectRuntimeCache,
};
use crate::observability::{registry, OperationTracker};
use mooncake_store_route::RouteControlTransport;

pub(crate) struct RouteDirectoryBuildConfig {
    pub(crate) mode: RouteControlMode,
    pub(crate) route_topk: usize,
    pub(crate) delete_marker_budget_bytes: usize,
    pub(crate) max_route_entries: Option<usize>,
}

pub(crate) fn build_route_directory(
    config: RouteDirectoryBuildConfig,
    metadata: Arc<dyn MetadataBackend>,
    routes: Option<Arc<dyn mooncake_store_core::RouteStore>>,
    lease: &ClientLease,
    control_plane: Arc<dyn RouteControlTransport>,
    live_client_cache: SharedLiveClientCache,
    suspect_runtime_cache: SharedSuspectRuntimeCache,
) -> Result<Arc<dyn RouteDirectory>> {
    match config.mode {
        RouteControlMode::MetadataOnly => {
            let routes = routes.ok_or_else(|| {
                mooncake_store_core::StoreError::Unsupported(
                    "MetadataOnly requires a route store".into(),
                )
            })?;
            Ok(mooncake_store_route::build_metadata_route_directory(
                metadata, routes,
            ))
        }
        RouteControlMode::EmbeddedWrh => {
            set_route_metrics_sink(Arc::new(ClientRouteMetricsSink));
            let membership = Arc::new(ClientRouteMembership {
                nodes: mooncake_store_lifecycle::NodeRegistry::new(metadata.clone()),
                live_client_cache,
                suspect_runtime_cache,
            });
            Ok(
                mooncake_store_route::build_embedded_wrh_route_directory_with_limit(
                    config.route_topk,
                    config.delete_marker_budget_bytes,
                    config.max_route_entries,
                    metadata,
                    routes,
                    lease,
                    control_plane,
                    membership,
                ),
            )
        }
    }
}

pub(crate) fn bind_local_authority_service(
    namespace: &str,
    authority: &ClientStableId,
    service: Arc<dyn RouteAuthorityService>,
) {
    LocalRouteAuthority::new(namespace, authority.clone()).bind_service(service);
}

pub(crate) fn authority_get(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> Result<Option<ObjectRoute>> {
    LocalRouteAuthority::new(namespace, authority.clone()).get_route(key)
}

pub(crate) fn authority_get_record(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
) -> Result<RouteAuthorityRecord> {
    LocalRouteAuthority::new(namespace, authority.clone()).get_route_record(key)
}

pub(crate) fn authority_get_records(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<RouteAuthorityRecord>> {
    LocalRouteAuthority::new(namespace, authority.clone()).get_route_records(keys)
}

pub(crate) fn authority_get_presence_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<RouteAuthorityPresence>> {
    LocalRouteAuthority::new(namespace, authority.clone()).get_route_presence_many(keys)
}

pub(crate) fn authority_get_allocation_route_references(
    namespace: &str,
    authority: &ClientStableId,
    identities: &[AllocationRouteIdentity],
) -> Result<Vec<AllocationRouteReferenceState>> {
    LocalRouteAuthority::new(namespace, authority.clone())
        .get_allocation_route_references(identities)
}

pub(crate) fn authority_get_allocation_route_reference_keys(
    namespace: &str,
    authority: &ClientStableId,
    identities: &[AllocationRouteIdentity],
) -> Result<Vec<AllocationRouteReference>> {
    LocalRouteAuthority::new(namespace, authority.clone())
        .get_allocation_route_reference_keys(identities)
}

pub(crate) fn authority_contains_many(
    namespace: &str,
    authority: &ClientStableId,
    keys: &[ObjectKey],
) -> Result<Vec<bool>> {
    LocalRouteAuthority::new(namespace, authority.clone()).contains_routes(keys)
}

pub(crate) fn authority_list_routes_by_replica_owner(
    namespace: &str,
    authority: &ClientStableId,
    owner: &ClientRuntimeId,
) -> Result<Vec<ObjectRoute>> {
    LocalRouteAuthority::new(namespace, authority.clone()).list_routes_by_replica_owner(owner)
}

pub(crate) fn authority_list_routes_by_replica_owner_page(
    namespace: &str,
    authority: &ClientStableId,
    owner: &ClientRuntimeId,
    cursor: Option<&str>,
    snapshot_epoch: Option<u64>,
    limit: usize,
) -> Result<RouteOwnerPage> {
    LocalRouteAuthority::new(namespace, authority.clone()).list_routes_by_replica_owner_page(
        owner,
        cursor,
        snapshot_epoch,
        limit,
    )
}

pub(crate) fn authority_list_routes_by_cold_backing_page(
    namespace: &str,
    authority: &ClientStableId,
    cold_tier_id: &str,
    cursor: Option<&str>,
    limit: usize,
) -> Result<RouteOwnerPage> {
    LocalRouteAuthority::new(namespace, authority.clone()).list_routes_by_cold_backing_page(
        cold_tier_id,
        cursor,
        limit,
    )
}

pub(crate) fn authority_compare_and_swap(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
    expected: Option<RouteVersion>,
    next: Option<&ObjectRoute>,
) -> Result<CasResult> {
    LocalRouteAuthority::new(namespace, authority.clone())
        .compare_and_swap_object_route(key, expected, next)
}

pub(crate) fn authority_compare_and_swap_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<Vec<CasResult>> {
    LocalRouteAuthority::new(namespace, authority.clone()).compare_and_swap_routes(requests)
}

pub(crate) fn authority_replace(
    namespace: &str,
    authority: &ClientStableId,
    key: &ObjectKey,
    next: Option<&ObjectRoute>,
) -> Result<()> {
    LocalRouteAuthority::new(namespace, authority.clone()).replace_route(key, next)
}

pub(crate) fn authority_replace_many(
    namespace: &str,
    authority: &ClientStableId,
    requests: &[RouteCasRequest],
) -> Result<()> {
    LocalRouteAuthority::new(namespace, authority.clone()).replace_routes(requests)
}

struct ClientRouteMembership {
    nodes: mooncake_store_lifecycle::NodeRegistry,
    live_client_cache: SharedLiveClientCache,
    suspect_runtime_cache: SharedSuspectRuntimeCache,
}

impl RouteMembershipProvider for ClientRouteMembership {
    fn live_clients(
        &self,
        force_refresh: bool,
        operation: &'static str,
    ) -> Result<Vec<ClientLease>> {
        if force_refresh {
            return refresh_live_client_cache(&self.nodes, &self.live_client_cache, operation);
        }
        cached_live_client_snapshot(&self.live_client_cache)
    }

    fn reconcile_suspects(&self, leases: &[ClientLease]) {
        self.suspect_runtime_cache.reconcile_with_leases(leases);
    }

    fn retained_live_clients(&self, _operation: &'static str) -> Result<Vec<ClientLease>> {
        cached_retained_live_client_snapshot(&self.live_client_cache)
    }

    fn is_suspect(&self, runtime: &ClientRuntimeId) -> bool {
        self.suspect_runtime_cache.contains(runtime)
    }

    fn mark_suspect(
        &self,
        runtime: ClientRuntimeId,
        quarantine_until: Instant,
        observed: Option<&ClientLease>,
    ) {
        self.suspect_runtime_cache
            .mark(runtime, quarantine_until, observed);
    }

    fn clear_suspect(&self, runtime: &ClientRuntimeId) {
        self.suspect_runtime_cache.clear(runtime);
    }
}

struct ClientRouteMetricsSink;

impl RouteMetricsSink for ClientRouteMetricsSink {
    fn record_route_repair(&self, operation: &'static str) {
        let result: Result<()> = Ok(());
        OperationTracker::new(operation).finish(&result, 0);
    }

    fn start_batch_publication_retry(&self) -> Option<Box<dyn FnOnce(Result<()>)>> {
        let tracker = OperationTracker::new("batch_put_stage_route_cas_floor_retry");
        Some(Box::new(move |result| tracker.finish(&result, 0)))
    }

    fn record_route_cas(&self, outcome: &'static str) {
        registry::record_route_cas(outcome);
    }

    fn record_delete_marker_state(&self, entries: u64, bytes: u64, budget_bytes: u64) {
        registry::record_delete_marker_state(entries, bytes, budget_bytes);
    }

    fn record_delete_marker_event(&self, event: &'static str, count: u64) {
        registry::record_delete_marker_event(event, count);
    }
}
