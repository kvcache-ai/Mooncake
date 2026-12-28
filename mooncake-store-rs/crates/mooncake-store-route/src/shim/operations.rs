//! Object route CRUD/CAS operation facade.

use std::sync::Arc;

use crate::{RouteDirectory, RouteOwnerScanStatus, RouteReplicaReference};
#[cfg(feature = "embedded-wrh")]
use mooncake_store_authority::RouteCas;
use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, ClientLease,
    ClientRuntimeId, ColdBackingRouteFilter, NamespaceScope, ObjectKey, ObjectRoute, ReplicaRoute,
    Result, ReuseIdentity, RouteState, RouteVersion,
};
use mooncake_store_core::{RouteControlMode, RouteUpdate, RouteUpdateResult};

pub trait RouteHitReporter {
    fn report_route_hits(&self, routes: &[&ObjectRoute]);
}

#[derive(Clone)]
pub struct RouteOperations {
    directory: Arc<dyn RouteDirectory>,
    observer: ClientLease,
}

impl RouteOperations {
    pub fn new(directory: Arc<dyn RouteDirectory>, observer: ClientLease) -> Self {
        Self {
            directory,
            observer,
        }
    }

    pub fn observer(&self) -> &ClientLease {
        &self.observer
    }

    pub fn directory(&self) -> &Arc<dyn RouteDirectory> {
        &self.directory
    }

    pub fn restore_route_policy(
        &self,
        tenant: &str,
        mode: RouteControlMode,
        topk: usize,
    ) -> Result<()> {
        crate::policy::bootstrap_route_policy(
            self.directory.metadata(),
            &self.observer,
            tenant,
            mode,
            topk,
        )
    }

    pub fn load_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        self.directory.get_object_route(&self.observer, key)
    }

    pub fn load_routes(&self, keys: &[ObjectKey]) -> Result<Vec<Option<ObjectRoute>>> {
        self.directory.get_object_routes(&self.observer, keys)
    }

    pub fn load_routes_bounded(&self, keys: &[ObjectKey]) -> Result<Vec<Option<ObjectRoute>>> {
        self.directory
            .get_object_routes_bounded(&self.observer, keys)
    }

    pub fn load_active_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Ok(self
            .load_route(key)?
            .filter(|route| route.state == RouteState::Active))
    }

    pub fn load_active_routes_bounded(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        Ok(self
            .load_routes_bounded(keys)?
            .into_iter()
            .map(|route| route.filter(|route| route.state == RouteState::Active))
            .collect())
    }

    pub fn contains_active_route(&self, key: &ObjectKey) -> Result<bool> {
        self.directory.contains_object_route(&self.observer, key)
    }

    pub fn contains_active_routes_bounded(&self, keys: &[ObjectKey]) -> Result<Vec<bool>> {
        self.directory
            .contains_object_routes_bounded(&self.observer, keys)
    }

    pub fn confirm_replica_reference(
        &self,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> Result<RouteReplicaReference> {
        self.directory
            .confirm_replica_reference(&self.observer, key, replica)
    }

    pub fn get_allocation_route_references_consistent(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>> {
        self.directory
            .get_allocation_route_references_consistent(&self.observer, identities)
    }

    pub fn get_allocation_route_reference_keys_consistent(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>> {
        self.directory
            .get_allocation_route_reference_keys_consistent(&self.observer, identities)
    }

    pub fn load_active_route_and_report<R: RouteHitReporter>(
        &self,
        key: &ObjectKey,
        reporter: &R,
    ) -> Result<Option<ObjectRoute>> {
        let route = self.load_active_route(key)?;
        if let Some(route) = route.as_ref() {
            reporter.report_route_hits(&[route]);
        }
        Ok(route)
    }

    pub fn report_route_hits<R: RouteHitReporter>(
        &self,
        routes: &[Option<ObjectRoute>],
        reporter: &R,
    ) {
        let hits = routes.iter().filter_map(Option::as_ref).collect::<Vec<_>>();
        reporter.report_route_hits(&hits);
    }

    pub fn publish_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: &ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_route(key, expected, Some(next))
    }

    pub fn publish_routes(
        &self,
        requests: &[RouteUpdate],
    ) -> Result<Vec<Result<RouteUpdateResult>>> {
        self.directory
            .compare_and_swap_object_routes(&self.observer, requests)
    }

    /// Publish a PUT and return the final result. The caller must retain the
    /// version actually submitted when a create needs a higher version.
    #[cfg(feature = "embedded-wrh")]
    pub fn publish_put(
        &self,
        mode: RouteControlMode,
        expected: Option<RouteVersion>,
        next: &mut ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        let result = self.publish_route(&next.key, expected, next)?;
        if result.applied
            || (mode == RouteControlMode::MetadataOnly && result.version_floor.is_none())
        {
            return Ok(result);
        }
        let Some(version) =
            <dyn RouteCas>::retry_create_version(&result, expected, next.version, || {
                self.next_route_version(None, &next.key)
            })
        else {
            return Ok(result);
        };
        next.version = version;
        self.publish_route(&next.key, expected, next)
    }

    /// Retry only eligible creates and preserve the original order of results.
    #[cfg(feature = "embedded-wrh")]
    pub fn publish_put_batch(
        &self,
        mode: RouteControlMode,
        requests: &mut [RouteUpdate],
    ) -> Result<Vec<Result<RouteUpdateResult>>> {
        let mut results = self.publish_routes(requests)?;
        // A custom directory can report an explicit legacy version floor.
        if mode == RouteControlMode::EmbeddedWrh
            || results
                .iter()
                .any(|result| result.as_ref().is_ok_and(|cas| cas.version_floor.is_some()))
        {
            <dyn RouteCas>::retry_publications(
                requests,
                &mut results,
                |key| self.next_route_versions(&[None], std::slice::from_ref(key))[0],
                |retry| self.publish_routes(retry),
            );
        }
        Ok(results)
    }

    pub fn repair_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: &ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_route(key, expected, Some(next))
    }

    pub fn prune_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: &ObjectRoute,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_route(key, expected, Some(next))
    }

    pub fn delete_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
    ) -> Result<RouteUpdateResult> {
        self.compare_and_swap_route(key, expected, None)
    }

    pub fn remove_route(&self, current: &ObjectRoute) -> Result<RouteUpdateResult> {
        self.directory.remove_route(&self.observer, current)
    }

    pub fn compare_and_swap_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteUpdateResult> {
        self.directory
            .compare_and_swap_object_route(&self.observer, key, expected, next)
    }

    pub fn list_routes_by_replica_owner(
        &self,
        owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>> {
        self.directory
            .list_routes_by_replica_owner(&self.observer, owner)
    }

    pub fn visit_routes_by_replica_owner(
        &self,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<()> {
        self.directory
            .visit_routes_by_replica_owner(&self.observer, owner, visitor)
    }

    pub fn visit_routes_by_replica_owner_consistent(
        &self,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<()> {
        self.directory
            .visit_routes_by_replica_owner_consistent(&self.observer, owner, visitor)
    }

    pub fn visit_routes_by_replica_owner_with_status(
        &self,
        owner: &ClientRuntimeId,
        visitor: &mut dyn FnMut(ObjectRoute) -> Result<()>,
    ) -> Result<RouteOwnerScanStatus> {
        self.directory
            .visit_routes_by_replica_owner_with_status(&self.observer, owner, visitor)
    }

    pub fn list_routes_in_scope(&self, scope: &NamespaceScope) -> Result<Vec<ObjectRoute>> {
        self.directory.list_routes_in_scope(&self.observer, scope)
    }

    pub fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Result<Vec<ObjectRoute>> {
        self.directory.list_reuse_candidates(&self.observer, reuse)
    }

    pub fn next_route_version(
        &self,
        current: Option<&ObjectRoute>,
        key: &ObjectKey,
    ) -> RouteVersion {
        self.directory
            .next_route_version(&self.observer, current, key)
    }

    pub fn list_routes_by_cold_backing(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        self.directory
            .list_routes_by_cold_backing(&self.observer, filter)
    }

    pub fn drain_routes_page(
        &self,
        device_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        self.directory
            .list_routes_by_cold_backing_page(&self.observer, device_id, cursor, limit)
    }

    pub fn next_route_versions(
        &self,
        current: &[Option<ObjectRoute>],
        keys: &[ObjectKey],
    ) -> Vec<RouteVersion> {
        self.directory
            .next_route_versions(&self.observer, current, keys)
    }
}
