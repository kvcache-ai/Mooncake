use std::sync::Arc;

use crate::{RouteDirectory, RouteReplicaReference};
use mooncake_store_core::{
    ClientLease, ClientRuntimeId, MetadataBackend, NamespaceScope, ObjectKey, ObjectRoute,
    ReplicaRoute, Result, ReuseIdentity, RouteVersion,
};
use mooncake_store_core::{ColdBackingRouteFilter, RouteStore, RouteUpdateResult};

const METADATA_OWNER_LIMIT: usize = 256;

pub fn build_metadata_route_directory(
    metadata: Arc<dyn MetadataBackend>,
    routes: Arc<dyn RouteStore>,
) -> Arc<dyn RouteDirectory> {
    Arc::new(MetadataRouteDirectory { metadata, routes })
}

struct MetadataRouteDirectory {
    metadata: Arc<dyn MetadataBackend>,
    routes: Arc<dyn RouteStore>,
}

impl RouteDirectory for MetadataRouteDirectory {
    fn metadata(&self) -> &dyn MetadataBackend {
        self.metadata.as_ref()
    }

    fn cold_backing_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        self.routes.get_object_route(key)
    }

    fn list_routes_by_cold_backing(
        &self,
        _observer: &ClientLease,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        self.routes.list_object_routes_by_cold_backing(filter)
    }

    fn list_routes_by_cold_backing_page(
        &self,
        _observer: &ClientLease,
        device_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        self.routes
            .list_object_routes_by_cold_backing_page(device_id, cursor, limit)
    }

    fn get_object_route(
        &self,
        _observer: &ClientLease,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        self.routes.get_object_route(key)
    }

    fn get_object_routes(
        &self,
        _observer: &ClientLease,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRoute>>> {
        match keys {
            [] => Ok(Vec::new()),
            [key] => Ok(vec![self.routes.get_object_route(key)?]),
            _ => self.routes.get_object_routes(keys),
        }
    }

    fn confirm_replica_reference(
        &self,
        _observer: &ClientLease,
        key: &ObjectKey,
        replica: &ReplicaRoute,
    ) -> Result<RouteReplicaReference> {
        match self.routes.get_object_route(key)? {
            Some(route)
                if route
                    .replicas
                    .iter()
                    .any(|candidate| candidate.same_allocation(replica)) =>
            {
                Ok(RouteReplicaReference::Referenced(Box::new(route)))
            }
            Some(_) | None => Ok(RouteReplicaReference::Absent),
        }
    }

    fn compare_and_swap_object_route(
        &self,
        _observer: &ClientLease,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteUpdateResult> {
        let write = self.routes.compare_exchange(key, expected, next)?;
        Ok(RouteUpdateResult {
            applied: write.applied,
            current: write.current,
            delete_version: None,
            version_floor: None,
        })
    }

    fn list_routes_by_replica_owner(
        &self,
        _observer: &ClientLease,
        owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>> {
        let mut routes = self
            .routes
            .list_object_routes()?
            .into_iter()
            .filter(|route| route.replicas.iter().any(|replica| replica.owner == *owner))
            .take(METADATA_OWNER_LIMIT.saturating_add(1))
            .collect::<Vec<_>>();
        if routes.len() > METADATA_OWNER_LIMIT {
            return Err(mooncake_store_core::StoreError::Unsupported(
                "MetadataOnly owner-route listing exceeds the fixed compatibility limit"
                    .to_string(),
            ));
        }
        routes.sort_by(|left, right| left.key.0.cmp(&right.key.0));
        Ok(routes)
    }

    fn list_routes_in_scope(
        &self,
        _observer: &ClientLease,
        scope: &NamespaceScope,
    ) -> Result<Vec<ObjectRoute>> {
        self.routes.list_object_routes_in_scope(scope)
    }

    fn list_reuse_candidates(
        &self,
        _observer: &ClientLease,
        reuse: &ReuseIdentity,
    ) -> Result<Vec<ObjectRoute>> {
        self.routes.list_reuse_candidates(reuse)
    }
}
