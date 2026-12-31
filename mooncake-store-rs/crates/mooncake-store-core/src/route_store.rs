use std::sync::Arc;

use crate::{
    route_logical_object_id, route_reuse_identity, ColdBackingRouteFilter, LogicalObjectId,
    NamespaceScope, NofBackingRouteFilter, ObjectKey, ObjectRoute, Result, ReuseIdentity,
    RouteVersion,
};

/// The result of an atomic route update.
///
/// applied is false when the expected version did not match the value in the
/// backend. current is the value observed by the backend in that case.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteWriteResult {
    pub applied: bool,
    pub current: Option<ObjectRoute>,
}

/// Object routes and their secondary indexes in one storage namespace.
///
/// This is the storage contract used by MetadataOnly. It contains physical
/// reads, listings, and one-key conditional updates. Distributed authority
/// policy is implemented by the route authority layer above this contract.
pub trait RouteStore: Send + Sync {
    fn bound_route_tenant(&self) -> Option<&str> {
        None
    }

    fn for_route_tenant(&self, _tenant: &str) -> Option<Arc<dyn RouteStore>> {
        None
    }

    /// Low-cardinality label for route storage operations.
    fn route_store_kind(&self) -> &'static str {
        "unknown"
    }

    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>>;

    /// Returns one route or miss per input key, in input order.
    fn get_object_routes(&self, keys: &[ObjectKey]) -> Result<Vec<Option<ObjectRoute>>> {
        keys.iter().map(|key| self.get_object_route(key)).collect()
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>>;

    /// Lists matching cold-backed routes in object-key order, after the exclusive
    /// continuation key and before applying the result limit.
    ///
    /// A device filter matches the primary cold_tier_id and every secondary replica.
    /// State and owner filters still apply to the primary backing only.
    ///
    /// # Performance
    /// The default implementation filters the full route set in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// an indexed implementation.
    fn list_object_routes_by_cold_backing(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        let mut routes = Vec::new();
        let mut listed = self.list_object_routes()?;
        listed.sort_by(|left, right| left.key.cmp(&right.key));
        for route in listed {
            if filter
                .after_key
                .as_ref()
                .is_some_and(|key| route.key <= *key)
            {
                continue;
            }
            let Some(backing) = route.cold_backing.as_ref() else {
                continue;
            };
            if filter
                .device_id
                .as_ref()
                .is_some_and(|device_id| !backing.contains_cold_tier_id(device_id))
            {
                continue;
            }
            if filter.state.is_some_and(|state| backing.state != state) {
                continue;
            }
            if filter
                .owner
                .as_ref()
                .is_some_and(|owner| backing.owner != *owner)
            {
                continue;
            }
            routes.push(route);
            if filter.limit.is_some_and(|limit| routes.len() >= limit) {
                break;
            }
        }
        Ok(routes)
    }

    /// Read a bounded page of routes indexed by device. Continue until the
    /// opaque cursor is absent, including after an empty page.
    fn list_object_routes_by_cold_backing_page(
        &self,
        _device_id: &str,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        Err(crate::StoreError::Unsupported(
            "cold device index pagination is unavailable".into(),
        ))
    }

    /// Lists routes containing Mooncake-managed NoF backing for one target.
    ///
    /// The default implementation is intentionally simple; indexed metadata backends can
    /// override it without changing the owner/recovery contract.
    fn list_object_routes_by_nof_backing(
        &self,
        filter: &NofBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        let mut routes = Vec::new();
        for route in self.list_object_routes()? {
            let Some(backing) = route.nof_backing.as_ref() else {
                continue;
            };
            let target_matches = |target_id: &str| {
                filter
                    .target_id
                    .as_ref()
                    .is_none_or(|expected| expected == target_id)
            };
            let contains_target = target_matches(&backing.target_id)
                || backing
                    .replicas
                    .iter()
                    .any(|replica| target_matches(&replica.target_id));
            if !contains_target || filter.state.is_some_and(|state| backing.state != state) {
                continue;
            }
            routes.push(route);
            if filter.limit.is_some_and(|limit| routes.len() >= limit) {
                break;
            }
        }
        Ok(routes)
    }

    /// Lists object routes in the given namespace scope.
    ///
    /// # Performance
    /// The default implementation filters the full route set in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// a scope-aware implementation.
    fn list_object_routes_in_scope(&self, scope: &NamespaceScope) -> Result<Vec<ObjectRoute>> {
        Ok(self
            .list_object_routes()?
            .into_iter()
            .filter(|route| {
                route_logical_object_id(route)
                    .map(|object_id| object_id.scope == *scope)
                    .unwrap_or(false)
            })
            .collect())
    }

    /// Looks up an object route by logical object id.
    fn get_object_route_by_id(&self, object_id: &LogicalObjectId) -> Result<Option<ObjectRoute>> {
        self.get_object_route(&ObjectKey::from_logical_id(object_id))
    }

    /// Lists object routes that share the same reuse identity.
    ///
    /// # Performance
    /// The default implementation filters the full route set in memory and is
    /// intended for tests or small datasets. Production backends should provide
    /// an indexed implementation when available.
    fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Result<Vec<ObjectRoute>> {
        Ok(self
            .list_object_routes()?
            .into_iter()
            .filter_map(|route| {
                let candidate = route_reuse_identity(&route).ok()?;
                (candidate == *reuse).then_some(route)
            })
            .collect())
    }

    /// Atomically compare the current route version and publish or remove a route.
    ///
    /// None means that the key must be absent. A conflict returns an unapplied
    /// result containing the current route.
    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult>;
}
