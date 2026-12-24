//! Object routes and conditional writes for the in-memory backend.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::InMemoryMetadataBackend;
use mooncake_store_core::{
    MetadataBackend, ObjectKey, ObjectRoute, Result, RouteStore, RouteWriteResult,
};
use parking_lot::RwLock;

/// One lock covers version checks and writes in all tenant views of this store.
pub(super) type InMemoryRoutes = RwLock<BTreeMap<String, ObjectRoute>>;

impl RouteStore for InMemoryMetadataBackend {
    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
        let storage_key = self.scoped_key(&key.0);
        let mut routes = self.routes.write();
        let current = routes.get(&storage_key).cloned();
        if current.as_ref().map(|route| route.version) != expected {
            return Ok(RouteWriteResult {
                applied: false,
                current,
            });
        }

        match next {
            Some(route) => {
                routes.insert(storage_key, route.clone());
            }
            None => {
                routes.remove(&storage_key);
            }
        }

        Ok(RouteWriteResult {
            applied: true,
            current: next.cloned(),
        })
    }

    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Ok(self.routes.read().get(&self.scoped_key(&key.0)).cloned())
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>> {
        let routes = self.routes.read();
        if let Some(prefix) = self.tenant_storage_prefix() {
            let start = format!("{prefix}/");
            return Ok(routes
                .range(start.clone()..)
                .take_while(|(key, _)| key.starts_with(&start))
                .map(|(_, route)| route.clone())
                .collect());
        }
        Ok(routes.values().cloned().collect())
    }

    fn route_store_kind(&self) -> &'static str {
        "in_memory"
    }

    fn bound_route_tenant(&self) -> Option<&str> {
        self.bound_tenant()
    }

    fn for_route_tenant(&self, tenant: &str) -> Option<Arc<dyn RouteStore>> {
        self.tenant_view(tenant)
            .map(|view| view as Arc<dyn RouteStore>)
    }
}
