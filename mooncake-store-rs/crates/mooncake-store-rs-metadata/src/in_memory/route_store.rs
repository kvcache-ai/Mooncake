//! Object routes and conditional writes for the in-memory backend.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::InMemoryMetadataBackend;
use mooncake_store_core::{
    MetadataBackend, ObjectKey, ObjectRoute, Result, RouteStore, RouteWriteResult,
};
use parking_lot::RwLock;

/// One lock covers version checks and writes in all tenant views of this store.
pub(super) type InMemoryRoutes = RwLock<RouteIndex>;

#[derive(Default)]
pub(super) struct RouteIndex {
    routes: BTreeMap<String, ObjectRoute>,
    cold_devices: BTreeMap<String, BTreeSet<String>>,
}

fn cold_device_ids(route: Option<&ObjectRoute>) -> BTreeSet<String> {
    route
        .and_then(|route| route.cold_backing.as_ref())
        .map(|backing| {
            backing
                .all_cold_tier_ids()
                .into_iter()
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

impl RouteStore for InMemoryMetadataBackend {
    fn compare_exchange(
        &self,
        key: &ObjectKey,
        expected: Option<mooncake_store_core::RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<RouteWriteResult> {
        let storage_key = self.scoped_key(&key.0);
        let mut index = self.routes.write();
        let routes = &mut index.routes;
        let current = routes.get(&storage_key).cloned();
        if current.as_ref().map(|route| route.version) != expected {
            return Ok(RouteWriteResult {
                applied: false,
                current,
            });
        }

        let old_devices = cold_device_ids(current.as_ref());
        let new_devices = cold_device_ids(next);
        match next {
            Some(route) => {
                routes.insert(storage_key.clone(), route.clone());
            }
            None => {
                routes.remove(&storage_key);
            }
        }
        let index = &mut index.cold_devices;
        for device in old_devices.difference(&new_devices) {
            let empty = if let Some(keys) = index.get_mut(&self.scoped_key(device)) {
                keys.remove(&storage_key);
                keys.is_empty()
            } else {
                false
            };
            if empty {
                index.remove(&self.scoped_key(device));
            }
        }
        for device in new_devices.difference(&old_devices) {
            index
                .entry(self.scoped_key(device))
                .or_default()
                .insert(storage_key.clone());
        }

        Ok(RouteWriteResult {
            applied: true,
            current: next.cloned(),
        })
    }

    fn get_object_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        Ok(self
            .routes
            .read()
            .routes
            .get(&self.scoped_key(&key.0))
            .cloned())
    }

    fn list_object_routes(&self) -> Result<Vec<ObjectRoute>> {
        let guard = self.routes.read();
        let routes = &guard.routes;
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

    fn list_object_routes_by_cold_backing_page(
        &self,
        device_id: &str,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        use std::ops::Bound::{Excluded, Unbounded};
        let index = self.routes.read();
        let Some(keys) = index.cold_devices.get(&self.scoped_key(device_id)) else {
            return Ok((Vec::new(), None));
        };
        let mut range = keys.range::<str, _>((after_key.map_or(Unbounded, Excluded), Unbounded));
        let mut routes = Vec::new();
        let mut last = None;
        for key in range.by_ref().take(limit) {
            routes.push(index.routes[key].clone());
            last = Some(key);
        }
        let next = range.next().and(last.cloned());
        Ok((routes, next))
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
