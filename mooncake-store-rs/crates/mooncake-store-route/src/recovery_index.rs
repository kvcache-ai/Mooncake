//! Temporary storage path for EmbeddedWrh cold-tier recovery and managed NoF.
//! TODO: Remove this index and its callers once recovery no longer uses RouteStore.

use std::sync::Arc;

use mooncake_store_core::{
    ColdBackingRouteFilter, NofBackingRouteFilter, ObjectKey, ObjectRoute, Result, RouteStore,
    StoreError,
};

/// Auxiliary records for recovery. Live route reads and publications use the mesh.
pub struct RouteRecoveryIndex {
    store: Arc<dyn RouteStore>,
}

impl RouteRecoveryIndex {
    pub fn new(store: Arc<dyn RouteStore>) -> Self {
        Self { store }
    }

    /// A persistent index can outlive the mesh. Never republish its memory replicas.
    pub fn recovery_hint(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        let mut hint = self.store.get_object_route(key)?;
        if let Some(route) = hint.as_mut() {
            route.replicas.clear();
            route.version = route.version.next();
        }
        Ok(hint)
    }

    pub(crate) fn cold_backing_route(&self, key: &ObjectKey) -> Result<Option<ObjectRoute>> {
        self.store.get_object_route(key)
    }

    pub(crate) fn list_cold_routes(
        &self,
        filter: &ColdBackingRouteFilter,
    ) -> Result<Vec<ObjectRoute>> {
        self.store.list_object_routes_by_cold_backing(filter)
    }

    pub fn list_nof_routes(&self, target_id: &str) -> Result<Vec<ObjectRoute>> {
        self.store
            .list_object_routes_by_nof_backing(&NofBackingRouteFilter {
                target_id: Some(target_id.to_string()),
                state: None,
                limit: None,
            })
    }

    /// Refresh a managed NoF recovery index without replacing a newer observation.
    pub fn mirror_nof(&self, route: &ObjectRoute) -> Result<()> {
        let current = self.store.get_object_route(&route.key)?;
        if current
            .as_ref()
            .is_some_and(|current| current.version > route.version)
        {
            return Ok(());
        }
        let expected = current.as_ref().map(|route| route.version);
        let next = route.nof_backing.as_ref().map(|_| route);
        if !self
            .store
            .compare_exchange(&route.key, expected, next)?
            .applied
        {
            return Err(StoreError::Conflict(format!(
                "managed NoF metadata mirror changed for {}",
                route.key.0
            )));
        }
        Ok(())
    }

    /// Remove only the observation that was checked against the live mesh.
    pub fn remove_stale_nof(&self, indexed: &ObjectRoute) -> Result<()> {
        if !self
            .store
            .compare_exchange(&indexed.key, Some(indexed.version), None)?
            .applied
        {
            return Err(StoreError::Conflict(format!(
                "managed NoF mirror {} changed while removing a stale route",
                indexed.key.0
            )));
        }
        Ok(())
    }

    pub fn verify_nof_target_removed(&self, key: &ObjectKey, target_id: &str) -> Result<()> {
        let stale = self
            .store
            .get_object_route(key)?
            .and_then(|route| route.nof_backing)
            .is_some_and(|backing| {
                backing
                    .all_targets()
                    .any(|(backing_target_id, _, _)| backing_target_id == target_id)
            });
        if stale {
            return Err(StoreError::Conflict(format!(
                "managed NoF mirror {} still references stale target {}",
                key.0, target_id
            )));
        }
        Ok(())
    }
}
