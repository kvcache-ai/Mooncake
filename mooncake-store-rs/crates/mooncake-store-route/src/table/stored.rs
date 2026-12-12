use mooncake_store_core::{parse_legacy_scoped_key, LogicalObjectId, Result, ReuseIdentity};
use std::sync::Arc;

use mooncake_store_core::{
    ColdBackingRoute, CompatibilityDescriptor, NamespaceScope, NofBackingRoute, ObjectKey,
    ObjectRoute, ReplicaRoute, RouteState, RouteVersion,
};

// The public and wire representation remains ObjectRoute. Only table storage shares
// compatibility descriptors; returned routes retain independent owned values.
pub(super) struct StoredRoute {
    pub(super) key: Arc<str>,
    pub(super) namespace: Option<NamespaceScope>,
    logical_key: Option<String>,
    canonical_key: Option<String>,
    sharing_scope: Option<String>,
    qos_tier: Option<String>,
    pub(super) version: RouteVersion,
    pub(super) state: RouteState,
    pub(super) compatibility: Arc<CompatibilityDescriptor>,
    pub(super) replicas: Vec<ReplicaRoute>,
    pub(super) cold_backing: Option<ColdBackingRoute>,
    nof_backing: Option<NofBackingRoute>,
}

impl StoredRoute {
    pub(super) fn new(
        route: &ObjectRoute,
        compatibility: Arc<CompatibilityDescriptor>,
        table_key: Arc<str>,
    ) -> Self {
        Self {
            key: if route.key.0 == table_key.as_ref() {
                table_key
            } else {
                Arc::from(route.key.0.as_str())
            },
            namespace: route.namespace.clone(),
            logical_key: route.logical_key.clone(),
            canonical_key: route.canonical_key.clone(),
            sharing_scope: route.sharing_scope.clone(),
            qos_tier: route.qos_tier.clone(),
            version: route.version,
            state: route.state,
            compatibility,
            replicas: route.replicas.clone(),
            cold_backing: route.cold_backing.clone(),
            nof_backing: route.nof_backing.clone(),
        }
    }

    // Match route_reuse_identity without cloning an entire public route while
    // deriving index links under a key-slot lock.
    pub(super) fn reuse_identity(&self) -> Result<ReuseIdentity> {
        let object = match (&self.namespace, &self.logical_key) {
            (Some(namespace), Some(logical_key)) => {
                LogicalObjectId::new(namespace.clone(), logical_key.clone())
            }
            _ => parse_legacy_scoped_key(&ObjectKey::new(self.key.to_string()))?,
        };
        let canonical = self
            .canonical_key
            .clone()
            .unwrap_or_else(|| object.canonical_key());
        Ok(ReuseIdentity::new(
            object.scope.tenant,
            object.scope.domain,
            self.sharing_scope
                .clone()
                .unwrap_or(object.scope.object_set),
            canonical,
        ))
    }

    pub(super) fn to_route(&self) -> ObjectRoute {
        ObjectRoute {
            key: ObjectKey::new(self.key.to_string()),
            namespace: self.namespace.clone(),
            logical_key: self.logical_key.clone(),
            canonical_key: self.canonical_key.clone(),
            sharing_scope: self.sharing_scope.clone(),
            qos_tier: self.qos_tier.clone(),
            version: self.version,
            state: self.state,
            compatibility: self.compatibility.as_ref().clone(),
            replicas: self.replicas.clone(),
            cold_backing: self.cold_backing.clone(),
            nof_backing: self.nof_backing.clone(),
        }
    }
}
