use std::sync::Arc;

use mooncake_store_core::{
    ColdBackingRoute, CompatibilityDescriptor, NamespaceScope, NofBackingRoute, ObjectKey,
    ObjectRoute, ReplicaRoute, RouteState, RouteVersion,
};

// The public and wire representation remains ObjectRoute. Only table storage shares
// compatibility descriptors; returned routes retain independent owned values.
pub(super) struct StoredRoute {
    storage_policy: Option<Box<mooncake_store_core::ObjectStoragePolicy>>,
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
    pub(super) cold_backing: Option<Box<ColdBackingRoute>>,
    nof_backing: Option<Box<NofBackingRoute>>,
}

impl StoredRoute {
    pub(super) fn new(
        route: &ObjectRoute,
        compatibility: Arc<CompatibilityDescriptor>,
        table_key: Arc<str>,
    ) -> Self {
        Self {
            storage_policy: route.storage_policy.clone(),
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
            cold_backing: route.cold_backing.clone().map(Box::new),
            nof_backing: route.nof_backing.clone().map(Box::new),
        }
    }

    pub(super) fn to_route(&self) -> ObjectRoute {
        ObjectRoute {
            storage_policy: self.storage_policy.clone(),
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
            cold_backing: self.cold_backing.as_deref().cloned(),
            nof_backing: self.nof_backing.as_deref().cloned(),
        }
    }
}
