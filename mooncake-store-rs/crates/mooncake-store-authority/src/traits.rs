use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState,
    ClientRuntimeId, NamespaceScope, ObjectKey, ObjectRoute, Result, ReuseIdentity, RouteVersion,
};

use crate::ReadableOwners;
use crate::{
    table, CasResult, RouteAuthorityPresence, RouteAuthorityRecord, RouteCasRequest,
    RouteGaugeSnapshot, RouteOwnerPage,
};

/// The conditional publication boundary for an embedded authority.
///
/// Compare the expected version and publish or remove the route atomically.
/// A version conflict returns an unapplied result with the observed state.
/// Backend failures return an error. Implementations retain their own locking
/// or transaction mechanism.
pub trait RouteCas: Send + Sync {
    fn compare_and_swap_object_route(
        &self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> Result<CasResult>;
}

/// The route state of one authority. The registry serializes mutations.
pub trait RouteTable: Send + Sync {
    /// Detach any pending index growth before releasing the writer guard.
    fn take_index_growth(&mut self) -> Option<crate::IndexGrowth> {
        None
    }

    /// Run one worker visit under a fresh writer guard.
    fn apply_index_growth(&mut self, _step: crate::IndexGrowthStep<'_>) {}

    fn get(&self, key: &ObjectKey) -> Option<ObjectRoute>;
    fn get_many(&self, keys: &[ObjectKey]) -> Vec<Option<ObjectRoute>>;
    fn get_record(&self, key: &ObjectKey) -> RouteAuthorityRecord;
    fn get_records(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityRecord>;
    fn get_presence_many(&self, keys: &[ObjectKey]) -> Vec<RouteAuthorityPresence>;
    fn contains_many(&self, keys: &[ObjectKey]) -> Vec<bool>;
    fn has_suspects(&self, keys: &[ObjectKey]) -> bool;
    fn clear_suspects(&mut self, keys: &[ObjectKey]);
    fn contains_and_evict_unreadable(
        &mut self,
        keys: &[ObjectKey],
        readable: &ReadableOwners,
    ) -> Vec<bool>;
    fn delete_marker(&self, key: &ObjectKey) -> Option<RouteVersion>;
    fn delete_markers(&self, keys: &[ObjectKey]) -> Vec<Option<RouteVersion>>;
    fn list_routes(&self) -> Vec<ObjectRoute>;
    fn allocation_route_references(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReferenceState>>;
    fn allocation_route_reference_keys(
        &self,
        identities: &[AllocationRouteIdentity],
    ) -> Result<Vec<AllocationRouteReference>>;
    fn list_by_replica_owner_page(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> RouteOwnerPage;
    fn list_by_replica_owner_page_at_epoch(
        &self,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        limit: usize,
        snapshot_epoch: Option<u64>,
    ) -> Result<RouteOwnerPage>;
    fn list_by_cold_backing_page(
        &self,
        cold_tier_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<RouteOwnerPage>;
    fn list_in_scope(&self, scope: &NamespaceScope) -> Vec<ObjectRoute>;
    fn list_reuse_candidates(&self, reuse: &ReuseIdentity) -> Vec<ObjectRoute>;
    fn compare_and_swap(
        &mut self,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> CasResult;
    fn compare_and_swap_many(&mut self, requests: &[RouteCasRequest]) -> Vec<CasResult>;
    fn replace(&mut self, key: &ObjectKey, next: Option<&ObjectRoute>);
    fn replace_many(&mut self, requests: &[RouteCasRequest]);
    fn gauge_snapshot(&self) -> &RouteGaugeSnapshot;
    fn record_delete_marker_state(&self);
}

impl dyn RouteTable {
    pub const DEFAULT_DELETE_MARKER_BUDGET_BYTES: usize = 128 * 1024 * 1024;

    /// Create an in-memory table with a byte budget for retained delete versions.
    pub fn new(delete_marker_budget_bytes: usize) -> Box<Self> {
        Box::new(table::LocalRouteTable::with_delete_marker_budget(
            delete_marker_budget_bytes,
        ))
    }
}
