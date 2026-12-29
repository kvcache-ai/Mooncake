pub mod cold_tier;
pub mod compat;
pub mod error;
pub mod hugepage;
pub mod identity;
pub mod identity_codec;
pub mod lifecycle;
mod nof;
mod readable;
pub mod route;
mod route_store;
pub mod traits;

pub use nof::{NofBackingReplica, NofBackingRoute, NofBackingRouteFilter};

pub use cold_tier::{
    ColdBackingReplica, ColdBackingRoute, ColdBackingRouteFilter, ColdBackingState,
    ColdTierDeviceFilter, ColdTierDeviceRecord, ColdTierDeviceState, ColdTierDeviceUpdate,
    ColdTierPutDeviceResult, ColdTierTarget, ColdTierTargetSpec, ColdTierUsageDelta,
};
pub use compat::{
    CompatibilityDescriptor, ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY,
    BATCH_CREATE_PROTECTION_CAPABILITY, ROUTE_OWNER_LIST_PAGINATION_CAPABILITY,
    ROUTE_OWNER_LIST_SNAPSHOT_CAPABILITY,
};
pub use error::{Result, StoreError};
pub use hugepage::{parse_hugepage_size, HugePageConfig, PageMode};
pub use identity::{
    ClientEndpointSet, ClientEpoch, ClientRuntimeId, ClientStableId, LogicalObjectId,
    NamespaceScope, ReuseIdentity, COLD_TIER_MIGRATION_SOURCE_SEGMENT, CONTROL_ADDR_LABEL,
    DEFAULT_DOMAIN, DEFAULT_OBJECT_SET, DEFAULT_QOS_TIER, DEFAULT_TENANT, METRICS_PORT_LABEL,
};
pub use identity_codec::{
    apply_route_identity, parse_legacy_scoped_key, route_logical_object_id, route_reuse_identity,
    scoped_logical_object_id, scoped_object_key,
};
pub use lifecycle::{ClientLifecycleState, HandoffKind, HandoffPlan};
pub use readable::ReadableOwners;
pub use route::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, ClientLease,
    ObjectKey, ObjectRoute, ObjectStoragePolicy, ReplicaRoute, ReplicaTier, RouteControlMode,
    RoutePolicy, RoutePolicyDomain, RouteState, RouteUpdate, RouteUpdateResult, RouteVersion,
    SegmentAnnouncement, SegmentLifecycleState, SegmentName, SegmentReservation,
    SegmentTargetChunk, TenantBandwidthShapingPolicy, TenantExecutionFairnessPolicy,
    TenantObjectAccounting, TenantObjectAccountingState, TenantPlacementPolicy, TenantPolicy,
    TenantPolicyScope, TenantPolicySpec, TenantQuotaAbortOutcome, TenantQuotaFinalizeOutcome,
    TenantQuotaFinalizeRequest, TenantQuotaPolicy, TenantQuotaReservation,
    TenantQuotaReservationOutcome, TenantQuotaReservationRequest, TenantQuotaReservationState,
    TenantQuotaState, TenantRoutePolicy,
};
pub use route_store::{RouteStore, RouteWriteResult};
pub use traits::{MetadataBackend, PlacementStrategy};
