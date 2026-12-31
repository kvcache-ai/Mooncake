#[cfg(feature = "embedded-wrh")]
mod control;
mod directory;
#[cfg(feature = "embedded-wrh")]
mod mesh;
#[cfg(feature = "embedded-wrh")]
mod metrics;
pub mod placement;
pub mod policy;
pub mod quota;
mod readability;
#[cfg(feature = "embedded-wrh")]
mod recovery_index;
pub mod reporting;
mod shim;
#[cfg(feature = "embedded-wrh")]
mod util;

#[cfg(feature = "embedded-wrh")]
pub use control::{
    serve_route_control_request, RouteControlRequest, RouteControlResponse, RouteControlTransport,
};
pub use directory::{RouteDirectory, RouteOwnerScanStatus, RouteReplicaReference};
#[cfg(feature = "embedded-wrh")]
pub use mesh::{
    build_embedded_wrh_route_directory, build_embedded_wrh_route_directory_with_limit,
    snapshot_route_gauges, LocalRouteAuthority,
};
#[cfg(feature = "embedded-wrh")]
pub use metrics::{set_route_metrics_sink, RouteMetricsSink};
#[cfg(feature = "embedded-wrh")]
pub use mooncake_store_authority::RouteGaugeSnapshot;
pub use readability::{
    is_readable_filter_active, route_has_readable_replicas, update_readable_filter,
};
#[cfg(feature = "embedded-wrh")]
pub use recovery_index::RouteRecoveryIndex;
pub use shim::{build_metadata_route_directory, RouteHitReporter, RouteOperations};
#[cfg(feature = "embedded-wrh")]
pub use shim::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteAuthorityService, RouteMembershipProvider,
    RouteOwnerPage, RouteOwnerPageQuery, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
