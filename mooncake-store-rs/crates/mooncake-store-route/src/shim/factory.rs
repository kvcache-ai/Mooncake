use std::sync::Arc;

use mooncake_store_core::{ClientLease, MetadataBackend, RouteControlMode, RouteDirectory};

use crate::control::RouteControlTransport;
use crate::shim::RouteMembershipProvider;

pub fn build_route_directory(
    mode: RouteControlMode,
    route_topk: usize,
    delete_marker_budget_bytes: usize,
    metadata: Arc<dyn MetadataBackend>,
    lease: &ClientLease,
    control_transport: Arc<dyn RouteControlTransport>,
    membership: Arc<dyn RouteMembershipProvider>,
) -> Arc<dyn RouteDirectory> {
    build_route_directory_with_limit(
        mode,
        route_topk,
        delete_marker_budget_bytes,
        None,
        metadata,
        lease,
        control_transport,
        membership,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_route_directory_with_limit(
    mode: RouteControlMode,
    route_topk: usize,
    delete_marker_budget_bytes: usize,
    max_route_entries: Option<usize>,
    metadata: Arc<dyn MetadataBackend>,
    lease: &ClientLease,
    control_transport: Arc<dyn RouteControlTransport>,
    membership: Arc<dyn RouteMembershipProvider>,
) -> Arc<dyn RouteDirectory> {
    match mode {
        RouteControlMode::MetadataOnly => crate::shim::build_metadata_route_directory(metadata),
        RouteControlMode::EmbeddedWrh => crate::mesh::build_embedded_wrh_route_directory(
            route_topk,
            delete_marker_budget_bytes,
            max_route_entries,
            metadata,
            lease,
            control_transport,
            membership,
        ),
    }
}
