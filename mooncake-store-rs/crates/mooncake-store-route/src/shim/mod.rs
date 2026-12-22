//! Public shim for integrating and operating the object route table.

mod contracts;
mod factory;
mod metadata;
mod operations;

pub(crate) use contracts::RouteAuthorityClient;
pub use contracts::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteAuthorityService, RouteMembershipProvider,
    RouteOwnerPage, RouteOwnerPageQuery, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
pub use factory::{build_route_directory, build_route_directory_with_limit};
pub(crate) use metadata::build_metadata_route_directory;
pub use operations::{RouteHitReporter, RouteOperations};
