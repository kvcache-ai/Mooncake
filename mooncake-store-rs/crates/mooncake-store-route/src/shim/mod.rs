//! Public shim for integrating and operating the object route table.

#[cfg(feature = "embedded-wrh")]
mod contracts;
mod metadata;
mod operations;

#[cfg(feature = "embedded-wrh")]
pub(crate) use contracts::RouteAuthorityClient;
#[cfg(feature = "embedded-wrh")]
pub use contracts::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteAuthorityService, RouteColdBackingPageQuery,
    RouteMembershipProvider, RouteOwnerPage, RouteOwnerPageQuery, DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
pub use metadata::build_metadata_route_directory;
pub use operations::{RouteHitReporter, RouteOperations};
