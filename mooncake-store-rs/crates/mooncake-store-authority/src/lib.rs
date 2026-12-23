pub mod metrics;
mod table;

use mooncake_store_core::{ObjectRoute, RouteVersion};

pub use table::{
    route_has_readable_replicas, IndexGrowth, LocalRouteTable, ReadableOwners, RouteGaugeSnapshot,
    DEFAULT_DELETE_MARKER_BUDGET_BYTES,
};

pub const DEFAULT_ROUTE_OWNER_PAGE_SIZE: usize = 256;

/// Authority-local state for one object key.
///
/// A record may temporarily contain both a live route and a delete version while
/// authorities converge. Callers must prefer the delete version when it is
/// greater than or equal to the live route version.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RouteAuthorityRecord {
    /// The live route currently retained by this authority, if any.
    pub route: Option<ObjectRoute>,
    /// The highest retained delete version for the key, if any.
    pub delete_version: Option<RouteVersion>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RouteAuthorityPresence {
    pub live_version: Option<RouteVersion>,
    pub delete_version: Option<RouteVersion>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteOwnerPage {
    pub routes: Vec<ObjectRoute>,
    /// The final route key returned by this page. Callers resume strictly after it.
    pub next_cursor: Option<String>,
    /// The owner-local route epoch used to validate the complete paged scan.
    pub snapshot_epoch: Option<u64>,
}

impl RouteOwnerPage {
    pub fn empty() -> Self {
        Self {
            routes: Vec::new(),
            next_cursor: None,
            snapshot_epoch: None,
        }
    }
}
