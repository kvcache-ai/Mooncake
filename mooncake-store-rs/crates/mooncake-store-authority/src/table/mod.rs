//! Single-authority local route table implementation.

mod delete_marker;
mod gauges;
mod growth;
mod local;
mod readable;
mod stored;

pub(crate) use delete_marker::DeleteMarkerStore;
pub use delete_marker::DEFAULT_DELETE_MARKER_BUDGET_BYTES;
pub use gauges::RouteGaugeSnapshot;
pub use growth::IndexGrowth;
pub use local::{route_has_readable_replicas, LocalRouteTable};
pub use readable::ReadableOwners;
