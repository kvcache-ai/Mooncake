//! Single-authority local route table implementation.

mod delete_marker;
mod gauges;
mod indexes;
mod local;
mod slots;
mod stored;

#[cfg(test)]
pub(crate) use delete_marker::DEFAULT_DELETE_MARKER_BUDGET_BYTES;
pub use gauges::RouteGaugeSnapshot;
pub(crate) use local::LocalRouteTable;
