//! Single-authority local route table implementation.

mod delete_marker;
mod gauges;
mod local;
mod stored;

pub(crate) use delete_marker::DeleteMarkerStore;
pub(crate) use local::LocalRouteTable;
use mooncake_store_core::ReadableOwners;
