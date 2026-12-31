use std::sync::Arc;

use mooncake_store_authority::CasResult;
pub use mooncake_store_authority::RouteMetricsSink;

pub fn set_route_metrics_sink(sink: Arc<dyn RouteMetricsSink>) {
    <dyn RouteMetricsSink>::install(sink);
}

pub(crate) fn record_cas_outcome(cas: &CasResult) {
    <dyn RouteMetricsSink>::cas_outcome(cas);
}

pub(crate) fn record_delete_marker_event(event: &'static str, count: u64) {
    <dyn RouteMetricsSink>::delete_marker_event(event, count);
}

pub(crate) fn record_delete_marker_state(entries: u64, bytes: u64, budget_bytes: u64) {
    <dyn RouteMetricsSink>::delete_marker_state(entries, bytes, budget_bytes);
}
