use std::sync::{Arc, OnceLock};

use crate::CasResult;
use parking_lot::RwLock;

/// Event counters for routing operations.
///
/// Authority gauges are owned by route tables and collected through
/// a separate snapshot operation, independently of the event sink.
pub trait RouteMetricsSink: Send + Sync {
    fn record_route_repair(&self, operation: &'static str);

    /// The completion callback runs only for batches that actually need a second attempt.
    fn start_batch_publication_retry(
        &self,
    ) -> Option<Box<dyn FnOnce(mooncake_store_core::Result<()>)>> {
        None
    }

    fn record_route_cas(&self, outcome: &'static str);

    fn record_delete_marker_state(&self, entries: u64, bytes: u64, budget_bytes: u64);

    fn record_delete_marker_event(&self, event: &'static str, count: u64);
}

struct NoopRouteMetricsSink;

impl RouteMetricsSink for NoopRouteMetricsSink {
    fn record_route_repair(&self, _operation: &'static str) {}

    fn record_route_cas(&self, _outcome: &'static str) {}

    fn record_delete_marker_state(&self, _entries: u64, _bytes: u64, _budget_bytes: u64) {}

    fn record_delete_marker_event(&self, _event: &'static str, _count: u64) {}
}

fn route_metrics_sink() -> &'static RwLock<Arc<dyn RouteMetricsSink>> {
    static SINK: OnceLock<RwLock<Arc<dyn RouteMetricsSink>>> = OnceLock::new();
    SINK.get_or_init(|| RwLock::new(Arc::new(NoopRouteMetricsSink)))
}

impl dyn RouteMetricsSink {
    pub fn install(sink: Arc<Self>) {
        *route_metrics_sink().write() = sink;
    }

    pub(crate) fn current() -> Arc<Self> {
        route_metrics_sink().read().clone()
    }

    pub fn route_repair(operation: &'static str) {
        Self::current().record_route_repair(operation);
    }

    pub fn cas_outcome(cas: &CasResult) {
        if cas.applied {
            Self::current().record_route_cas("ok");
            return;
        }
        Self::current().record_route_cas("conflict");
    }

    pub fn delete_marker_state(entries: u64, bytes: u64, budget_bytes: u64) {
        Self::current().record_delete_marker_state(entries, bytes, budget_bytes);
    }

    pub fn delete_marker_event(event: &'static str, count: u64) {
        if count == 0 {
            return;
        }
        Self::current().record_delete_marker_event(event, count);
    }
}
