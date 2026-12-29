use std::sync::{Arc, OnceLock};
use std::time::Duration;

use mooncake_store_core::{Result, StoreError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricEvent {
    ReplicationPublish(&'static str, Duration),
    RequestBytes(&'static str, &'static str, u64),
    TransportOperation(&'static str, &'static str),
    TransportBytes(&'static str, u64),
    ChecksumValidations(u64),
}

pub type OperationCompletion = Box<dyn FnOnce(Option<&StoreError>, u64) + Send>;
pub type BatchOperationStarter = Box<dyn Fn(&'static str) -> OperationCompletion + Send + Sync>;

pub trait PeerRpcMetricsSink: Send + Sync {
    fn start_operation(&self, name: &'static str) -> Option<OperationCompletion>;
    /// Capture the caller's profiling context before control moves to the RPC runtime.
    fn capture_batch(&self) -> Option<BatchOperationStarter>;
    fn record(&self, event: MetricEvent);
}

static SINK: OnceLock<Arc<dyn PeerRpcMetricsSink>> = OnceLock::new();

pub fn init_peer_rpc_metrics_sink(metrics: impl FnOnce() -> Arc<dyn PeerRpcMetricsSink>) {
    SINK.get_or_init(metrics);
}

pub(super) fn record(event: MetricEvent) {
    if let Some(metrics) = SINK.get() {
        metrics.record(event);
    }
}

pub(super) struct OperationTracker(Option<OperationCompletion>);

impl OperationTracker {
    pub(super) fn capture_batch() -> impl Fn(&'static str) -> Self {
        let start = SINK.get().and_then(|metrics| metrics.capture_batch());
        move |name| Self(start.as_ref().map(|start| start(name)))
    }

    pub(super) fn new(name: &'static str) -> Self {
        Self(SINK.get().and_then(|metrics| metrics.start_operation(name)))
    }

    pub(super) fn finish<T>(self, result: &Result<T>, bytes: u64) {
        if let Some(complete) = self.0 {
            complete(result.as_ref().err(), bytes);
        }
    }
}
