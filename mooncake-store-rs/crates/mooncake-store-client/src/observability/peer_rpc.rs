use std::sync::Arc;

use mooncake_store_peer_rpc::{
    init_peer_rpc_metrics_sink, BatchOperationStarter, MetricEvent, OperationCompletion,
    PeerRpcMetricsSink,
};

use super::{registry, OperationTracker, ProfilingSpan};

struct ClientPeerRpcMetricsSink;

fn completion(tracker: OperationTracker) -> OperationCompletion {
    Box::new(move |error, bytes| {
        let result = error.cloned().map_or(Ok(()), Err);
        tracker.finish(&result, bytes);
    })
}

impl PeerRpcMetricsSink for ClientPeerRpcMetricsSink {
    fn start_operation(&self, name: &'static str) -> Option<OperationCompletion> {
        Some(completion(OperationTracker::new(name)))
    }

    fn capture_batch(&self) -> Option<BatchOperationStarter> {
        let parent = ProfilingSpan::current_parent();
        Some(Box::new(move |name| {
            completion(OperationTracker::new_detached(name, parent.as_ref()))
        }))
    }

    fn record(&self, event: MetricEvent) {
        match event {
            MetricEvent::ReplicationPublish(result, elapsed) => {
                registry::record_replication_publish(result, elapsed);
            }
            MetricEvent::RequestBytes(operation, direction, bytes) => {
                registry::record_request_bytes(operation, direction, "control", bytes);
            }
            MetricEvent::TransportOperation(direction, result) => {
                registry::record_transport_operation(direction, "client", result);
            }
            MetricEvent::TransportBytes(direction, bytes) => {
                registry::record_transport_bytes(direction, "client", bytes);
            }
            MetricEvent::ChecksumValidations(count) => {
                registry::record_checksum_validations("ok", count);
            }
        }
    }
}

pub(crate) fn install_peer_rpc_metrics() {
    init_peer_rpc_metrics_sink(|| Arc::new(ClientPeerRpcMetricsSink));
}
