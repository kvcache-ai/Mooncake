use std::sync::Arc;

use mooncake_store_core::{ClientLease, ClientLifecycleState, MetadataBackend, Result};
use tracing::info_span;

use super::{cold_tier, OperationTracker};

pub struct HealthUpdate(pub(super) mooncake_store_lifecycle::LeaseUpdate);

impl HealthUpdate {
    pub fn publish(self) -> Result<()> {
        self.0.publish()
    }
}

const LOG_TARGET: &str = "mooncake_store_client::client";
pub type HeartbeatLease = HealthUpdate;

pub struct HealthChannel(mooncake_store_lifecycle::LeaseChannel);

impl HealthChannel {
    pub fn new(metadata: Arc<dyn MetadataBackend>, lease: ClientLease, lease_ttl_ms: u64) -> Self {
        Self(mooncake_store_lifecycle::LeaseChannel::new(
            Arc::new(ClientLeasePublisher(metadata)),
            lease,
            lease_ttl_ms,
        ))
    }

    pub fn prepare_heartbeat(&self, expires_at_ms: u64) -> HeartbeatLease {
        HealthUpdate(self.0.prepare_heartbeat(expires_at_ms))
    }

    pub fn prepare_state_update(
        &self,
        next: ClientLifecycleState,
        operation: &'static str,
    ) -> HealthUpdate {
        HealthUpdate(self.0.prepare_state_update(next, operation))
    }

    pub fn snapshot_lease(&self) -> ClientLease {
        self.0.snapshot_lease()
    }

    pub fn sync_state(&self, next: ClientLifecycleState) {
        self.0.sync_state(next);
    }
}

pub(super) struct ClientLeasePublisher(pub(super) Arc<dyn MetadataBackend>);

impl mooncake_store_lifecycle::LeasePublisher for ClientLeasePublisher {
    fn publish_lease(
        &self,
        lease: &mut ClientLease,
        publication: mooncake_store_lifecycle::LeasePublication,
    ) -> Result<()> {
        use mooncake_store_lifecycle::LeasePublication;
        let (span, operation) = match publication {
            LeasePublication::Heartbeat => (
                info_span!(
                    target: LOG_TARGET,
                    "store.heartbeat",
                    runtime = %lease.runtime,
                    expires_at_ms = lease.expires_at_ms
                ),
                "heartbeat",
            ),
            LeasePublication::Transition { operation } => (
                info_span!(
                    target: LOG_TARGET,
                    "store.health_state_update",
                    runtime = %lease.runtime,
                    operation,
                    state = ?lease.state
                ),
                operation,
            ),
        };
        let _span = span.entered();
        let tracker = OperationTracker::new(operation);
        let result =
            cold_tier::nof::upsert_client_lease_preserving_nof_labels(self.0.as_ref(), lease);
        tracker.finish(&result, 0);
        result
    }
}
