use std::sync::Arc;

use mooncake_store_core::{ClientLease, ClientLifecycleState, Result};
use parking_lot::Mutex;

/// The persistence adapter can add storage-specific labels and telemetry.
pub trait LeasePublisher: Send + Sync {
    fn publish_lease(&self, lease: &mut ClientLease, publication: LeasePublication) -> Result<()>;
}

pub enum LeasePublication {
    Heartbeat,
    Transition { operation: &'static str },
}

/// Independent lease staging for callers that publish outside the request locks.
pub struct LeaseChannel {
    publisher: Arc<dyn LeasePublisher>,
    lease: Mutex<ClientLease>,
    ttl_ms: u64,
}

/// A snapshot of the staged lease that the publisher can send later.
pub struct LeaseUpdate {
    publisher: Arc<dyn LeasePublisher>,
    lease: ClientLease,
    publication: LeasePublication,
}

impl LeaseChannel {
    pub fn new(publisher: Arc<dyn LeasePublisher>, lease: ClientLease, ttl_ms: u64) -> Self {
        Self {
            publisher,
            lease: Mutex::new(lease),
            ttl_ms: ttl_ms.max(1),
        }
    }

    pub fn prepare_heartbeat(&self, expires_at_ms: u64) -> LeaseUpdate {
        let mut lease = self.lease.lock();
        let state = lease.state;
        LeaseUpdate::heartbeat(self.publisher.clone(), &mut lease, state, expires_at_ms)
    }

    pub fn prepare_state_update(
        &self,
        next: ClientLifecycleState,
        operation: &'static str,
    ) -> LeaseUpdate {
        let mut lease = self.lease.lock();
        LeaseUpdate::stage_transition(&mut lease, next, self.ttl_ms);
        LeaseUpdate::transition(self.publisher.clone(), &lease, operation)
    }

    pub fn snapshot_lease(&self) -> ClientLease {
        self.lease.lock().clone()
    }

    pub fn sync_state(&self, next: ClientLifecycleState) {
        self.lease.lock().state = next;
    }
}

impl LeaseUpdate {
    pub fn heartbeat(
        publisher: Arc<dyn LeasePublisher>,
        lease: &mut ClientLease,
        state: ClientLifecycleState,
        expires_at_ms: u64,
    ) -> Self {
        lease.state = state;
        lease.expires_at_ms = expires_at_ms;
        Self {
            publisher,
            lease: lease.clone(),
            publication: LeasePublication::Heartbeat,
        }
    }

    pub fn stage_transition(lease: &mut ClientLease, next: ClientLifecycleState, ttl_ms: u64) {
        lease.state = next;
        lease.expires_at_ms = lease
            .expires_at_ms
            .max(crate::membership::current_time_ms().saturating_add(ttl_ms));
    }

    pub fn transition(
        publisher: Arc<dyn LeasePublisher>,
        lease: &ClientLease,
        operation: &'static str,
    ) -> Self {
        Self {
            publisher,
            lease: lease.clone(),
            publication: LeasePublication::Transition { operation },
        }
    }

    pub fn publish(mut self) -> Result<()> {
        self.publisher
            .publish_lease(&mut self.lease, self.publication)
    }
}
