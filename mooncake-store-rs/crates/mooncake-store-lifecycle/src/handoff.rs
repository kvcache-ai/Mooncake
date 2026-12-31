use std::sync::atomic::{AtomicBool, Ordering};

use mooncake_store_core::{ClientLease, ClientLifecycleState, ClientRuntimeId, Result};

use crate::NodeLifecycle;

/// Enter Draining before scheduling evacuation. A retry resumes the existing drain.
pub fn prepare_evacuation(
    current: ClientLifecycleState,
    enter_draining: impl FnOnce() -> Result<()>,
) -> Result<()> {
    if current != ClientLifecycleState::Draining {
        enter_draining()?;
    }
    Ok(())
}

/// A handoff may only migrate to an active successor. Refresh a stale snapshot once.
pub fn require_active_successor(
    successor: &ClientRuntimeId,
    mut active: impl FnMut(bool) -> Result<bool>,
) -> Result<()> {
    if active(false)? || active(true)? {
        return Ok(());
    }
    Err(mooncake_store_core::StoreError::InvalidState(format!(
        "hot-upgrade successor {} is not active",
        successor
    )))
}

/// Chooses the newest active or standby incarnation from the compatible live set.
pub fn hot_upgrade_successor(
    current: &ClientRuntimeId,
    leases: impl IntoIterator<Item = ClientLease>,
) -> Option<ClientLease> {
    leases
        .into_iter()
        .filter(|lease| lease.runtime.stable_id == current.stable_id)
        .filter(|lease| lease.runtime.epoch > current.epoch)
        .filter(|lease| {
            matches!(
                lease.state,
                ClientLifecycleState::Standby | ClientLifecycleState::Active
            )
        })
        .max_by_key(|lease| lease.runtime.epoch)
}

/// Protects the predecessor lease while its draining segments are evacuated.
pub fn renew_draining_lease(
    node: &NodeLifecycle,
    snapshot: impl FnOnce() -> ClientLease,
    min_expiry: impl FnOnce() -> u64,
    publish: impl FnOnce(&mut ClientLease) -> Result<()>,
) -> Result<()> {
    if node.get() != ClientLifecycleState::Draining {
        return Ok(());
    }
    let min_expiry = min_expiry();
    let mut lease = snapshot();
    if lease.expires_at_ms >= min_expiry {
        return Ok(());
    }
    lease.expires_at_ms = min_expiry;
    publish(&mut lease)
}

/// Registers whether an Active node should publish Standby until its storage is ready.
pub struct StartupActivation(AtomicBool);

impl StartupActivation {
    pub fn new(pending: bool) -> Self {
        Self(AtomicBool::new(pending))
    }

    pub fn complete(
        &self,
        node: &NodeLifecycle,
        snapshot: impl FnOnce() -> ClientLease,
        publish: impl FnOnce(&mut ClientLease) -> Result<()>,
        start_storage: impl FnOnce(&ClientLease),
    ) -> Result<()> {
        if node.get() == ClientLifecycleState::Standby {
            if self
                .0
                .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return Ok(());
            }
            let mut lease = snapshot();
            lease.state = ClientLifecycleState::Active;
            if let Err(error) = publish(&mut lease) {
                self.0.store(true, Ordering::SeqCst);
                return Err(error);
            }
            // The published lease is already Active, so route selection can choose this
            // runtime while startup replays recovered routes. The in-process state has to
            // accept those writes in the same window. Starting storage while the node is
            // still Standby rejects the replay and quarantines the recovered payload.
            node.set(ClientLifecycleState::Active);
            start_storage(&lease);
        }
        Ok(())
    }
}
