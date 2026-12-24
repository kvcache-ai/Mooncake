use std::sync::atomic::{AtomicU8, Ordering};

use mooncake_store_core::{ClientLifecycleState, Result, StoreError};
use parking_lot::Mutex;

pub struct NodeLifecycle(AtomicU8);

impl NodeLifecycle {
    pub fn new(state: ClientLifecycleState) -> Self {
        Self(AtomicU8::new(encode_lifecycle_state(state)))
    }

    pub fn get(&self) -> ClientLifecycleState {
        decode_lifecycle_state(self.0.load(Ordering::SeqCst))
    }

    pub fn snapshot(&self) -> ClientLifecycleState {
        decode_lifecycle_state(self.0.load(Ordering::Acquire))
    }

    pub fn set(&self, next: ClientLifecycleState) {
        self.0.store(encode_lifecycle_state(next), Ordering::SeqCst);
    }

    pub fn ensure_accepting_writes(&self, component: &str) -> Result<()> {
        let state = self.get();
        if state == ClientLifecycleState::Active {
            return Ok(());
        }
        Err(StoreError::InvalidState(format!(
            "{component} is {state:?}; refusing new writes"
        )))
    }
}

fn encode_lifecycle_state(state: ClientLifecycleState) -> u8 {
    match state {
        ClientLifecycleState::Standby => 0,
        ClientLifecycleState::Active => 1,
        ClientLifecycleState::Draining => 2,
        ClientLifecycleState::Sealed => 3,
        ClientLifecycleState::Offline => 4,
    }
}

fn decode_lifecycle_state(encoded: u8) -> ClientLifecycleState {
    match encoded {
        0 => ClientLifecycleState::Standby,
        1 => ClientLifecycleState::Active,
        2 => ClientLifecycleState::Draining,
        3 => ClientLifecycleState::Sealed,
        4 => ClientLifecycleState::Offline,
        _ => ClientLifecycleState::Offline,
    }
}

#[derive(Default)]
pub struct RouteWriteGate {
    state: Mutex<()>,
}

pub struct RouteWritePermit<'a> {
    guard: Option<parking_lot::MutexGuard<'a, ()>>,
}

impl RouteWriteGate {
    pub fn lock(&self) -> RouteWritePermit<'_> {
        RouteWritePermit {
            guard: Some(self.state.lock()),
        }
    }
}

impl Drop for RouteWritePermit<'_> {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            parking_lot::MutexGuard::unlock_fair(guard);
        }
    }
}
