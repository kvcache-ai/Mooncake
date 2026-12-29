use std::time::Duration;

use mooncake_store_core::{ClientRuntimeId, Result, StoreError};

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub struct MembershipSyncHandle {
    shutdown: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MembershipSyncHandle {
    pub fn disabled() -> Self {
        Self {
            shutdown: None,
            thread: None,
        }
    }

    pub fn spawn(
        runtime: &ClientRuntimeId,
        interval: Duration,
        mut refresh: impl FnMut(u32) -> bool + Send + 'static,
    ) -> Result<Self> {
        if interval.is_zero() {
            return Ok(Self::disabled());
        }
        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let stable_id = runtime.stable_id.0.clone();
        let initial_delay = membership_initial_refresh_delay(runtime, interval);
        let thread = std::thread::Builder::new()
            .name(format!("mooncake-membership-sync-{stable_id}"))
            .spawn(move || {
                let mut wait = initial_delay;
                let mut consecutive_failures: u32 = 0;
                const MAX_BACKOFF_MULTIPLIER: u32 = 6; // caps at interval * 2^6 = 64x
                loop {
                    match shutdown_rx.recv_timeout(wait) {
                        Ok(_) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            if refresh(consecutive_failures) {
                                consecutive_failures = consecutive_failures
                                    .saturating_add(1)
                                    .min(MAX_BACKOFF_MULTIPLIER);
                                let backoff = interval
                                    .saturating_mul(1u32 << consecutive_failures)
                                    .min(Duration::from_secs(120));
                                tracing::debug!(
                                    target: "mooncake_store_client::client",
                                    consecutive_failures,
                                    backoff_ms = backoff.as_millis() as u64,
                                    "membership sync backing off after failure"
                                );
                                wait = backoff;
                            } else {
                                consecutive_failures = 0;
                                wait = interval;
                            }
                        }
                    }
                }
            })
            .map_err(|error| {
                StoreError::Transport(format!("failed to spawn membership sync worker: {error}"))
            })?;
        Ok(Self {
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub fn shutdown(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for MembershipSyncHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub fn stable_phase_spread_ms(identity: &str, interval_ms: u64, salt: &str) -> u64 {
    if interval_ms == 0 {
        return 0;
    }
    stable_phase_hash64(identity, salt) % interval_ms + 1
}

fn stable_phase_hash64(identity: &str, salt: &str) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for byte in salt.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash ^= 0xff;
    hash = hash.wrapping_mul(FNV_PRIME);
    for byte in identity.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn membership_initial_refresh_delay(runtime: &ClientRuntimeId, interval: Duration) -> Duration {
    let interval_ms = interval.as_millis().min(u128::from(u64::MAX)) as u64;
    Duration::from_millis(stable_phase_spread_ms(
        &runtime.to_string(),
        interval_ms,
        "membership_refresh",
    ))
}

#[cfg(test)]
mod membership_sync_tests {
    use super::*;
    use mooncake_store_core::ClientEpoch;

    #[test]
    fn membership_initial_refresh_delay_is_stably_spread() {
        let runtime = ClientRuntimeId::new("membership-a", ClientEpoch(7));
        let delay = membership_initial_refresh_delay(&runtime, Duration::from_millis(3_000));
        assert!((1..=3_000).contains(&delay.as_millis()));
        assert_eq!(
            delay,
            membership_initial_refresh_delay(&runtime, Duration::from_millis(3_000))
        );
        assert_eq!(
            membership_initial_refresh_delay(&runtime, Duration::ZERO),
            Duration::ZERO
        );
    }
}
