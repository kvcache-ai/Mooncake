use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mooncake_store_core::Result;
use parking_lot::Mutex;
use tracing::{info, warn};

const LOG_TARGET: &str = "mooncake_store_rs_runtime::dispatcher";

#[derive(Clone, Copy, Debug, Default)]
pub struct HeartbeatObservation {
    pub consecutive_failures: u64,
    pub last_success_ms: u64,
}

/// A successful renewal following failure must repair published node metadata
/// before the node reports recovery.
#[derive(Default)]
pub struct HeartbeatRecovery {
    health: Mutex<HeartbeatObservation>,
}

impl HeartbeatRecovery {
    pub fn renew(
        &self,
        publish: impl FnOnce() -> Result<()>,
        repair: impl FnOnce() -> Result<()>,
        now_ms: impl FnOnce() -> u64,
        record: impl FnOnce(HeartbeatObservation),
    ) -> Result<()> {
        let repair_required = self.health.lock().consecutive_failures > 0;
        let result = publish().and_then(|()| if repair_required { repair() } else { Ok(()) });
        let last_success_ms = result.is_ok().then(now_ms);
        let mut health = self.health.lock();
        if let Some(last_success_ms) = last_success_ms {
            health.consecutive_failures = 0;
            health.last_success_ms = last_success_ms;
        } else {
            health.consecutive_failures = health.consecutive_failures.saturating_add(1);
        }
        record(*health);
        result
    }
}

/// Renewal recovery for the directly embedded client.
#[derive(Default)]
pub struct DirectHeartbeatRecovery {
    failures: AtomicUsize,
}

impl DirectHeartbeatRecovery {
    pub fn renew(
        &self,
        publish: impl FnOnce() -> Result<()>,
        repair: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        match publish() {
            Ok(()) => {
                let previous_failures = self.failures.swap(0, Ordering::SeqCst);
                if previous_failures == 0 {
                    return Ok(());
                }
                if let Err(error) = repair() {
                    self.failures.store(1, Ordering::SeqCst);
                    return Err(error);
                }
                Ok(())
            }
            Err(error) => {
                self.failures.fetch_add(1, Ordering::SeqCst);
                Err(error)
            }
        }
    }
}

/// Renewal cadence, including the time available before the current lease expires.
pub struct HeartbeatSchedule {
    ttl_ms: u64,
    interval_ms: u64,
    initial_delay_ms: u64,
}

impl HeartbeatSchedule {
    pub fn new(runtime: &str, requested_ms: u64, ttl_ms: u64) -> Self {
        let ttl_ms = ttl_ms.max(1);
        let interval_ms = if requested_ms == 0 || requested_ms >= ttl_ms {
            (ttl_ms / 3).max(1_000)
        } else {
            requested_ms
        }
        .min(ttl_ms.saturating_sub(1).max(1));
        Self {
            ttl_ms,
            interval_ms,
            initial_delay_ms: crate::stable_phase_spread_ms(runtime, interval_ms, "heartbeat"),
        }
    }

    pub fn run(
        self,
        runtime: &str,
        stop: &AtomicBool,
        closed: &AtomicBool,
        mut renew: impl FnMut(u64) -> Result<()>,
    ) {
        let lease_ttl_ms = self.ttl_ms;
        let mut next_heartbeat = wall_time_ms().saturating_add(self.initial_delay_ms);
        let mut consecutive_failures: u64 = 0;
        let mut last_success_ms = wall_time_ms();
        while !stop.load(Ordering::SeqCst) && !closed.load(Ordering::SeqCst) {
            let now_ms = wall_time_ms();
            if now_ms >= next_heartbeat {
                match renew(now_ms.saturating_add(lease_ttl_ms)) {
                    Ok(()) => {
                        if consecutive_failures > 0 {
                            eprintln!(
                                "[mooncake-store] [{runtime}] heartbeat recovered after {consecutive_failures} consecutive failures"
                            );
                        }
                        consecutive_failures = 0;
                        last_success_ms = now_ms;
                        next_heartbeat = now_ms.saturating_add(self.interval_ms);
                    }
                    Err(error) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        let retry_after_ms = self.interval_ms.clamp(500, 1_000);
                        warn!(
                            target: LOG_TARGET,
                            runtime,
                            retry_after_ms,
                            error = %error,
                            "store dispatcher heartbeat failed"
                        );
                        let since_last_success_ms = now_ms.saturating_sub(last_success_ms);
                        if since_last_success_ms >= lease_ttl_ms {
                            eprintln!(
                                "[mooncake-store] [{runtime}] CRITICAL: heartbeat failing for {since_last_success_ms}ms \
                                 (>= lease TTL {lease_ttl_ms}ms), lease may have expired. \
                                 failures={consecutive_failures}, last error: {error}"
                            );
                        } else if consecutive_failures == 3
                            || (consecutive_failures > 3
                                && matches!(consecutive_failures.checked_rem(10), Some(0)))
                        {
                            eprintln!(
                                "[mooncake-store] [{runtime}] WARNING: heartbeat failed {consecutive_failures} times \
                                 ({since_last_success_ms}ms since last success), error: {error}"
                            );
                        }
                        next_heartbeat = now_ms.saturating_add(retry_after_ms);
                    }
                }
                continue;
            }
            let sleep_ms = next_heartbeat.saturating_sub(now_ms).clamp(1, 100);
            thread::sleep(Duration::from_millis(sleep_ms));
        }
        info!(target: LOG_TARGET, runtime, "store dispatcher heartbeat loop stopped");
    }
}

fn wall_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after unix epoch")
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::StoreError;

    #[test]
    fn direct_renewal_restarts_repair_count_after_repair_failure() {
        let recovery = DirectHeartbeatRecovery::default();
        for _ in 0..2 {
            let result = recovery.renew(
                || Err(StoreError::Transport("publish failed".into())),
                || panic!("repair requires successful publication"),
            );
            assert!(result.is_err());
        }
        assert_eq!(recovery.failures.load(Ordering::SeqCst), 2);

        let result = recovery.renew(
            || Ok(()),
            || {
                assert_eq!(recovery.failures.load(Ordering::SeqCst), 0);
                Err(StoreError::Transport("repair failed".into()))
            },
        );
        assert!(result.is_err());
        assert_eq!(recovery.failures.load(Ordering::SeqCst), 1);

        recovery
            .renew(|| Ok(()), || Ok(()))
            .expect("repair should succeed on the next renewal");
        assert_eq!(recovery.failures.load(Ordering::SeqCst), 0);
    }
}
