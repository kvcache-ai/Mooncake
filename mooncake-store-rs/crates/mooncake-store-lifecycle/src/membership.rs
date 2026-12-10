use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use mooncake_store_core::{ClientLease, ClientLifecycleState, ClientRuntimeId, CONTROL_ADDR_LABEL};
use parking_lot::Mutex;

#[derive(Clone, Default)]
pub struct SharedSuspectRuntimeCache(Arc<Mutex<SuspectRuntimeCache>>);

impl SharedSuspectRuntimeCache {
    pub fn mark(
        &self,
        runtime: ClientRuntimeId,
        quarantine_until: Instant,
        observed: Option<&ClientLease>,
    ) {
        self.0.lock().mark(runtime, quarantine_until, observed);
    }

    pub fn contains(&self, runtime: &ClientRuntimeId) -> bool {
        self.0.lock().contains(runtime)
    }

    pub fn snapshot(&self) -> BTreeSet<ClientRuntimeId> {
        self.0.lock().snapshot()
    }

    pub fn clear(&self, runtime: &ClientRuntimeId) {
        self.0.lock().clear(runtime);
    }

    pub fn reconcile_with_leases(&self, leases: &[ClientLease]) {
        self.0.lock().reconcile_with_leases(leases);
    }

    pub fn available_leases(&self, leases: Vec<ClientLease>) -> Vec<ClientLease> {
        let mut suspects = self.0.lock();
        suspects.reconcile_with_leases(&leases);
        leases
            .into_iter()
            .filter(|lease| !suspects.contains(&lease.runtime))
            .collect()
    }

    pub fn readable_runtimes(&self, leases: &[ClientLease]) -> BTreeSet<ClientRuntimeId> {
        let mut suspects = self.0.lock();
        suspects.reconcile_with_leases(leases);
        leases
            .iter()
            .filter(|lease| lease.state.serves_reads())
            .filter(|lease| !suspects.contains(&lease.runtime))
            .map(|lease| lease.runtime.clone())
            .collect()
    }
}

const RETAINED_MEMBERSHIP_TTL: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct LiveMembership {
    refreshed_at: Option<Instant>,
    leases: Vec<ClientLease>,
    retained_leases: Vec<ClientLease>,
    retained_at: Option<Instant>,
}

impl LiveMembership {
    pub fn snapshot(&self) -> Option<Vec<ClientLease>> {
        self.refreshed_at?;
        Some(filter_live_client_leases(&self.leases))
    }

    pub fn store(&mut self, leases: Vec<ClientLease>) {
        let leases = filter_live_client_leases(&leases);
        if self.refreshed_at.is_some() {
            if !membership_equivalent(&self.leases, &leases) {
                self.retained_leases = std::mem::take(&mut self.leases);
                self.retained_at = Some(Instant::now());
            } else if self
                .retained_at
                .is_some_and(|retained_at| retained_at.elapsed() >= RETAINED_MEMBERSHIP_TTL)
            {
                self.retained_leases = leases.clone();
                self.retained_at = None;
            }
        }
        self.refreshed_at = Some(Instant::now());
        self.leases = leases;
    }

    pub fn retained_snapshot(&self) -> Option<Vec<ClientLease>> {
        self.refreshed_at?;
        let leases = if self.retained_leases.is_empty() {
            &self.leases
        } else {
            &self.retained_leases
        };
        Some(leases.clone())
    }
}

fn membership_equivalent(left: &[ClientLease], right: &[ClientLease]) -> bool {
    fn index_by_runtime(
        leases: &[ClientLease],
    ) -> Option<BTreeMap<&ClientRuntimeId, &ClientLease>> {
        let mut indexed = BTreeMap::new();
        for lease in leases {
            if indexed.insert(&lease.runtime, lease).is_some() {
                return None;
            }
        }
        Some(indexed)
    }

    if left.len() != right.len() {
        return false;
    }
    let (Some(left), Some(right)) = (index_by_runtime(left), index_by_runtime(right)) else {
        return false;
    };
    left.iter().all(|(runtime, expected)| {
        right.get(runtime).is_some_and(|candidate| {
            candidate.runtime == expected.runtime
                && candidate.state == expected.state
                && candidate.compatibility == expected.compatibility
                && candidate.endpoints == expected.endpoints
        })
    })
}

#[derive(Default)]
struct SuspectRuntimeCache {
    suspects: BTreeMap<ClientRuntimeId, SuspectRuntimeEntry>,
}

#[derive(Clone)]
struct SuspectRuntimeEntry {
    quarantine_until: Instant,
    observed_expires_at_ms: Option<u64>,
    observed_state: Option<ClientLifecycleState>,
    observed_control_address: Option<String>,
}

impl SuspectRuntimeCache {
    fn mark(
        &mut self,
        runtime: ClientRuntimeId,
        quarantine_until: Instant,
        observed: Option<&ClientLease>,
    ) {
        self.suspects
            .entry(runtime)
            .and_modify(|entry| entry.extend(quarantine_until))
            .or_insert_with(|| SuspectRuntimeEntry::new(quarantine_until, observed));
    }

    fn contains(&mut self, runtime: &ClientRuntimeId) -> bool {
        if self.suspects.is_empty() {
            return false;
        }
        self.prune_unobserved();
        self.suspects.contains_key(runtime)
    }

    fn snapshot(&mut self) -> BTreeSet<ClientRuntimeId> {
        if self.suspects.is_empty() {
            return BTreeSet::new();
        }
        self.prune_unobserved();
        self.suspects.keys().cloned().collect()
    }

    fn clear(&mut self, runtime: &ClientRuntimeId) {
        self.suspects.remove(runtime);
    }

    fn reconcile_with_leases(&mut self, leases: &[ClientLease]) {
        if self.suspects.is_empty() {
            return;
        }
        let now = Instant::now();
        self.suspects.retain(|runtime, entry| {
            let Some(lease) = leases.iter().find(|lease| lease.runtime == *runtime) else {
                return false;
            };
            !entry.is_recovered_by(lease, now)
        });
    }

    fn prune_unobserved(&mut self) {
        if self.suspects.is_empty() {
            return;
        }
        let now = Instant::now();
        self.suspects
            .retain(|_, entry| entry.is_observed() || !entry.quarantine_elapsed(now));
    }
}

impl SuspectRuntimeEntry {
    fn new(quarantine_until: Instant, observed: Option<&ClientLease>) -> Self {
        Self {
            quarantine_until,
            observed_expires_at_ms: observed.map(|lease| lease.expires_at_ms),
            observed_state: observed.map(|lease| lease.state),
            observed_control_address: observed.and_then(lease_control_address),
        }
    }

    fn extend(&mut self, quarantine_until: Instant) {
        self.quarantine_until = self.quarantine_until.max(quarantine_until);
    }

    fn is_observed(&self) -> bool {
        self.observed_expires_at_ms.is_some()
            || self.observed_state.is_some()
            || self.observed_control_address.is_some()
    }

    fn quarantine_elapsed(&self, now: Instant) -> bool {
        now >= self.quarantine_until
    }

    fn is_recovered_by(&self, lease: &ClientLease, now: Instant) -> bool {
        if !self.quarantine_elapsed(now) {
            return false;
        }
        if !self.is_observed() {
            return true;
        }
        self.observed_expires_at_ms
            .is_some_and(|expires| lease.expires_at_ms > expires)
            || self
                .observed_state
                .is_some_and(|state| lease.state != state && lease.state.allows_new_writes())
            || self
                .observed_control_address
                .as_ref()
                .is_some_and(|address| {
                    lease_control_address(lease).is_some_and(|current| current != *address)
                })
    }
}

fn lease_control_address(lease: &ClientLease) -> Option<String> {
    lease.endpoints.labels.get(CONTROL_ADDR_LABEL).cloned()
}

pub fn shared_suspect_runtime_cache(namespace: &str) -> SharedSuspectRuntimeCache {
    static SUSPECT_RUNTIME_CACHES: OnceLock<Mutex<BTreeMap<String, SharedSuspectRuntimeCache>>> =
        OnceLock::new();
    let caches = SUSPECT_RUNTIME_CACHES.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut guard = caches.lock();
    guard.entry(namespace.to_string()).or_default().clone()
}

pub fn filter_live_client_leases(leases: &[ClientLease]) -> Vec<ClientLease> {
    let now = current_time_ms();
    let live = leases
        .iter()
        .filter(|lease| lease.expires_at_ms >= now)
        .cloned()
        .collect::<Vec<_>>();

    let mut newest_active_by_stable = BTreeMap::<String, ClientLease>::new();
    for lease in &live {
        if lease.state != ClientLifecycleState::Active {
            continue;
        }
        let stable_id = lease.runtime.stable_id.0.clone();
        let replace = newest_active_by_stable
            .get(&stable_id)
            .map(|current| {
                lease.runtime.epoch > current.runtime.epoch
                    || (lease.runtime.epoch == current.runtime.epoch
                        && lease.expires_at_ms > current.expires_at_ms)
            })
            .unwrap_or(true);
        if replace {
            newest_active_by_stable.insert(stable_id, lease.clone());
        }
    }

    live.into_iter()
        .filter(|lease| {
            if lease.state != ClientLifecycleState::Active {
                return true;
            }
            newest_active_by_stable
                .get(lease.runtime.stable_id.0.as_str())
                .is_some_and(|current| current.runtime == lease.runtime)
        })
        .collect()
}

pub(crate) fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time should advance")
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{ClientEndpointSet, ClientEpoch, CompatibilityDescriptor};

    fn sample_lease(
        stable_id: &str,
        epoch: u64,
        state: ClientLifecycleState,
        expires_at_ms: u64,
    ) -> ClientLease {
        ClientLease {
            runtime: ClientRuntimeId::new(stable_id, ClientEpoch(epoch)),
            state,
            compatibility: CompatibilityDescriptor::default(),
            endpoints: ClientEndpointSet::default(),
            expires_at_ms,
        }
    }

    #[test]
    fn filter_live_client_leases_keeps_latest_active_epoch_per_stable_id() {
        let now = current_time_ms();
        let leases = vec![
            sample_lease("node-a", 1, ClientLifecycleState::Active, now + 10_000),
            sample_lease("node-a", 2, ClientLifecycleState::Active, now + 20_000),
            sample_lease("node-a", 1, ClientLifecycleState::Draining, now + 30_000),
            sample_lease("node-b", 1, ClientLifecycleState::Active, now + 40_000),
            sample_lease("node-c", 9, ClientLifecycleState::Active, now - 1),
        ];

        let filtered = filter_live_client_leases(&leases);
        let runtimes = filtered
            .iter()
            .map(|lease| {
                (
                    lease.runtime.stable_id.0.clone(),
                    lease.runtime.epoch.0,
                    lease.state,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            runtimes,
            vec![
                ("node-a".to_string(), 2, ClientLifecycleState::Active),
                ("node-a".to_string(), 1, ClientLifecycleState::Draining),
                ("node-b".to_string(), 1, ClientLifecycleState::Active),
            ]
        );
    }

    #[test]
    fn membership_equivalent_ignores_order_and_lease_expiry() {
        let left = vec![
            sample_lease("node-a", 1, ClientLifecycleState::Active, 100),
            sample_lease("node-b", 2, ClientLifecycleState::Draining, 200),
        ];
        let right = vec![
            sample_lease("node-b", 2, ClientLifecycleState::Draining, 300),
            sample_lease("node-a", 1, ClientLifecycleState::Active, 400),
        ];

        assert!(membership_equivalent(&left, &right));
    }

    #[test]
    fn membership_equivalent_rejects_unmatched_duplicate_runtime() {
        let duplicate = sample_lease("node-a", 1, ClientLifecycleState::Active, 100);
        let left = vec![duplicate.clone(), duplicate];
        let right = vec![
            sample_lease("node-a", 1, ClientLifecycleState::Active, 200),
            sample_lease("node-b", 1, ClientLifecycleState::Active, 200),
        ];

        assert!(!membership_equivalent(&left, &right));
    }

    #[test]
    fn suspect_runtime_cache_snapshot_matches_contains_and_empty_fast_path() {
        let mut cache = SuspectRuntimeCache::default();
        let rt_a = ClientRuntimeId::new("node-a", ClientEpoch(1));
        let rt_b = ClientRuntimeId::new("node-b", ClientEpoch(1));
        assert!(!cache.contains(&rt_a));
        assert!(cache.snapshot().is_empty());

        let future = Instant::now() + Duration::from_secs(60);
        cache.mark(rt_a.clone(), future, None);
        assert!(cache.contains(&rt_a));
        assert!(!cache.contains(&rt_b));
        let snap = cache.snapshot();
        assert_eq!(snap.len(), 1);
        assert!(snap.contains(&rt_a));

        cache.clear(&rt_a);
        assert!(!cache.contains(&rt_a));
        assert!(cache.snapshot().is_empty());

        let expired = Instant::now() - Duration::from_millis(1);
        cache.mark(rt_b.clone(), expired, None);
        assert!(cache.snapshot().is_empty());
        assert!(!cache.contains(&rt_b));
    }

    #[test]
    fn live_client_cache_expires_retained_snapshot_after_ttl() {
        let mut cache = LiveMembership::default();
        let lease_a = ClientLease {
            runtime: ClientRuntimeId::new("a", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: mooncake_store_core::CompatibilityDescriptor::default(),
            endpoints: mooncake_store_core::ClientEndpointSet::default(),
            expires_at_ms: u64::MAX,
        };
        let lease_b = ClientLease {
            runtime: ClientRuntimeId::new("b", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: mooncake_store_core::CompatibilityDescriptor::default(),
            endpoints: mooncake_store_core::ClientEndpointSet::default(),
            expires_at_ms: u64::MAX,
        };

        cache.store(vec![lease_a]);
        cache.store(vec![lease_b.clone()]);
        cache.retained_at = Instant::now().checked_sub(RETAINED_MEMBERSHIP_TTL);
        cache.store(vec![lease_b.clone()]);

        assert_eq!(cache.retained_snapshot(), Some(vec![lease_b]));
    }
}
