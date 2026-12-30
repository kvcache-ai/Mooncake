//! Routing-side grouping for best-effort replica and route-hit reports.
//!
//! This module intentionally knows nothing about the RPC transport. It turns
//! route observations into deterministic, deduplicated batches that a client
//! remote-access adapter can send to the owning nodes.

use std::collections::{BTreeMap, BTreeSet};

use mooncake_store_core::{
    ClientLease, ClientRuntimeId, ObjectKey, ObjectRoute, ReplicaRoute, Result, RouteState,
    StoreError,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Resolve targets from membership and deliver one batch per owner.
pub trait RouteReportTransport: Send + Sync {
    fn check_unknown_publications(&self) {}

    fn resolve_owners(
        &self,
        wanted: &BTreeSet<ClientRuntimeId>,
        refresh: Option<&'static str>,
    ) -> Result<BTreeMap<ClientRuntimeId, ClientLease>>;
    fn report_hits(&self, owner: &ClientLease, keys: &[ObjectKey]) -> Result<usize>;
    fn track_routes(&self, owner: &ClientLease, routes: &[ObjectRoute]) -> Result<usize>;
}

pub struct RouteHits {
    pub local: BTreeSet<ObjectKey>,
    pub remote: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
}

/// Prefer readable memory replicas. A cold copy receives hits only if no memory copy is readable.
pub fn group_readable_hits<'a>(
    routes: impl IntoIterator<Item = &'a ObjectRoute>,
    local_runtime: &ClientRuntimeId,
    readable_runtimes: &BTreeSet<ClientRuntimeId>,
    is_readable: impl Fn(&ReplicaRoute) -> bool,
) -> RouteHits {
    let mut local_hits = BTreeSet::new();
    let mut remote_hits = BTreeMap::<ClientRuntimeId, BTreeSet<ObjectKey>>::new();
    for route in routes {
        if route.state != RouteState::Active {
            continue;
        }
        let mut reported_readable_replica = false;
        for replica in &route.replicas {
            if !is_readable(replica) {
                continue;
            }
            reported_readable_replica = true;
            if replica.owner == *local_runtime {
                local_hits.insert(route.key.clone());
            } else {
                remote_hits
                    .entry(replica.owner.clone())
                    .or_default()
                    .insert(route.key.clone());
            }
        }
        if reported_readable_replica {
            continue;
        }
        if let Some(backing) = route
            .nof_backing
            .as_ref()
            .filter(|backing| backing.state == mooncake_store_core::ColdBackingState::Materialized)
        {
            for (_, owner, _) in backing.all_targets() {
                if owner == local_runtime {
                    local_hits.insert(route.key.clone());
                } else if readable_runtimes.contains(owner) {
                    remote_hits
                        .entry(owner.clone())
                        .or_default()
                        .insert(route.key.clone());
                }
            }
            continue;
        }
        let Some(cold_backing) = route
            .cold_backing
            .as_ref()
            .filter(|backing| backing.state == mooncake_store_core::ColdBackingState::Materialized)
        else {
            continue;
        };
        if cold_backing.owner == *local_runtime {
            local_hits.insert(route.key.clone());
        } else if readable_runtimes.contains(&cold_backing.owner) {
            remote_hits
                .entry(cold_backing.owner.clone())
                .or_default()
                .insert(route.key.clone());
        }
    }
    RouteHits {
        local: local_hits,
        remote: remote_hits,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RouteHitBatch {
    pub owner: ClientRuntimeId,
    pub keys: Vec<ObjectKey>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReplicaRouteBatch {
    pub owner: ClientRuntimeId,
    pub routes: Vec<ObjectRoute>,
}

/// Merge hit observations by owner and key.
fn merge_route_hits(
    target: &mut BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
    more: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
) {
    for (owner, keys) in more {
        target.entry(owner).or_default().extend(keys);
    }
}

/// Convert merged hit observations into stable owner batches.
fn route_hit_batches(
    reports: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
) -> Vec<RouteHitBatch> {
    reports
        .into_iter()
        .map(|(owner, keys)| RouteHitBatch {
            owner,
            keys: keys.into_iter().collect(),
        })
        .collect()
}

/// Group route observations by remote replica owner and deduplicate each key.
///
/// A route is sent once per owner even when it contains multiple replicas owned
/// by that runtime. Local replicas are excluded.
fn replica_route_batches(
    local_runtime: &ClientRuntimeId,
    routes: &[ObjectRoute],
) -> Vec<ReplicaRouteBatch> {
    let mut grouped = BTreeMap::<ClientRuntimeId, BTreeMap<String, ObjectRoute>>::new();
    for route in routes {
        let mut owners = BTreeSet::new();
        for replica in route
            .replicas
            .iter()
            .filter(|replica| replica.owner != *local_runtime)
        {
            if owners.insert(replica.owner.clone()) {
                grouped
                    .entry(replica.owner.clone())
                    .or_default()
                    .insert(route.key.0.clone(), route.clone());
            }
        }
    }
    grouped
        .into_iter()
        .map(|(owner, routes)| ReplicaRouteBatch {
            owner,
            routes: routes.into_values().collect(),
        })
        .collect()
}

const ASYNC_REPLICA_TRACK_QUEUE_CAPACITY: usize = 1024;
const ASYNC_REPLICA_TRACK_DRAIN_BUDGET: usize = 4096;
const ASYNC_REPLICA_TRACK_RECV_TIMEOUT: Duration = Duration::from_millis(100);
const ASYNC_REPLICA_TRACK_COALESCE_WINDOW: Duration = Duration::from_millis(2);
const ASYNC_ROUTE_HIT_QUEUE_CAPACITY: usize = 4096;
const ASYNC_ROUTE_HIT_DRAIN_BUDGET: usize = 8192;
const ASYNC_ROUTE_HIT_RECV_TIMEOUT: Duration = Duration::from_millis(100);
const ASYNC_ROUTE_HIT_COALESCE_WINDOW: Duration = Duration::from_millis(1);

pub struct AsyncReplicaTrackHandle {
    sender: Option<std::sync::mpsc::SyncSender<Vec<ObjectRoute>>>,
    shutdown: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl AsyncReplicaTrackHandle {
    pub fn disabled() -> Self {
        Self {
            sender: None,
            shutdown: None,
            thread: None,
        }
    }

    pub fn spawn(runtime: &ClientRuntimeId, peers: Arc<dyn RouteReportTransport>) -> Result<Self> {
        let (sender, receiver) =
            std::sync::mpsc::sync_channel::<Vec<ObjectRoute>>(ASYNC_REPLICA_TRACK_QUEUE_CAPACITY);
        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let local_runtime = runtime.clone();
        let stable_id = runtime.stable_id.0.clone();
        let mut last_check = Instant::now();
        let thread = std::thread::Builder::new()
            .name(format!("mooncake-replica-track-{stable_id}"))
            .spawn(move || loop {
                if shutdown_rx.try_recv().is_ok() {
                    break;
                }
                if last_check.elapsed() >= ASYNC_REPLICA_TRACK_RECV_TIMEOUT {
                    peers.check_unknown_publications();
                    last_check = Instant::now();
                }
                let mut routes = match receiver.recv_timeout(ASYNC_REPLICA_TRACK_RECV_TIMEOUT) {
                    Ok(routes) => routes,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                };
                let started = Instant::now();
                while routes.len() < ASYNC_REPLICA_TRACK_DRAIN_BUDGET
                    && started.elapsed() < ASYNC_REPLICA_TRACK_COALESCE_WINDOW
                {
                    match receiver.try_recv() {
                        Ok(mut more) => routes.append(&mut more),
                        Err(std::sync::mpsc::TryRecvError::Empty) => break,
                        Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                    }
                }
                flush_async_replica_tracks(&local_runtime, peers.as_ref(), &routes);
            })
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to spawn async replica tracking worker: {error}"
                ))
            })?;
        Ok(Self {
            sender: Some(sender),
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub fn enqueue(&self, routes: &[ObjectRoute]) {
        if routes.is_empty() {
            return;
        }
        let Some(sender) = self.sender.as_ref() else {
            return;
        };
        match sender.try_send(routes.to_vec()) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(routes)) => {
                tracing::debug!(
                    items = routes.len(),
                    "dropping best-effort replica tracking after async queue filled"
                );
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {}
        }
    }

    pub fn shutdown(&mut self) {
        self.sender.take();
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for AsyncReplicaTrackHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct RouteHitReportBatch {
    remote_hits: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
    force_membership_refresh_on_miss: bool,
}

pub struct AsyncRouteHitReportHandle {
    sender: Option<std::sync::mpsc::SyncSender<RouteHitReportBatch>>,
    shutdown: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl AsyncRouteHitReportHandle {
    pub fn disabled() -> Self {
        Self {
            sender: None,
            shutdown: None,
            thread: None,
        }
    }

    pub fn spawn(runtime: &ClientRuntimeId, peers: Arc<dyn RouteReportTransport>) -> Result<Self> {
        let (sender, receiver) =
            std::sync::mpsc::sync_channel::<RouteHitReportBatch>(ASYNC_ROUTE_HIT_QUEUE_CAPACITY);
        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let stable_id = runtime.stable_id.0.clone();
        let thread = std::thread::Builder::new()
            .name(format!("mooncake-route-hit-report-{stable_id}"))
            .spawn(move || loop {
                if shutdown_rx.try_recv().is_ok() {
                    break;
                }
                let mut batch = match receiver.recv_timeout(ASYNC_ROUTE_HIT_RECV_TIMEOUT) {
                    Ok(batch) => batch,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                };
                let started = Instant::now();
                let mut item_count = route_hit_report_item_count(&batch.remote_hits);
                while item_count < ASYNC_ROUTE_HIT_DRAIN_BUDGET
                    && started.elapsed() < ASYNC_ROUTE_HIT_COALESCE_WINDOW
                {
                    match receiver.try_recv() {
                        Ok(more) => {
                            item_count = item_count
                                .saturating_add(route_hit_report_item_count(&more.remote_hits));
                            batch.force_membership_refresh_on_miss |=
                                more.force_membership_refresh_on_miss;
                            merge_route_hits(&mut batch.remote_hits, more.remote_hits);
                        }
                        Err(std::sync::mpsc::TryRecvError::Empty) => break,
                        Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                    }
                }
                flush_async_route_hit_reports(
                    peers.as_ref(),
                    batch.remote_hits,
                    batch.force_membership_refresh_on_miss,
                );
            })
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to spawn async route hit reporting worker: {error}"
                ))
            })?;
        Ok(Self {
            sender: Some(sender),
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub fn enqueue(
        &self,
        remote_hits: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
        force_membership_refresh_on_miss: bool,
    ) {
        if remote_hits.is_empty() {
            return;
        }
        let Some(sender) = self.sender.as_ref() else {
            return;
        };
        let item_count = route_hit_report_item_count(&remote_hits);
        match sender.try_send(RouteHitReportBatch {
            remote_hits,
            force_membership_refresh_on_miss,
        }) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(_)) => {
                tracing::debug!(
                    items = item_count,
                    "dropping best-effort route hit reporting after async queue filled"
                );
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {}
        }
    }

    pub fn shutdown(&mut self) {
        self.sender.take();
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for AsyncRouteHitReportHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn route_hit_report_item_count(
    remote_hits: &BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
) -> usize {
    remote_hits.values().map(BTreeSet::len).sum()
}

fn flush_async_route_hit_reports(
    peers: &dyn RouteReportTransport,
    remote_hits: BTreeMap<ClientRuntimeId, BTreeSet<ObjectKey>>,
    force_membership_refresh_on_miss: bool,
) {
    if remote_hits.is_empty() {
        return;
    }
    let wanted = remote_hits.keys().cloned().collect::<BTreeSet<_>>();
    let refresh = force_membership_refresh_on_miss.then_some("live_client_snapshot_hit_report");
    let leases = match peers.resolve_owners(&wanted, refresh) {
        Ok(leases) => leases,
        Err(error) => {
            tracing::debug!(
                error = %error,
                targets = wanted.len(),
                "failed to resolve storage-owner leases for async hit reporting"
            );
            return;
        }
    };
    for RouteHitBatch { owner, keys } in route_hit_batches(remote_hits) {
        let Some(lease) = leases.get(&owner) else {
            continue;
        };
        if let Err(error) = peers.report_hits(lease, &keys) {
            tracing::debug!(
                storage_owner = %owner,
                error = %error,
                items = keys.len(),
                "async storage-owner hit report failed"
            );
        }
    }
}

fn flush_async_replica_tracks(
    local_runtime: &ClientRuntimeId,
    peers: &dyn RouteReportTransport,
    routes: &[ObjectRoute],
) {
    let grouped = replica_route_batches(local_runtime, routes);
    if grouped.is_empty() {
        return;
    }
    let wanted = grouped
        .iter()
        .map(|batch| batch.owner.clone())
        .collect::<BTreeSet<_>>();
    let leases = match peers.resolve_owners(&wanted, Some("live_client_snapshot_replica_track")) {
        Ok(leases) => leases,
        Err(error) => {
            tracing::debug!(
                error = %error,
                targets = wanted.len(),
                "failed to resolve storage-owner leases for async replica tracking"
            );
            return;
        }
    };
    for batch in grouped {
        let Some(lease) = leases.get(&batch.owner) else {
            tracing::debug!(
                storage_owner = %batch.owner,
                items = batch.routes.len(),
                "dropping best-effort replica tracking for unavailable owner"
            );
            continue;
        };
        if let Err(error) = peers.track_routes(lease, &batch.routes) {
            tracing::debug!(
                storage_owner = %batch.owner,
                error = %error,
                items = batch.routes.len(),
                "async storage-owner route tracking failed"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, CompatibilityDescriptor, ObjectRoute, ReplicaRoute,
        ReplicaTier, RouteState, SegmentName,
    };

    fn runtime(id: &str, epoch: u64) -> ClientRuntimeId {
        ClientRuntimeId::new(id, ClientEpoch(epoch))
    }

    fn route(key: &str, replicas: Vec<ReplicaRoute>) -> ObjectRoute {
        ObjectRoute {
            key: ObjectKey::new(key),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: mooncake_store_core::RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            replicas,
            cold_backing: None,
            nof_backing: None,
            storage_policy: None,
        }
    }

    fn replica(owner: &ClientRuntimeId, segment: &str) -> ReplicaRoute {
        ReplicaRoute {
            owner: owner.clone(),
            segment_name: SegmentName::new(segment),
            allocation_id: Some(1),
            offset: Some(0),
            segment_offset: 0,
            length: 1,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }
    }

    #[test]
    fn readable_owner_hits_deduplicate_and_skip_inactive_routes() {
        let local = runtime("local", 1);
        let remote = runtime("remote", 1);
        let active = route(
            "live",
            vec![
                replica(&remote, "a"),
                replica(&remote, "b"),
                replica(&local, "c"),
            ],
        );
        let mut inactive = route("deleted", vec![replica(&remote, "d")]);
        inactive.state = RouteState::Deleting;
        let hits = group_readable_hits([&active, &inactive], &local, &BTreeSet::new(), |_| true);
        assert_eq!(hits.local, BTreeSet::from([active.key.clone()]));
        assert_eq!(hits.remote[&remote], hits.local);
    }

    #[test]
    fn hit_batches_merge_keys_and_keep_owner_order() {
        let a = runtime("a", 1);
        let b = runtime("b", 1);
        let mut first = BTreeMap::new();
        first.insert(a.clone(), BTreeSet::from([ObjectKey::new("z")]));
        let mut second = BTreeMap::new();
        second.insert(a.clone(), BTreeSet::from([ObjectKey::new("a")]));
        second.insert(b.clone(), BTreeSet::from([ObjectKey::new("b")]));
        merge_route_hits(&mut first, second);
        assert_eq!(
            route_hit_batches(first),
            vec![
                RouteHitBatch {
                    owner: a,
                    keys: vec![ObjectKey::new("a"), ObjectKey::new("z")]
                },
                RouteHitBatch {
                    owner: b,
                    keys: vec![ObjectKey::new("b")]
                },
            ]
        );
    }

    #[test]
    fn replica_batches_deduplicate_owner_and_route_key() {
        let local = runtime("local", 1);
        let remote = runtime("remote", 1);
        let routes = vec![
            route(
                "key",
                vec![
                    replica(&local, "local-segment"),
                    replica(&remote, "remote-a"),
                    replica(&remote, "remote-b"),
                ],
            ),
            route("key", vec![replica(&remote, "remote-c")]),
        ];
        let batches = replica_route_batches(&local, &routes);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].owner, remote);
        assert_eq!(batches[0].routes.len(), 1);
        assert_eq!(batches[0].routes[0].key, ObjectKey::new("key"));
    }
}
