use super::remote::{DeletePendingEntry, RemoteAccess};
use super::state_core::{current_time_ms, SharedLiveClientCache, StorageOwnerState};
use crate::memory::LocalMemoryConfig;
use crate::observability::{registry, OperationTracker};
use mooncake_store_core::{
    ClientLease, ClientRuntimeId, Result, StoreError, ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY,
};
use mooncake_store_lifecycle::{
    filter_live_client_leases, MembershipSyncHandle, NodeRegistry, SharedSuspectRuntimeCache,
};
use mooncake_store_route::quota::TenantQuota;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) struct MembershipServices {
    pub(super) nodes: NodeRegistry,
    pub(super) quota: Arc<TenantQuota>,
    pub(super) cold_tier: Option<std::sync::Weak<StorageOwnerState>>,
}

pub(super) fn spawn_membership_sync(
    runtime: &ClientRuntimeId,
    services: MembershipServices,
    live_client_cache: SharedLiveClientCache,
    interval: Duration,
    namespace: String,
    suspect_runtime_cache: SharedSuspectRuntimeCache,
) -> Result<MembershipSyncHandle> {
    MembershipSyncHandle::spawn(runtime, interval, move |consecutive_failures| {
        let mut any_failed = false;
        match refresh_live_client_cache(
            &services.nodes,
            &live_client_cache,
            "live_client_snapshot_refresh",
        ) {
            Ok(leases) => {
                let readable = suspect_runtime_cache.readable_runtimes(&leases);
                mooncake_store_route::update_readable_filter(&namespace, Some(readable));
            }
            Err(error) => {
                any_failed = true;
                tracing::warn!(
                    error = %error,
                    consecutive_failures,
                    "background live-client refresh failed"
                );
            }
        }
        if let Err(error) = refresh_due_tenant_quota_policy_cache(&services.quota) {
            any_failed = true;
            tracing::warn!(
                error = %error,
                "background tenant policy cache refresh failed"
            );
        }
        // Cold-tier device refresh is best-effort and excluded
        // from the main membership backoff. Skip it entirely
        // when this runtime has no local backend.
        if let Some(owner) = services
            .cold_tier
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
        {
            if let Err(error) = owner
                .cold_tier_devices
                .refresh_device_cache("cold_tier_device_snapshot_refresh")
            {
                tracing::warn!(
                    error = %error,
                    "background cold tier device cache refresh failed"
                );
            }
        }
        any_failed
    })
}

pub(super) struct AsyncEvictionHandle {
    shutdown: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl AsyncEvictionHandle {
    pub(super) fn disabled() -> Self {
        Self {
            shutdown: None,
            thread: None,
        }
    }

    pub(super) fn spawn(
        runtime: &ClientRuntimeId,
        lease: &ClientLease,
        local_memory: &LocalMemoryConfig,
        storage_owner: Arc<StorageOwnerState>,
    ) -> Result<Self> {
        if local_memory.eviction_poll_interval.is_zero()
            || !local_memory.has_storage()
            || lease
                .endpoints
                .labels
                .get("storage")
                .map(|value| value != "true")
                .unwrap_or(true)
        {
            return Ok(Self::disabled());
        }
        let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
        let stable_id = runtime.stable_id.0.clone();
        let interval = local_memory.eviction_poll_interval;
        let high_percent = local_memory.eviction_high_watermark_percent;
        let low_percent = local_memory.eviction_low_watermark_percent;
        let thread = std::thread::Builder::new()
            .name(format!("mooncake-async-evict-{stable_id}"))
            .spawn(move || {
                while shutdown_rx.recv_timeout(interval).is_err() {
                    if let Err(error) =
                        storage_owner.evict_until_low_watermark(high_percent, low_percent)
                    {
                        tracing::warn!(error = %error, "background storage-owner eviction failed");
                    }
                }
            })
            .map_err(|error| {
                StoreError::Transport(format!("failed to spawn async eviction worker: {error}"))
            })?;
        Ok(Self {
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub(super) fn shutdown(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for AsyncEvictionHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

const ASYNC_DELETE_PENDING_QUEUE_CAPACITY: usize = 1024;
const ASYNC_DELETE_PENDING_DRAIN_BUDGET: usize = 4096;
const ASYNC_DELETE_PENDING_RECV_TIMEOUT: Duration = Duration::from_millis(100);
const ASYNC_DELETE_PENDING_COALESCE_WINDOW: Duration = Duration::from_millis(2);

pub(super) struct AsyncDeletePendingHandle {
    sender: Option<std::sync::mpsc::SyncSender<Vec<DeletePendingEntry>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl AsyncDeletePendingHandle {
    pub(super) fn disabled() -> Self {
        Self {
            sender: None,
            thread: None,
        }
    }

    pub(super) fn spawn(
        runtime: &ClientRuntimeId,
        nodes: NodeRegistry,
        remote: RemoteAccess,
        live_client_cache: SharedLiveClientCache,
    ) -> Result<Self> {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<Vec<DeletePendingEntry>>(
            ASYNC_DELETE_PENDING_QUEUE_CAPACITY,
        );
        let local_runtime = runtime.clone();
        let stable_id = runtime.stable_id.0.clone();
        let thread = std::thread::Builder::new()
            .name(format!("mooncake-delete-pending-{stable_id}"))
            .spawn(move || loop {
                let mut entries = match receiver.recv_timeout(ASYNC_DELETE_PENDING_RECV_TIMEOUT) {
                    Ok(entries) => entries,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                };
                let started = Instant::now();
                while entries.len() < ASYNC_DELETE_PENDING_DRAIN_BUDGET
                    && started.elapsed() < ASYNC_DELETE_PENDING_COALESCE_WINDOW
                {
                    match receiver.try_recv() {
                        Ok(mut more) => entries.append(&mut more),
                        Err(std::sync::mpsc::TryRecvError::Empty) => break,
                        Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                    }
                }
                flush_async_delete_pending(
                    &local_runtime,
                    &nodes,
                    &remote,
                    &live_client_cache,
                    &entries,
                );
            })
            .map_err(|error| {
                StoreError::Transport(format!(
                    "failed to spawn async delete pending worker: {error}"
                ))
            })?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    pub(super) fn enqueue(&self, entries: &[DeletePendingEntry]) {
        if entries.is_empty() {
            return;
        }
        let Some(sender) = self.sender.as_ref() else {
            return;
        };
        match sender.try_send(entries.to_vec()) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(entries)) => {
                tracing::debug!(
                    items = entries.len(),
                    "dropping best-effort delete pending notification after async queue filled"
                );
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {}
        }
    }

    pub(super) fn shutdown(&mut self) {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for AsyncDeletePendingHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub(super) fn flush_async_delete_pending(
    local_runtime: &ClientRuntimeId,
    nodes: &NodeRegistry,
    remote: &RemoteAccess,
    live_client_cache: &SharedLiveClientCache,
    entries: &[DeletePendingEntry],
) {
    let mut grouped = BTreeMap::<ClientRuntimeId, BTreeSet<DeletePendingEntry>>::new();
    for entry in entries {
        let owner = match (&entry.identity, &entry.cold_backing) {
            (Some(identity), _) => identity.owner.clone(),
            (None, Some(cold)) => cold.owner.clone(),
            (None, None) => continue,
        };
        if owner != *local_runtime {
            grouped.entry(owner).or_default().insert(entry.clone());
        }
    }
    if grouped.is_empty() {
        return;
    }
    let wanted = grouped.keys().cloned().collect::<BTreeSet<_>>();
    let leases = match resolve_report_owners(
        nodes,
        live_client_cache,
        &wanted,
        Some("live_client_snapshot_replica_track"),
    ) {
        Ok(leases) => leases,
        Err(error) => {
            tracing::debug!(
                error = %error,
                targets = wanted.len(),
                "failed to resolve storage-owner leases for async delete notification"
            );
            return;
        }
    };
    for (owner, entries) in grouped {
        let Some(lease) = leases.get(&owner) else {
            tracing::debug!(
                storage_owner = %owner,
                items = entries.len(),
                "dropping best-effort delete notification for unavailable owner"
            );
            continue;
        };
        if !lease
            .compatibility
            .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY)
        {
            continue;
        }
        let entries = entries.into_iter().collect::<Vec<_>>();
        if let Err(error) = remote.batch_notify_delete_pending(lease, &entries) {
            tracing::debug!(
                storage_owner = %owner,
                error = %error,
                items = entries.len(),
                "async storage-owner delete notification failed"
            );
        }
    }
}

pub(super) fn resolve_report_owners(
    nodes: &NodeRegistry,
    live_client_cache: &SharedLiveClientCache,
    wanted: &BTreeSet<ClientRuntimeId>,
    refresh: Option<&'static str>,
) -> Result<BTreeMap<ClientRuntimeId, ClientLease>> {
    let mut leases = live_client_cache
        .lock()
        .snapshot()
        .unwrap_or_default()
        .into_iter()
        .filter(|lease| wanted.contains(&lease.runtime))
        .map(|lease| (lease.runtime.clone(), lease))
        .collect::<BTreeMap<_, _>>();
    if let Some(operation) =
        refresh.filter(|_| wanted.iter().any(|runtime| !leases.contains_key(runtime)))
    {
        leases = refresh_live_client_cache(nodes, live_client_cache, operation)?
            .into_iter()
            .filter(|lease| wanted.contains(&lease.runtime))
            .map(|lease| (lease.runtime.clone(), lease))
            .collect();
    }
    Ok(leases)
}

pub(crate) fn refresh_live_client_cache(
    nodes: &NodeRegistry,
    live_client_cache: &SharedLiveClientCache,
    operation: &'static str,
) -> Result<Vec<ClientLease>> {
    let tracker = OperationTracker::new(operation);
    let started = Instant::now();
    let result = nodes.list_live_clients();
    tracker.finish(&result, 0);
    registry::record_membership_refresh(
        if result.is_ok() { "ok" } else { "error" },
        started.elapsed(),
    );
    if let Ok(leases) = &result {
        let live_leases = filter_live_client_leases(leases);
        registry::record_runtime_leases(&live_leases);
        live_client_cache.lock().store(live_leases.clone());
        return Ok(live_leases);
    }
    result
}

fn refresh_due_tenant_quota_policy_cache(quota: &TenantQuota) -> Result<()> {
    let now = current_time_ms();
    let tenants = quota.due_policy_refreshes(now);
    if tenants.is_empty() {
        return Ok(());
    }
    let tracker = OperationTracker::new("tenant_policy_cache_refresh");
    let result = quota.refresh_policies(&tenants, now);
    tracker.finish(&result, 0);
    result.map(|_| ())
}
