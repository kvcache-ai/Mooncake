//! The coordinating Store node owns task state. Executors handle individual attempts.
use std::fmt::Write;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, OnceLock,
};

use mooncake_store_core::{
    ClientRuntimeId, ClientStableId, LogicalObjectId, NamespaceScope, ObjectKey, ObjectRoute,
    Result, StoreError,
};
use mooncake_store_lifecycle::NodeRegistry;
use mooncake_store_route::RouteOperations;

use super::executor::LocalMigrationAdapter;
use crate::client::{RequestDeadline, ResolvedObject, StoreClient};
use std::{thread::sleep, time::Duration};
use tracing::{debug, info, warn};

const DEFAULT_REMOTE_COLD_RESTORE_RECHECK_DELAY: Duration = Duration::from_millis(10);
use crate::client::remote::RemoteAccess;
use crate::control_plane::{pb, MigrationExecutionStatus, MigrationService};
use crate::migration::{
    DrainDevice, DrainPhase, DrainProgress, MigrationDriver, MigrationExecutionProbe,
    MigrationQueueConfig, MigrationTaskManager, RouteMigrationMode, RouteMigrationTaskListResponse,
    RouteMigrationTaskState, RouteMigrationTaskStatusResponse, RouteMigrationTaskSubmitRequest,
};

/// A task address must survive an Admin restart and distinguish coordinator incarnations.
fn task_id(tenant: &str, owner: &ClientRuntimeId, sequence: u64) -> String {
    let mut id = String::from("route-migration-");
    for field in [tenant, owner.stable_id.0.as_str()] {
        for byte in field.bytes() {
            write!(id, "{byte:02x}").expect("writing to a string cannot fail");
        }
        id.push('-');
    }
    write!(id, "{}-{sequence}", owner.epoch.0).expect("writing to a string cannot fail");
    id
}

/// Decode only a node identity. The node address always comes from a live lease.
pub fn migration_task_owner(id: &str) -> Result<(String, ClientRuntimeId)> {
    let invalid = || StoreError::NotFound(format!("route migration task {id} was not found"));
    let mut parts = id
        .strip_prefix("route-migration-")
        .ok_or_else(invalid)?
        .split('-');
    let decode = |field: &str| -> Result<String> {
        if field.is_empty() || !field.is_ascii() || !field.len().is_multiple_of(2) {
            return Err(invalid());
        }
        let bytes = (0..field.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&field[i..i + 2], 16).map_err(|_| invalid()))
            .collect::<Result<Vec<_>>>()?;
        String::from_utf8(bytes).map_err(|_| invalid())
    };
    let tenant = decode(parts.next().ok_or_else(invalid)?)?;
    let stable = decode(parts.next().ok_or_else(invalid)?)?;
    let epoch = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(invalid)?;
    let sequence = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(invalid)?;
    let runtime = ClientRuntimeId::new(stable, mooncake_store_core::ClientEpoch(epoch));
    if sequence == 0 || task_id(&tenant, &runtime, sequence) != id {
        return Err(invalid());
    }
    Ok((tenant, runtime))
}

impl RouteMigrationTaskSubmitRequest {
    pub fn into_rpc(
        self,
        namespace: String,
        mode: RouteMigrationMode,
    ) -> pb::SubmitMigrationTaskRequest {
        pb::SubmitMigrationTaskRequest {
            namespace,
            authority: self.authority,
            tenant: self.tenant,
            key: self.key,
            domain: self.domain.unwrap_or_default(),
            object_set: self.object_set.unwrap_or_default(),
            mode: match mode {
                RouteMigrationMode::Drain => pb::MigrationMode::Drain as i32,
                RouteMigrationMode::Copy => pb::MigrationMode::Copy as i32,
                RouteMigrationMode::Move => pb::MigrationMode::Move as i32,
            },
            source_segment: self.source_segment,
            target_segments: self.target_segments,
            task_executor: self.task_executor,
            max_retries: u64::from(self.max_retries.unwrap_or_default()),
        }
    }

    fn from_rpc(request: pb::SubmitMigrationTaskRequest) -> Result<(RouteMigrationMode, Self)> {
        let mode = match pb::MigrationMode::try_from(request.mode) {
            Ok(pb::MigrationMode::Drain) => RouteMigrationMode::Drain,
            Ok(pb::MigrationMode::Copy) => RouteMigrationMode::Copy,
            Ok(pb::MigrationMode::Move) => RouteMigrationMode::Move,
            _ => return Err(StoreError::InvalidState("invalid migration mode".into())),
        };
        let retries = u32::try_from(request.max_retries)
            .map_err(|_| StoreError::InvalidState("migration retry limit exceeds u32".into()))?;
        Ok((
            mode,
            Self {
                authority: request.authority,
                tenant: request.tenant,
                key: request.key,
                domain: (!request.domain.is_empty()).then_some(request.domain),
                object_set: (!request.object_set.is_empty()).then_some(request.object_set),
                source_segment: request.source_segment,
                target_segments: request.target_segments,
                task_executor: request.task_executor,
                max_retries: (retries != 0).then_some(retries),
            },
        ))
    }
}

impl RouteMigrationTaskStatusResponse {
    pub(super) fn execution_request(&self) -> pb::SubmitMigrationTaskRequest {
        let request = RouteMigrationTaskSubmitRequest {
            authority: self.authority.clone(),
            tenant: self.tenant.clone(),
            domain: self.domain.clone(),
            object_set: self.object_set.clone(),
            key: self.key.clone(),
            source_segment: self.source_segment.clone(),
            target_segments: self.target_segments.clone(),
            task_executor: self.task_executor.clone(),
            max_retries: Some(self.max_retries),
        };
        request.into_rpc(self.namespace.clone(), self.mode)
    }
}

impl From<RouteMigrationTaskStatusResponse> for pb::RouteMigrationTask {
    fn from(status: RouteMigrationTaskStatusResponse) -> Self {
        let request = status.execution_request();
        use pb::MigrationExecutionState as Wire;
        use RouteMigrationTaskState as State;
        let state = match status.state {
            State::Pending => Wire::Pending,
            State::Dispatching => Wire::Dispatching,
            State::Running => Wire::Running,
            State::RetryWait => Wire::RetryWait,
            State::Succeeded => Wire::Succeeded,
            State::Failed => Wire::Failed,
            State::Cancelled => Wire::Cancelled,
        };
        Self {
            task_id: status.task_id,
            drain: status.drain.map(|p| pb::DrainProgress {
                phase: match p.phase {
                    DrainPhase::Preparing => "preparing",
                    DrainPhase::Scanning => "scanning",
                    DrainPhase::Migrating => "migrating",
                    DrainPhase::Reclaiming => "reclaiming",
                    DrainPhase::Verifying => "verifying",
                }
                .into(),
                scanned: p.scanned,
                migrated: p.migrated,
                reclaimed: p.reclaimed,
                in_flight: p.in_flight,
            }),
            request: Some(request),
            state: state as i32,
            attempts: status.attempts,
            execution_id: status.execution_id.unwrap_or_default(),
            next_retry_at_ms: status.next_retry_at_ms.unwrap_or_default(),
            last_error: status.last_error,
            created_at_ms: status.created_at_ms,
            updated_at_ms: status.updated_at_ms,
            error: None,
        }
    }
}

impl TryFrom<pb::RouteMigrationTask> for RouteMigrationTaskStatusResponse {
    type Error = StoreError;
    fn try_from(status: pb::RouteMigrationTask) -> Result<Self> {
        use pb::MigrationExecutionState as Wire;
        use RouteMigrationTaskState as State;
        let request = status
            .request
            .ok_or_else(|| StoreError::Transport("missing migration task details".into()))?;
        let namespace = request.namespace.clone();
        let (mode, request) = RouteMigrationTaskSubmitRequest::from_rpc(request)?;
        let state = match Wire::try_from(status.state) {
            Ok(Wire::Pending) => State::Pending,
            Ok(Wire::Dispatching) => State::Dispatching,
            Ok(Wire::Running) => State::Running,
            Ok(Wire::RetryWait) => State::RetryWait,
            Ok(Wire::Succeeded) => State::Succeeded,
            Ok(Wire::Failed) => State::Failed,
            Ok(Wire::Cancelled) => State::Cancelled,
            _ => return Err(StoreError::Transport("invalid migration task state".into())),
        };
        let drain = match (mode, status.drain) {
            (RouteMigrationMode::Drain, Some(p)) => Some(DrainProgress {
                device_id: request.key.clone(),
                phase: match p.phase.as_str() {
                    "preparing" => DrainPhase::Preparing,
                    "scanning" => DrainPhase::Scanning,
                    "migrating" => DrainPhase::Migrating,
                    "reclaiming" => DrainPhase::Reclaiming,
                    "verifying" => DrainPhase::Verifying,
                    _ => return Err(StoreError::Transport("invalid device drain phase".into())),
                },
                scanned: p.scanned,
                migrated: p.migrated,
                reclaimed: p.reclaimed,
                in_flight: p.in_flight,
            }),
            (RouteMigrationMode::Drain, None) | (_, Some(_)) => {
                return Err(StoreError::Transport(
                    "inconsistent device drain status".into(),
                ))
            }
            (_, None) => None,
        };
        Ok(Self {
            drain,
            task_id: status.task_id,
            namespace,
            mode,
            state,
            authority: request.authority,
            tenant: request.tenant,
            domain: request.domain,
            object_set: request.object_set,
            key: request.key,
            source_segment: request.source_segment,
            target_segments: request.target_segments,
            task_executor: request.task_executor,
            max_retries: request
                .max_retries
                .ok_or_else(|| StoreError::Transport("missing migration retry limit".into()))?,
            attempts: status.attempts,
            execution_id: (!status.execution_id.is_empty()).then_some(status.execution_id),
            next_retry_at_ms: (status.next_retry_at_ms != 0).then_some(status.next_retry_at_ms),
            last_error: status.last_error,
            created_at_ms: status.created_at_ms,
            updated_at_ms: status.updated_at_ms,
        })
    }
}

struct NodeDriver {
    storage: Arc<crate::client::StorageOwnerState>,
    executor: LocalMigrationAdapter,
    nodes: NodeRegistry,
    routes: RouteOperations,
    remote: RemoteAccess,
}

impl DrainDevice for NodeDriver {
    fn begin(&self, device_id: &str) -> Result<()> {
        self.storage.begin_device_drain(device_id)
    }
    fn page(
        &self,
        device_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        self.routes.drain_routes_page(device_id, cursor, limit)
    }
    fn inflight(&self, device_id: &str) -> Result<bool> {
        self.storage.device_drain_inflight(device_id)
    }
    fn reclaim(&self, device_id: &str, route: &ObjectRoute) -> Result<bool> {
        self.storage.reclaim_drain_backing(device_id, route)
    }
}

impl MigrationDriver for NodeDriver {
    fn drain_device(&self) -> Result<&dyn DrainDevice> {
        Ok(self)
    }

    fn submit(&self, request: pb::SubmitMigrationTaskRequest) -> Result<String> {
        if request.task_executor == self.executor.executor_stable_id.0 {
            return self.executor.submit_task(&request);
        }
        let id = ClientStableId::new(request.task_executor.as_str());
        let lease = self
            .nodes
            .get_live_runtime_by_stable_id(&id)?
            .ok_or_else(|| {
                StoreError::NotFound(format!("live client lease for {id} was not found"))
            })?;
        self.remote.submit_migration_task(&lease, request)
    }

    fn status(
        &self,
        _tenant: &str,
        executor: &str,
        request: pb::GetMigrationExecutionStatusRequest,
    ) -> Result<MigrationExecutionProbe> {
        let (state, attempts, last_error) = if executor == self.executor.executor_stable_id.0 {
            let status = self.executor.get_execution_status(&request.execution_id)?;
            (status.state, status.attempts, status.last_error)
        } else {
            let lease = self
                .nodes
                .get_live_runtime_by_stable_id(&ClientStableId::new(executor))?
                .ok_or_else(|| {
                    StoreError::NotFound(format!("live client lease for {executor} was not found"))
                })?;
            let reply = self
                .remote
                .get_migration_execution_status_detail(&lease, request)?;
            (
                pb::MigrationExecutionState::try_from(reply.state).map_err(|_| {
                    StoreError::Transport("invalid migration execution state".into())
                })?,
                reply.attempts,
                reply.last_error,
            )
        };
        Ok(MigrationExecutionProbe {
            state,
            attempts,
            last_error,
        })
    }

    fn lookup_route(&self, task: &RouteMigrationTaskStatusResponse) -> Result<Option<ObjectRoute>> {
        let object = LogicalObjectId::new(
            NamespaceScope::with_defaults(
                Some(&task.tenant),
                task.domain.as_deref(),
                task.object_set.as_deref(),
            ),
            task.key.clone(),
        );
        self.routes.load_route(&ObjectKey::from_logical_id(&object))
    }
}

/// Each coordinating runtime owns its tasks and starts a scheduler on first use.
pub(in crate::client) struct NodeMigrations {
    driver: Arc<NodeDriver>,
    manager: OnceLock<Result<MigrationTaskManager>>,
    tenant: String,
    namespace: String,
    next_task: AtomicU64,
}

impl NodeMigrations {
    pub(in crate::client) fn restore_on_owner(
        &self,
        client: &StoreClient,
        entry: &mut ResolvedObject,
        request_deadline: RequestDeadline,
    ) -> Result<()> {
        if crate::client::cold_tier::cold_tier_disabled() {
            return Err(StoreError::Unsupported("cold tier is disabled".to_string()));
        }
        let owner = entry.replica.owner.clone();
        let owner_lease = match client.lookup_cold_backing_owner_lease(&owner) {
            Ok(lease) => {
                if lease.runtime != owner {
                    info!(
                        runtime = %client.lease.runtime,
                        tenant = %entry.tenant,
                        key = %entry.key,
                        stale_owner = %owner,
                        live_owner = %lease.runtime,
                        "cold restore resolved stale owner to live incarnation"
                    );
                }
                lease
            }
            Err(StoreError::NotFound(_)) => {
                debug!(
                    runtime = %client.lease.runtime,
                    tenant = %entry.tenant,
                    key = %entry.key,
                    storage_owner = %owner,
                    reason = "owner_lease_unavailable",
                    "mooncake store owner cold restore aborted before submit"
                );
                return Err(StoreError::NotFound(format!(
                    "runtime {} is not available for cold restore of tenant={} key={}",
                    owner, entry.tenant, entry.key
                )));
            }
            Err(error) => return Err(error),
        };
        if !owner_lease.state.serves_reads() {
            debug!(
                runtime = %client.lease.runtime,
                tenant = %entry.tenant,
                key = %entry.key,
                storage_owner = %owner,
                owner_state = ?owner_lease.state,
                reason = "owner_not_readable",
                "mooncake store owner cold restore aborted before submit"
            );
            return Err(StoreError::InvalidState(format!(
                "runtime {} is not readable while {:?}",
                owner, owner_lease.state
            )));
        }
        let target_segment = owner_lease
            .endpoints
            .segment_name
            .as_ref()
            .ok_or_else(|| {
                debug!(
                    runtime = %client.lease.runtime,
                    tenant = %entry.tenant,
                    key = %entry.key,
                    storage_owner = %owner,
                    reason = "owner_segment_name_missing",
                    "mooncake store owner cold restore aborted before submit"
                );
                StoreError::InvalidState(format!(
                    "runtime {} is missing segment_name for cold restore of tenant={} key={}",
                    owner, entry.tenant, entry.key
                ))
            })?
            .0
            .clone();
        let scope = entry.route.namespace.clone().unwrap_or_else(|| {
            mooncake_store_core::NamespaceScope::with_defaults(Some(&entry.tenant), None, None)
        });
        info!(
            runtime = %client.lease.runtime,
            tenant = %entry.tenant,
            key = %entry.key,
            storage_owner = %owner,
            route_version = entry.route.version.0,
            route_key = %entry.route.key.0,
            logical_key = entry.route.logical_key.as_deref().unwrap_or(""),
            "submitting owner cold restore migration task"
        );
        let execution_id = self.driver.remote.submit_migration_task(
            &owner_lease,
            pb::SubmitMigrationTaskRequest {
                namespace: self.namespace.clone(),
                authority: owner_lease.runtime.stable_id.0.clone(),
                tenant: scope.tenant,
                domain: scope.domain,
                object_set: scope.object_set,
                key: entry
                    .route
                    .logical_key
                    .clone()
                    .unwrap_or_else(|| entry.key.clone()),
                mode: pb::MigrationMode::Move as i32,
                source_segment: mooncake_store_core::COLD_TIER_MIGRATION_SOURCE_SEGMENT.to_string(),
                target_segments: vec![target_segment.clone()],
                task_executor: owner_lease.runtime.stable_id.0.clone(),
                max_retries: 1,
            },
        )?;
        info!(
            runtime = %client.lease.runtime,
            tenant = %entry.tenant,
            key = %entry.key,
            storage_owner = %owner,
            execution_id = %execution_id,
            target_segment = %target_segment,
            "owner cold restore migration task submitted"
        );
        let poll_start = std::time::Instant::now();
        const MAX_POLL_ITERATIONS: usize = 100;
        for _poll_iteration in 0..MAX_POLL_ITERATIONS {
            let status = self.driver.remote.get_migration_execution_status_detail(
                &owner_lease,
                pb::GetMigrationExecutionStatusRequest {
                    namespace: self.namespace.clone(),
                    authority: owner_lease.runtime.stable_id.0.clone(),
                    execution_id: execution_id.clone(),
                },
            )?;
            debug!(
                runtime = %client.lease.runtime,
                tenant = %entry.tenant,
                key = %entry.key,
                storage_owner = %owner,
                execution_id = %execution_id,
                state = status.state,
                last_error = %status.last_error,
                poll_elapsed_ms = poll_start.elapsed().as_millis() as u64,
                "owner cold restore polled execution state"
            );
            match pb::MigrationExecutionState::try_from(status.state) {
                Ok(pb::MigrationExecutionState::Succeeded) => {
                    if client.refresh_resolved_route_after_read_failure(entry)? {
                        info!(
                            runtime = %client.lease.runtime,
                            tenant = %entry.tenant,
                            key = %entry.key,
                            storage_owner = %owner,
                            execution_id = %execution_id,
                            refreshed_owner = %entry.replica.owner,
                            refreshed_segment = %entry.replica.segment_name.0,
                            poll_elapsed_ms = poll_start.elapsed().as_millis() as u64,
                            "owner cold restore succeeded and route refreshed"
                        );
                        return Ok(());
                    }
                    warn!(
                        runtime = %client.lease.runtime,
                        tenant = %entry.tenant,
                        key = %entry.key,
                        storage_owner = %owner,
                        execution_id = %execution_id,
                        refreshed_owner = %entry.replica.owner,
                        refreshed_segment = %entry.replica.segment_name.0,
                        poll_elapsed_ms = poll_start.elapsed().as_millis() as u64,
                        "owner cold restore succeeded but route not readable after refresh"
                    );
                    return Err(StoreError::Conflict(format!(
                    "tenant={} key={} owner {} completed cold restore but route was not updated",
                    entry.tenant, entry.key, owner
                )));
                }
                Ok(pb::MigrationExecutionState::Failed)
                | Ok(pb::MigrationExecutionState::Cancelled) => {
                    let detail = if status.last_error.trim().is_empty() {
                        format!("state={}", status.state)
                    } else {
                        status.last_error
                    };
                    warn!(
                        runtime = %client.lease.runtime,
                        tenant = %entry.tenant,
                        key = %entry.key,
                        storage_owner = %owner,
                        execution_id = %execution_id,
                        detail = %detail,
                        poll_elapsed_ms = poll_start.elapsed().as_millis() as u64,
                        "owner cold restore migration failed or cancelled"
                    );
                    return Err(StoreError::Transport(format!(
                        "tenant={} key={} owner {} cold restore failed: {}",
                        entry.tenant, entry.key, owner, detail
                    )));
                }
                Ok(_) => {}
                Err(_) => {
                    return Err(StoreError::Transport(format!(
                        "tenant={} key={} owner {} cold restore returned invalid state {}",
                        entry.tenant, entry.key, owner, status.state
                    )));
                }
            }
            if request_deadline.remaining() <= DEFAULT_REMOTE_COLD_RESTORE_RECHECK_DELAY {
                break;
            }
            sleep(DEFAULT_REMOTE_COLD_RESTORE_RECHECK_DELAY);
        }
        warn!(
            runtime = %client.lease.runtime,
            tenant = %entry.tenant,
            key = %entry.key,
            storage_owner = %owner,
            execution_id,
            poll_elapsed_ms = poll_start.elapsed().as_millis() as u64,
            "owner cold restore did not complete before read deadline"
        );
        Err(StoreError::Transport(format!(
            "tenant={} key={} owner {} cold restore did not complete before read deadline",
            entry.tenant, entry.key, owner
        )))
    }

    pub(in crate::client) fn new(
        executor: LocalMigrationAdapter,
        storage: Arc<crate::client::StorageOwnerState>,
        nodes: NodeRegistry,
        routes: RouteOperations,
        remote: RemoteAccess,
        tenant: String,
        namespace: String,
    ) -> Self {
        Self {
            driver: Arc::new(NodeDriver {
                storage,
                executor,
                nodes,
                routes,
                remote,
            }),
            manager: OnceLock::new(),
            tenant,
            namespace,
            next_task: AtomicU64::new(1),
        }
    }

    fn submit(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> Result<RouteMigrationTaskStatusResponse> {
        if request.tenant != self.tenant {
            return Err(StoreError::InvalidState(
                "migration tenant does not match the coordinating node".into(),
            ));
        }
        if mode == RouteMigrationMode::Drain
            && request.authority != self.driver.routes.observer().runtime.stable_id.0
        {
            return Err(StoreError::InvalidState(
                "drain must be coordinated by the device owner".into(),
            ));
        }
        crate::migration::validate_route_migration_request(mode, &request)?;
        let manager = self
            .manager
            .get_or_init(|| {
                MigrationTaskManager::new(self.driver.clone(), MigrationQueueConfig::from_env()?)
            })
            .as_ref()
            .map_err(Clone::clone)?;
        let sequence = self.next_task.fetch_add(1, Ordering::Relaxed);
        let id = task_id(
            &self.tenant,
            &self.driver.routes.observer().runtime,
            sequence,
        );
        manager.submit(id, self.namespace.clone(), mode, request)
    }

    fn get(&self, id: &str) -> Result<RouteMigrationTaskStatusResponse> {
        match self.manager.get() {
            Some(Ok(manager)) => manager.get(id),
            Some(Err(error)) => Err(error.clone()),
            None => Err(StoreError::NotFound(format!(
                "route migration task {id} was not found"
            ))),
        }
    }

    fn list(&self) -> Result<RouteMigrationTaskListResponse> {
        match self.manager.get() {
            Some(Ok(manager)) => Ok(manager.list()),
            Some(Err(error)) => Err(error.clone()),
            None => Ok(RouteMigrationTaskListResponse {
                count: 0,
                tasks: Vec::new(),
            }),
        }
    }
}

impl MigrationService for NodeMigrations {
    fn submit_task(&self, request: &pb::SubmitMigrationTaskRequest) -> Result<String> {
        self.driver.executor.submit_task(request)
    }

    fn get_execution_status(&self, id: &str) -> Result<MigrationExecutionStatus> {
        self.driver.executor.get_execution_status(id)
    }

    fn submit_route_migration(
        &self,
        request: &pb::SubmitMigrationTaskRequest,
    ) -> Result<pb::RouteMigrationTask> {
        if request.namespace != self.namespace {
            return Err(StoreError::InvalidState(
                "migration namespace does not match the coordinating node".into(),
            ));
        }
        let (mode, spec) = RouteMigrationTaskSubmitRequest::from_rpc(request.clone())?;
        self.submit(mode, spec).map(Into::into)
    }

    fn get_route_migration(&self, id: &str) -> Result<pb::RouteMigrationTask> {
        self.get(id).map(Into::into)
    }

    fn cancel_route_migration(&self, id: &str) -> Result<pb::RouteMigrationTask> {
        let manager = self
            .manager
            .get()
            .ok_or_else(|| StoreError::NotFound(format!("unknown task {id}")))?
            .as_ref()
            .map_err(Clone::clone)?;
        manager.cancel_drain(id).map(Into::into)
    }

    fn list_route_migrations_page(
        &self,
        after_id: &str,
        limit: u32,
    ) -> Result<(Vec<pb::RouteMigrationTask>, Option<String>)> {
        let Some(manager) = self.manager.get() else {
            return Ok((Vec::new(), None));
        };
        let (tasks, cursor) = manager
            .as_ref()
            .map_err(Clone::clone)?
            .page(after_id, limit)?;
        Ok((tasks.into_iter().map(Into::into).collect(), cursor))
    }

    fn list_route_migrations(&self) -> Result<Vec<pb::RouteMigrationTask>> {
        Ok(self.list()?.tasks.into_iter().map(Into::into).collect())
    }
}

impl StoreClient {
    /// Coordinate a copy or move on this runtime without a running Admin service.
    pub fn submit_route_migration_task(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> Result<RouteMigrationTaskStatusResponse> {
        self.migrations.submit(mode, request)
    }

    /// Read a task owned by this runtime.
    pub fn get_route_migration_task(&self, id: &str) -> Result<RouteMigrationTaskStatusResponse> {
        self.migrations.get(id)
    }

    pub fn list_route_migration_tasks(&self) -> Result<RouteMigrationTaskListResponse> {
        self.migrations.list()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_address_round_trips_scoped_utf8_identities() {
        let owner = ClientRuntimeId::new("node-a/\u{4e8c}", mooncake_store_core::ClientEpoch(7));
        let id = task_id("a-b/\u{79df}\u{6237}", &owner, 13);
        assert_eq!(
            migration_task_owner(&id).unwrap(),
            ("a-b/\u{79df}\u{6237}".to_owned(), owner)
        );
        assert!(migration_task_owner("route-migration-1").is_err());
        assert!(migration_task_owner(&format!("{id}-extra")).is_err());
    }
}
