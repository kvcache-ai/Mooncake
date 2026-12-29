use super::codec::*;
use super::cold_tier_server::{
    handle_ack_cold_read_complete, handle_batch_read_from_cold, handle_batch_reclaim_cold_backings,
    handle_manage_nof_backing, handle_manual_cold_tier_free, handle_manual_cold_tier_gc,
    handle_probe_cold_tier_device, handle_read_from_cold, handle_transfer_nof_owner_snapshot,
    handle_trigger_cold_tier_offload,
};
use super::pb::control_plane_service_server::ControlPlaneService as _;
use super::*;
use crate::metrics::{record, MetricEvent};
use mooncake_store_route::RouteOwnerPage;
use mooncake_store_route::{
    serve_route_control_request, RouteControlRequest, RouteControlResponse,
    DEFAULT_ROUTE_OWNER_PAGE_SIZE,
};
use prost::Message;
use std::time::{Duration, Instant};
use tonic::transport::server::TcpIncoming;

async fn handle_pin_for_read(
    allocator: Arc<dyn AllocatorService>,
    request: Request<pb::PinForReadRequest>,
) -> std::result::Result<Response<pb::PinForReadReply>, Status> {
    let request = request.into_inner();
    if request.segment_names.len() != request.segment_offsets.len() {
        return Err(Status::invalid_argument(
            "pin_for_read requires equal segment_names and segment_offsets lengths",
        ));
    }
    let pinned = super::cold_tier_server::run_blocking_control("pin_for_read", move || {
        let slots = super::cold_tier_server::cold_read_slots_from_pb(
            request.segment_names,
            request.segment_offsets,
        );
        allocator.pin_for_read(&slots)
    })
    .await?;
    Ok(Response::new(pb::PinForReadReply { pinned }))
}

const LOG_TARGET: &str = "mooncake_store_client::control_plane::server";

const MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES: usize = 1024 * 1024;

fn pb_route_owner_page(page: RouteOwnerPage) -> Result<pb::ListRoutesByReplicaOwnerReply> {
    let RouteOwnerPage {
        routes: page_routes,
        next_cursor: page_next_cursor,
        snapshot_epoch,
    } = page;
    let mut routes: Vec<pb::ObjectRoute> = Vec::with_capacity(page_routes.len());
    let mut encoded_len: usize = 0;
    let mut next_cursor = page_next_cursor;
    let snapshot_epoch_field_len = optional_u64_field_len(snapshot_epoch);
    for route in page_routes {
        let route = pb_object_route(&route);
        let route_len = route.encoded_len();
        let route_field_len = 1 + prost_varint_len(route_len) + route_len;
        if encoded_len
            .saturating_add(route_field_len)
            .saturating_add(snapshot_epoch_field_len)
            > MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
        {
            if routes.is_empty() {
                return Err(StoreError::InvalidState(format!(
                    "route {} exceeds the {} byte owner-list page limit",
                    route.key, MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
                )));
            }
            next_cursor = routes.last().map(|last| last.key.clone());
            while encoded_len
                .saturating_add(snapshot_epoch_field_len)
                .saturating_add(optional_string_field_len(next_cursor.as_deref()))
                > MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
            {
                let Some(last) = routes.pop() else {
                    return Err(StoreError::InvalidState(format!(
                        "route {} exceeds the {} byte owner-list page limit",
                        route.key, MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
                    )));
                };
                let last_len = last.encoded_len();
                encoded_len = encoded_len.saturating_sub(1 + prost_varint_len(last_len) + last_len);
                next_cursor = routes.last().map(|last| last.key.clone());
                if routes.is_empty() {
                    return Err(StoreError::InvalidState(format!(
                        "route owner cursor exceeds the {} byte page limit",
                        MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
                    )));
                }
            }
            return Ok(pb::ListRoutesByReplicaOwnerReply {
                routes,
                next_cursor,
                error: None,
                snapshot_epoch,
            });
        }
        encoded_len = encoded_len.saturating_add(route_field_len);
        routes.push(route);
    }
    while encoded_len
        .saturating_add(snapshot_epoch_field_len)
        .saturating_add(optional_string_field_len(next_cursor.as_deref()))
        > MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
    {
        let Some(route) = routes.pop() else {
            return Err(StoreError::InvalidState(format!(
                "route owner cursor exceeds the {} byte page limit",
                MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
            )));
        };
        let route_len = route.encoded_len();
        encoded_len = encoded_len.saturating_sub(1 + prost_varint_len(route_len) + route_len);
        next_cursor = routes.last().map(|route| route.key.clone());
        if routes.is_empty() {
            return Err(StoreError::InvalidState(format!(
                "route owner cursor exceeds the {} byte page limit",
                MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
            )));
        }
    }
    Ok(pb::ListRoutesByReplicaOwnerReply {
        routes,
        next_cursor,
        error: None,
        snapshot_epoch,
    })
}

fn optional_string_field_len(value: Option<&str>) -> usize {
    value.map_or(0, |value| 1 + prost_varint_len(value.len()) + value.len())
}

fn optional_u64_field_len(value: Option<u64>) -> usize {
    value.map_or(0, |mut value| {
        let mut len = 1usize;
        while value >= 0x80 {
            value >>= 7;
            len = len.saturating_add(1);
        }
        1 + len
    })
}

fn prost_varint_len(mut value: usize) -> usize {
    let mut len: usize = 1;
    while value >= 0x80 {
        value >>= 7;
        len = len.saturating_add(1);
    }
    len
}

const SLOW_CONTROL_REQUEST_LOG_THRESHOLD: Duration = Duration::from_millis(1000);
const MAX_ALLOCATION_REFERENCE_QUERY_BATCH: usize = 64;

pub struct ControlPlaneHandle {
    address: String,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl ControlPlaneHandle {
    pub fn detached() -> Self {
        Self {
            address: String::new(),
            shutdown: None,
            thread: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn spawn(
        bind_host: &str,
        authority: Arc<dyn RouteAuthorityService>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
    ) -> Result<Self> {
        Self::spawn_with_migration(
            bind_host,
            Some(authority),
            allocator,
            eviction,
            Arc::new(UnsupportedMigrationService),
            Arc::new(UnsupportedColdTierControlService),
        )
    }

    pub fn spawn_with_migration(
        bind_host: &str,
        authority: Option<Arc<dyn RouteAuthorityService>>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        migration: Arc<dyn MigrationService>,
        cold_tier: Arc<dyn ColdTierControlService>,
    ) -> Result<Self> {
        Self::spawn_with_migration_mode(
            bind_host, authority, allocator, eviction, migration, cold_tier, false,
        )
    }

    #[cfg(test)]
    pub(crate) fn spawn_legacy_contains(
        bind_host: &str,
        authority: Arc<dyn RouteAuthorityService>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
    ) -> Result<Self> {
        Self::spawn_with_migration_mode(
            bind_host,
            Some(authority),
            allocator,
            eviction,
            Arc::new(UnsupportedMigrationService),
            Arc::new(UnsupportedColdTierControlService),
            true,
        )
    }

    fn spawn_with_migration_mode(
        bind_host: &str,
        authority: Option<Arc<dyn RouteAuthorityService>>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        migration: Arc<dyn MigrationService>,
        cold_tier: Arc<dyn ColdTierControlService>,
        legacy_contains: bool,
    ) -> Result<Self> {
        let listener = std::net::TcpListener::bind((bind_host, 0)).map_err(|error| {
            StoreError::Transport(format!("control plane bind on {bind_host} failed: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(|error| {
            StoreError::Transport(format!("control plane listener setup failed: {error}"))
        })?;
        let address = listener
            .local_addr()
            .map_err(|error| {
                StoreError::Transport(format!("control plane local addr failed: {error}"))
            })?
            .to_string();
        let server_threads = control_plane_server_threads_from_env();
        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(server_threads)
            .thread_name("mooncake-control-server")
            .enable_all()
            .build()
            .map_err(|error| {
                StoreError::Transport(format!("control plane server runtime init failed: {error}"))
            })?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let services = ControlPlaneServices {
            authority,
            allocator,
            eviction,
            migration,
            cold_tier,
            legacy_contains,
        };
        let thread = thread::Builder::new()
            .name(format!("store-control-{address}"))
            .spawn(move || run_server(runtime, listener, shutdown_rx, services))
            .map_err(|error| {
                StoreError::Transport(format!("control plane spawn failed: {error}"))
            })?;
        Ok(Self {
            address,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub fn address(&self) -> &str {
        &self.address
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

pub(super) fn control_plane_server_threads_from_env() -> usize {
    let Some(raw) = std::env::var(CONTROL_PLANE_SERVER_THREADS_ENV).ok() else {
        return DEFAULT_CONTROL_PLANE_SERVER_THREADS;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return DEFAULT_CONTROL_PLANE_SERVER_THREADS;
    }
    match trimmed.parse::<usize>() {
        Ok(threads) if threads > 0 => threads,
        _ => {
            warn!(
                target: LOG_TARGET,
                env = CONTROL_PLANE_SERVER_THREADS_ENV,
                value = trimmed,
                default = DEFAULT_CONTROL_PLANE_SERVER_THREADS,
                "invalid control-plane server runtime thread count; falling back to default"
            );
            DEFAULT_CONTROL_PLANE_SERVER_THREADS
        }
    }
}

struct ControlPlaneServices {
    authority: Option<Arc<dyn RouteAuthorityService>>,
    allocator: Arc<dyn AllocatorService>,
    eviction: Arc<dyn EvictionService>,
    migration: Arc<dyn MigrationService>,
    cold_tier: Arc<dyn ColdTierControlService>,
    legacy_contains: bool,
}

#[derive(Default)]
struct ControlPlaneServerStats {
    active_streams: AtomicUsize,
    inflight_requests: AtomicUsize,
}

struct ActiveControlStream {
    stats: Arc<ControlPlaneServerStats>,
}

impl Drop for ActiveControlStream {
    fn drop(&mut self) {
        self.stats.active_streams.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for ControlPlaneHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run_server(
    runtime: Runtime,
    listener: std::net::TcpListener,
    shutdown: oneshot::Receiver<()>,
    services: ControlPlaneServices,
) {
    let service = GrpcControlPlaneService::new_with_migration(
        services.authority,
        services.allocator,
        services.eviction,
        services.migration,
        services.cold_tier,
    )
    .with_legacy_contains(services.legacy_contains);
    let result = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::from_std(listener).map_err(|error| {
            StoreError::Transport(format!("control plane listener conversion failed: {error}"))
        })?;
        let incoming = control_plane_incoming(listener)?;
        let server = Server::builder()
            .add_service(pb::control_plane_service_server::ControlPlaneServiceServer::new(service))
            .serve_with_incoming(incoming);
        tokio::select! {
            result = server => result.map_err(|error| {
                StoreError::Transport(format!("control plane gRPC server failed: {error}"))
            }),
            _ = shutdown => Ok(()),
        }
    });
    if let Err(error) = result {
        warn!(target: LOG_TARGET, error = %error, "control plane server terminated with error");
    }
}

pub(super) fn control_plane_incoming(listener: tokio::net::TcpListener) -> Result<TcpIncoming> {
    // serve_with_incoming does not apply Server::tcp_nodelay to caller-owned
    // sockets. Configure every accepted connection in the incoming stream.
    TcpIncoming::from_listener(listener, true, None).map_err(|error| {
        StoreError::Transport(format!(
            "control plane incoming stream setup failed: {error}"
        ))
    })
}

pub(super) struct GrpcControlPlaneService {
    authority: Option<Arc<dyn RouteAuthorityService>>,
    allocator: Arc<dyn AllocatorService>,
    eviction: Arc<dyn EvictionService>,
    migration: Arc<dyn MigrationService>,
    cold_tier: Arc<dyn ColdTierControlService>,
    legacy_contains: bool,
    stats: Arc<ControlPlaneServerStats>,
}

impl GrpcControlPlaneService {
    fn serve_route_request(&self, request: RouteControlRequest) -> Result<RouteControlResponse> {
        let authority = self.authority.as_deref().ok_or_else(|| {
            StoreError::Unsupported("MetadataOnly does not serve embedded route RPCs".into())
        })?;
        serve_route_control_request(authority, request)
    }

    pub(super) fn new(
        authority: Option<Arc<dyn RouteAuthorityService>>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
    ) -> Self {
        Self::new_with_migration(
            authority,
            allocator,
            eviction,
            Arc::new(UnsupportedMigrationService),
            Arc::new(UnsupportedColdTierControlService),
        )
    }

    pub(super) fn new_with_migration(
        authority: Option<Arc<dyn RouteAuthorityService>>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        migration: Arc<dyn MigrationService>,
        cold_tier: Arc<dyn ColdTierControlService>,
    ) -> Self {
        Self {
            authority,
            allocator,
            eviction,
            migration,
            cold_tier,
            legacy_contains: false,
            stats: Arc::new(ControlPlaneServerStats::default()),
        }
    }

    fn with_legacy_contains(mut self, legacy_contains: bool) -> Self {
        self.legacy_contains = legacy_contains;
        self
    }
}

#[tonic::async_trait]
impl pb::control_plane_service_server::ControlPlaneService for GrpcControlPlaneService {
    type ControlStreamStream = ReceiverStream<std::result::Result<pb::ControlStreamReply, Status>>;

    async fn submit_migration_task(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::SubmitMigrationTaskReply>, Status> {
        let request = request.into_inner();
        let reply = match validate_submit_migration_task_request(&request) {
            Ok(()) => match self.migration.submit_task(&request) {
                Ok(execution_id) => pb::SubmitMigrationTaskReply {
                    execution_id,
                    error: None,
                },
                Err(error) => pb::SubmitMigrationTaskReply {
                    execution_id: String::new(),
                    error: Some(pb_error(error)),
                },
            },
            Err(error) => pb::SubmitMigrationTaskReply {
                execution_id: String::new(),
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn get_migration_execution_status(
        &self,
        request: Request<pb::GetMigrationExecutionStatusRequest>,
    ) -> std::result::Result<Response<pb::GetMigrationExecutionStatusReply>, Status> {
        let request = request.into_inner();
        let execution_id = request.execution_id.clone();
        let reply = match validate_get_migration_execution_status_request(&request) {
            Ok(()) => match self.migration.get_execution_status(&execution_id) {
                Ok(status) => pb::GetMigrationExecutionStatusReply {
                    execution_id,
                    state: status.state as i32,
                    attempts: status.attempts,
                    last_error: status.last_error,
                    error: None,
                },
                Err(error) => pb::GetMigrationExecutionStatusReply {
                    execution_id,
                    state: pb::MigrationExecutionState::Unspecified as i32,
                    attempts: 0,
                    last_error: String::new(),
                    error: Some(pb_error(error)),
                },
            },
            Err(error) => pb::GetMigrationExecutionStatusReply {
                execution_id,
                state: pb::MigrationExecutionState::Unspecified as i32,
                attempts: 0,
                last_error: String::new(),
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn submit_route_migration(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        let request = request.into_inner();
        let reply = match validate_submit_route_migration_request(&request) {
            Ok(()) => self.migration.submit_route_migration(&request),
            Err(error) => Err(error),
        };
        Ok(Response::new(match reply {
            Ok(task) => task,
            Err(error) => pb::RouteMigrationTask {
                error: Some(pb_error(error)),
                ..Default::default()
            },
        }))
    }

    async fn get_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        let request = request.into_inner();
        let reply = if request.task_id.trim().is_empty() {
            Err(StoreError::InvalidState(
                "get_route_migration task_id must not be empty".to_string(),
            ))
        } else {
            self.migration.get_route_migration(&request.task_id)
        };
        Ok(Response::new(match reply {
            Ok(task) => task,
            Err(error) => pb::RouteMigrationTask {
                task_id: request.task_id,
                error: Some(pb_error(error)),
                ..Default::default()
            },
        }))
    }

    async fn cancel_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        let request = request.into_inner();
        let reply = if request.task_id.trim().is_empty() {
            Err(StoreError::InvalidState(
                "cancel_route_migration task_id must not be empty".into(),
            ))
        } else {
            self.migration.cancel_route_migration(&request.task_id)
        };
        Ok(Response::new(match reply {
            Ok(task) => task,
            Err(error) => pb::RouteMigrationTask {
                task_id: request.task_id,
                error: Some(pb_error(error)),
                ..Default::default()
            },
        }))
    }

    async fn list_route_migrations(
        &self,
        request: Request<pb::ListRouteMigrationsRequest>,
    ) -> std::result::Result<Response<pb::ListRouteMigrationsReply>, Status> {
        let request = request.into_inner();
        if (!request.after_id.is_empty() && request.limit == 0)
            || (request.limit != 0 && !(1..=256).contains(&request.limit))
        {
            return Ok(Response::new(pb::ListRouteMigrationsReply {
                tasks: Vec::new(),
                error: Some(pb_error(StoreError::InvalidState(
                    "route migration page limit must be between 1 and 256".into(),
                ))),
                next_cursor: String::new(),
            }));
        }
        if !request.after_id.is_empty() || request.limit != 0 {
            return Ok(Response::new(
                match self
                    .migration
                    .list_route_migrations_page(&request.after_id, request.limit)
                {
                    Ok((tasks, next_cursor)) => pb::ListRouteMigrationsReply {
                        tasks,
                        error: None,
                        next_cursor: next_cursor.unwrap_or_default(),
                    },
                    Err(error) => pb::ListRouteMigrationsReply {
                        tasks: Vec::new(),
                        error: Some(pb_error(error)),
                        next_cursor: String::new(),
                    },
                },
            ));
        }
        Ok(Response::new(
            match self.migration.list_route_migrations() {
                Ok(tasks) => pb::ListRouteMigrationsReply {
                    tasks,
                    error: None,
                    next_cursor: String::new(),
                },
                Err(error) => pb::ListRouteMigrationsReply {
                    tasks: Vec::new(),
                    error: Some(pb_error(error)),
                    next_cursor: String::new(),
                },
            },
        ))
    }

    async fn trigger_cold_tier_offload(
        &self,
        request: Request<pb::TriggerColdTierOffloadRequest>,
    ) -> std::result::Result<Response<pb::TriggerColdTierOffloadReply>, Status> {
        handle_trigger_cold_tier_offload(self.cold_tier.clone(), request).await
    }

    async fn manual_cold_tier_gc(
        &self,
        request: Request<pb::ManualColdTierGcRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierGcReply>, Status> {
        handle_manual_cold_tier_gc(self.cold_tier.clone(), request).await
    }

    async fn manual_cold_tier_free(
        &self,
        request: Request<pb::ManualColdTierFreeRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierFreeReply>, Status> {
        handle_manual_cold_tier_free(self.cold_tier.clone(), request).await
    }

    async fn probe_cold_tier_device(
        &self,
        request: Request<pb::ProbeColdTierDeviceRequest>,
    ) -> std::result::Result<Response<pb::ProbeColdTierDeviceReply>, Status> {
        handle_probe_cold_tier_device(self.cold_tier.clone(), request).await
    }

    async fn read_from_cold(
        &self,
        request: Request<pb::ReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::ReadFromColdReply>, Status> {
        handle_read_from_cold(self.cold_tier.clone(), request).await
    }

    async fn batch_read_from_cold(
        &self,
        request: Request<pb::BatchReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::BatchReadFromColdReply>, Status> {
        handle_batch_read_from_cold(self.cold_tier.clone(), request).await
    }

    async fn ack_cold_read_complete(
        &self,
        request: Request<pb::AckColdReadCompleteRequest>,
    ) -> std::result::Result<Response<pb::AckColdReadCompleteReply>, Status> {
        handle_ack_cold_read_complete(self.cold_tier.clone(), request).await
    }

    async fn batch_reclaim_cold_backings(
        &self,
        request: Request<pb::BatchReclaimColdBackingsRequest>,
    ) -> std::result::Result<Response<pb::BatchReclaimColdBackingsReply>, Status> {
        handle_batch_reclaim_cold_backings(self.cold_tier.clone(), request).await
    }

    async fn transfer_nof_owner_snapshot(
        &self,
        request: Request<pb::TransferNofOwnerSnapshotRequest>,
    ) -> std::result::Result<Response<pb::TransferNofOwnerSnapshotReply>, Status> {
        handle_transfer_nof_owner_snapshot(self.cold_tier.clone(), request).await
    }

    async fn manage_nof_backing(
        &self,
        request: Request<pb::ManageNofBackingRequest>,
    ) -> std::result::Result<Response<pb::ManageNofBackingReply>, Status> {
        handle_manage_nof_backing(self.cold_tier.clone(), request).await
    }

    async fn pin_for_read(
        &self,
        request: Request<pb::PinForReadRequest>,
    ) -> std::result::Result<Response<pb::PinForReadReply>, Status> {
        handle_pin_for_read(self.allocator.clone(), request).await
    }

    async fn get_route(
        &self,
        request: Request<pb::GetRouteRequest>,
    ) -> std::result::Result<Response<pb::GetRouteReply>, Status> {
        let request = request.into_inner();
        let route_request = RouteControlRequest::BatchGet {
            namespace: request.namespace,
            authority: ClientStableId::new(request.authority),
            keys: vec![ObjectKey::new(request.key)],
        };
        let reply = match self.serve_route_request(route_request) {
            Ok(RouteControlResponse::BatchGet(mut records)) => match records.pop() {
                Some(Ok(record)) => pb::GetRouteReply {
                    route: record.route.as_ref().map(pb_object_route),
                    error: None,
                    delete_version: record.delete_version.map(|version| version.0),
                },
                Some(Err(error)) => pb::GetRouteReply {
                    route: None,
                    error: Some(pb_error(error)),
                    delete_version: None,
                },
                None => pb::GetRouteReply {
                    route: None,
                    error: Some(pb_error(StoreError::Transport(
                        "control plane get_route reply is missing batch item".to_string(),
                    ))),
                    delete_version: None,
                },
            },
            Ok(_) => pb::GetRouteReply {
                route: None,
                error: Some(pb_error(StoreError::Transport(
                    "control plane get_route returned non-get route response".to_string(),
                ))),
                delete_version: None,
            },
            Err(error) => pb::GetRouteReply {
                route: None,
                error: Some(pb_error(error)),
                delete_version: None,
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_get_routes(
        &self,
        request: Request<pb::BatchGetRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchGetRoutesReply>, Status> {
        let request = request.into_inner();
        let keys = request
            .keys
            .into_iter()
            .map(ObjectKey::new)
            .collect::<Vec<_>>();
        let item_count = keys.len();
        let route_request = RouteControlRequest::BatchGet {
            namespace: request.namespace,
            authority: ClientStableId::new(request.authority),
            keys,
        };
        let replies = match self.serve_route_request(route_request) {
            Ok(RouteControlResponse::BatchGet(records)) => records
                .into_iter()
                .map(|result| match result {
                    Ok(record) => pb::GetRouteReply {
                        route: record.route.as_ref().map(pb_object_route),
                        error: None,
                        delete_version: record.delete_version.map(|version| version.0),
                    },
                    Err(error) => pb::GetRouteReply {
                        route: None,
                        error: Some(pb_error(error)),
                        delete_version: None,
                    },
                })
                .collect(),
            Ok(_) => {
                let detail = pb_error(StoreError::Transport(
                    "control plane batch_get_routes returned non-get route response".to_string(),
                ));
                (0..item_count)
                    .map(|_| pb::GetRouteReply {
                        route: None,
                        error: Some(detail.clone()),
                        delete_version: None,
                    })
                    .collect()
            }
            Err(error) => {
                let detail = pb_error(error);
                (0..item_count)
                    .map(|_| pb::GetRouteReply {
                        route: None,
                        error: Some(detail.clone()),
                        delete_version: None,
                    })
                    .collect()
            }
        };
        Ok(Response::new(pb::BatchGetRoutesReply { replies }))
    }

    async fn batch_contains_routes(
        &self,
        request: Request<pb::BatchContainsRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchContainsRoutesReply>, Status> {
        let request = request.into_inner();
        let include_presence = request.include_presence && !self.legacy_contains;
        let keys = request
            .keys
            .into_iter()
            .map(ObjectKey::new)
            .collect::<Vec<_>>();
        let item_count = keys.len();
        let route_request = RouteControlRequest::BatchContains {
            namespace: request.namespace,
            authority: ClientStableId::new(request.authority),
            keys,
            include_presence,
        };
        let replies = match self.serve_route_request(route_request) {
            Ok(RouteControlResponse::BatchContains(results)) => results
                .into_iter()
                .map(|result| match result {
                    Ok(exists) => pb::ContainsRouteReply {
                        exists,
                        error: None,
                        presence: None,
                    },
                    Err(error) => pb::ContainsRouteReply {
                        exists: false,
                        error: Some(pb_error(error)),
                        presence: None,
                    },
                })
                .collect(),
            Ok(RouteControlResponse::BatchGetPresence(results)) => results
                .into_iter()
                .map(|result| match result {
                    Ok(presence) => {
                        let exists = presence.live_version.is_some_and(|live| {
                            presence.delete_version.is_none_or(|delete| live > delete)
                        });
                        pb::ContainsRouteReply {
                            exists,
                            error: None,
                            presence: Some(pb::RoutePresenceSummary {
                                live_version: presence.live_version.map(|version| version.0),
                                delete_version: presence.delete_version.map(|version| version.0),
                            }),
                        }
                    }
                    Err(error) => pb::ContainsRouteReply {
                        exists: false,
                        error: Some(pb_error(error)),
                        presence: None,
                    },
                })
                .collect(),
            Ok(_) => {
                let detail = pb_error(StoreError::Transport(
                    "control plane batch_contains_routes returned non-contains route response"
                        .to_string(),
                ));
                (0..item_count)
                    .map(|_| pb::ContainsRouteReply {
                        exists: false,
                        error: Some(detail.clone()),
                        presence: None,
                    })
                    .collect()
            }
            Err(error) => {
                let detail = pb_error(error);
                (0..item_count)
                    .map(|_| pb::ContainsRouteReply {
                        exists: false,
                        error: Some(detail.clone()),
                        presence: None,
                    })
                    .collect()
            }
        };
        Ok(Response::new(pb::BatchContainsRoutesReply { replies }))
    }

    async fn compare_and_swap_route(
        &self,
        request: Request<pb::CompareAndSwapRouteRequest>,
    ) -> std::result::Result<Response<pb::CompareAndSwapRouteReply>, Status> {
        let request = request.into_inner();
        let next = request.next.as_ref().map(try_object_route_ref).transpose();
        let started = Instant::now();
        let result = next.and_then(|next| {
            let route_request = RouteControlRequest::BatchCompareAndSwap {
                namespace: request.namespace,
                authority: ClientStableId::new(request.authority),
                requests: vec![RouteCasRequest {
                    key: ObjectKey::new(request.key),
                    expected: request.expected_version.map(RouteVersion),
                    next,
                }],
            };
            match self.serve_route_request(route_request)? {
                RouteControlResponse::BatchCompareAndSwap(mut results) => {
                    results.pop().ok_or_else(|| {
                        StoreError::Transport(
                            "control plane compare_and_swap_route reply is missing batch item"
                                .to_string(),
                        )
                    })?
                }
                _ => Err(StoreError::Transport(
                    "control plane compare_and_swap_route returned non-cas route response"
                        .to_string(),
                )),
            }
        });
        record(MetricEvent::ReplicationPublish(
            route_cas_result_label(&result),
            started.elapsed(),
        ));
        let reply = match result {
            Ok(result) => pb::CompareAndSwapRouteReply {
                result: Some(pb_cas_result(&result)),
                error: None,
            },
            Err(error) => pb::CompareAndSwapRouteReply {
                result: None,
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn list_routes_by_replica_owner(
        &self,
        request: Request<pb::ListRoutesByReplicaOwnerRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        let request = request.into_inner();
        let owner = request
            .owner
            .as_ref()
            .map(try_runtime_id)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let owner = owner.ok_or_else(|| {
            Status::invalid_argument(
                "control plane list_routes_by_replica_owner request is missing owner",
            )
        })?;
        let route_request = RouteControlRequest::ListByReplicaOwner {
            namespace: request.namespace,
            authority: ClientStableId::new(request.authority),
            owner,
            cursor: request.cursor,
            snapshot_epoch: request.snapshot_epoch,
            limit: if request.limit == 0 {
                DEFAULT_ROUTE_OWNER_PAGE_SIZE
            } else {
                usize::try_from(request.limit)
                    .unwrap_or(DEFAULT_ROUTE_OWNER_PAGE_SIZE)
                    .clamp(1, DEFAULT_ROUTE_OWNER_PAGE_SIZE)
            },
        };
        let reply = match self.serve_route_request(route_request) {
            Ok(RouteControlResponse::ListByReplicaOwner(page)) => match pb_route_owner_page(page) {
                Ok(reply) => reply,
                Err(error) => pb::ListRoutesByReplicaOwnerReply {
                    routes: Vec::new(),
                    error: Some(pb_error(error)),
                    next_cursor: None,
                    snapshot_epoch: None,
                },
            },
            Ok(_) => pb::ListRoutesByReplicaOwnerReply {
                routes: Vec::new(),
                error: Some(pb_error(StoreError::Transport(
                    "control plane list_routes_by_replica_owner returned non-list route response"
                        .to_string(),
                ))),
                next_cursor: None,
                snapshot_epoch: None,
            },
            Err(error) => pb::ListRoutesByReplicaOwnerReply {
                routes: Vec::new(),
                error: Some(pb_error(error)),
                next_cursor: None,
                snapshot_epoch: None,
            },
        };
        Ok(Response::new(reply))
    }

    async fn list_routes_by_cold_backing(
        &self,
        request: Request<pb::ListRoutesByColdBackingRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        let request = request.into_inner();
        let authority = self.authority.as_deref().ok_or_else(|| {
            Status::failed_precondition("MetadataOnly does not serve embedded route RPCs")
        })?;
        let limit = if request.limit == 0 {
            DEFAULT_ROUTE_OWNER_PAGE_SIZE
        } else {
            usize::try_from(request.limit)
                .unwrap_or(DEFAULT_ROUTE_OWNER_PAGE_SIZE)
                .clamp(1, DEFAULT_ROUTE_OWNER_PAGE_SIZE)
        };
        let page = authority
            .list_routes_by_cold_backing_page(
                &request.namespace,
                &ClientStableId::new(request.authority),
                &request.cold_tier_id,
                request.cursor.as_deref(),
                limit,
            )
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        Ok(Response::new(
            pb_route_owner_page(page).map_err(|error| Status::internal(error.to_string()))?,
        ))
    }

    async fn get_allocation_route_references(
        &self,
        request: Request<pb::GetAllocationRouteReferencesRequest>,
    ) -> std::result::Result<Response<pb::GetAllocationRouteReferencesReply>, Status> {
        let request = request.into_inner();
        if request.identities.len() > MAX_ALLOCATION_REFERENCE_QUERY_BATCH {
            return Err(Status::invalid_argument(format!(
                "allocation reference query exceeds the {} item batch limit",
                MAX_ALLOCATION_REFERENCE_QUERY_BATCH
            )));
        }
        let identities = request
            .identities
            .into_iter()
            .map(try_allocation_route_identity)
            .collect::<Result<Vec<_>>>()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let route_request = RouteControlRequest::GetAllocationReferences {
            namespace: request.namespace,
            authority: ClientStableId::new(request.authority),
            identities,
            include_route_key: request.include_route_key,
        };
        let reply = match self.serve_route_request(route_request) {
            Ok(RouteControlResponse::AllocationReferences(references)) => {
                pb::GetAllocationRouteReferencesReply {
                    references: references
                        .into_iter()
                        .map(pb_allocation_reference_state)
                        .collect(),
                    error: None,
                }
            }
            Ok(RouteControlResponse::AllocationReferenceKeys(references)) => {
                pb::GetAllocationRouteReferencesReply {
                    references: references
                        .into_iter()
                        .map(pb_allocation_reference)
                        .collect(),
                    error: None,
                }
            }
            Ok(_) => pb::GetAllocationRouteReferencesReply {
                references: Vec::new(),
                error: Some(pb_error(StoreError::Transport(
                    "control plane returned a non-allocation-reference response".to_string(),
                ))),
            },
            Err(error) => pb::GetAllocationRouteReferencesReply {
                references: Vec::new(),
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_report_route_hits(
        &self,
        request: Request<pb::BatchReportRouteHitsRequest>,
    ) -> std::result::Result<Response<pb::BatchReportRouteHitsReply>, Status> {
        let request = request.into_inner();
        let keys = request
            .keys
            .into_iter()
            .map(ObjectKey::new)
            .collect::<Vec<_>>();
        let reply = match self.eviction.batch_report_route_hits(&keys) {
            Ok(report) => {
                record(MetricEvent::RequestBytes(
                    "storage_owner_report_route_hits",
                    "read",
                    report.bytes,
                ));
                record(MetricEvent::TransportOperation("read", "ok"));
                record(MetricEvent::TransportBytes("read", report.bytes));
                record(MetricEvent::ChecksumValidations(report.accepted as u64));
                pb::BatchReportRouteHitsReply {
                    accepted: report.accepted as u64,
                    error: None,
                }
            }
            Err(error) => {
                record(MetricEvent::TransportOperation("read", "error"));
                pb::BatchReportRouteHitsReply {
                    accepted: 0,
                    error: Some(pb_error(error)),
                }
            }
        };
        Ok(Response::new(reply))
    }

    async fn batch_track_replica_routes(
        &self,
        request: Request<pb::BatchTrackReplicaRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchTrackReplicaRoutesReply>, Status> {
        let request = request.into_inner();
        let routes = request
            .routes
            .into_iter()
            .map(try_object_route)
            .collect::<Result<Vec<_>>>();
        let reply = match routes.and_then(|routes| self.eviction.batch_track_routes(&routes)) {
            Ok(report) => {
                record(MetricEvent::RequestBytes(
                    "storage_owner_track_replica_routes",
                    "write",
                    report.bytes,
                ));
                record(MetricEvent::TransportOperation("write", "ok"));
                record(MetricEvent::TransportBytes("write", report.bytes));
                pb::BatchTrackReplicaRoutesReply {
                    accepted: report.accepted as u64,
                    error: None,
                }
            }
            Err(error) => {
                record(MetricEvent::TransportOperation("write", "error"));
                pb::BatchTrackReplicaRoutesReply {
                    accepted: 0,
                    error: Some(pb_error(error)),
                }
            }
        };
        Ok(Response::new(reply))
    }

    async fn batch_notify_delete_pending(
        &self,
        request: Request<pb::BatchNotifyDeletePendingRequest>,
    ) -> std::result::Result<Response<pb::BatchNotifyDeletePendingReply>, Status> {
        let entries = request
            .into_inner()
            .entries
            .into_iter()
            .map(try_delete_pending_entry)
            .collect::<Result<Vec<_>>>();
        let reply =
            match entries.and_then(|entries| self.eviction.batch_notify_delete_pending(&entries)) {
                Ok(accepted) => pb::BatchNotifyDeletePendingReply {
                    accepted: accepted as u64,
                    error: None,
                },
                Err(error) => pb::BatchNotifyDeletePendingReply {
                    accepted: 0,
                    error: Some(pb_error(error)),
                },
            };
        Ok(Response::new(reply))
    }

    async fn batch_compare_and_swap_routes(
        &self,
        request: Request<pb::BatchCompareAndSwapRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchCompareAndSwapRoutesReply>, Status> {
        let request = request.into_inner();
        let authority = ClientStableId::new(request.authority);
        let item_count = request.entries.len();
        let entries = request
            .entries
            .into_iter()
            .map(|entry| {
                entry
                    .next
                    .as_ref()
                    .map(try_object_route_ref)
                    .transpose()
                    .map(|next| RouteCasRequest {
                        key: ObjectKey::new(entry.key),
                        expected: entry.expected_version.map(RouteVersion),
                        next,
                    })
            })
            .collect::<Result<Vec<_>>>();
        let replies = match entries {
            Ok(entries) => {
                let started = Instant::now();
                let route_request = RouteControlRequest::BatchCompareAndSwap {
                    namespace: request.namespace,
                    authority,
                    requests: entries,
                };
                let results = match self.serve_route_request(route_request) {
                    Ok(RouteControlResponse::BatchCompareAndSwap(results)) => results,
                    Ok(_) => {
                        let error = StoreError::Transport(
                            "control plane batch_compare_and_swap_routes returned non-cas route response"
                                .to_string(),
                        );
                        (0..item_count).map(|_| Err(error.clone())).collect()
                    }
                    Err(error) => (0..item_count).map(|_| Err(error.clone())).collect(),
                };
                record(MetricEvent::ReplicationPublish(
                    batch_route_cas_result_label(&results),
                    started.elapsed(),
                ));
                results
                    .into_iter()
                    .map(|result| match result {
                        Ok(result) => pb::CompareAndSwapRouteReply {
                            result: Some(pb_cas_result(&result)),
                            error: None,
                        },
                        Err(error) => pb::CompareAndSwapRouteReply {
                            result: None,
                            error: Some(pb_error(error)),
                        },
                    })
                    .collect()
            }
            Err(error) => {
                record(MetricEvent::ReplicationPublish("error", Duration::ZERO));
                let detail = pb_error(error);
                (0..item_count)
                    .map(|_| pb::CompareAndSwapRouteReply {
                        result: None,
                        error: Some(detail.clone()),
                    })
                    .collect()
            }
        };
        Ok(Response::new(pb::BatchCompareAndSwapRoutesReply {
            replies,
        }))
    }

    async fn replace_route(
        &self,
        request: Request<pb::ReplaceRouteRequest>,
    ) -> std::result::Result<Response<pb::ReplaceRouteReply>, Status> {
        let request = request.into_inner();
        let reply = match request
            .next
            .as_ref()
            .map(try_object_route_ref)
            .transpose()
            .and_then(|next| {
                let route_request = RouteControlRequest::BatchReplace {
                    namespace: request.namespace,
                    authority: ClientStableId::new(request.authority),
                    requests: vec![RouteCasRequest {
                        key: ObjectKey::new(request.key),
                        expected: None,
                        next,
                    }],
                };
                match self.serve_route_request(route_request)? {
                    RouteControlResponse::BatchReplace(mut results) => {
                        results.pop().ok_or_else(|| {
                            StoreError::Transport(
                                "control plane replace_route reply is missing batch item"
                                    .to_string(),
                            )
                        })?
                    }
                    _ => Err(StoreError::Transport(
                        "control plane replace_route returned non-replace route response"
                            .to_string(),
                    )),
                }
            }) {
            Ok(()) => pb::ReplaceRouteReply { error: None },
            Err(error) => pb::ReplaceRouteReply {
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_replace_routes(
        &self,
        request: Request<pb::BatchReplaceRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchReplaceRoutesReply>, Status> {
        let request = request.into_inner();
        let authority = ClientStableId::new(request.authority);
        let item_count = request.entries.len();
        let entries = request
            .entries
            .into_iter()
            .map(|entry| {
                entry
                    .next
                    .as_ref()
                    .map(try_object_route_ref)
                    .transpose()
                    .map(|next| RouteCasRequest {
                        key: ObjectKey::new(entry.key),
                        expected: entry.delete_version.map(RouteVersion),
                        next,
                    })
            })
            .collect::<Result<Vec<_>>>();
        let replies = match entries {
            Ok(entries) => {
                let route_request = RouteControlRequest::BatchReplace {
                    namespace: request.namespace,
                    authority,
                    requests: entries,
                };
                match self.serve_route_request(route_request) {
                    Ok(RouteControlResponse::BatchReplace(results)) => results
                        .into_iter()
                        .map(|result| match result {
                            Ok(()) => pb::ReplaceRouteReply { error: None },
                            Err(error) => pb::ReplaceRouteReply {
                                error: Some(pb_error(error)),
                            },
                        })
                        .collect(),
                    Ok(_) => {
                        let detail = pb_error(StoreError::Transport(
                            "control plane batch_replace_routes returned non-replace route response"
                                .to_string(),
                        ));
                        (0..item_count)
                            .map(|_| pb::ReplaceRouteReply {
                                error: Some(detail.clone()),
                            })
                            .collect()
                    }
                    Err(error) => {
                        let detail = pb_error(error);
                        (0..item_count)
                            .map(|_| pb::ReplaceRouteReply {
                                error: Some(detail.clone()),
                            })
                            .collect()
                    }
                }
            }
            Err(error) => {
                let detail = pb_error(error);
                (0..item_count)
                    .map(|_| pb::ReplaceRouteReply {
                        error: Some(detail.clone()),
                    })
                    .collect()
            }
        };
        Ok(Response::new(pb::BatchReplaceRoutesReply { replies }))
    }

    async fn reserve_any(
        &self,
        request: Request<pb::ReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::ReserveAnyReply>, Status> {
        let request = request.into_inner();
        let allocator = self.allocator.clone();
        let result = run_blocking_allocator("reserve_any", move || {
            request
                .owner
                .as_ref()
                .map(try_runtime_id)
                .transpose()
                .and_then(|owner| {
                    let owner = owner.ok_or_else(|| {
                        StoreError::InvalidState(
                            "control plane reserve_any request is missing owner".to_string(),
                        )
                    })?;
                    if request.pending_publication {
                        allocator
                            .batch_reserve_any_with_pending_publication(
                                &owner,
                                &[request.length_bytes],
                            )
                            .into_iter()
                            .next()
                            .expect("single reserve request should produce one allocator result")
                    } else {
                        allocator.reserve_any(&owner, request.length_bytes)
                    }
                })
        })
        .await?;
        let reply = match result {
            Ok(reservation) => pb::ReserveAnyReply {
                reservation: Some(pb_segment_reservation(&reservation)),
                error: None,
            },
            Err(error) => pb::ReserveAnyReply {
                reservation: None,
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_reserve_any(
        &self,
        request: Request<pb::BatchReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveAnyReply>, Status> {
        let request = request.into_inner();
        let owner = request
            .owner
            .as_ref()
            .map(try_runtime_id)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let owner = owner.ok_or_else(|| {
            Status::invalid_argument("control plane batch reserve_any request is missing owner")
        })?;
        let length_bytes = request.length_bytes;
        let pending_publication = request.pending_publication;
        let protected_keys = request
            .protected_keys
            .into_iter()
            .map(ObjectKey::new)
            .collect::<Vec<_>>();
        let allocator = self.allocator.clone();
        let results = run_blocking_allocator("batch reserve_any", move || {
            allocator.batch_reserve_any_for_create(
                &owner,
                &length_bytes,
                pending_publication,
                &protected_keys,
            )
        })
        .await?;
        let replies = results
            .into_iter()
            .map(|result| match result {
                Ok(reservation) => pb::ReserveAnyReply {
                    reservation: Some(pb_segment_reservation(&reservation)),
                    error: None,
                },
                Err(error) => pb::ReserveAnyReply {
                    reservation: None,
                    error: Some(pb_error(error)),
                },
            })
            .collect();
        Ok(Response::new(pb::BatchReserveAnyReply { replies }))
    }

    async fn reserve_specific(
        &self,
        request: Request<pb::ReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::ReserveSpecificReply>, Status> {
        let request = request.into_inner();
        let allocator = self.allocator.clone();
        let result = run_blocking_allocator("reserve_specific", move || {
            request
                .owner
                .as_ref()
                .map(try_runtime_id)
                .transpose()
                .and_then(|owner| {
                    let owner = owner.ok_or_else(|| {
                        StoreError::InvalidState(
                            "control plane reserve_specific request is missing owner".to_string(),
                        )
                    })?;
                    if request.pending_publication {
                        allocator
                            .batch_reserve_specific_with_pending_publication(
                                &owner,
                                &[ReserveSpecificOp {
                                    segment_name: SegmentName::new(request.segment_name),
                                    length_bytes: request.length_bytes,
                                }],
                            )
                            .into_iter()
                            .next()
                            .expect("single reserve request should produce one allocator result")
                    } else {
                        allocator.reserve_specific(
                            &owner,
                            &SegmentName::new(request.segment_name),
                            request.length_bytes,
                        )
                    }
                })
        })
        .await?;
        let reply = match result {
            Ok(reservation) => pb::ReserveSpecificReply {
                reservation: Some(pb_segment_reservation(&reservation)),
                error: None,
            },
            Err(error) => pb::ReserveSpecificReply {
                reservation: None,
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_reserve_specific(
        &self,
        request: Request<pb::BatchReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveSpecificReply>, Status> {
        let request = request.into_inner();
        let owner = request
            .owner
            .as_ref()
            .map(try_runtime_id)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let owner = owner.ok_or_else(|| {
            Status::invalid_argument(
                "control plane batch reserve_specific request is missing owner",
            )
        })?;
        let entries = request
            .entries
            .into_iter()
            .map(|entry| ReserveSpecificOp {
                segment_name: SegmentName::new(entry.segment_name),
                length_bytes: entry.length_bytes,
            })
            .collect::<Vec<_>>();
        let pending_publication = request.pending_publication;
        let protected_keys = request
            .protected_keys
            .into_iter()
            .map(ObjectKey::new)
            .collect::<Vec<_>>();
        let allocator = self.allocator.clone();
        let results = run_blocking_allocator("batch reserve_specific", move || {
            allocator.batch_reserve_specific_for_create(
                &owner,
                &entries,
                pending_publication,
                &protected_keys,
            )
        })
        .await?;
        let replies = results
            .into_iter()
            .map(|result| match result {
                Ok(reservation) => pb::ReserveSpecificReply {
                    reservation: Some(pb_segment_reservation(&reservation)),
                    error: None,
                },
                Err(error) => pb::ReserveSpecificReply {
                    reservation: None,
                    error: Some(pb_error(error)),
                },
            })
            .collect();
        Ok(Response::new(pb::BatchReserveSpecificReply { replies }))
    }

    async fn release(
        &self,
        request: Request<pb::ReleaseRequest>,
    ) -> std::result::Result<Response<pb::ReleaseReply>, Status> {
        let request = request.into_inner();
        let reply = match request
            .owner
            .as_ref()
            .map(try_runtime_id)
            .transpose()
            .and_then(|owner| {
                let owner = owner.ok_or_else(|| {
                    StoreError::InvalidState(
                        "control plane release request is missing owner".to_string(),
                    )
                })?;
                self.allocator.release(
                    &owner,
                    &SegmentName::new(request.segment_name),
                    request.offset_bytes,
                    request.length_bytes,
                    request.allocation_id,
                )
            }) {
            Ok(()) => pb::ReleaseReply { error: None },
            Err(error) => pb::ReleaseReply {
                error: Some(pb_error(error)),
            },
        };
        Ok(Response::new(reply))
    }

    async fn batch_release(
        &self,
        request: Request<pb::BatchReleaseRequest>,
    ) -> std::result::Result<Response<pb::BatchReleaseReply>, Status> {
        let request = request.into_inner();
        let owner = request
            .owner
            .as_ref()
            .map(try_runtime_id)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let owner = owner.ok_or_else(|| {
            Status::invalid_argument("control plane batch release request is missing owner")
        })?;
        let entries = request
            .entries
            .into_iter()
            .map(|entry| ReleaseOp {
                segment_name: SegmentName::new(entry.segment_name),
                offset_bytes: entry.offset_bytes,
                length_bytes: entry.length_bytes,
                allocation_id: entry.allocation_id,
            })
            .collect::<Vec<_>>();
        let replies = self
            .allocator
            .batch_release(&owner, &entries)
            .into_iter()
            .map(|result| match result {
                Ok(()) => pb::ReleaseReply { error: None },
                Err(error) => pb::ReleaseReply {
                    error: Some(pb_error(error)),
                },
            })
            .collect();
        Ok(Response::new(pb::BatchReleaseReply { replies }))
    }

    async fn control_stream(
        &self,
        request: Request<tonic::Streaming<pb::ControlStreamRequest>>,
    ) -> std::result::Result<Response<Self::ControlStreamStream>, Status> {
        let service = GrpcControlPlaneService::new(
            self.authority.clone(),
            self.allocator.clone(),
            self.eviction.clone(),
        )
        .with_legacy_contains(self.legacy_contains);
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(128);
        let stats = self.stats.clone();
        let active_streams = stats.active_streams.fetch_add(1, Ordering::Relaxed) + 1;
        trace!(target: LOG_TARGET, active_streams, "control stream opened");
        tokio::spawn(async move {
            let _active = ActiveControlStream {
                stats: stats.clone(),
            };
            loop {
                let reply = match inbound.next().await {
                    Some(Ok(request)) => {
                        let operation = control_stream_request_operation(&request);
                        let started = Instant::now();
                        let inflight = stats.inflight_requests.fetch_add(1, Ordering::Relaxed) + 1;
                        let reply = handle_control_stream_request(&service, request).await;
                        let elapsed = started.elapsed();
                        let remaining = stats
                            .inflight_requests
                            .fetch_sub(1, Ordering::Relaxed)
                            .saturating_sub(1);
                        if elapsed >= SLOW_CONTROL_REQUEST_LOG_THRESHOLD {
                            warn!(
                                target: LOG_TARGET,
                                operation,
                                elapsed_ms = elapsed.as_millis() as u64,
                                inflight_at_start = inflight,
                                inflight_after = remaining,
                                active_streams = stats.active_streams.load(Ordering::Relaxed),
                                "slow control stream request"
                            );
                        }
                        reply
                    }
                    Some(Err(status)) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                    None => break,
                };
                if tx.send(Ok(reply)).await.is_err() {
                    break;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn run_blocking_allocator<T, F>(
    operation: &'static str,
    allocate: F,
) -> std::result::Result<T, Status>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    tokio::task::spawn_blocking(allocate)
        .await
        .map_err(|error| {
            Status::internal(format!("control plane {operation} worker failed: {error}"))
        })
}

fn control_stream_request_operation(request: &pb::ControlStreamRequest) -> &'static str {
    match request.body.as_ref() {
        Some(pb::control_stream_request::Body::RouteGet(_)) => "batch_get_routes",
        Some(pb::control_stream_request::Body::RouteContains(_)) => "batch_contains_routes",
        Some(pb::control_stream_request::Body::RouteCas(_)) => "batch_compare_and_swap_routes",
        Some(pb::control_stream_request::Body::RouteListByReplicaOwner(_)) => {
            "list_routes_by_replica_owner"
        }
        Some(pb::control_stream_request::Body::EvictionReportRouteHits(_)) => {
            "batch_report_route_hits"
        }
        Some(pb::control_stream_request::Body::EvictionTrackReplicaRoutes(_)) => {
            "batch_track_replica_routes"
        }
        Some(pb::control_stream_request::Body::EvictionNotifyDeletePending(_)) => {
            "batch_notify_delete_pending"
        }
        Some(pb::control_stream_request::Body::RouteReplace(_)) => "batch_replace_routes",
        Some(pb::control_stream_request::Body::AllocatorReserveAny(_)) => "batch_reserve_any",
        Some(pb::control_stream_request::Body::AllocatorReserveSpecific(_)) => {
            "batch_reserve_specific"
        }
        Some(pb::control_stream_request::Body::AllocatorRelease(_)) => "batch_release",
        None => "missing_body",
    }
}

fn route_cas_result_label(result: &Result<CasResult>) -> &'static str {
    match result {
        Ok(cas) if cas.applied => "ok",
        Ok(_) | Err(StoreError::Conflict(_)) => "conflict",
        Err(_) => "error",
    }
}

fn batch_route_cas_result_label(results: &[Result<CasResult>]) -> &'static str {
    if results
        .iter()
        .any(|result| matches!(result, Err(error) if !matches!(error, StoreError::Conflict(_))))
    {
        return "error";
    }
    if results.iter().any(|result| {
        matches!(result, Err(StoreError::Conflict(_)))
            || result.as_ref().is_ok_and(|cas| !cas.applied)
    }) {
        return "conflict";
    }
    "ok"
}

fn validate_submit_migration_task_request(
    request: &pb::SubmitMigrationTaskRequest,
) -> mooncake_store_core::Result<()> {
    require_non_empty_control_field("submit_migration_task", "namespace", &request.namespace)?;
    require_non_empty_control_field("submit_migration_task", "authority", &request.authority)?;
    require_non_empty_control_field("submit_migration_task", "tenant", &request.tenant)?;
    require_non_empty_control_field("submit_migration_task", "key", &request.key)?;
    require_non_empty_control_field(
        "submit_migration_task",
        "source_segment",
        &request.source_segment,
    )?;
    require_non_empty_control_field(
        "submit_migration_task",
        "task_executor",
        &request.task_executor,
    )?;
    match pb::MigrationMode::try_from(request.mode) {
        Ok(pb::MigrationMode::Copy) => {
            if request.target_segments.is_empty() {
                return Err(StoreError::InvalidState(
                    "control plane submit_migration_task request is missing target_segments"
                        .to_string(),
                ));
            }
        }
        Ok(pb::MigrationMode::Move | pb::MigrationMode::DrainMove) => {
            if request.target_segments.len() != 1 {
                return Err(StoreError::InvalidState(
                    "control plane submit_migration_task move requests require exactly one target_segment"
                        .to_string(),
                ));
            }
        }
        Ok(pb::MigrationMode::Drain) => {
            return Err(StoreError::Unsupported(
                "drain tasks must use SubmitRouteMigration".into(),
            ));
        }
        Ok(pb::MigrationMode::Unspecified) => {
            return Err(StoreError::InvalidState(
                "control plane submit_migration_task request is missing mode".to_string(),
            ));
        }
        Err(_) => {
            return Err(StoreError::InvalidState(format!(
                "control plane submit_migration_task request has invalid mode value {}",
                request.mode
            )));
        }
    }
    Ok(())
}

fn validate_submit_route_migration_request(
    request: &pb::SubmitMigrationTaskRequest,
) -> mooncake_store_core::Result<()> {
    if pb::MigrationMode::try_from(request.mode) == Ok(pb::MigrationMode::Drain) {
        require_non_empty_control_field("submit_route_migration", "namespace", &request.namespace)?;
        require_non_empty_control_field("submit_route_migration", "authority", &request.authority)?;
        require_non_empty_control_field("submit_route_migration", "tenant", &request.tenant)?;
        require_non_empty_control_field("submit_route_migration", "key", &request.key)?;
        require_non_empty_control_field(
            "submit_route_migration",
            "source_segment",
            &request.source_segment,
        )?;
        if request.source_segment != mooncake_store_core::COLD_TIER_MIGRATION_SOURCE_SEGMENT {
            return Err(StoreError::InvalidState(
                "drain migration must use the cold-tier source segment".into(),
            ));
        }
        require_non_empty_control_field(
            "submit_route_migration",
            "task_executor",
            &request.task_executor,
        )?;
        if request.target_segments.len() > 1 {
            return Err(StoreError::InvalidState(
                "drain migration accepts at most one target segment".into(),
            ));
        }
        return Ok(());
    }
    validate_submit_migration_task_request(request)
}

fn validate_get_migration_execution_status_request(
    request: &pb::GetMigrationExecutionStatusRequest,
) -> mooncake_store_core::Result<()> {
    require_non_empty_control_field(
        "get_migration_execution_status",
        "namespace",
        &request.namespace,
    )?;
    require_non_empty_control_field(
        "get_migration_execution_status",
        "authority",
        &request.authority,
    )?;
    require_non_empty_control_field(
        "get_migration_execution_status",
        "execution_id",
        &request.execution_id,
    )?;
    Ok(())
}

fn require_non_empty_control_field(
    operation: &str,
    field: &str,
    value: &str,
) -> mooncake_store_core::Result<()> {
    if value.trim().is_empty() {
        return Err(StoreError::InvalidState(format!(
            "control plane {operation} request is missing {field}",
        )));
    }
    Ok(())
}

pub(super) async fn handle_control_stream_request(
    service: &GrpcControlPlaneService,
    request: pb::ControlStreamRequest,
) -> pb::ControlStreamReply {
    let request_id = request.request_id;
    let response = match request.body {
        Some(pb::control_stream_request::Body::RouteGet(batch)) => service
            .batch_get_routes(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::RouteGet),
        Some(pb::control_stream_request::Body::RouteContains(batch)) => service
            .batch_contains_routes(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::RouteContains),
        Some(pb::control_stream_request::Body::RouteCas(batch)) => service
            .batch_compare_and_swap_routes(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::RouteCas),
        Some(pb::control_stream_request::Body::RouteListByReplicaOwner(batch)) => service
            .list_routes_by_replica_owner(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::RouteListByReplicaOwner),
        Some(pb::control_stream_request::Body::EvictionReportRouteHits(batch)) => service
            .batch_report_route_hits(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::EvictionReportRouteHits),
        Some(pb::control_stream_request::Body::EvictionTrackReplicaRoutes(batch)) => service
            .batch_track_replica_routes(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::EvictionTrackReplicaRoutes),
        Some(pb::control_stream_request::Body::EvictionNotifyDeletePending(batch)) => service
            .batch_notify_delete_pending(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::EvictionNotifyDeletePending),
        Some(pb::control_stream_request::Body::RouteReplace(batch)) => service
            .batch_replace_routes(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::RouteReplace),
        Some(pb::control_stream_request::Body::AllocatorReserveAny(batch)) => service
            .batch_reserve_any(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::AllocatorReserveAny),
        Some(pb::control_stream_request::Body::AllocatorReserveSpecific(batch)) => service
            .batch_reserve_specific(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::AllocatorReserveSpecific),
        Some(pb::control_stream_request::Body::AllocatorRelease(batch)) => service
            .batch_release(Request::new(batch))
            .await
            .map(Response::into_inner)
            .map(pb::control_stream_reply::Body::AllocatorRelease),
        None => Err(Status::invalid_argument(
            "control stream request is missing body",
        )),
    };
    match response {
        Ok(body) => pb::ControlStreamReply {
            request_id,
            body: Some(body),
            error: None,
        },
        Err(status) => pb::ControlStreamReply {
            request_id,
            body: None,
            error: Some(pb_error(status_to_store_error(status))),
        },
    }
}

#[cfg(test)]
mod owner_page_tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, CompatibilityDescriptor, ObjectKey, ObjectRoute,
        ReplicaRoute, ReplicaTier, RouteState, RouteVersion, SegmentName,
    };

    fn route(index: usize, padding_len: usize) -> ObjectRoute {
        ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new(format!("route-{index:03}-{}", "x".repeat(padding_len))),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
                segment_name: SegmentName::new("segment-a"),
                allocation_id: None,
                offset: Some(0),
                segment_offset: 0,
                length: 1,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    fn route_fields_len(routes: &[ObjectRoute]) -> usize {
        routes.iter().fold(0usize, |encoded_len, route| {
            let route = pb_object_route(route);
            let route_len = route.encoded_len();
            encoded_len.saturating_add(1 + prost_varint_len(route_len) + route_len)
        })
    }

    fn page_with_padding(padding_len: usize) -> RouteOwnerPage {
        let routes = (0..DEFAULT_ROUTE_OWNER_PAGE_SIZE)
            .map(|index| route(index, padding_len))
            .collect::<Vec<_>>();
        let next_cursor = routes.last().map(|route| route.key.0.clone());
        RouteOwnerPage {
            routes,
            next_cursor,
            snapshot_epoch: Some(1),
        }
    }

    #[test]
    fn byte_trimming_rewinds_cursor_to_last_returned_route() {
        let mut low = 0usize;
        let mut high = MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES / DEFAULT_ROUTE_OWNER_PAGE_SIZE;
        while low < high {
            let middle = low.saturating_add((high - low).div_ceil(2));
            if route_fields_len(&page_with_padding(middle).routes)
                <= MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
            {
                low = middle;
            } else {
                high = middle.saturating_sub(1);
            }
        }

        let page = page_with_padding(low);
        let route_fields_len = route_fields_len(&page.routes);
        let next_cursor = page
            .next_cursor
            .as_ref()
            .expect("non-terminal source page must have a cursor");
        let cursor_field_len = 1 + prost_varint_len(next_cursor.len()) + next_cursor.len();
        assert!(route_fields_len <= MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES);
        assert!(
            route_fields_len.saturating_add(cursor_field_len) > MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
        );

        let reply = pb_route_owner_page(page).expect("byte-trimmed page should encode");
        assert!(reply.encoded_len() <= MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES);
        assert_eq!(reply.routes.len(), DEFAULT_ROUTE_OWNER_PAGE_SIZE - 1);
        assert_eq!(
            reply.next_cursor.as_deref(),
            reply.routes.last().map(|route| route.key.as_str())
        );
    }

    #[test]
    fn byte_trimming_counts_snapshot_epoch() {
        let mut low = 0usize;
        let mut high = MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES / DEFAULT_ROUTE_OWNER_PAGE_SIZE;
        while low < high {
            let middle = low.saturating_add((high - low).div_ceil(2));
            if route_fields_len(&page_with_padding(middle).routes)
                .saturating_add(optional_u64_field_len(Some(u64::MAX)))
                <= MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES
            {
                low = middle;
            } else {
                high = middle.saturating_sub(1);
            }
        }

        let mut page = page_with_padding(low);
        page.snapshot_epoch = Some(u64::MAX);
        let reply = pb_route_owner_page(page).expect("page should trim for the snapshot epoch");
        assert!(reply.encoded_len() <= MAX_ROUTE_OWNER_PAGE_RESPONSE_BYTES);
    }
}
