#![allow(clippy::double_must_use, clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use mooncake_store_core::{
    AllocationRouteIdentity, AllocationRouteReference, AllocationRouteReferenceState, ClientEpoch,
    ClientLease, ClientRuntimeId, ClientStableId, CompatibilityDescriptor, ObjectKey, ObjectRoute,
    ReplicaRoute, ReplicaTier, Result, RouteVersion, SegmentName, SegmentReservation,
    SegmentTargetChunk, StoreError, CONTROL_ADDR_LABEL,
};
use mooncake_store_core::{RouteUpdate as RouteCasRequest, RouteUpdateResult as CasResult};
use parking_lot::Mutex;
use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tracing::{debug, trace, warn};

mod metrics;

use metrics::OperationTracker;
pub use metrics::{
    init_peer_rpc_metrics_sink, BatchOperationStarter, MetricEvent, OperationCompletion,
    PeerRpcMetricsSink,
};

use mooncake_store_route::RouteAuthorityService;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_CONTROL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const CONTROL_REQUEST_TIMEOUT_ENV: &str = "MC_STORE_RS_CONTROL_REQUEST_TIMEOUT_MS";
const CONTROL_PLANE_THREADS_ENV: &str = "MC_STORE_RS_CONTROL_PLANE_THREADS";
const DEFAULT_CONTROL_PLANE_SERVER_THREADS: usize = 4;
const CONTROL_PLANE_SERVER_THREADS_ENV: &str = "MC_STORE_RS_CONTROL_PLANE_SERVER_THREADS";

pub trait AllocatorService: Send + Sync {
    /// Return the number of staged slots that are still pinned.
    fn pin_for_read(&self, _slots: &[(SegmentName, u64)]) -> u64 {
        0
    }

    fn reserve_any(&self, owner: &ClientRuntimeId, length_bytes: u64)
        -> Result<SegmentReservation>;

    fn reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<SegmentReservation>;

    fn release(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> Result<()>;

    fn batch_reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Vec<Result<SegmentReservation>> {
        length_bytes
            .iter()
            .map(|length| self.reserve_any(owner, *length))
            .collect()
    }

    fn batch_reserve_any_with_pending_publication(
        &self,
        _owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Vec<Result<SegmentReservation>> {
        length_bytes
            .iter()
            .map(|_| {
                Err(StoreError::Unsupported(
                    "allocator does not support pending-publication reservations".to_string(),
                ))
            })
            .collect()
    }

    fn batch_reserve_any_for_create(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<SegmentReservation>> {
        if !protected_keys.is_empty() {
            return length_bytes
                .iter()
                .map(|_| {
                    Err(StoreError::Unsupported(
                        "allocator does not support protected create reservations".to_string(),
                    ))
                })
                .collect();
        }
        if pending_publication {
            self.batch_reserve_any_with_pending_publication(owner, length_bytes)
        } else {
            self.batch_reserve_any(owner, length_bytes)
        }
    }

    fn batch_reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Vec<Result<SegmentReservation>> {
        requests
            .iter()
            .map(|request| {
                self.reserve_specific(owner, &request.segment_name, request.length_bytes)
            })
            .collect()
    }

    fn batch_reserve_specific_with_pending_publication(
        &self,
        _owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Vec<Result<SegmentReservation>> {
        requests
            .iter()
            .map(|_| {
                Err(StoreError::Unsupported(
                    "allocator does not support pending-publication reservations".to_string(),
                ))
            })
            .collect()
    }

    fn batch_reserve_specific_for_create(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<Result<SegmentReservation>> {
        if !protected_keys.is_empty() {
            return requests
                .iter()
                .map(|_| {
                    Err(StoreError::Unsupported(
                        "allocator does not support protected create reservations".to_string(),
                    ))
                })
                .collect();
        }
        if pending_publication {
            self.batch_reserve_specific_with_pending_publication(owner, requests)
        } else {
            self.batch_reserve_specific(owner, requests)
        }
    }

    fn batch_release(&self, owner: &ClientRuntimeId, requests: &[ReleaseOp]) -> Vec<Result<()>> {
        requests
            .iter()
            .map(|request| {
                self.release(
                    owner,
                    &request.segment_name,
                    request.offset_bytes,
                    request.length_bytes,
                    request.allocation_id,
                )
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RouteTrafficReport {
    pub accepted: usize,
    pub bytes: u64,
}

impl RouteTrafficReport {
    pub fn new(accepted: usize, bytes: u64) -> Self {
        Self { accepted, bytes }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct DeletePendingEntry {
    pub route_key: ObjectKey,
    pub identity: Option<AllocationRouteIdentity>,
    pub cold_backing: Option<ColdDeleteTarget>,
    pub reclaim_grace_ms: u64,
    pub prepare_only: bool,
    pub expected_route_version: Option<mooncake_store_core::RouteVersion>,
}

/// Physical cold-backing target carried by a unified delete-pending entry.
///
/// Only Ord-friendly fields are kept so the entry stays usable in the shutdown
/// retention BTreeSet and as a ReclaimQueue identity. The route authority is
/// the source of truth for eligibility; this identifies what to delete.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ColdDeleteTarget {
    pub owner: ClientRuntimeId,
    pub cold_tier_id: String,
    pub object_locator: String,
    pub length: u64,
    pub checksum: Option<u64>,
}

pub trait EvictionService: Send + Sync {
    fn batch_report_route_hits(&self, keys: &[ObjectKey]) -> Result<RouteTrafficReport>;

    fn batch_track_routes(&self, routes: &[ObjectRoute]) -> Result<RouteTrafficReport>;

    fn batch_notify_delete_pending(&self, entries: &[DeletePendingEntry]) -> Result<usize>;
}

#[derive(Clone, Debug)]
pub struct MigrationExecutionStatus {
    pub state: pb::MigrationExecutionState,
    pub attempts: u32,
    pub last_error: String,
}

pub trait MigrationService: Send + Sync {
    fn submit_task(&self, request: &pb::SubmitMigrationTaskRequest) -> Result<String>;

    fn get_execution_status(&self, execution_id: &str) -> Result<MigrationExecutionStatus>;

    fn submit_route_migration(
        &self,
        _request: &pb::SubmitMigrationTaskRequest,
    ) -> Result<pb::RouteMigrationTask> {
        Err(StoreError::Unsupported(
            "route migration task management is not wired yet".to_string(),
        ))
    }

    fn get_route_migration(&self, _task_id: &str) -> Result<pb::RouteMigrationTask> {
        Err(StoreError::Unsupported(
            "route migration task management is not wired yet".to_string(),
        ))
    }

    fn list_route_migrations(&self) -> Result<Vec<pb::RouteMigrationTask>> {
        Err(StoreError::Unsupported(
            "route migration task management is not wired yet".to_string(),
        ))
    }

    fn cancel_route_migration(&self, _task_id: &str) -> Result<pb::RouteMigrationTask> {
        Err(StoreError::Unsupported(
            "route migration cancellation is not wired yet".to_string(),
        ))
    }

    fn list_route_migrations_page(
        &self,
        _after_id: &str,
        _limit: u32,
    ) -> Result<(Vec<pb::RouteMigrationTask>, Option<String>)> {
        Err(StoreError::Unsupported(
            "route migration pagination is not wired yet".to_string(),
        ))
    }
}

struct UnsupportedMigrationService;

impl MigrationService for UnsupportedMigrationService {
    fn submit_task(&self, _request: &pb::SubmitMigrationTaskRequest) -> Result<String> {
        Err(StoreError::Unsupported(
            "migration task submission is not wired yet".to_string(),
        ))
    }

    fn get_execution_status(&self, _execution_id: &str) -> Result<MigrationExecutionStatus> {
        Err(StoreError::Unsupported(
            "migration execution status is not wired yet".to_string(),
        ))
    }
}

#[derive(Clone, Debug)]
pub struct ReserveSpecificOp {
    pub segment_name: SegmentName,
    pub length_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct ReleaseOp {
    pub segment_name: SegmentName,
    pub offset_bytes: u64,
    pub length_bytes: u64,
    pub allocation_id: u64,
}

pub struct ControlPlaneClient {
    runtime: Option<Runtime>,
    channels: Mutex<BTreeMap<String, Channel>>,
    streams: Mutex<BTreeMap<String, Arc<ControlStreamSession>>>,
    request_timeout: Duration,
}

pub struct MigrationControlClient {
    inner: ControlPlaneClient,
}

impl MigrationControlClient {
    pub fn new() -> Result<Self> {
        Ok(Self {
            inner: ControlPlaneClient::new()?,
        })
    }

    pub fn submit_migration_task(
        &self,
        lease: &ClientLease,
        request: pb::SubmitMigrationTaskRequest,
    ) -> Result<String> {
        self.inner.submit_migration_task(lease, request)
    }

    pub fn get_migration_execution_status(
        &self,
        lease: &ClientLease,
        request: pb::GetMigrationExecutionStatusRequest,
    ) -> Result<pb::MigrationExecutionState> {
        self.inner.get_migration_execution_status(lease, request)
    }

    pub fn get_migration_execution_status_detail(
        &self,
        lease: &ClientLease,
        request: pb::GetMigrationExecutionStatusRequest,
    ) -> Result<pb::GetMigrationExecutionStatusReply> {
        self.inner
            .get_migration_execution_status_detail(lease, request)
    }

    pub fn submit_route_migration(
        &self,
        lease: &ClientLease,
        request: pb::SubmitMigrationTaskRequest,
    ) -> Result<pb::RouteMigrationTask> {
        self.inner.submit_route_migration(lease, request)
    }

    pub fn get_route_migration(
        &self,
        lease: &ClientLease,
        task_id: &str,
    ) -> Result<pb::RouteMigrationTask> {
        self.inner.get_route_migration(lease, task_id)
    }

    pub fn list_route_migrations(
        &self,
        lease: &ClientLease,
    ) -> Result<Vec<pb::RouteMigrationTask>> {
        self.inner.list_route_migrations(lease)
    }

    pub fn cancel_route_migration(
        &self,
        lease: &ClientLease,
        task_id: &str,
    ) -> Result<pb::RouteMigrationTask> {
        self.inner.cancel_route_migration(lease, task_id)
    }

    pub fn list_route_migrations_page(
        &self,
        lease: &ClientLease,
        after_id: &str,
        limit: u32,
    ) -> Result<(Vec<pb::RouteMigrationTask>, Option<String>)> {
        self.inner
            .list_route_migrations_page(lease, after_id, limit)
    }

    pub fn get_route(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        self.inner.get_route(lease, namespace, authority, key)
    }

    pub fn trigger_cold_tier_offload(&self, lease: &ClientLease, max_tasks: u64) -> Result<u64> {
        self.inner.trigger_cold_tier_offload(lease, max_tasks)
    }

    pub fn manual_cold_tier_gc(
        &self,
        lease: &ClientLease,
        device_id: &str,
        max_backings: u64,
    ) -> Result<u64> {
        self.inner
            .manual_cold_tier_gc(lease, device_id, max_backings)
    }

    pub fn manual_cold_tier_free(
        &self,
        lease: &ClientLease,
        device_id: &str,
        max_victims: u64,
    ) -> Result<pb::ManualColdTierFreeReply> {
        self.inner
            .manual_cold_tier_free(lease, device_id, max_victims)
    }

    pub fn probe_cold_tier_device(
        &self,
        lease: &ClientLease,
        device_id: &str,
    ) -> Result<pb::ProbeColdTierDeviceReply> {
        self.inner.probe_cold_tier_device(lease, device_id)
    }
}

struct ControlStreamSession {
    sender: mpsc::Sender<pb::ControlStreamRequest>,
    pending: Arc<Mutex<BTreeMap<u64, oneshot::Sender<Result<pb::ControlStreamReply>>>>>,
    next_request_id: AtomicU64,
    closed: AtomicBool,
}

pub fn control_address_label() -> &'static str {
    CONTROL_ADDR_LABEL
}

mod client;
mod codec;
mod cold_tier;
mod cold_tier_codec;
mod cold_tier_server;
mod server;

pub use cold_tier::{
    ColdReadResponse, ColdReadResult, ColdReadTarget, ColdReclaimResult, ColdTierControlService,
    ColdTierFreeResult, ColdTierProbeResult, ManagedNofRouteAction,
    UnsupportedColdTierControlService,
};
pub use server::ControlPlaneHandle;

#[cfg(test)]
use self::client::fail_stream_session;
#[cfg(test)]
use self::codec::{
    control_address, decode_error, ensure_batch_len, normalize_control_uri, pb_cas_result,
    pb_compatibility, pb_error, pb_object_route, pb_replica_route, pb_replica_tier, pb_route_state,
    pb_runtime_id, pb_segment_reservation, status_to_store_error, store_error_from_pb,
    try_cas_result, try_compatibility, try_object_route, try_replica_route, try_replica_tier,
    try_route_state, try_runtime_id, try_segment_reservation,
};
#[cfg(test)]
use self::cold_tier_codec::{pb_cold_backing_route, try_cold_backing_route};
#[cfg(test)]
use self::server::{
    control_plane_server_threads_from_env, handle_control_stream_request, GrpcControlPlaneService,
};

#[cfg(test)]
mod tests;

pub mod pb {
    tonic::include_proto!("mooncake.store.control");
}
