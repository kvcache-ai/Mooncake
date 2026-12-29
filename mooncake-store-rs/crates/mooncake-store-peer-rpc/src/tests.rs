use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;

use super::server::control_plane_incoming;
use super::{
    control_address, control_plane_server_threads_from_env, decode_error, ensure_batch_len,
    fail_stream_session, handle_control_stream_request, normalize_control_uri, pb_cas_result,
    pb_cold_backing_route, pb_compatibility, pb_error, pb_object_route, pb_replica_route,
    pb_replica_tier, pb_route_state, pb_runtime_id, pb_segment_reservation, status_to_store_error,
    store_error_from_pb, try_cas_result, try_cold_backing_route, try_compatibility,
    try_object_route, try_replica_route, try_replica_tier, try_route_state, try_runtime_id,
    try_segment_reservation, AllocatorService, ControlPlaneClient, ControlPlaneHandle,
    ControlStreamSession, EvictionService, GrpcControlPlaneService, ReleaseOp, ReserveSpecificOp,
    RouteAuthorityService, RouteTrafficReport, CONTROL_PLANE_SERVER_THREADS_ENV,
    CONTROL_PLANE_THREADS_ENV,
};
use crate::pb;
use crate::pb::control_plane_service_server::ControlPlaneService as _;
use crate::{init_peer_rpc_metrics_sink, MetricEvent, PeerRpcMetricsSink};
use mooncake_store_core::{
    AllocationRouteIdentity, ClientEndpointSet, ClientEpoch, ClientLease, ClientLifecycleState,
    ClientRuntimeId, ClientStableId, ColdBackingReplica, ColdBackingRoute, ColdBackingState,
    CompatibilityDescriptor, NamespaceScope, ObjectKey, ObjectRoute, ReplicaRoute, ReplicaTier,
    RouteState, RouteVersion, SegmentName, SegmentReservation, StoreError,
};
use mooncake_store_core::{RouteUpdate as RouteCasRequest, RouteUpdateResult as CasResult};
use mooncake_store_route::RouteOwnerPageQuery;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[test]
fn control_plane_incoming_disables_nagle_on_each_accepted_socket() {
    use tokio_stream::StreamExt;

    RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime should start")
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("listener should bind");
                let address = listener.local_addr().expect("listener should have address");
                let mut incoming =
                    control_plane_incoming(listener).expect("incoming stream should start");
                for _ in 0..3 {
                    let _peer = tokio::net::TcpStream::connect(address)
                        .await
                        .expect("peer should connect");
                    let accepted = incoming
                        .next()
                        .await
                        .expect("incoming stream should stay open")
                        .expect("connection should be accepted");
                    assert!(accepted
                        .nodelay()
                        .expect("socket option should be readable"));
                }
            })
            .await
            .expect("socket acceptance should finish");
        });
}

#[derive(Default)]
struct TestAuthority {
    routes: Mutex<BTreeMap<String, ObjectRoute>>,
    delete_versions: Mutex<BTreeMap<String, RouteVersion>>,
    route_epoch: AtomicU64,
    batch_reads: AtomicUsize,
    presence_gate: Option<Arc<PresenceGate>>,
    batch_gate: Option<Arc<BatchGate>>,
}

#[derive(Default)]
struct BatchGate {
    state: Mutex<(usize, usize, bool)>,
    changed: parking_lot::Condvar,
}

impl BatchGate {
    fn enter(&self) {
        let mut state = self.state.lock();
        state.0 += 1;
        state.1 = state.1.max(state.0);
        while !state.2 {
            if self
                .changed
                .wait_for(&mut state, Duration::from_secs(2))
                .timed_out()
            {
                state.2 = true;
                self.changed.notify_all();
            }
        }
        state.0 -= 1;
    }
}

#[derive(Default)]
struct PresenceGate {
    state: Mutex<(usize, bool, bool)>,
    changed: parking_lot::Condvar,
}

impl PresenceGate {
    fn enter(&self) {
        let mut state = self.state.lock();
        state.0 += 1;
        if state.0 == 2 && !state.1 {
            state.2 = true;
            state.1 = true;
            self.changed.notify_all();
        }
        while !state.1 {
            if self
                .changed
                .wait_for(&mut state, Duration::from_secs(2))
                .timed_out()
            {
                state.1 = true;
                self.changed.notify_all();
            }
        }
    }
}

impl TestAuthority {
    fn insert(&self, route: ObjectRoute) {
        self.routes.lock().insert(route.key.0.clone(), route);
        self.route_epoch.fetch_add(1, Ordering::SeqCst);
    }
}

impl mooncake_store_route::RouteAuthorityService for TestAuthority {
    fn get_route(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<Option<ObjectRoute>> {
        Ok(self.routes.lock().get(&key.0).cloned())
    }

    fn get_route_record(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> mooncake_store_core::Result<mooncake_store_route::RouteAuthorityRecord> {
        Ok(mooncake_store_route::RouteAuthorityRecord {
            route: self.get_route(namespace, authority, key)?,
            delete_version: self.delete_versions.lock().get(&key.0).copied(),
        })
    }

    fn batch_get_route_records(
        &self,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<mooncake_store_core::Result<mooncake_store_route::RouteAuthorityRecord>> {
        self.batch_reads.fetch_add(1, Ordering::SeqCst);
        keys.iter()
            .map(|key| self.get_route_record(namespace, authority, key))
            .collect()
    }

    fn batch_get_route_presence(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Vec<mooncake_store_core::Result<mooncake_store_route::RouteAuthorityPresence>> {
        if let Some(gate) = &self.presence_gate {
            gate.enter();
        }
        if let Some(gate) = &self.batch_gate {
            gate.enter();
        }
        keys.iter()
            .map(|key| {
                Ok(mooncake_store_route::RouteAuthorityPresence {
                    live_version: self.routes.lock().get(&key.0).map(|route| route.version),
                    delete_version: self.delete_versions.lock().get(&key.0).copied(),
                })
            })
            .collect()
    }

    fn list_routes_by_replica_owner(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        owner: &ClientRuntimeId,
    ) -> mooncake_store_core::Result<Vec<ObjectRoute>> {
        Ok(self
            .routes
            .lock()
            .values()
            .filter(|route| route.replicas.iter().any(|replica| &replica.owner == owner))
            .cloned()
            .collect())
    }

    fn list_routes_by_replica_owner_page(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        owner: &ClientRuntimeId,
        cursor: Option<&str>,
        snapshot_epoch: Option<u64>,
        limit: usize,
    ) -> mooncake_store_core::Result<mooncake_store_route::RouteOwnerPage> {
        let route_table = self.routes.lock();
        let current_epoch = self.route_epoch.load(Ordering::SeqCst);
        if let Some(snapshot_epoch) = snapshot_epoch.filter(|epoch| *epoch != current_epoch) {
            return Err(StoreError::StaleEpoch(format!(
                "test authority snapshot changed: expected epoch {snapshot_epoch}, current epoch {current_epoch}"
            )));
        }
        let limit = limit.max(1);
        let start = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let mut routes = Vec::with_capacity(limit);
        for route in route_table
            .range::<str, _>((start, Bound::Unbounded))
            .filter(|(_, route)| route.replicas.iter().any(|replica| &replica.owner == owner))
            .map(|(_, route)| route.clone())
        {
            if routes.len() == limit {
                return Ok(mooncake_store_route::RouteOwnerPage {
                    next_cursor: routes.last().map(|route: &ObjectRoute| route.key.0.clone()),
                    routes,
                    snapshot_epoch: Some(current_epoch),
                });
            }
            routes.push(route);
        }
        Ok(mooncake_store_route::RouteOwnerPage {
            routes,
            next_cursor: None,
            snapshot_epoch: Some(current_epoch),
        })
    }

    fn compare_and_swap_route(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        key: &ObjectKey,
        expected: Option<RouteVersion>,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<CasResult> {
        let mut routes = self.routes.lock();
        let current = routes.get(&key.0).cloned();
        let current_version = current.as_ref().map(|route| route.version);
        let applied = current_version == expected;
        if applied {
            match next {
                Some(route) => {
                    routes.insert(key.0.clone(), route.clone());
                }
                None => {
                    routes.remove(&key.0);
                }
            }
            self.route_epoch.fetch_add(1, Ordering::SeqCst);
        }
        Ok(CasResult {
            applied,
            current,
            delete_version: None,
            version_floor: None,
        })
    }

    fn replace_route(
        &self,
        _namespace: &str,
        _authority: &ClientStableId,
        key: &ObjectKey,
        next: Option<&ObjectRoute>,
    ) -> mooncake_store_core::Result<()> {
        let mut routes = self.routes.lock();
        match next {
            Some(route) => {
                routes.insert(key.0.clone(), route.clone());
            }
            None => {
                routes.remove(&key.0);
            }
        }
        self.route_epoch.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Default)]
struct TestAllocator {
    next_offset: Mutex<u64>,
    released: Mutex<Vec<ReleaseOp>>,
    pending_publication_reserves: AtomicUsize,
    protected_create_reserves: Mutex<Vec<(String, bool, Vec<ObjectKey>)>>,
}

impl AllocatorService for TestAllocator {
    fn reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        let mut next_offset = self.next_offset.lock();
        let offset_bytes = *next_offset;
        *next_offset += length_bytes.max(1);
        Ok(SegmentReservation {
            owner: owner.clone(),
            segment_name: SegmentName::new("auto-segment"),
            offset_bytes,
            length_bytes,
            allocation_id: offset_bytes.saturating_add(1),
        })
    }

    fn reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        Ok(SegmentReservation {
            owner: owner.clone(),
            segment_name: segment_name.clone(),
            offset_bytes: 4_096,
            length_bytes,
            allocation_id: 4_097,
        })
    }

    fn release(
        &self,
        _owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> mooncake_store_core::Result<()> {
        self.released.lock().push(ReleaseOp {
            segment_name: segment_name.clone(),
            offset_bytes,
            length_bytes,
            allocation_id,
        });
        Ok(())
    }
    fn batch_reserve_any_with_pending_publication(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Vec<mooncake_store_core::Result<SegmentReservation>> {
        self.pending_publication_reserves
            .fetch_add(length_bytes.len(), Ordering::Relaxed);
        self.batch_reserve_any(owner, length_bytes)
    }

    fn batch_reserve_specific_with_pending_publication(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Vec<mooncake_store_core::Result<SegmentReservation>> {
        self.pending_publication_reserves
            .fetch_add(requests.len(), Ordering::Relaxed);
        self.batch_reserve_specific(owner, requests)
    }

    fn batch_reserve_any_for_create(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<mooncake_store_core::Result<SegmentReservation>> {
        self.protected_create_reserves.lock().push((
            "any".to_string(),
            pending_publication,
            protected_keys.to_vec(),
        ));
        if pending_publication {
            self.batch_reserve_any_with_pending_publication(owner, length_bytes)
        } else {
            self.batch_reserve_any(owner, length_bytes)
        }
    }

    fn batch_reserve_specific_for_create(
        &self,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Vec<mooncake_store_core::Result<SegmentReservation>> {
        self.protected_create_reserves.lock().push((
            "specific".to_string(),
            pending_publication,
            protected_keys.to_vec(),
        ));
        if pending_publication {
            self.batch_reserve_specific_with_pending_publication(owner, requests)
        } else {
            self.batch_reserve_specific(owner, requests)
        }
    }
}

#[derive(Default)]
struct TestEviction {
    reported: Mutex<Vec<ObjectKey>>,
    delete_pending: Mutex<Vec<super::DeletePendingEntry>>,
}

impl EvictionService for TestEviction {
    fn batch_report_route_hits(
        &self,
        keys: &[ObjectKey],
    ) -> mooncake_store_core::Result<RouteTrafficReport> {
        self.reported.lock().extend_from_slice(keys);
        Ok(RouteTrafficReport::new(keys.len(), keys.len() as u64 * 16))
    }

    fn batch_track_routes(
        &self,
        routes: &[ObjectRoute],
    ) -> mooncake_store_core::Result<RouteTrafficReport> {
        self.reported
            .lock()
            .extend(routes.iter().map(|route| route.key.clone()));
        let bytes = routes
            .iter()
            .flat_map(|route| route.replicas.iter())
            .map(|replica| replica.length)
            .sum();
        Ok(RouteTrafficReport::new(routes.len(), bytes))
    }

    fn batch_notify_delete_pending(
        &self,
        entries: &[super::DeletePendingEntry],
    ) -> mooncake_store_core::Result<usize> {
        self.delete_pending.lock().extend_from_slice(entries);
        Ok(entries.len())
    }
}

enum CasFault {
    DisableStream,
    DropStreamReply(Option<Box<dyn FnOnce() + Send>>),
    DropUnaryReply,
    TruncateUnaryReply,
    DropAllReplies,
}

struct ClosingStreamService {
    inner: GrpcControlPlaneService,
    fault: Mutex<CasFault>,
}

#[tonic::async_trait]
impl pb::control_plane_service_server::ControlPlaneService for ClosingStreamService {
    type ControlStreamStream = ReceiverStream<std::result::Result<pb::ControlStreamReply, Status>>;

    async fn get_route(
        &self,
        request: Request<pb::GetRouteRequest>,
    ) -> std::result::Result<Response<pb::GetRouteReply>, Status> {
        self.inner.get_route(request).await
    }

    async fn batch_get_routes(
        &self,
        request: Request<pb::BatchGetRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchGetRoutesReply>, Status> {
        let reply = self.inner.batch_get_routes(request).await?;
        if matches!(*self.fault.lock(), CasFault::DropAllReplies) {
            return Err(Status::unavailable("lost confirmation reply"));
        }
        Ok(reply)
    }

    async fn batch_contains_routes(
        &self,
        request: Request<pb::BatchContainsRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchContainsRoutesReply>, Status> {
        self.inner.batch_contains_routes(request).await
    }

    async fn compare_and_swap_route(
        &self,
        request: Request<pb::CompareAndSwapRouteRequest>,
    ) -> std::result::Result<Response<pb::CompareAndSwapRouteReply>, Status> {
        self.inner.compare_and_swap_route(request).await
    }

    async fn list_routes_by_cold_backing(
        &self,
        request: Request<pb::ListRoutesByColdBackingRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_cold_backing(request).await
    }

    async fn list_routes_by_replica_owner(
        &self,
        request: Request<pb::ListRoutesByReplicaOwnerRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_replica_owner(request).await
    }

    async fn get_allocation_route_references(
        &self,
        request: Request<pb::GetAllocationRouteReferencesRequest>,
    ) -> std::result::Result<Response<pb::GetAllocationRouteReferencesReply>, Status> {
        self.inner.get_allocation_route_references(request).await
    }

    async fn batch_compare_and_swap_routes(
        &self,
        request: Request<pb::BatchCompareAndSwapRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchCompareAndSwapRoutesReply>, Status> {
        let mut reply = self.inner.batch_compare_and_swap_routes(request).await?;
        match *self.fault.lock() {
            CasFault::DropUnaryReply => return Err(Status::unavailable("lost unary CAS reply")),
            CasFault::TruncateUnaryReply => {
                reply.get_mut().replies.pop();
            }
            _ => {}
        }
        Ok(reply)
    }

    async fn replace_route(
        &self,
        request: Request<pb::ReplaceRouteRequest>,
    ) -> std::result::Result<Response<pb::ReplaceRouteReply>, Status> {
        self.inner.replace_route(request).await
    }

    async fn batch_replace_routes(
        &self,
        request: Request<pb::BatchReplaceRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchReplaceRoutesReply>, Status> {
        self.inner.batch_replace_routes(request).await
    }

    async fn trigger_cold_tier_offload(
        &self,
        request: Request<pb::TriggerColdTierOffloadRequest>,
    ) -> std::result::Result<Response<pb::TriggerColdTierOffloadReply>, Status> {
        self.inner.trigger_cold_tier_offload(request).await
    }

    async fn manual_cold_tier_gc(
        &self,
        request: Request<pb::ManualColdTierGcRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierGcReply>, Status> {
        self.inner.manual_cold_tier_gc(request).await
    }

    async fn manual_cold_tier_free(
        &self,
        request: Request<pb::ManualColdTierFreeRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierFreeReply>, Status> {
        self.inner.manual_cold_tier_free(request).await
    }

    async fn probe_cold_tier_device(
        &self,
        request: Request<pb::ProbeColdTierDeviceRequest>,
    ) -> std::result::Result<Response<pb::ProbeColdTierDeviceReply>, Status> {
        self.inner.probe_cold_tier_device(request).await
    }

    async fn read_from_cold(
        &self,
        request: Request<pb::ReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::ReadFromColdReply>, Status> {
        self.inner.read_from_cold(request).await
    }

    async fn batch_read_from_cold(
        &self,
        request: Request<pb::BatchReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::BatchReadFromColdReply>, Status> {
        self.inner.batch_read_from_cold(request).await
    }

    async fn ack_cold_read_complete(
        &self,
        request: Request<pb::AckColdReadCompleteRequest>,
    ) -> std::result::Result<Response<pb::AckColdReadCompleteReply>, Status> {
        self.inner.ack_cold_read_complete(request).await
    }

    async fn batch_reclaim_cold_backings(
        &self,
        request: Request<pb::BatchReclaimColdBackingsRequest>,
    ) -> std::result::Result<Response<pb::BatchReclaimColdBackingsReply>, Status> {
        self.inner.batch_reclaim_cold_backings(request).await
    }

    async fn transfer_nof_owner_snapshot(
        &self,
        request: Request<pb::TransferNofOwnerSnapshotRequest>,
    ) -> std::result::Result<Response<pb::TransferNofOwnerSnapshotReply>, Status> {
        self.inner.transfer_nof_owner_snapshot(request).await
    }

    async fn manage_nof_backing(
        &self,
        request: Request<pb::ManageNofBackingRequest>,
    ) -> std::result::Result<Response<pb::ManageNofBackingReply>, Status> {
        self.inner.manage_nof_backing(request).await
    }

    async fn pin_for_read(
        &self,
        request: Request<pb::PinForReadRequest>,
    ) -> std::result::Result<Response<pb::PinForReadReply>, Status> {
        self.inner.pin_for_read(request).await
    }

    async fn reserve_any(
        &self,
        request: Request<pb::ReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::ReserveAnyReply>, Status> {
        self.inner.reserve_any(request).await
    }

    async fn batch_reserve_any(
        &self,
        request: Request<pb::BatchReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveAnyReply>, Status> {
        self.inner.batch_reserve_any(request).await
    }

    async fn reserve_specific(
        &self,
        request: Request<pb::ReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::ReserveSpecificReply>, Status> {
        self.inner.reserve_specific(request).await
    }

    async fn batch_reserve_specific(
        &self,
        request: Request<pb::BatchReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveSpecificReply>, Status> {
        self.inner.batch_reserve_specific(request).await
    }

    async fn release(
        &self,
        request: Request<pb::ReleaseRequest>,
    ) -> std::result::Result<Response<pb::ReleaseReply>, Status> {
        self.inner.release(request).await
    }

    async fn batch_release(
        &self,
        request: Request<pb::BatchReleaseRequest>,
    ) -> std::result::Result<Response<pb::BatchReleaseReply>, Status> {
        self.inner.batch_release(request).await
    }

    async fn batch_report_route_hits(
        &self,
        request: Request<pb::BatchReportRouteHitsRequest>,
    ) -> std::result::Result<Response<pb::BatchReportRouteHitsReply>, Status> {
        self.inner.batch_report_route_hits(request).await
    }

    async fn batch_track_replica_routes(
        &self,
        request: Request<pb::BatchTrackReplicaRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchTrackReplicaRoutesReply>, Status> {
        self.inner.batch_track_replica_routes(request).await
    }

    async fn submit_migration_task(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::SubmitMigrationTaskReply>, Status> {
        self.inner.submit_migration_task(request).await
    }

    async fn get_migration_execution_status(
        &self,
        request: Request<pb::GetMigrationExecutionStatusRequest>,
    ) -> std::result::Result<Response<pb::GetMigrationExecutionStatusReply>, Status> {
        self.inner.get_migration_execution_status(request).await
    }

    async fn submit_route_migration(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.submit_route_migration(request).await
    }

    async fn get_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.get_route_migration(request).await
    }

    async fn cancel_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.cancel_route_migration(request).await
    }

    async fn list_route_migrations(
        &self,
        request: Request<pb::ListRouteMigrationsRequest>,
    ) -> std::result::Result<Response<pb::ListRouteMigrationsReply>, Status> {
        self.inner.list_route_migrations(request).await
    }

    async fn control_stream(
        &self,
        request: Request<tonic::Streaming<pb::ControlStreamRequest>>,
    ) -> std::result::Result<Response<Self::ControlStreamStream>, Status> {
        use tokio_stream::StreamExt;

        let before_drop = match &mut *self.fault.lock() {
            CasFault::DropStreamReply(callback) => callback.take(),
            CasFault::DropAllReplies => Some(Box::new(|| {}) as Box<dyn FnOnce() + Send>),
            _ => None,
        };
        let Some(before_drop) = before_drop else {
            return Err(Status::unavailable("stream disabled"));
        };
        let mut replies = self.inner.control_stream(request).await?.into_inner();
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            if let Some(Ok(_)) = replies.next().await {
                before_drop();
            }
            drop(tx);
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
    async fn batch_notify_delete_pending(
        &self,
        request: Request<pb::BatchNotifyDeletePendingRequest>,
    ) -> std::result::Result<Response<pb::BatchNotifyDeletePendingReply>, Status> {
        self.inner.batch_notify_delete_pending(request).await
    }
}

struct ClosingStreamHandle {
    address: String,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl ClosingStreamHandle {
    fn spawn(
        authority: Arc<dyn RouteAuthorityService>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        fault: CasFault,
    ) -> mooncake_store_core::Result<Self> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).map_err(|error| {
            StoreError::Transport(format!("closing stream bind failed: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(|error| {
            StoreError::Transport(format!("closing stream listener setup failed: {error}"))
        })?;
        let address = listener
            .local_addr()
            .map_err(|error| {
                StoreError::Transport(format!("closing stream local addr failed: {error}"))
            })?
            .to_string();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let thread = thread::Builder::new()
            .name(format!("closing-stream-{address}"))
            .spawn(move || {
                let runtime = RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime should start");
                let service = ClosingStreamService {
                    inner: GrpcControlPlaneService::new(Some(authority), allocator, eviction),
                    fault: Mutex::new(fault),
                };
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("listener conversion should succeed");
                    let incoming =
                        control_plane_incoming(listener).expect("incoming stream should start");
                    Server::builder()
                        .add_service(
                            pb::control_plane_service_server::ControlPlaneServiceServer::new(
                                service,
                            ),
                        )
                        .serve_with_incoming_shutdown(incoming, async move {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .expect("closing stream server should run");
                });
            })
            .map_err(|error| {
                StoreError::Transport(format!("closing stream spawn failed: {error}"))
            })?;
        Ok(Self {
            address,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ClosingStreamHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct DelayedUnaryService {
    inner: GrpcControlPlaneService,
    batch_get_delay: Duration,
}

#[tonic::async_trait]
impl pb::control_plane_service_server::ControlPlaneService for DelayedUnaryService {
    type ControlStreamStream = ReceiverStream<std::result::Result<pb::ControlStreamReply, Status>>;

    async fn get_route(
        &self,
        request: Request<pb::GetRouteRequest>,
    ) -> std::result::Result<Response<pb::GetRouteReply>, Status> {
        self.inner.get_route(request).await
    }

    async fn batch_get_routes(
        &self,
        request: Request<pb::BatchGetRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchGetRoutesReply>, Status> {
        tokio::time::sleep(self.batch_get_delay).await;
        self.inner.batch_get_routes(request).await
    }

    async fn batch_contains_routes(
        &self,
        request: Request<pb::BatchContainsRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchContainsRoutesReply>, Status> {
        self.inner.batch_contains_routes(request).await
    }

    async fn compare_and_swap_route(
        &self,
        request: Request<pb::CompareAndSwapRouteRequest>,
    ) -> std::result::Result<Response<pb::CompareAndSwapRouteReply>, Status> {
        self.inner.compare_and_swap_route(request).await
    }

    async fn list_routes_by_cold_backing(
        &self,
        request: Request<pb::ListRoutesByColdBackingRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_cold_backing(request).await
    }

    async fn list_routes_by_replica_owner(
        &self,
        request: Request<pb::ListRoutesByReplicaOwnerRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_replica_owner(request).await
    }

    async fn get_allocation_route_references(
        &self,
        request: Request<pb::GetAllocationRouteReferencesRequest>,
    ) -> std::result::Result<Response<pb::GetAllocationRouteReferencesReply>, Status> {
        self.inner.get_allocation_route_references(request).await
    }

    async fn batch_compare_and_swap_routes(
        &self,
        request: Request<pb::BatchCompareAndSwapRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchCompareAndSwapRoutesReply>, Status> {
        self.inner.batch_compare_and_swap_routes(request).await
    }

    async fn replace_route(
        &self,
        request: Request<pb::ReplaceRouteRequest>,
    ) -> std::result::Result<Response<pb::ReplaceRouteReply>, Status> {
        self.inner.replace_route(request).await
    }

    async fn batch_replace_routes(
        &self,
        request: Request<pb::BatchReplaceRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchReplaceRoutesReply>, Status> {
        self.inner.batch_replace_routes(request).await
    }

    async fn trigger_cold_tier_offload(
        &self,
        request: Request<pb::TriggerColdTierOffloadRequest>,
    ) -> std::result::Result<Response<pb::TriggerColdTierOffloadReply>, Status> {
        self.inner.trigger_cold_tier_offload(request).await
    }

    async fn manual_cold_tier_gc(
        &self,
        request: Request<pb::ManualColdTierGcRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierGcReply>, Status> {
        self.inner.manual_cold_tier_gc(request).await
    }

    async fn manual_cold_tier_free(
        &self,
        request: Request<pb::ManualColdTierFreeRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierFreeReply>, Status> {
        self.inner.manual_cold_tier_free(request).await
    }

    async fn probe_cold_tier_device(
        &self,
        request: Request<pb::ProbeColdTierDeviceRequest>,
    ) -> std::result::Result<Response<pb::ProbeColdTierDeviceReply>, Status> {
        self.inner.probe_cold_tier_device(request).await
    }

    async fn read_from_cold(
        &self,
        request: Request<pb::ReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::ReadFromColdReply>, Status> {
        self.inner.read_from_cold(request).await
    }

    async fn batch_read_from_cold(
        &self,
        request: Request<pb::BatchReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::BatchReadFromColdReply>, Status> {
        self.inner.batch_read_from_cold(request).await
    }

    async fn ack_cold_read_complete(
        &self,
        request: Request<pb::AckColdReadCompleteRequest>,
    ) -> std::result::Result<Response<pb::AckColdReadCompleteReply>, Status> {
        self.inner.ack_cold_read_complete(request).await
    }

    async fn batch_reclaim_cold_backings(
        &self,
        request: Request<pb::BatchReclaimColdBackingsRequest>,
    ) -> std::result::Result<Response<pb::BatchReclaimColdBackingsReply>, Status> {
        self.inner.batch_reclaim_cold_backings(request).await
    }

    async fn transfer_nof_owner_snapshot(
        &self,
        request: Request<pb::TransferNofOwnerSnapshotRequest>,
    ) -> std::result::Result<Response<pb::TransferNofOwnerSnapshotReply>, Status> {
        self.inner.transfer_nof_owner_snapshot(request).await
    }

    async fn manage_nof_backing(
        &self,
        request: Request<pb::ManageNofBackingRequest>,
    ) -> std::result::Result<Response<pb::ManageNofBackingReply>, Status> {
        self.inner.manage_nof_backing(request).await
    }

    async fn pin_for_read(
        &self,
        request: Request<pb::PinForReadRequest>,
    ) -> std::result::Result<Response<pb::PinForReadReply>, Status> {
        self.inner.pin_for_read(request).await
    }

    async fn reserve_any(
        &self,
        request: Request<pb::ReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::ReserveAnyReply>, Status> {
        self.inner.reserve_any(request).await
    }

    async fn batch_reserve_any(
        &self,
        request: Request<pb::BatchReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveAnyReply>, Status> {
        self.inner.batch_reserve_any(request).await
    }

    async fn reserve_specific(
        &self,
        request: Request<pb::ReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::ReserveSpecificReply>, Status> {
        self.inner.reserve_specific(request).await
    }

    async fn batch_reserve_specific(
        &self,
        request: Request<pb::BatchReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveSpecificReply>, Status> {
        self.inner.batch_reserve_specific(request).await
    }

    async fn release(
        &self,
        request: Request<pb::ReleaseRequest>,
    ) -> std::result::Result<Response<pb::ReleaseReply>, Status> {
        self.inner.release(request).await
    }

    async fn batch_release(
        &self,
        request: Request<pb::BatchReleaseRequest>,
    ) -> std::result::Result<Response<pb::BatchReleaseReply>, Status> {
        self.inner.batch_release(request).await
    }

    async fn batch_report_route_hits(
        &self,
        request: Request<pb::BatchReportRouteHitsRequest>,
    ) -> std::result::Result<Response<pb::BatchReportRouteHitsReply>, Status> {
        self.inner.batch_report_route_hits(request).await
    }

    async fn batch_track_replica_routes(
        &self,
        request: Request<pb::BatchTrackReplicaRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchTrackReplicaRoutesReply>, Status> {
        self.inner.batch_track_replica_routes(request).await
    }

    async fn submit_migration_task(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::SubmitMigrationTaskReply>, Status> {
        self.inner.submit_migration_task(request).await
    }

    async fn get_migration_execution_status(
        &self,
        request: Request<pb::GetMigrationExecutionStatusRequest>,
    ) -> std::result::Result<Response<pb::GetMigrationExecutionStatusReply>, Status> {
        self.inner.get_migration_execution_status(request).await
    }

    async fn submit_route_migration(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.submit_route_migration(request).await
    }

    async fn get_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.get_route_migration(request).await
    }

    async fn cancel_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        self.inner.cancel_route_migration(request).await
    }

    async fn list_route_migrations(
        &self,
        request: Request<pb::ListRouteMigrationsRequest>,
    ) -> std::result::Result<Response<pb::ListRouteMigrationsReply>, Status> {
        self.inner.list_route_migrations(request).await
    }

    async fn control_stream(
        &self,
        _request: Request<tonic::Streaming<pb::ControlStreamRequest>>,
    ) -> std::result::Result<Response<Self::ControlStreamStream>, Status> {
        Err(Status::unavailable("stream disabled"))
    }
    async fn batch_notify_delete_pending(
        &self,
        request: Request<pb::BatchNotifyDeletePendingRequest>,
    ) -> std::result::Result<Response<pb::BatchNotifyDeletePendingReply>, Status> {
        self.inner.batch_notify_delete_pending(request).await
    }
}

struct DelayedUnaryHandle {
    address: String,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl DelayedUnaryHandle {
    fn spawn(
        authority: Arc<dyn RouteAuthorityService>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        batch_get_delay: Duration,
    ) -> mooncake_store_core::Result<Self> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).map_err(|error| {
            StoreError::Transport(format!("delayed unary bind failed: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(|error| {
            StoreError::Transport(format!("delayed unary listener setup failed: {error}"))
        })?;
        let address = listener
            .local_addr()
            .map_err(|error| {
                StoreError::Transport(format!("delayed unary local addr failed: {error}"))
            })?
            .to_string();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let thread = thread::Builder::new()
            .name(format!("delayed-unary-{address}"))
            .spawn(move || {
                let runtime = RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime should start");
                let service = DelayedUnaryService {
                    inner: GrpcControlPlaneService::new(Some(authority), allocator, eviction),
                    batch_get_delay,
                };
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("listener conversion should succeed");
                    let incoming =
                        control_plane_incoming(listener).expect("incoming stream should start");
                    Server::builder()
                        .add_service(
                            pb::control_plane_service_server::ControlPlaneServiceServer::new(
                                service,
                            ),
                        )
                        .serve_with_incoming_shutdown(incoming, async move {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .expect("delayed unary server should run");
                });
            })
            .map_err(|error| {
                StoreError::Transport(format!("delayed unary spawn failed: {error}"))
            })?;
        Ok(Self {
            address,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for DelayedUnaryHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct InvalidMigrationStatusService {
    inner: GrpcControlPlaneService,
    invalid_state: i32,
}

#[tonic::async_trait]
impl pb::control_plane_service_server::ControlPlaneService for InvalidMigrationStatusService {
    type ControlStreamStream = ReceiverStream<std::result::Result<pb::ControlStreamReply, Status>>;

    async fn get_route(
        &self,
        request: Request<pb::GetRouteRequest>,
    ) -> std::result::Result<Response<pb::GetRouteReply>, Status> {
        self.inner.get_route(request).await
    }

    async fn batch_get_routes(
        &self,
        request: Request<pb::BatchGetRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchGetRoutesReply>, Status> {
        self.inner.batch_get_routes(request).await
    }

    async fn batch_contains_routes(
        &self,
        request: Request<pb::BatchContainsRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchContainsRoutesReply>, Status> {
        self.inner.batch_contains_routes(request).await
    }

    async fn compare_and_swap_route(
        &self,
        request: Request<pb::CompareAndSwapRouteRequest>,
    ) -> std::result::Result<Response<pb::CompareAndSwapRouteReply>, Status> {
        self.inner.compare_and_swap_route(request).await
    }

    async fn list_routes_by_cold_backing(
        &self,
        request: Request<pb::ListRoutesByColdBackingRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_cold_backing(request).await
    }

    async fn list_routes_by_replica_owner(
        &self,
        request: Request<pb::ListRoutesByReplicaOwnerRequest>,
    ) -> std::result::Result<Response<pb::ListRoutesByReplicaOwnerReply>, Status> {
        self.inner.list_routes_by_replica_owner(request).await
    }

    async fn get_allocation_route_references(
        &self,
        request: Request<pb::GetAllocationRouteReferencesRequest>,
    ) -> std::result::Result<Response<pb::GetAllocationRouteReferencesReply>, Status> {
        self.inner.get_allocation_route_references(request).await
    }

    async fn batch_compare_and_swap_routes(
        &self,
        request: Request<pb::BatchCompareAndSwapRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchCompareAndSwapRoutesReply>, Status> {
        self.inner.batch_compare_and_swap_routes(request).await
    }

    async fn replace_route(
        &self,
        request: Request<pb::ReplaceRouteRequest>,
    ) -> std::result::Result<Response<pb::ReplaceRouteReply>, Status> {
        self.inner.replace_route(request).await
    }

    async fn batch_replace_routes(
        &self,
        request: Request<pb::BatchReplaceRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchReplaceRoutesReply>, Status> {
        self.inner.batch_replace_routes(request).await
    }

    async fn trigger_cold_tier_offload(
        &self,
        request: Request<pb::TriggerColdTierOffloadRequest>,
    ) -> std::result::Result<Response<pb::TriggerColdTierOffloadReply>, Status> {
        self.inner.trigger_cold_tier_offload(request).await
    }

    async fn manual_cold_tier_gc(
        &self,
        request: Request<pb::ManualColdTierGcRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierGcReply>, Status> {
        self.inner.manual_cold_tier_gc(request).await
    }

    async fn manual_cold_tier_free(
        &self,
        request: Request<pb::ManualColdTierFreeRequest>,
    ) -> std::result::Result<Response<pb::ManualColdTierFreeReply>, Status> {
        self.inner.manual_cold_tier_free(request).await
    }

    async fn probe_cold_tier_device(
        &self,
        request: Request<pb::ProbeColdTierDeviceRequest>,
    ) -> std::result::Result<Response<pb::ProbeColdTierDeviceReply>, Status> {
        self.inner.probe_cold_tier_device(request).await
    }

    async fn read_from_cold(
        &self,
        request: Request<pb::ReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::ReadFromColdReply>, Status> {
        self.inner.read_from_cold(request).await
    }

    async fn batch_read_from_cold(
        &self,
        request: Request<pb::BatchReadFromColdRequest>,
    ) -> std::result::Result<Response<pb::BatchReadFromColdReply>, Status> {
        self.inner.batch_read_from_cold(request).await
    }

    async fn ack_cold_read_complete(
        &self,
        request: Request<pb::AckColdReadCompleteRequest>,
    ) -> std::result::Result<Response<pb::AckColdReadCompleteReply>, Status> {
        self.inner.ack_cold_read_complete(request).await
    }

    async fn batch_reclaim_cold_backings(
        &self,
        request: Request<pb::BatchReclaimColdBackingsRequest>,
    ) -> std::result::Result<Response<pb::BatchReclaimColdBackingsReply>, Status> {
        self.inner.batch_reclaim_cold_backings(request).await
    }

    async fn transfer_nof_owner_snapshot(
        &self,
        request: Request<pb::TransferNofOwnerSnapshotRequest>,
    ) -> std::result::Result<Response<pb::TransferNofOwnerSnapshotReply>, Status> {
        self.inner.transfer_nof_owner_snapshot(request).await
    }

    async fn manage_nof_backing(
        &self,
        request: Request<pb::ManageNofBackingRequest>,
    ) -> std::result::Result<Response<pb::ManageNofBackingReply>, Status> {
        self.inner.manage_nof_backing(request).await
    }

    async fn pin_for_read(
        &self,
        request: Request<pb::PinForReadRequest>,
    ) -> std::result::Result<Response<pb::PinForReadReply>, Status> {
        self.inner.pin_for_read(request).await
    }

    async fn reserve_any(
        &self,
        request: Request<pb::ReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::ReserveAnyReply>, Status> {
        self.inner.reserve_any(request).await
    }

    async fn batch_reserve_any(
        &self,
        request: Request<pb::BatchReserveAnyRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveAnyReply>, Status> {
        self.inner.batch_reserve_any(request).await
    }

    async fn reserve_specific(
        &self,
        request: Request<pb::ReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::ReserveSpecificReply>, Status> {
        self.inner.reserve_specific(request).await
    }

    async fn batch_reserve_specific(
        &self,
        request: Request<pb::BatchReserveSpecificRequest>,
    ) -> std::result::Result<Response<pb::BatchReserveSpecificReply>, Status> {
        self.inner.batch_reserve_specific(request).await
    }

    async fn release(
        &self,
        request: Request<pb::ReleaseRequest>,
    ) -> std::result::Result<Response<pb::ReleaseReply>, Status> {
        self.inner.release(request).await
    }

    async fn batch_release(
        &self,
        request: Request<pb::BatchReleaseRequest>,
    ) -> std::result::Result<Response<pb::BatchReleaseReply>, Status> {
        self.inner.batch_release(request).await
    }

    async fn batch_report_route_hits(
        &self,
        request: Request<pb::BatchReportRouteHitsRequest>,
    ) -> std::result::Result<Response<pb::BatchReportRouteHitsReply>, Status> {
        self.inner.batch_report_route_hits(request).await
    }

    async fn batch_track_replica_routes(
        &self,
        request: Request<pb::BatchTrackReplicaRoutesRequest>,
    ) -> std::result::Result<Response<pb::BatchTrackReplicaRoutesReply>, Status> {
        self.inner.batch_track_replica_routes(request).await
    }

    async fn submit_migration_task(
        &self,
        request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::SubmitMigrationTaskReply>, Status> {
        self.inner.submit_migration_task(request).await
    }

    async fn get_migration_execution_status(
        &self,
        request: Request<pb::GetMigrationExecutionStatusRequest>,
    ) -> std::result::Result<Response<pb::GetMigrationExecutionStatusReply>, Status> {
        let execution_id = request.into_inner().execution_id;
        Ok(Response::new(pb::GetMigrationExecutionStatusReply {
            execution_id,
            state: self.invalid_state,
            attempts: 1,
            last_error: String::new(),
            error: None,
        }))
    }

    async fn submit_route_migration(
        &self,
        _request: Request<pb::SubmitMigrationTaskRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        Ok(Response::new(pb::RouteMigrationTask {
            state: self.invalid_state,
            ..Default::default()
        }))
    }

    async fn get_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        Ok(Response::new(pb::RouteMigrationTask {
            task_id: request.into_inner().task_id,
            state: self.invalid_state,
            ..Default::default()
        }))
    }

    async fn cancel_route_migration(
        &self,
        request: Request<pb::GetRouteMigrationRequest>,
    ) -> std::result::Result<Response<pb::RouteMigrationTask>, Status> {
        Ok(Response::new(pb::RouteMigrationTask {
            task_id: request.into_inner().task_id,
            state: self.invalid_state,
            ..Default::default()
        }))
    }

    async fn list_route_migrations(
        &self,
        _request: Request<pb::ListRouteMigrationsRequest>,
    ) -> std::result::Result<Response<pb::ListRouteMigrationsReply>, Status> {
        Ok(Response::new(pb::ListRouteMigrationsReply::default()))
    }

    async fn control_stream(
        &self,
        _request: Request<tonic::Streaming<pb::ControlStreamRequest>>,
    ) -> std::result::Result<Response<Self::ControlStreamStream>, Status> {
        Err(Status::unavailable("stream disabled"))
    }
    async fn batch_notify_delete_pending(
        &self,
        request: Request<pb::BatchNotifyDeletePendingRequest>,
    ) -> std::result::Result<Response<pb::BatchNotifyDeletePendingReply>, Status> {
        self.inner.batch_notify_delete_pending(request).await
    }
}

struct InvalidMigrationStatusHandle {
    address: String,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl InvalidMigrationStatusHandle {
    fn spawn(
        authority: Arc<dyn RouteAuthorityService>,
        allocator: Arc<dyn AllocatorService>,
        eviction: Arc<dyn EvictionService>,
        invalid_state: i32,
    ) -> mooncake_store_core::Result<Self> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).map_err(|error| {
            StoreError::Transport(format!("invalid status bind failed: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(|error| {
            StoreError::Transport(format!("invalid status listener setup failed: {error}"))
        })?;
        let address = listener
            .local_addr()
            .map_err(|error| {
                StoreError::Transport(format!("invalid status local addr failed: {error}"))
            })?
            .to_string();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let thread = thread::Builder::new()
            .name(format!("invalid-status-{address}"))
            .spawn(move || {
                let runtime = RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime should start");
                let service = InvalidMigrationStatusService {
                    inner: GrpcControlPlaneService::new(Some(authority), allocator, eviction),
                    invalid_state,
                };
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("listener conversion should succeed");
                    let incoming =
                        control_plane_incoming(listener).expect("incoming stream should start");
                    Server::builder()
                        .add_service(
                            pb::control_plane_service_server::ControlPlaneServiceServer::new(
                                service,
                            ),
                        )
                        .serve_with_incoming_shutdown(incoming, async move {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .expect("invalid status server should run");
                });
            })
            .map_err(|error| {
                StoreError::Transport(format!("invalid status spawn failed: {error}"))
            })?;
        Ok(Self {
            address,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for InvalidMigrationStatusHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn with_env_var<T>(key: &str, value: Option<&str>, f: impl FnOnce() -> T) -> T {
    static PROCESS_LOCK: Mutex<()> = Mutex::new(());
    let _guard = PROCESS_LOCK.lock();
    let previous = std::env::var(key).ok();
    match value {
        Some(value) => std::env::set_var(key, value),
        None => std::env::remove_var(key),
    }
    let result = f();
    match previous {
        Some(value) => std::env::set_var(key, value),
        None => std::env::remove_var(key),
    }
    result
}

fn sample_owner() -> ClientRuntimeId {
    ClientRuntimeId::new("writer", ClientEpoch(7))
}

fn sample_route(key: &str, version: u64, owner: &ClientRuntimeId) -> ObjectRoute {
    ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new(key),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(version),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: owner.clone(),
            segment_name: SegmentName::new("segment-a"),
            allocation_id: Some(73),
            offset: Some(128),
            segment_offset: 128,
            length: 16,
            checksum: Some(9),
            tier: ReplicaTier::Dram,
            priority: 1,
        }],
        cold_backing: None,
        nof_backing: None,
    }
}

fn sample_lease(address: &str) -> ClientLease {
    let mut endpoints = ClientEndpointSet {
        rpc_address: address.to_string(),
        segment_name: Some(SegmentName::new("segment-a")),
        labels: BTreeMap::new(),
    };
    endpoints
        .labels
        .insert(super::CONTROL_ADDR_LABEL.to_string(), address.to_string());
    ClientLease {
        runtime: ClientRuntimeId::new("authority", ClientEpoch(1)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints,
        expires_at_ms: 10_000,
    }
}

#[test]
fn pending_publication_reservation_requires_explicit_allocator_support() {
    let allocator = LegacyOnlyAllocator;
    let owner = sample_owner();

    let any = allocator.batch_reserve_any_with_pending_publication(&owner, &[64, 128]);
    assert_eq!(any.len(), 2);
    assert!(
        any.iter()
            .all(|result| matches!(result, Err(StoreError::Unsupported(_)))),
        "a legacy allocator must not silently reserve without recording PendingPublish"
    );

    let specific = allocator.batch_reserve_specific_with_pending_publication(
        &owner,
        &[ReserveSpecificOp {
            segment_name: SegmentName::new("segment-a"),
            length_bytes: 64,
        }],
    );
    assert!(
        matches!(specific.as_slice(), [Err(StoreError::Unsupported(_))]),
        "a legacy allocator must reject lifecycle-specific reservations"
    );

    let protected_any = allocator.batch_reserve_any_for_create(
        &owner,
        &[64],
        false,
        &[ObjectKey::new("protected")],
    );
    assert!(
        matches!(protected_any.as_slice(), [Err(StoreError::Unsupported(_))]),
        "a legacy allocator must reject protected create reservations"
    );
    let protected_specific = allocator.batch_reserve_specific_for_create(
        &owner,
        &[ReserveSpecificOp {
            segment_name: SegmentName::new("segment-a"),
            length_bytes: 64,
        }],
        false,
        &[ObjectKey::new("protected")],
    );
    assert!(
        matches!(
            protected_specific.as_slice(),
            [Err(StoreError::Unsupported(_))]
        ),
        "a legacy allocator must reject protected create reservations"
    );
}

#[test]
fn control_plane_client_round_trips_routes_and_allocator_calls() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = ControlPlaneHandle::spawn(
        "127.0.0.1",
        authority.clone(),
        allocator.clone(),
        eviction.clone(),
    )
    .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let authority_id = ClientStableId::new("authority");

    let get_results = client
        .batch_get_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[ObjectKey::new("alpha"), ObjectKey::new("missing")],
        )
        .expect("batch get should succeed");
    assert_eq!(get_results.len(), 2);
    assert_eq!(
        get_results[0]
            .as_ref()
            .expect("first route should decode")
            .as_ref()
            .map(|route| route.key.0.as_str()),
        Some("alpha")
    );
    assert!(get_results[1]
        .as_ref()
        .expect("second route should decode")
        .is_none());
    assert_eq!(client.active_stream_sessions(), 1);

    let cas_results = client
        .batch_compare_and_swap_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[
                RouteCasRequest {
                    key: ObjectKey::new("alpha"),
                    expected: Some(RouteVersion(1)),
                    next: Some(sample_route("alpha", 2, &owner)),
                },
                RouteCasRequest {
                    key: ObjectKey::new("beta"),
                    expected: Some(RouteVersion(3)),
                    next: Some(sample_route("beta", 1, &owner)),
                },
            ],
        )
        .expect("batch cas should succeed");
    assert!(
        cas_results[0]
            .as_ref()
            .expect("first cas should decode")
            .applied
    );
    assert!(
        !cas_results[1]
            .as_ref()
            .expect("second cas should decode")
            .applied
    );

    let replace_results = client
        .batch_replace_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[
                RouteCasRequest {
                    key: ObjectKey::new("beta"),
                    expected: None,
                    next: Some(sample_route("beta", 1, &owner)),
                },
                RouteCasRequest {
                    key: ObjectKey::new("alpha"),
                    expected: None,
                    next: None,
                },
            ],
        )
        .expect("batch replace should succeed");
    assert!(replace_results[0].is_ok());
    assert!(replace_results[1].is_ok());

    let listed = client
        .list_routes_by_replica_owner(&lease, "ns-a", &authority_id, &owner)
        .expect("list by owner should succeed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key.0, "beta");

    assert_eq!(
        client
            .batch_report_route_hits(&lease, &[ObjectKey::new("beta"), ObjectKey::new("alpha")])
            .expect("batch report route hits should succeed"),
        2
    );
    assert_eq!(
        client
            .batch_track_replica_routes(&lease, &[sample_route("delta", 3, &owner)])
            .expect("batch track replica routes should succeed"),
        1
    );
    assert_eq!(eviction.reported.lock().len(), 3);
    let delete_route = sample_route("delete-pending", 1, &owner);
    let delete_replica = delete_route
        .replicas
        .first()
        .expect("sample route should have one replica");
    let delete_entry = super::DeletePendingEntry {
        route_key: delete_route.key.clone(),
        identity: Some(AllocationRouteIdentity {
            owner: owner.clone(),
            segment_name: delete_replica.segment_name.clone(),
            offset_bytes: delete_replica.segment_offset,
            length_bytes: delete_replica.length,
            allocation_id: delete_replica
                .allocation_id
                .expect("sample route should carry allocation generation"),
        }),
        cold_backing: None,
        reclaim_grace_ms: 0,
        prepare_only: false,
        expected_route_version: Some(delete_route.version),
    };
    assert_eq!(
        client
            .batch_notify_delete_pending(&lease, std::slice::from_ref(&delete_entry))
            .expect("delete notification should succeed"),
        1
    );
    assert_eq!(eviction.delete_pending.lock().as_slice(), &[delete_entry]);

    let single_reservation = client
        .reserve_any(&lease, &owner, 32)
        .expect("single reserve_any should succeed");
    assert_eq!(single_reservation.length_bytes, 32);
    assert_eq!(
        allocator
            .pending_publication_reserves
            .load(Ordering::Relaxed),
        0,
        "legacy reserve must not opt a mixed-version owner into the lifecycle ledger"
    );

    let publication_reservation = client
        .reserve_any_with_pending_publication(&lease, &owner, 20)
        .expect("publication reserve_any should succeed");
    assert_eq!(publication_reservation.length_bytes, 20);

    let batch_any = client
        .batch_reserve_any(&lease, &owner, &[8, 16])
        .expect("batch reserve_any should succeed");
    assert_eq!(batch_any.len(), 2);
    assert_eq!(
        batch_any[1]
            .as_ref()
            .expect("batch reserve_any item should decode")
            .length_bytes,
        16
    );

    let single_specific = client
        .reserve_specific(&lease, &owner, &SegmentName::new("segment-b"), 24)
        .expect("single reserve_specific should succeed");
    assert_eq!(single_specific.segment_name.0, "segment-b");

    let batch_specific = client
        .batch_reserve_specific(
            &lease,
            &owner,
            &[ReserveSpecificOp {
                segment_name: SegmentName::new("segment-c"),
                length_bytes: 48,
            }],
        )
        .expect("batch reserve_specific should succeed");
    assert_eq!(
        batch_specific[0]
            .as_ref()
            .expect("batch reserve_specific item should decode")
            .segment_name
            .0,
        "segment-c"
    );

    let publication_specific = client
        .batch_reserve_specific_with_pending_publication(
            &lease,
            &owner,
            &[ReserveSpecificOp {
                segment_name: SegmentName::new("segment-publication"),
                length_bytes: 12,
            }],
        )
        .expect("publication batch reserve_specific should succeed");
    assert!(publication_specific[0].is_ok());
    assert_eq!(
        allocator
            .pending_publication_reserves
            .load(Ordering::Relaxed),
        2,
        "only explicit publication reserves may create lifecycle pending state"
    );

    let protected_keys = vec![ObjectKey::new("create-a"), ObjectKey::new("create-b")];
    let protected_any = client
        .batch_reserve_any_for_create(&lease, &owner, &[10, 20], true, &protected_keys)
        .expect("protected batch reserve_any should succeed");
    assert_eq!(protected_any.len(), 2);

    let protected_specific = client
        .batch_reserve_specific_for_create(
            &lease,
            &owner,
            &[ReserveSpecificOp {
                segment_name: SegmentName::new("segment-protected"),
                length_bytes: 18,
            }],
            false,
            &protected_keys,
        )
        .expect("protected batch reserve_specific should succeed");
    assert_eq!(protected_specific.len(), 1);
    let protected_calls = allocator
        .protected_create_reserves
        .lock()
        .iter()
        .filter(|(_, _, keys)| !keys.is_empty())
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(protected_calls.len(), 2);
    assert_eq!(protected_calls[0].0, "any");
    assert!(protected_calls[0].1);
    assert_eq!(protected_calls[0].2, protected_keys);
    assert_eq!(protected_calls[1].0, "specific");
    assert!(!protected_calls[1].1);
    assert_eq!(protected_calls[1].2, protected_keys);

    assert_eq!(
        allocator
            .pending_publication_reserves
            .load(Ordering::Relaxed),
        4,
        "only the two protected reservations with pending_publication should count"
    );

    let release_results = client
        .batch_release(
            &lease,
            &owner,
            &[ReleaseOp {
                segment_name: SegmentName::new("segment-c"),
                offset_bytes: 4_096,
                length_bytes: 48,
                allocation_id: batch_specific[0]
                    .as_ref()
                    .expect("batch reserve_specific should return a reservation")
                    .allocation_id,
            }],
        )
        .expect("batch release should succeed");
    assert!(release_results[0].is_ok());
    assert_eq!(allocator.released.lock().len(), 1);
    assert_eq!(allocator.released.lock()[0].allocation_id, 4_097);

    client.clear_channels();
    assert_eq!(client.active_stream_sessions(), 0);
    drop(client);
    handle.shutdown();
}

#[test]
fn control_plane_owner_route_pages_bound_large_control_replies() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    // 256 routes must exceed the server's 1 MiB response budget so this
    // exercises byte-bounded pagination rather than only the 256-route cap.
    let padding = "x".repeat(8 * 1024);
    for index in 0..2048 {
        let key = format!("route-{index:04}-{padding}");
        authority.insert(sample_route(&key, 1, &owner));
    }

    let mut handle = ControlPlaneHandle::spawn("127.0.0.1", authority, allocator, eviction)
        .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let authority_id = ClientStableId::new("authority");
    let mut cursor = None;
    let mut snapshot_epoch = None;
    let mut keys = Vec::new();
    let mut page_count = 0usize;

    loop {
        let page = client
            .list_routes_by_replica_owner_page(
                &lease,
                "ns-a",
                &authority_id,
                RouteOwnerPageQuery {
                    owner: owner.clone(),
                    cursor: cursor.clone(),
                    snapshot_epoch,
                    limit: 4096,
                },
            )
            .expect("paged owner listing should succeed");
        assert!(
            page.routes.len() <= 256,
            "server must clamp a caller page size to the bounded reply limit"
        );
        if page.next_cursor.is_some() {
            assert!(
                page.routes.len() < 256,
                "the byte budget must split a non-terminal oversized owner page"
            );
        }
        assert!(
            page.routes
                .windows(2)
                .all(|routes| routes[0].key.0 < routes[1].key.0),
            "routes within a page must be ordered by cursor key"
        );
        keys.extend(page.routes.into_iter().map(|route| route.key.0));
        page_count = page_count.saturating_add(1);
        snapshot_epoch = page.snapshot_epoch;
        assert!(
            snapshot_epoch.is_some(),
            "every owner-route page must carry a snapshot epoch"
        );
        let Some(next_cursor) = page.next_cursor else {
            break;
        };
        assert_ne!(cursor.as_deref(), Some(next_cursor.as_str()));
        cursor = Some(next_cursor);
    }

    assert!(page_count > 1, "large listings must require multiple pages");
    assert_eq!(keys.len(), 2048);
    assert!(keys.windows(2).all(|keys| keys[0] < keys[1]));
    assert!(keys
        .first()
        .is_some_and(|key| key.starts_with("route-0000-")));
    assert!(client.active_stream_sessions() >= 1);
    handle.shutdown();
}

#[test]
fn control_plane_owner_route_snapshot_rejects_mutation_between_pages() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("route-a", 1, &owner));
    authority.insert(sample_route("route-b", 1, &owner));

    let mut handle = ControlPlaneHandle::spawn("127.0.0.1", authority.clone(), allocator, eviction)
        .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let authority_id = ClientStableId::new("authority");

    let first = client
        .list_routes_by_replica_owner_page(
            &lease,
            "ns-a",
            &authority_id,
            RouteOwnerPageQuery {
                owner: owner.clone(),
                cursor: None,
                snapshot_epoch: None,
                limit: 1,
            },
        )
        .expect("first page should establish an owner-route snapshot");
    let cursor = first
        .next_cursor
        .as_deref()
        .expect("two routes should require a continuation page");
    let snapshot_epoch = first
        .snapshot_epoch
        .expect("first page must carry a snapshot epoch");

    authority.insert(sample_route("route-b", 2, &owner));

    let error = client
        .list_routes_by_replica_owner_page(
            &lease,
            "ns-a",
            &authority_id,
            RouteOwnerPageQuery {
                owner: owner.clone(),
                cursor: Some(cursor.to_string()),
                snapshot_epoch: Some(snapshot_epoch),
                limit: 1,
            },
        )
        .expect_err("a changed owner route set must invalidate its continuation page");
    assert!(matches!(error, StoreError::StaleEpoch(_)));
    handle.shutdown();
}

#[test]
fn control_plane_client_can_be_called_from_tokio_runtime_thread() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = ControlPlaneHandle::spawn("127.0.0.1", authority, allocator, eviction)
        .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let authority_id = ClientStableId::new("authority");

    let runtime = RuntimeBuilder::new_multi_thread()
        .worker_threads(1)
        .thread_name("control-plane-nested-runtime-regression")
        .enable_all()
        .build()
        .expect("test runtime should start");
    let get_results = runtime.block_on(async move {
        client.batch_get_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[ObjectKey::new("alpha"), ObjectKey::new("missing")],
        )
    });

    let get_results =
        get_results.expect("control client call inside Tokio runtime should not panic");
    assert_eq!(get_results.len(), 2);
    assert_eq!(
        get_results[0]
            .as_ref()
            .expect("first route should decode")
            .as_ref()
            .map(|route| route.key.0.as_str()),
        Some("alpha")
    );
    assert!(get_results[1]
        .as_ref()
        .expect("second route should decode")
        .is_none());
    handle.shutdown();
}

#[test]
fn control_plane_client_reopens_closed_cached_stream_session() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = ControlPlaneHandle::spawn("127.0.0.1", authority.clone(), allocator, eviction)
        .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = Arc::new(ControlPlaneClient::new().expect("control plane client should start"));
    let authority_id = ClientStableId::new("authority");

    let warmup = client
        .batch_get_routes(&lease, "ns-a", &authority_id, &[ObjectKey::new("alpha")])
        .expect("warmup route lookup should succeed");
    assert_eq!(warmup.len(), 1);
    assert_eq!(client.active_stream_sessions(), 1);

    let cached = client
        .streams
        .lock()
        .get(handle.address())
        .cloned()
        .expect("warmup lookup should cache a control stream session");
    fail_stream_session(&cached, "forced closed cached session".to_string());
    assert!(
        cached.closed.load(Ordering::Relaxed),
        "test should force the cached session closed before reopening"
    );

    let replay_client = client.clone();
    let replay_lease = lease.clone();
    let replay_authority = authority_id.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let result = replay_client.batch_get_routes(
            &replay_lease,
            "ns-a",
            &replay_authority,
            &[ObjectKey::new("alpha")],
        );
        let _ = done_tx.send(result);
    });

    let replay = done_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("closed cached session reopen should not deadlock");
    let routes = replay.expect("replayed route lookup should succeed");
    assert_eq!(routes.len(), 1);
    assert_eq!(
        routes[0]
            .as_ref()
            .expect("replayed route should decode")
            .as_ref()
            .map(|route| route.key.0.as_str()),
        Some("alpha")
    );
    assert_eq!(client.active_stream_sessions(), 1);

    drop(client);
    handle.shutdown();
}

#[test]
fn control_plane_migration_entrypoints_reject_invalid_requests() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = ControlPlaneHandle::spawn("127.0.0.1", authority, allocator, eviction)
        .expect("control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");

    let submit_error = client
        .submit_migration_task(
            &lease,
            pb::SubmitMigrationTaskRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                tenant: "tenant-a".to_string(),
                domain: String::new(),
                object_set: String::new(),
                key: "alpha".to_string(),
                mode: pb::MigrationMode::Move as i32,
                source_segment: "segment-a".to_string(),
                target_segments: vec!["segment-b".to_string(), "segment-c".to_string()],
                task_executor: "executor-a".to_string(),
                max_retries: 3,
            },
        )
        .expect_err("move migration with multiple targets should be rejected");
    assert!(matches!(submit_error, StoreError::InvalidState(_)));

    let invalid_mode_error = client
        .submit_migration_task(
            &lease,
            pb::SubmitMigrationTaskRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                tenant: "tenant-a".to_string(),
                domain: String::new(),
                object_set: String::new(),
                key: "alpha".to_string(),
                mode: 999,
                source_segment: "segment-a".to_string(),
                target_segments: vec!["segment-b".to_string()],
                task_executor: "executor-a".to_string(),
                max_retries: 3,
            },
        )
        .expect_err("invalid migration mode should be rejected");
    assert!(matches!(invalid_mode_error, StoreError::InvalidState(_)));

    let status_error = client
        .get_migration_execution_status(
            &lease,
            pb::GetMigrationExecutionStatusRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                execution_id: String::new(),
            },
        )
        .expect_err("status lookup with empty execution_id should be rejected");
    assert!(matches!(status_error, StoreError::InvalidState(_)));

    drop(client);
    handle.shutdown();
}

#[test]
fn control_plane_migration_status_rejects_invalid_reply_state() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = InvalidMigrationStatusHandle::spawn(authority, allocator, eviction, 999)
        .expect("invalid-status control plane server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should start");

    let error = client
        .get_migration_execution_status(
            &lease,
            pb::GetMigrationExecutionStatusRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                execution_id: "migration-1".to_string(),
            },
        )
        .expect_err("invalid migration execution state should be rejected");
    assert!(matches!(error, StoreError::Transport(_)));
    assert!(
        error.to_string().contains("invalid state"),
        "unexpected error: {error}"
    );

    drop(client);
    handle.shutdown();
}

#[test]
fn control_plane_client_does_not_serialize_concurrent_unary_rpcs_on_runtime_lock() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = DelayedUnaryHandle::spawn(
        authority.clone(),
        allocator,
        eviction,
        Duration::from_millis(500),
    )
    .expect("delayed unary control plane should start");
    let lease = sample_lease(handle.address());
    let authority_id = ClientStableId::new("authority");
    let client = Arc::new(ControlPlaneClient::new().expect("control plane client should start"));

    let slow_client = client.clone();
    let slow_lease = lease.clone();
    let slow_authority = authority_id.clone();
    let slow = thread::spawn(move || {
        slow_client
            .batch_get_routes(
                &slow_lease,
                "ns-a",
                &slow_authority,
                &[ObjectKey::new("alpha")],
            )
            .expect("slow batch get should succeed")
    });

    thread::sleep(Duration::from_millis(100));

    let fast_client = client.clone();
    let fast_lease = lease.clone();
    let fast_authority = authority_id.clone();
    let started = Instant::now();
    let fast = thread::spawn(move || {
        fast_client
            .list_routes_by_replica_owner(&fast_lease, "ns-a", &fast_authority, &owner)
            .expect("fast list should succeed")
    });

    let fast_result = fast.join().expect("fast request thread should join");
    let fast_elapsed = started.elapsed();
    let slow_result = slow.join().expect("slow request thread should join");

    assert_eq!(fast_result.len(), 1);
    assert_eq!(slow_result.len(), 1);
    assert!(
        fast_elapsed < Duration::from_millis(350),
        "fast unary rpc should not wait behind another caller's runtime lock: {fast_elapsed:?}"
    );

    handle.shutdown();
}

#[test]
fn control_plane_client_times_out_slow_unary_rpc() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle =
        DelayedUnaryHandle::spawn(authority, allocator, eviction, Duration::from_millis(500))
            .expect("delayed unary control plane should start");
    let lease = sample_lease(handle.address());
    let authority_id = ClientStableId::new("authority");
    let client = ControlPlaneClient::with_request_timeout(Duration::from_millis(100))
        .expect("control plane client should start");

    let started = Instant::now();
    let error = client
        .batch_get_routes(&lease, "ns-a", &authority_id, &[ObjectKey::new("alpha")])
        .expect_err("slow unary rpc should time out");
    assert!(matches!(error, StoreError::Transport(_)));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "control plane timeout should fail fast"
    );

    handle.shutdown();
}

#[test]
fn control_plane_client_runtime_threads_are_configurable_via_env() {
    with_env_var(CONTROL_PLANE_THREADS_ENV, Some("1"), || {
        let client = ControlPlaneClient::new().expect("control plane client should start");
        drop(client);
    });

    with_env_var(CONTROL_PLANE_THREADS_ENV, Some("8"), || {
        let client = ControlPlaneClient::new().expect("control plane client should start");
        drop(client);
    });

    with_env_var(CONTROL_PLANE_THREADS_ENV, Some("0"), || {
        let client = ControlPlaneClient::new().expect("invalid env should fall back to default");
        drop(client);
    });

    with_env_var(CONTROL_PLANE_THREADS_ENV, Some("bad"), || {
        let client = ControlPlaneClient::new().expect("invalid env should fall back to default");
        drop(client);
    });
}

#[test]
fn control_plane_server_runtime_threads_are_configurable_via_env() {
    with_env_var(CONTROL_PLANE_SERVER_THREADS_ENV, None, || {
        assert_eq!(control_plane_server_threads_from_env(), 4);
    });

    with_env_var(CONTROL_PLANE_SERVER_THREADS_ENV, Some("16"), || {
        assert_eq!(control_plane_server_threads_from_env(), 16);
    });

    with_env_var(CONTROL_PLANE_SERVER_THREADS_ENV, Some("0"), || {
        assert_eq!(control_plane_server_threads_from_env(), 4);
    });

    with_env_var(CONTROL_PLANE_SERVER_THREADS_ENV, Some("bad"), || {
        assert_eq!(control_plane_server_threads_from_env(), 4);
    });
}

#[test]
fn control_plane_helpers_round_trip_and_report_validation_errors() {
    decode_error(None).expect("missing error detail should decode");
    let decoded = decode_error(Some(pb_error(StoreError::Conflict("boom".to_string()))))
        .expect_err("error detail should decode into store error");
    assert!(matches!(decoded, StoreError::Conflict(_)));
    let backpressure = decode_error(Some(pb_error(StoreError::Backpressure("busy".to_string()))))
        .expect_err("backpressure detail should decode into store error");
    assert!(matches!(backpressure, StoreError::Backpressure(_)));

    ensure_batch_len("get", 2, 2).expect("matching lengths should pass");
    let error = ensure_batch_len("get", 2, 1).expect_err("mismatched lengths must fail");
    assert!(matches!(error, StoreError::Transport(_)));

    assert_eq!(
        normalize_control_uri("127.0.0.1:9000"),
        "http://127.0.0.1:9000"
    );
    assert_eq!(
        normalize_control_uri("https://control.local"),
        "https://control.local"
    );

    let lease = ClientLease {
        runtime: ClientRuntimeId::new("lease", ClientEpoch(2)),
        state: ClientLifecycleState::Active,
        compatibility: CompatibilityDescriptor::default(),
        endpoints: ClientEndpointSet::default(),
        expires_at_ms: 1_000,
    };
    assert!(matches!(
        control_address(&lease),
        Err(StoreError::Unsupported(_))
    ));

    let runtime = sample_owner();
    assert_eq!(
        try_runtime_id(&pb_runtime_id(&runtime)).expect("runtime should round-trip"),
        runtime
    );

    let compatibility = CompatibilityDescriptor::default();
    assert_eq!(
        try_compatibility(&pb_compatibility(&compatibility)),
        compatibility
    );

    assert_eq!(
        try_replica_tier(pb_replica_tier(ReplicaTier::Nvme)).expect("tier should round-trip"),
        ReplicaTier::Nvme
    );
    assert_eq!(
        try_route_state(pb_route_state(RouteState::Deleting)).expect("state should round-trip"),
        RouteState::Deleting
    );

    let route = sample_route("gamma", 5, &runtime);
    assert_eq!(
        try_object_route(pb_object_route(&route)).expect("route should round-trip"),
        route
    );

    let cas = CasResult {
        applied: true,
        current: Some(route.clone()),
        delete_version: None,
        version_floor: None,
    };
    assert_eq!(
        try_cas_result(pb_cas_result(&cas)).expect("cas result should round-trip"),
        cas
    );

    let cas_with_floor = CasResult {
        applied: false,
        current: None,
        delete_version: None,
        version_floor: Some(RouteVersion(42)),
    };
    assert_eq!(
        try_cas_result(pb_cas_result(&cas_with_floor))
            .expect("cas result with version_floor should round-trip"),
        cas_with_floor
    );

    let cas_with_marker = CasResult {
        applied: false,
        current: None,
        delete_version: Some(RouteVersion(43)),
        version_floor: None,
    };
    assert_eq!(
        try_cas_result(pb_cas_result(&cas_with_marker))
            .expect("cas result with delete_version should round-trip"),
        cas_with_marker
    );

    let reservation = SegmentReservation {
        owner: runtime.clone(),
        segment_name: SegmentName::new("segment-r"),
        offset_bytes: 7,
        length_bytes: 11,
        allocation_id: 99,
    };
    assert_eq!(
        try_segment_reservation(pb_segment_reservation(&reservation))
            .expect("reservation should round-trip"),
        reservation
    );

    let replica_error = try_replica_route(pb::ReplicaRoute {
        owner: None,
        segment_name: "segment-a".to_string(),
        allocation_id: None,
        offset: Some(0),
        segment_offset: 0,
        length: 1,
        checksum: None,
        tier: pb_replica_tier(ReplicaTier::Dram),
        priority: 1,
    })
    .expect_err("replica without owner must fail");
    assert!(matches!(replica_error, StoreError::Transport(_)));

    let status_error = status_to_store_error(Status::aborted("rpc down"));
    assert!(matches!(status_error, StoreError::Transport(_)));
    let round_trip_error = store_error_from_pb(pb_error(StoreError::Metadata("oops".to_string())));
    assert!(matches!(round_trip_error, StoreError::Metadata(_)));
    let pb_replica = pb_replica_route(&route.replicas[0]);
    assert_eq!(
        try_replica_route(pb_replica).expect("replica should round-trip"),
        route.replicas[0]
    );

    let mut legacy_replica = route.replicas[0].clone();
    legacy_replica.offset = None;
    assert_eq!(
        try_replica_route(pb_replica_route(&legacy_replica))
            .expect("legacy replica should round-trip"),
        legacy_replica
    );
}

#[test]
fn cold_backing_route_round_trip_preserves_replicas() {
    let route = ColdBackingRoute {
        owner: ClientRuntimeId::new("cold-primary", ClientEpoch(3)),
        cold_tier_id: "cold-primary-device".to_string(),
        object_locator: "primary-object".to_string(),
        length: 4096,
        checksum: Some(12345),
        state: ColdBackingState::Materialized,
        replicas: vec![ColdBackingReplica {
            owner: ClientRuntimeId::new("cold-replica", ClientEpoch(4)),
            cold_tier_id: "cold-replica-device".to_string(),
            object_locator: "replica-object".to_string(),
        }],
    };

    assert_eq!(
        try_cold_backing_route(pb_cold_backing_route(&route))
            .expect("cold backing should round-trip"),
        route
    );
}

#[test]
fn object_route_round_trip_preserves_namespace_fields() {
    let owner = sample_owner();
    let route = ObjectRoute {
        storage_policy: Some(Box::new(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: vec!["weights/wire".into()],
            data_type: "weight".into(),
        })),
        key: ObjectKey::new("tenant-a::key-a"),
        namespace: Some(NamespaceScope::with_defaults(Some("tenant-a"), None, None)),
        logical_key: Some("key-a".to_string()),
        canonical_key: Some("tenant-a/default/default/key-a".to_string()),
        sharing_scope: Some("tenant-a".to_string()),
        qos_tier: Some("default".to_string()),
        version: RouteVersion(3),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner,
            segment_name: SegmentName::new("segment-a"),
            allocation_id: Some(91),
            offset: Some(128),
            segment_offset: 64,
            length: 16,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    };

    assert_eq!(
        try_object_route(pb_object_route(&route)).expect("route should round-trip"),
        route
    );
}

#[test]
fn fail_stream_session_marks_session_closed_and_drains_waiters() {
    let (sender, _receiver) = mpsc::channel(1);
    let (reply_tx, reply_rx) = oneshot::channel();
    let session = Arc::new(ControlStreamSession {
        sender,
        pending: Arc::new(Mutex::new(BTreeMap::from([(7, reply_tx)]))),
        next_request_id: 7.into(),
        closed: false.into(),
    });

    fail_stream_session(&session, "stream exploded".to_string());

    let error = reply_rx
        .blocking_recv()
        .expect("pending waiter should receive a result")
        .expect_err("failed session should surface store error");
    assert!(matches!(error, StoreError::Transport(_)));
    assert!(session.closed.load(Ordering::Relaxed));
    assert!(session.pending.lock().is_empty());
}

#[test]
fn control_plane_client_short_circuits_empty_batches_and_rejects_bad_uris() {
    let client = ControlPlaneClient::new().expect("control plane client should build");
    let lease = sample_lease("not a valid uri");
    let authority = ClientStableId::new("authority");
    let owner = sample_owner();

    assert!(client
        .batch_get_routes(&lease, "ns", &authority, &[])
        .expect("empty route get should short-circuit")
        .is_empty());
    assert!(client
        .batch_compare_and_swap_routes(&lease, "ns", &authority, &[])
        .expect("empty cas should short-circuit")
        .is_empty());
    assert!(client
        .batch_replace_routes(&lease, "ns", &authority, &[])
        .expect("empty replace should short-circuit")
        .is_empty());
    assert!(client
        .batch_reserve_any(&lease, &owner, &[])
        .expect("empty reserve_any should short-circuit")
        .is_empty());
    assert!(client
        .batch_reserve_specific(&lease, &owner, &[])
        .expect("empty reserve_specific should short-circuit")
        .is_empty());
    assert!(client
        .batch_release(&lease, &owner, &[])
        .expect("empty release should short-circuit")
        .is_empty());

    let error = client
        .batch_get_routes(&lease, "ns", &authority, &[ObjectKey::new("bad-key")])
        .expect_err("invalid control uri should fail");
    assert!(matches!(error, StoreError::Transport(_)));
}

#[test]
fn route_get_preserves_delete_marker_over_control_plane_transport() {
    let authority = Arc::new(TestAuthority::default());
    authority
        .delete_versions
        .lock()
        .insert("deleted".to_string(), RouteVersion(43));
    authority.insert(sample_route("live", 44, &sample_owner()));
    let mut handle = ControlPlaneHandle::spawn(
        "127.0.0.1",
        authority,
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
    )
    .expect("control plane server should start");
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let response = mooncake_store_route::RouteControlTransport::send_route_control(
        &client,
        &sample_lease(handle.address()),
        mooncake_store_route::RouteControlRequest::BatchGet {
            namespace: "ns-a".to_string(),
            authority: ClientStableId::new("authority"),
            keys: vec![ObjectKey::new("deleted"), ObjectKey::new("live")],
        },
    )
    .expect("route records should cross the control plane");
    let mooncake_store_route::RouteControlResponse::BatchGet(records) = response else {
        panic!("expected route records");
    };
    assert_eq!(records.len(), 2);
    let deleted = records[0].as_ref().expect("deleted record should decode");
    assert!(deleted.route.is_none());
    assert_eq!(deleted.delete_version, Some(RouteVersion(43)));
    let live = records[1].as_ref().expect("live record should decode");
    assert_eq!(
        live.route.as_ref().map(|route| route.version),
        Some(RouteVersion(44))
    );
    assert_eq!(live.delete_version, None);
    handle.shutdown();
}

#[test]
fn route_contains_overlaps_remote_presence_authorities() {
    use mooncake_store_route::RouteMembershipProvider;
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    struct Membership(Vec<ClientLease>);
    impl RouteMembershipProvider for Membership {
        fn live_clients(
            &self,
            _: bool,
            _: &'static str,
        ) -> mooncake_store_core::Result<Vec<ClientLease>> {
            Ok(self.0.clone())
        }
        fn reconcile_suspects(&self, _: &[ClientLease]) {}
        fn is_suspect(&self, _: &ClientRuntimeId) -> bool {
            false
        }
        fn mark_suspect(&self, _: ClientRuntimeId, _: Instant, _: Option<&ClientLease>) {}
        fn clear_suspect(&self, _: &ClientRuntimeId) {}
    }

    let gate = Arc::new(PresenceGate::default());
    let mut handles = Vec::new();
    let mut leases = Vec::new();
    for index in 0..2 {
        let authority = Arc::new(TestAuthority {
            presence_gate: Some(gate.clone()),
            ..TestAuthority::default()
        });
        authority.insert(sample_route("overlap-live", 7, &sample_owner()));
        let handle = ControlPlaneHandle::spawn(
            "127.0.0.1",
            authority,
            Arc::new(TestAllocator::default()),
            Arc::new(TestEviction::default()),
        )
        .expect("authority should start");
        let mut lease = sample_lease(handle.address());
        lease
            .endpoints
            .labels
            .insert("route".to_string(), "true".to_string());
        lease.runtime = ClientRuntimeId::new(format!("overlap-authority-{index}"), ClientEpoch(1));
        leases.push(lease);
        handles.push(handle);
    }
    let mut observer = sample_lease("127.0.0.1:1");
    observer.runtime = ClientRuntimeId::new("overlap-observer", ClientEpoch(1));
    let directory = mooncake_store_route::build_embedded_wrh_route_directory(
        2,
        1024 * 1024,
        Arc::new(InMemoryMetadataBackend::new()),
        None,
        &observer,
        Arc::new(ControlPlaneClient::new().expect("client should build")),
        Arc::new(Membership(leases)),
    );
    let result = directory
        .contains_object_routes_bounded(
            &observer,
            &[
                ObjectKey::new("overlap-live"),
                ObjectKey::new("overlap-missing"),
                ObjectKey::new("overlap-live"),
            ],
        )
        .expect("contains should complete");
    assert_eq!(result, vec![true, false, true]);
    assert!(
        gate.state.lock().2,
        "both remote presence requests must enter before either is released"
    );
    for handle in &mut handles {
        handle.shutdown();
    }
}

#[test]
fn route_control_batch_preserves_order_and_individual_errors() {
    use mooncake_store_route::{RouteControlRequest, RouteControlResponse, RouteControlTransport};

    let authority = Arc::new(TestAuthority::default());
    authority.insert(sample_route("batch-live", 9, &sample_owner()));
    authority
        .delete_versions
        .lock()
        .insert("batch-deleted".to_string(), RouteVersion(10));
    let mut handle = ControlPlaneHandle::spawn(
        "127.0.0.1",
        authority,
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
    )
    .expect("authority should start");
    let client = ControlPlaneClient::new().expect("client should build");
    let lease = sample_lease(handle.address());
    let contains = |keys: &[&str]| RouteControlRequest::BatchContains {
        namespace: "ns".to_string(),
        authority: lease.runtime.stable_id.clone(),
        keys: keys.iter().map(|key| ObjectKey::new(*key)).collect(),
        include_presence: false,
    };
    assert!(client.send_route_control_batch(Vec::new()).is_empty());
    let single = client.send_route_control_batch(vec![(lease.clone(), contains(&[]))]);
    assert!(
        matches!(single.as_slice(), [Ok(RouteControlResponse::BatchContains(items))] if items.is_empty())
    );
    let requests = vec![
        (
            lease.clone(),
            contains(&["batch-live", "missing", "batch-live"]),
        ),
        (
            sample_lease("invalid control uri"),
            contains(&["batch-live"]),
        ),
        (
            lease.clone(),
            RouteControlRequest::BatchGet {
                namespace: "ns".to_string(),
                authority: lease.runtime.stable_id.clone(),
                keys: vec![ObjectKey::new("batch-deleted")],
            },
        ),
    ];
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime should build");
    let mut responses = runtime
        .block_on(async { client.send_route_control_batch(requests) })
        .into_iter();
    let RouteControlResponse::BatchContains(items) = responses.next().unwrap().unwrap() else {
        panic!("first response should contain existence results");
    };
    assert_eq!(
        items
            .into_iter()
            .collect::<mooncake_store_core::Result<Vec<_>>>()
            .unwrap(),
        vec![true, false, true]
    );
    assert!(matches!(
        responses.next().unwrap(),
        Err(StoreError::Transport(_))
    ));
    let RouteControlResponse::BatchGet(records) = responses.next().unwrap().unwrap() else {
        panic!("last response should contain route records");
    };
    assert_eq!(
        records[0].as_ref().unwrap().delete_version,
        Some(RouteVersion(10))
    );
    assert!(responses.next().is_none());
    handle.shutdown();
}

#[test]
fn route_control_batch_limits_inflight_authorities_to_eight() {
    use mooncake_store_route::{RouteControlRequest, RouteControlResponse, RouteControlTransport};

    let gate = Arc::new(BatchGate::default());
    let mut handles = Vec::new();
    let mut requests = Vec::new();
    for index in 0..10 {
        let authority = Arc::new(TestAuthority {
            batch_gate: Some(gate.clone()),
            ..TestAuthority::default()
        });
        authority.insert(sample_route("bounded-live", index + 1, &sample_owner()));
        let handle = ControlPlaneHandle::spawn(
            "127.0.0.1",
            authority,
            Arc::new(TestAllocator::default()),
            Arc::new(TestEviction::default()),
        )
        .expect("authority should start");
        requests.push((
            sample_lease(handle.address()),
            RouteControlRequest::BatchContains {
                namespace: "bounded".to_string(),
                authority: ClientStableId::new(format!("bounded-{index}")),
                keys: vec![ObjectKey::new("bounded-live")],
                include_presence: true,
            },
        ));
        handles.push(handle);
    }
    let client = ControlPlaneClient::new().expect("client should build");
    let responses = client.send_route_control_batch(requests);
    assert_eq!(responses.len(), 10);
    for (index, response) in responses.into_iter().enumerate() {
        let RouteControlResponse::BatchGetPresence(records) = response.unwrap() else {
            panic!("expected presence response");
        };
        assert_eq!(
            records[0].as_ref().unwrap().live_version,
            Some(RouteVersion(index as u64 + 1))
        );
    }
    assert_eq!(
        gate.state.lock().1,
        8,
        "exactly eight authority requests should overlap"
    );
    for handle in &mut handles {
        handle.shutdown();
    }
}

#[test]
fn legacy_contains_stream_reply_is_unsupported_for_presence() {
    let authority = Arc::new(TestAuthority::default());
    authority.insert(sample_route("legacy-live", 6, &sample_owner()));
    let mut handle = ControlPlaneHandle::spawn_legacy_contains(
        "127.0.0.1",
        authority,
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
    )
    .expect("legacy control plane server should start");
    let client = ControlPlaneClient::new().expect("control plane client should start");
    let response = mooncake_store_route::RouteControlTransport::send_route_control(
        &client,
        &sample_lease(handle.address()),
        mooncake_store_route::RouteControlRequest::BatchContains {
            namespace: "ns-a".to_string(),
            authority: ClientStableId::new("authority"),
            keys: vec![ObjectKey::new("legacy-live")],
            include_presence: true,
        },
    )
    .expect("legacy contains reply should cross the control stream");
    let mooncake_store_route::RouteControlResponse::BatchGetPresence(mut records) = response else {
        panic!("expected presence response");
    };
    assert_eq!(records.len(), 1);
    let error = records
        .pop()
        .expect("legacy presence item")
        .expect_err("legacy boolean must not decode as presence");
    assert!(matches!(error, StoreError::Unsupported(_)));
    assert!(
        error
            .to_string()
            .contains("legacy contains reply without presence"),
        "unexpected legacy presence error: {error}"
    );
    handle.shutdown();
}

#[test]
fn control_plane_server_direct_paths_cover_validation_and_stream_dispatch() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));
    let service = GrpcControlPlaneService::new(Some(authority), allocator, eviction.clone());
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime should start");

    runtime.block_on(async {
        let metrics = Arc::new(RecordingMetrics::default());
        init_peer_rpc_metrics_sink(|| metrics.clone());

        let protected_keys = vec!["unary-create-a".to_string(), "unary-create-b".to_string()];
        let unary_any = service
            .batch_reserve_any(Request::new(pb::BatchReserveAnyRequest {
                owner: Some(pb_runtime_id(&owner)),
                length_bytes: vec![11, 22],
                pending_publication: true,
                protected_keys: protected_keys.clone(),
            }))
            .await
            .expect("unary protected reserve_any should succeed")
            .into_inner();
        assert_eq!(unary_any.replies.len(), 2);
        assert!(unary_any.replies.iter().all(|reply| reply.error.is_none()));

        let unary_specific = service
            .batch_reserve_specific(Request::new(pb::BatchReserveSpecificRequest {
                owner: Some(pb_runtime_id(&owner)),
                entries: vec![pb::ReserveSpecificEntry {
                    segment_name: "unary-segment".to_string(),
                    length_bytes: 33,
                }],
                pending_publication: false,
                protected_keys,
            }))
            .await
            .expect("unary protected reserve_specific should succeed")
            .into_inner();
        assert_eq!(unary_specific.replies.len(), 1);
        assert!(unary_specific.replies[0].error.is_none());

        let get_reply = service
            .get_route(Request::new(pb::GetRouteRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                key: "alpha".to_string(),
            }))
            .await
            .expect("unary get_route should succeed")
            .into_inner();
        assert!(get_reply.route.is_some());

        let valid_route = sample_route("beta", 1, &owner);
        let valid_cas_reply = service
            .compare_and_swap_route(Request::new(pb::CompareAndSwapRouteRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                key: "beta".to_string(),
                expected_version: None,
                next: Some(pb_object_route(&valid_route)),
            }))
            .await
            .expect("valid compare_and_swap_route should reply")
            .into_inner();
        assert!(valid_cas_reply.error.is_none());

        let invalid_route = pb::ObjectRoute {
            storage_policy: None,
            key: "broken".to_string(),
            version: 9,
            state: pb_route_state(RouteState::Active),
            compatibility: None,
            replicas: vec![],
            tenant: String::new(),
            domain: String::new(),
            object_set: String::new(),
            logical_key: String::new(),
            canonical_key: String::new(),
            sharing_scope: String::new(),
            qos_tier: String::new(),
            cold_backing: None,
            nof_backing: None,
        };

        let cas_reply = service
            .compare_and_swap_route(Request::new(pb::CompareAndSwapRouteRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                key: "broken".to_string(),
                expected_version: None,
                next: Some(invalid_route.clone()),
            }))
            .await
            .expect("compare_and_swap_route should reply")
            .into_inner();
        assert!(cas_reply.error.is_some());

        let first_page = service
            .list_routes_by_replica_owner(Request::new(pb::ListRoutesByReplicaOwnerRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                owner: Some(pb_runtime_id(&owner)),
                cursor: None,
                limit: 1,
                snapshot_epoch: None,
            }))
            .await
            .expect("first owner route page should reply")
            .into_inner();
        assert_eq!(first_page.routes.len(), 1);
        assert_eq!(first_page.routes[0].key, "alpha");
        assert_eq!(first_page.next_cursor.as_deref(), Some("alpha"));

        let second_page = service
            .list_routes_by_replica_owner(Request::new(pb::ListRoutesByReplicaOwnerRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                owner: Some(pb_runtime_id(&owner)),
                cursor: first_page.next_cursor,
                limit: 1,
                snapshot_epoch: None,
            }))
            .await
            .expect("second owner route page should reply")
            .into_inner();
        assert_eq!(second_page.routes.len(), 1);
        assert_eq!(second_page.routes[0].key, "beta");
        assert_eq!(second_page.next_cursor, None);

        let list_error = service
            .list_routes_by_replica_owner(Request::new(pb::ListRoutesByReplicaOwnerRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                owner: None,
                cursor: None,
                limit: 0,
                snapshot_epoch: None,
            }))
            .await
            .expect_err("missing owner should be rejected");
        assert_eq!(list_error.code(), tonic::Code::InvalidArgument);

        let batch_cas = service
            .batch_compare_and_swap_routes(Request::new(pb::BatchCompareAndSwapRoutesRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                entries: vec![pb::RouteCasEntry {
                    key: "broken".to_string(),
                    expected_version: None,
                    next: Some(invalid_route.clone()),
                }],
            }))
            .await
            .expect("batch cas should reply")
            .into_inner();
        assert_eq!(batch_cas.replies.len(), 1);
        assert!(batch_cas.replies[0].error.is_some());

        let replace = service
            .replace_route(Request::new(pb::ReplaceRouteRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                key: "broken".to_string(),
                next: Some(invalid_route.clone()),
            }))
            .await
            .expect("replace should reply")
            .into_inner();
        assert!(replace.error.is_some());

        let batch_replace = service
            .batch_replace_routes(Request::new(pb::BatchReplaceRoutesRequest {
                namespace: "ns-a".to_string(),
                authority: "authority".to_string(),
                entries: vec![pb::RouteReplaceEntry {
                    key: "broken".to_string(),
                    next: Some(invalid_route),
                    delete_version: None,
                }],
            }))
            .await
            .expect("batch replace should reply")
            .into_inner();
        assert_eq!(batch_replace.replies.len(), 1);
        assert!(batch_replace.replies[0].error.is_some());

        let reserve_any = service
            .reserve_any(Request::new(pb::ReserveAnyRequest {
                owner: None,
                length_bytes: 64,
                pending_publication: false,
            }))
            .await
            .expect("reserve_any should reply")
            .into_inner();
        assert!(reserve_any.error.is_some());

        let reserve_any_error = service
            .batch_reserve_any(Request::new(pb::BatchReserveAnyRequest {
                owner: None,
                length_bytes: vec![8, 16],
                pending_publication: false,
                protected_keys: Vec::new(),
            }))
            .await
            .expect_err("batch reserve_any requires owner");
        assert_eq!(reserve_any_error.code(), tonic::Code::InvalidArgument);

        let reserve_specific = service
            .reserve_specific(Request::new(pb::ReserveSpecificRequest {
                owner: None,
                segment_name: "segment-a".to_string(),
                length_bytes: 32,
                pending_publication: false,
            }))
            .await
            .expect("reserve_specific should reply")
            .into_inner();
        assert!(reserve_specific.error.is_some());

        let reserve_specific_error = service
            .batch_reserve_specific(Request::new(pb::BatchReserveSpecificRequest {
                owner: None,
                entries: vec![pb::ReserveSpecificEntry {
                    segment_name: "segment-a".to_string(),
                    length_bytes: 32,
                }],
                pending_publication: false,
                protected_keys: Vec::new(),
            }))
            .await
            .expect_err("batch reserve_specific requires owner");
        assert_eq!(reserve_specific_error.code(), tonic::Code::InvalidArgument);

        let release = service
            .release(Request::new(pb::ReleaseRequest {
                owner: None,
                segment_name: "segment-a".to_string(),
                offset_bytes: 0,
                length_bytes: 8,
                allocation_id: 0,
            }))
            .await
            .expect("release should reply")
            .into_inner();
        assert!(release.error.is_some());

        let release_error = service
            .batch_release(Request::new(pb::BatchReleaseRequest {
                owner: None,
                entries: vec![pb::ReleaseEntry {
                    segment_name: "segment-a".to_string(),
                    offset_bytes: 0,
                    length_bytes: 8,
                    allocation_id: 0,
                }],
            }))
            .await
            .expect_err("batch release requires owner");
        assert_eq!(release_error.code(), tonic::Code::InvalidArgument);

        let hit_reply = service
            .batch_report_route_hits(Request::new(pb::BatchReportRouteHitsRequest {
                keys: vec!["alpha".to_string(), "beta".to_string()],
            }))
            .await
            .expect("batch report route hits should reply")
            .into_inner();
        assert_eq!(hit_reply.accepted, 2);
        assert_eq!(eviction.reported.lock().len(), 2);

        let track_reply = service
            .batch_track_replica_routes(Request::new(pb::BatchTrackReplicaRoutesRequest {
                routes: vec![pb_object_route(&sample_route("delta", 4, &owner))],
            }))
            .await
            .expect("batch track routes should reply")
            .into_inner();
        assert_eq!(track_reply.accepted, 1);
        assert_eq!(eviction.reported.lock().len(), 3);

        {
            let events = metrics.events.lock();
            assert!(events.contains(&MetricEvent::RequestBytes(
                "storage_owner_report_route_hits",
                "read",
                32
            )));
            assert!(events.contains(&MetricEvent::RequestBytes(
                "storage_owner_track_replica_routes",
                "write",
                16
            )));
            assert!(events.contains(&MetricEvent::TransportBytes("read", 32)));
            assert!(events.contains(&MetricEvent::TransportBytes("write", 16)));
            assert!(events.contains(&MetricEvent::TransportOperation("read", "ok")));
            assert!(events.contains(&MetricEvent::TransportOperation("write", "ok")));
            assert!(events.contains(&MetricEvent::ChecksumValidations(2)));
            assert!(events
                .iter()
                .any(|event| matches!(event, MetricEvent::ReplicationPublish("ok", _))));
        }

        let stream_reply = handle_control_stream_request(
            &service,
            pb::ControlStreamRequest {
                request_id: 99,
                body: None,
            },
        )
        .await;
        assert_eq!(stream_reply.request_id, 99);
        assert!(stream_reply.error.is_some());
        assert!(stream_reply.body.is_none());

        let hit_stream_reply = handle_control_stream_request(
            &service,
            pb::ControlStreamRequest {
                request_id: 100,
                body: Some(pb::control_stream_request::Body::EvictionReportRouteHits(
                    pb::BatchReportRouteHitsRequest {
                        keys: vec!["gamma".to_string()],
                    },
                )),
            },
        )
        .await;
        let pb::control_stream_reply::Body::EvictionReportRouteHits(body) = hit_stream_reply
            .body
            .expect("hit stream reply should include body")
        else {
            panic!("unexpected hit stream reply body");
        };
        assert_eq!(body.accepted, 1);

        let track_stream_reply = handle_control_stream_request(
            &service,
            pb::ControlStreamRequest {
                request_id: 101,
                body: Some(
                    pb::control_stream_request::Body::EvictionTrackReplicaRoutes(
                        pb::BatchTrackReplicaRoutesRequest {
                            routes: vec![pb_object_route(&sample_route("omega", 1, &owner))],
                        },
                    ),
                ),
            },
        )
        .await;
        let pb::control_stream_reply::Body::EvictionTrackReplicaRoutes(body) = track_stream_reply
            .body
            .expect("track stream reply should include body")
        else {
            panic!("unexpected track stream reply body");
        };
        assert_eq!(body.accepted, 1);
    });
}

#[test]
fn owner_route_rpc_defaults_and_clamps_page_limit() {
    let authority = Arc::new(TestAuthority::default());
    let owner = sample_owner();
    for index in 0..=mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE {
        authority.insert(sample_route(&format!("route-{index:04}"), 1, &owner));
    }
    let service = GrpcControlPlaneService::new(
        Some(authority),
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
    );
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime should start");

    runtime.block_on(async {
        for limit in [0, u32::MAX] {
            let reply = service
                .list_routes_by_replica_owner(Request::new(pb::ListRoutesByReplicaOwnerRequest {
                    namespace: "ns-a".to_string(),
                    authority: "authority".to_string(),
                    owner: Some(pb_runtime_id(&owner)),
                    cursor: None,
                    limit,
                    snapshot_epoch: None,
                }))
                .await
                .expect("bounded owner route request should reply")
                .into_inner();
            assert_eq!(
                reply.routes.len(),
                mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE
            );
            assert_eq!(
                reply.next_cursor.as_deref(),
                reply.routes.last().map(|route| route.key.as_str())
            );
        }
    });
}

#[test]
fn lost_stream_cas_reply_only_confirms_unchanged_publications() {
    let authority = Arc::new(TestAuthority::default());
    let owner = sample_owner();
    let next = sample_route("alpha", 1, &owner);
    let after_dispatch = authority.clone();
    let handle = ClosingStreamHandle::spawn(
        authority.clone(),
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
        CasFault::DropStreamReply(Some(Box::new(move || {
            // Advance the published route without replacing its allocation.
            let mut published = after_dispatch.routes.lock()["alpha"].clone();
            published.version = RouteVersion(2);
            after_dispatch.insert(published);
            after_dispatch.insert(sample_route("beta", 1, &sample_owner()));
        }))),
    )
    .unwrap();
    let client = ControlPlaneClient::new().unwrap();
    let results = client
        .batch_compare_and_swap_routes(
            &sample_lease(handle.address()),
            "ns-a",
            &ClientStableId::new("authority"),
            &[
                RouteCasRequest {
                    key: next.key.clone(),
                    expected: None,
                    next: Some(next.clone()),
                },
                RouteCasRequest {
                    key: ObjectKey::new("gamma"),
                    expected: None,
                    next: Some(sample_route("gamma", 1, &owner)),
                },
                RouteCasRequest {
                    key: ObjectKey::new("beta"),
                    expected: Some(RouteVersion(1)),
                    next: Some(sample_route("beta", 2, &owner)),
                },
            ],
        )
        .unwrap();
    let routes = authority.routes.lock();
    assert_eq!(routes["alpha"].version, RouteVersion(2));
    assert_eq!(routes["alpha"].replicas, next.replicas);
    assert_eq!(routes["beta"].version, RouteVersion(1));
    assert!(matches!(results[2], Err(StoreError::RouteCasUnknown(_))));
    assert!(matches!(results[0], Err(StoreError::RouteCasUnknown(_))));
    assert!(results[1].as_ref().unwrap().applied);
}

#[test]
fn lost_unary_cas_reply_confirms_put_but_not_delete() {
    let authority = Arc::new(TestAuthority::default());
    let owner = sample_owner();
    authority.insert(sample_route("old", 1, &owner));
    let handle = ClosingStreamHandle::spawn(
        authority.clone(),
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
        CasFault::DropUnaryReply,
    )
    .unwrap();
    let results = ControlPlaneClient::new()
        .unwrap()
        .batch_compare_and_swap_routes(
            &sample_lease(handle.address()),
            "ns-a",
            &ClientStableId::new("authority"),
            &[
                RouteCasRequest {
                    key: ObjectKey::new("old"),
                    expected: Some(RouteVersion(1)),
                    next: None,
                },
                RouteCasRequest {
                    key: ObjectKey::new("new"),
                    expected: None,
                    next: Some(sample_route("new", 1, &owner)),
                },
            ],
        )
        .unwrap();
    assert!(!authority.routes.lock().contains_key("old"));
    assert!(matches!(results[0], Err(StoreError::RouteCasUnknown(_))));
    assert!(results[1].as_ref().unwrap().applied);
}

fn publish_with_fault(
    authority: Arc<TestAuthority>,
    fault: CasFault,
    keys: &[&str],
) -> mooncake_store_core::Result<Vec<mooncake_store_core::Result<CasResult>>> {
    let handle = ClosingStreamHandle::spawn(
        authority,
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
        fault,
    )
    .unwrap();
    let requests = keys
        .iter()
        .map(|key| RouteCasRequest {
            key: ObjectKey::new(*key),
            expected: None,
            next: Some(sample_route(key, 2, &sample_owner())),
        })
        .collect::<Vec<_>>();
    ControlPlaneClient::new()
        .unwrap()
        .batch_compare_and_swap_routes(
            &sample_lease(handle.address()),
            "ns-a",
            &ClientStableId::new("authority"),
            &requests,
        )
}

#[test]
fn route_cas_confirmation_respects_delete_marker_version() {
    let authority = Arc::new(TestAuthority::default());
    let keys = ["older", "equal", "newer"];
    for (key, version) in keys.into_iter().zip(1..=3) {
        authority
            .delete_versions
            .lock()
            .insert(key.into(), RouteVersion(version));
    }
    let results = publish_with_fault(authority, CasFault::DropUnaryReply, &keys).unwrap();
    assert!(results[0].as_ref().unwrap().applied);
    assert!(matches!(results[1], Err(StoreError::RouteCasUnknown(_))));
    assert!(matches!(results[2], Err(StoreError::RouteCasUnknown(_))));
}

#[test]
fn route_cas_truncated_reply_confirms_applied_publications() {
    let authority = Arc::new(TestAuthority::default());
    let results =
        publish_with_fault(authority.clone(), CasFault::TruncateUnaryReply, &["a", "b"]).unwrap();
    assert_eq!(results.len(), 2);
    assert!(results
        .iter()
        .all(|result| result.as_ref().unwrap().applied));
    assert_eq!(authority.batch_reads.load(Ordering::SeqCst), 1);
}

#[test]
fn route_cas_failed_confirmation_reads_only_once() {
    let authority = Arc::new(TestAuthority::default());
    let result = publish_with_fault(authority.clone(), CasFault::DropAllReplies, &["a"]);
    assert!(authority.routes.lock().contains_key("a"));
    assert_eq!(authority.batch_reads.load(Ordering::SeqCst), 1);
    assert!(matches!(result, Err(StoreError::RouteCasUnknown(cause))
        if matches!(*cause, StoreError::Transport(_))));
}

#[test]
fn control_plane_client_falls_back_to_unary_when_streaming_is_disabled() {
    let authority = Arc::new(TestAuthority::default());
    let allocator = Arc::new(TestAllocator::default());
    let eviction = Arc::new(TestEviction::default());
    let owner = sample_owner();
    authority.insert(sample_route("alpha", 1, &owner));

    let mut handle = ClosingStreamHandle::spawn(
        authority.clone(),
        allocator.clone(),
        eviction.clone(),
        CasFault::DisableStream,
    )
    .expect("closing stream server should start");
    let lease = sample_lease(handle.address());
    let client = ControlPlaneClient::new().expect("control plane client should build");
    let authority_id = ClientStableId::new("authority");

    let get_results = client
        .batch_get_routes(&lease, "ns-a", &authority_id, &[ObjectKey::new("alpha")])
        .expect("fallback batch get should succeed");
    assert_eq!(get_results.len(), 1);
    assert!(get_results[0]
        .as_ref()
        .expect("route decode should succeed")
        .is_some());

    let cas_results = client
        .batch_compare_and_swap_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[RouteCasRequest {
                key: ObjectKey::new("alpha"),
                expected: Some(RouteVersion(1)),
                next: Some(sample_route("alpha", 2, &owner)),
            }],
        )
        .expect("fallback cas should succeed");
    assert!(cas_results[0].as_ref().expect("cas should decode").applied);

    let listed = client
        .list_routes_by_replica_owner(&lease, "ns-a", &authority_id, &owner)
        .expect("fallback list should succeed");
    assert_eq!(listed.len(), 1);

    let replace_results = client
        .batch_replace_routes(
            &lease,
            "ns-a",
            &authority_id,
            &[RouteCasRequest {
                key: ObjectKey::new("alpha"),
                expected: None,
                next: Some(sample_route("alpha", 3, &owner)),
            }],
        )
        .expect("fallback replace should succeed");
    assert!(replace_results[0].is_ok());

    let reserve_any = client
        .batch_reserve_any(&lease, &owner, &[8, 16])
        .expect("fallback reserve_any should succeed");
    assert_eq!(reserve_any.len(), 2);
    assert!(reserve_any.iter().all(|item| item.is_ok()));

    let reserve_specific = client
        .batch_reserve_specific(
            &lease,
            &owner,
            &[ReserveSpecificOp {
                segment_name: SegmentName::new("segment-z"),
                length_bytes: 24,
            }],
        )
        .expect("fallback reserve_specific should succeed");
    assert_eq!(reserve_specific.len(), 1);
    assert!(reserve_specific[0].is_ok());

    let release = client
        .batch_release(
            &lease,
            &owner,
            &[ReleaseOp {
                segment_name: SegmentName::new("segment-z"),
                offset_bytes: 4_096,
                length_bytes: 24,
                allocation_id: reserve_specific[0]
                    .as_ref()
                    .expect("fallback reserve_specific should return a reservation")
                    .allocation_id,
            }],
        )
        .expect("fallback release should succeed");
    assert!(release[0].is_ok());
    assert_eq!(allocator.released.lock().len(), 1);
    assert_eq!(allocator.released.lock()[0].allocation_id, 4_097);

    assert_eq!(
        client
            .batch_report_route_hits(&lease, &[ObjectKey::new("alpha")])
            .expect("fallback hit reporting should succeed"),
        1
    );
    assert_eq!(
        client
            .batch_track_replica_routes(&lease, &[sample_route("track-alpha", 5, &owner)])
            .expect("fallback route tracking should succeed"),
        1
    );
    assert_eq!(eviction.reported.lock().len(), 2);
    let delete_route = sample_route("delete-fallback", 1, &owner);
    let delete_replica = delete_route
        .replicas
        .first()
        .expect("sample route should have one replica");
    let delete_entry = super::DeletePendingEntry {
        route_key: delete_route.key.clone(),
        identity: Some(AllocationRouteIdentity {
            owner: owner.clone(),
            segment_name: delete_replica.segment_name.clone(),
            offset_bytes: delete_replica.segment_offset,
            length_bytes: delete_replica.length,
            allocation_id: delete_replica
                .allocation_id
                .expect("sample route should carry allocation generation"),
        }),
        cold_backing: None,
        reclaim_grace_ms: 0,
        prepare_only: false,
        expected_route_version: Some(delete_route.version),
    };
    assert_eq!(
        client
            .batch_notify_delete_pending(&lease, std::slice::from_ref(&delete_entry))
            .expect("fallback delete notification should succeed"),
        1
    );
    assert_eq!(eviction.delete_pending.lock().as_slice(), &[delete_entry]);

    client.clear_channels();
    assert_eq!(client.active_stream_sessions(), 0);
    drop(client);
    handle.shutdown();
}

struct LegacyOnlyAllocator;

impl AllocatorService for LegacyOnlyAllocator {
    fn reserve_any(
        &self,
        _owner: &ClientRuntimeId,
        _length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        Err(StoreError::Unsupported("test allocator".to_string()))
    }

    fn reserve_specific(
        &self,
        _owner: &ClientRuntimeId,
        _segment_name: &SegmentName,
        _length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        Err(StoreError::Unsupported("test allocator".to_string()))
    }

    fn release(
        &self,
        _owner: &ClientRuntimeId,
        _segment_name: &SegmentName,
        _offset_bytes: u64,
        _length_bytes: u64,
        _allocation_id: u64,
    ) -> mooncake_store_core::Result<()> {
        Err(StoreError::Unsupported("test allocator".to_string()))
    }
}

struct GatedRpcAllocator {
    inner: TestAllocator,
    entered: std::sync::mpsc::Sender<()>,
    gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl GatedRpcAllocator {
    fn wait_for_release(&self) {
        self.entered
            .send(())
            .expect("test should observe allocator entry");
        let (lock, ready) = &*self.gate;
        let mut released = lock.lock().expect("allocator gate should lock");
        while !*released {
            released = ready.wait(released).expect("allocator gate should wait");
        }
    }
}

impl AllocatorService for GatedRpcAllocator {
    fn reserve_any(
        &self,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        self.wait_for_release();
        self.inner.reserve_any(owner, length_bytes)
    }

    fn reserve_specific(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> mooncake_store_core::Result<SegmentReservation> {
        self.wait_for_release();
        self.inner
            .reserve_specific(owner, segment_name, length_bytes)
    }

    fn release(
        &self,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
        allocation_id: u64,
    ) -> mooncake_store_core::Result<()> {
        self.inner.release(
            owner,
            segment_name,
            offset_bytes,
            length_bytes,
            allocation_id,
        )
    }
}

#[test]
fn allocator_reservation_rpcs_preserve_unrelated_route_rpc_progress() {
    with_env_var(CONTROL_PLANE_SERVER_THREADS_ENV, Some("1"), || {
        let mut observed = Vec::new();
        for operation in 0..4 {
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
            let allocator = Arc::new(GatedRpcAllocator {
                inner: TestAllocator::default(),
                entered: entered_tx,
                gate: gate.clone(),
            });
            let authority = Arc::new(TestAuthority::default());
            let owner = sample_owner();
            authority.insert(sample_route("unrelated-route", 1, &owner));
            let mut handle = ControlPlaneHandle::spawn(
                "127.0.0.1",
                authority,
                allocator,
                Arc::new(TestEviction::default()),
            )
            .expect("server should start");
            let lease = sample_lease(handle.address());
            let client = ControlPlaneClient::with_request_timeout(Duration::from_millis(300))
                .expect("client should start");
            let authority_id = ClientStableId::new("authority");
            let keys = [ObjectKey::new("unrelated-route")];
            client
                .batch_get_routes(&lease, "ns-a", &authority_id, &keys)
                .expect("route channel should warm before allocator blocks");
            let endpoint = format!("http://{}", handle.address());
            let reservation = thread::spawn(move || {
                RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("RPC runtime should start")
                    .block_on(async move {
                        let channel = tonic::transport::Endpoint::from_shared(endpoint)
                            .expect("endpoint should parse")
                            .timeout(Duration::from_secs(5))
                            .connect()
                            .await
                            .expect("RPC channel should connect");
                        let mut rpc =
                            pb::control_plane_service_client::ControlPlaneServiceClient::new(
                                channel,
                            );
                        let owner = Some(pb_runtime_id(&owner));
                        match operation {
                            0 => rpc
                                .reserve_any(pb::ReserveAnyRequest {
                                    owner,
                                    length_bytes: 16,
                                    pending_publication: false,
                                })
                                .await
                                .map(|_| ()),
                            1 => rpc
                                .batch_reserve_any(pb::BatchReserveAnyRequest {
                                    owner,
                                    length_bytes: vec![16],
                                    pending_publication: false,
                                    protected_keys: Vec::new(),
                                })
                                .await
                                .map(|_| ()),
                            2 => rpc
                                .reserve_specific(pb::ReserveSpecificRequest {
                                    owner,
                                    segment_name: "segment-a".to_string(),
                                    length_bytes: 16,
                                    pending_publication: false,
                                })
                                .await
                                .map(|_| ()),
                            _ => rpc
                                .batch_reserve_specific(pb::BatchReserveSpecificRequest {
                                    owner,
                                    entries: vec![pb::ReserveSpecificEntry {
                                        segment_name: "segment-a".to_string(),
                                        length_bytes: 16,
                                    }],
                                    pending_publication: false,
                                    protected_keys: Vec::new(),
                                })
                                .await
                                .map(|_| ()),
                        }
                    })
            });
            let entered = entered_rx.recv_timeout(Duration::from_secs(3));
            let progress = client.batch_get_routes(&lease, "ns-a", &authority_id, &keys);
            let (lock, ready) = &*gate;
            *lock.lock().expect("gate should lock") = true;
            ready.notify_all();
            let reservation_result = reservation
                .join()
                .expect("reservation thread should finish");
            handle.shutdown();
            assert!(
                entered.is_ok(),
                "allocator operation {operation} must enter its synchronous service"
            );
            assert!(
                reservation_result.is_ok(),
                "reservation {operation} should finish after release: {reservation_result:?}"
            );
            eprintln!(
                "allocator RPC {operation}: unrelated route progress = {}",
                progress.is_ok()
            );
            observed.push((operation, progress));
        }
        assert!(
            observed.iter().all(|(_, result)| result.is_ok()),
            "allocator RPCs must not block unrelated real route RPCs: {observed:?}"
        );
    });
}

#[derive(Default)]
struct RecordingMetrics {
    events: Mutex<Vec<MetricEvent>>,
}

impl PeerRpcMetricsSink for RecordingMetrics {
    fn capture_batch(&self) -> Option<crate::BatchOperationStarter> {
        None
    }

    fn start_operation(&self, _name: &'static str) -> Option<crate::OperationCompletion> {
        None
    }

    fn record(&self, event: MetricEvent) {
        self.events.lock().push(event);
    }
}

#[test]
fn metadata_only_rejects_distributed_route_cas() {
    let service = GrpcControlPlaneService::new(
        None,
        Arc::new(TestAllocator::default()),
        Arc::new(TestEviction::default()),
    );
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let route = sample_route("central", 1, &sample_owner());
    let reply = runtime
        .block_on(
            service.compare_and_swap_route(Request::new(pb::CompareAndSwapRouteRequest {
                namespace: "central".to_owned(),
                authority: "peer".to_owned(),
                key: route.key.0.clone(),
                expected_version: None,
                next: Some(pb_object_route(&route)),
            })),
        )
        .unwrap()
        .into_inner();
    assert!(matches!(
        store_error_from_pb(reply.error.unwrap()),
        StoreError::Unsupported(_)
    ));
}
