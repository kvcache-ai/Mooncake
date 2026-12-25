//! Outbound access for the client's storage operations. All adapters share one peer channel pool.
mod allocator;
mod cold;
mod reporting;
pub(super) use reporting::ReportPeers;

pub(super) use crate::control_plane::{
    control_address_label, ColdDeleteTarget, DeletePendingEntry,
};
use crate::control_plane::{
    ColdReclaimResult, ControlPlaneClient, ControlPlaneHandle, ManagedNofRouteAction,
};
pub(super) use allocator::ReservationBatch;
pub(super) use cold::{ColdReadBatch, ColdReadReply};
use mooncake_store_core::{
    ClientLease, ClientRuntimeId, ColdBackingRoute, ObjectKey, ObjectRoute, Result,
};
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct RemoteAccess {
    rpc: Arc<ControlPlaneClient>,
}

impl RemoteAccess {
    pub(super) fn new(rpc: Arc<ControlPlaneClient>) -> Self {
        Self { rpc }
    }

    pub(super) fn batch_notify_delete_pending(
        &self,
        lease: &ClientLease,
        entries: &[DeletePendingEntry],
    ) -> Result<usize> {
        self.rpc.batch_notify_delete_pending(lease, entries)
    }

    pub(super) fn reclaim_cold_backings(
        &self,
        lease: &ClientLease,
        namespace: &str,
        route_key: &ObjectKey,
        targets: &[ColdBackingRoute],
    ) -> Result<Vec<Result<ColdReclaimResult>>> {
        self.rpc.batch_reclaim_cold_backings(
            lease,
            namespace,
            &lease.runtime.stable_id.0,
            route_key,
            targets,
        )
    }

    pub(super) fn transfer_nof_owner_snapshot(
        &self,
        lease: &ClientLease,
        target_id: &str,
        from: &ClientRuntimeId,
        routes: Vec<ObjectRoute>,
    ) -> Result<usize> {
        self.rpc
            .transfer_nof_owner_snapshot(lease, target_id, from, &lease.runtime, routes)
    }

    pub(super) fn manage_nof_backing(
        &self,
        lease: &ClientLease,
        target_id: &str,
        action: ManagedNofRouteAction,
        route: &ObjectRoute,
        length: u64,
        checksum: Option<u64>,
    ) -> Result<ObjectRoute> {
        self.rpc
            .manage_nof_backing(lease, target_id, action, route, length, checksum)
    }

    pub(super) fn submit_migration_task(
        &self,
        lease: &ClientLease,
        request: crate::control_plane::pb::SubmitMigrationTaskRequest,
    ) -> Result<String> {
        self.rpc.submit_migration_task(lease, request)
    }

    pub(super) fn get_migration_execution_status_detail(
        &self,
        lease: &ClientLease,
        request: crate::control_plane::pb::GetMigrationExecutionStatusRequest,
    ) -> Result<crate::control_plane::pb::GetMigrationExecutionStatusReply> {
        self.rpc
            .get_migration_execution_status_detail(lease, request)
    }

    #[cfg(test)]
    pub(super) fn test_rpc(&self) -> &Arc<ControlPlaneClient> {
        &self.rpc
    }
}

/// Only the runtime that opened the listener owns shutdown. Background clones share outbound access.
#[derive(Default)]
pub(super) struct PeerServer(Option<ControlPlaneHandle>);

impl PeerServer {
    pub(super) fn new(handle: ControlPlaneHandle) -> Self {
        Self(Some(handle))
    }

    pub(super) fn shutdown(&mut self, remote: &RemoteAccess) {
        if let Some(mut server) = self.0.take() {
            remote.rpc.clear_channels();
            server.shutdown();
        }
    }
}
