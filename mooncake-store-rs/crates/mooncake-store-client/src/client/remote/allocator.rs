//! Requests to a remote storage owner's allocator.
use std::collections::BTreeMap;

use mooncake_store_core::{
    ClientLease, ClientRuntimeId, ObjectKey, Result, SegmentName, SegmentReservation,
    ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY,
};

use super::RemoteAccess;
use crate::client::{
    run_bounded_parallel_jobs, AllocationReleaseRequest, StorageRuntimeReservationRequest,
};
use crate::control_plane::{ReleaseOp, ReserveSpecificOp};

#[derive(Default)]
pub(in crate::client) struct ReservationBatch(BTreeMap<ClientRuntimeId, OwnerBatch>);

struct OwnerBatch {
    lease: ClientLease,
    any_indices: Vec<usize>,
    any_lengths: Vec<u64>,
    specific_indices: Vec<usize>,
    specific_ops: Vec<ReserveSpecificOp>,
}

type Reservations = Result<Vec<Result<SegmentReservation>>>;

pub(in crate::client) struct ReservationResults {
    pub(in crate::client) storage_runtime: ClientRuntimeId,
    pub(in crate::client) any_indices: Vec<usize>,
    pub(in crate::client) any_results: Option<Reservations>,
    pub(in crate::client) specific_indices: Vec<usize>,
    pub(in crate::client) specific_results: Option<Reservations>,
}

impl ReservationBatch {
    pub(in crate::client) fn push(
        &mut self,
        lease: ClientLease,
        index: usize,
        request: &StorageRuntimeReservationRequest,
    ) {
        let batch = self
            .0
            .entry(request.storage_runtime.clone())
            .or_insert_with(|| OwnerBatch {
                lease,
                any_indices: Vec::new(),
                any_lengths: Vec::new(),
                specific_indices: Vec::new(),
                specific_ops: Vec::new(),
            });
        if let Some(segment_name) = &request.segment_name {
            batch.specific_indices.push(index);
            batch.specific_ops.push(ReserveSpecificOp {
                segment_name: segment_name.clone(),
                length_bytes: request.length_bytes,
            });
        } else {
            batch.any_indices.push(index);
            batch.any_lengths.push(request.length_bytes);
        }
    }
}

impl RemoteAccess {
    pub(in crate::client) fn reserve(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        segment: Option<&SegmentName>,
        length: u64,
    ) -> Result<SegmentReservation> {
        let pending = lease
            .compatibility
            .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY);
        match (segment, pending) {
            (Some(name), true) => self
                .rpc
                .reserve_specific_with_pending_publication(lease, owner, name, length),
            (None, true) => self
                .rpc
                .reserve_any_with_pending_publication(lease, owner, length),
            (Some(name), false) => self.rpc.reserve_specific(lease, owner, name, length),
            (None, false) => self.rpc.reserve_any(lease, owner, length),
        }
    }

    /// Keep the two RPC groups independent so one failure can still release the other group's reservations.
    pub(in crate::client) fn reserve_batch(
        &self,
        batch: ReservationBatch,
        protected_keys: &[ObjectKey],
    ) -> Vec<ReservationResults> {
        run_bounded_parallel_jobs(batch.0.into_iter().collect(), 8, |(owner, job)| {
            let pending = job
                .lease
                .compatibility
                .supports(ALLOCATION_LIFECYCLE_CLOCK_CAPABILITY);
            let any_results = (!job.any_lengths.is_empty()).then(|| {
                self.rpc.batch_reserve_any_for_create(
                    &job.lease,
                    &owner,
                    &job.any_lengths,
                    pending,
                    protected_keys,
                )
            });
            let specific_results = (!job.specific_ops.is_empty()).then(|| {
                self.rpc.batch_reserve_specific_for_create(
                    &job.lease,
                    &owner,
                    &job.specific_ops,
                    pending,
                    protected_keys,
                )
            });
            ReservationResults {
                storage_runtime: owner,
                any_indices: job.any_indices,
                any_results,
                specific_indices: job.specific_indices,
                specific_results,
            }
        })
    }

    pub(in crate::client) fn release_batch(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        requests: &[AllocationReleaseRequest],
        indices: &[usize],
    ) -> Result<Vec<Result<()>>> {
        let ops = indices
            .iter()
            .map(|&index| {
                let request = &requests[index];
                ReleaseOp {
                    segment_name: request.segment_name.clone(),
                    offset_bytes: request.offset_bytes,
                    length_bytes: request.length_bytes,
                    allocation_id: request.allocation_id,
                }
            })
            .collect::<Vec<_>>();
        self.rpc.batch_release(lease, owner, &ops)
    }
}

impl RemoteAccess {
    pub(in crate::client) fn pin_for_read(
        &self,
        lease: &ClientLease,
        segment_names: Vec<String>,
        segment_offsets: Vec<u64>,
    ) -> mooncake_store_core::Result<u64> {
        self.rpc.pin_for_read(lease, segment_names, segment_offsets)
    }
}
