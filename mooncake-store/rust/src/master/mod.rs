// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Typed MasterClient RPCs on [`MooncakeStore`]. These operate on metadata.
//! In particular, a put start/end pair does not transfer any data.
//! Use the existing high-level put/get methods for ordinary object I/O.
//!
//! A batch returns one status per input, including errors. Weight operations
//! preserve both the outer RPC error and the inner management result.
//! Methods ending in `_for_tenant` take the explicit C++ tenant overload.
//! A read-only replica lookup never grants a lease.

mod codec;
mod types;

use std::collections::HashMap;
use std::ffi::{c_void, CStr};

use crate::{store::ffi, MooncakeStore, StoreError};
use codec::{Decode, Encode};
pub use types::*;

/// A transport, binding or Master error. Native error codes are preserved.
pub type RpcResult<T> = Result<T, StoreError>;

unsafe extern "C" fn reserve(context: *mut c_void, size: usize) -> *mut u8 {
    // SAFETY: the synchronous call below exclusively borrows this Vec.
    let out = unsafe { &mut *context.cast::<Vec<u8>>() };
    if out.try_reserve_exact(size).is_err() {
        return std::ptr::null_mut();
    }
    out.resize(size, 0);
    out.as_mut_ptr()
}

impl MooncakeStore {
    fn master_call<T: Decode>(
        &self,
        name: &'static str,
        method: &CStr,
        args: &[u8],
    ) -> RpcResult<T> {
        #[cfg(feature = "link")]
        let call = ffi::mooncake_store_master_rpc_v1;
        #[cfg(all(feature = "dlopen", not(feature = "link")))]
        let call = ffi::master_rpc()?.ok_or(StoreError::NullHandle)?;

        let mut out = Vec::<u8>::new();
        // SAFETY: the handle is live and all borrowed arguments outlive the
        // synchronous native operation, including the result buffer callback.
        let rc = unsafe {
            call(
                self.handle,
                method.as_ptr(),
                args.as_ptr(),
                args.len(),
                Some(reserve),
                std::ptr::from_mut(&mut out).cast(),
            )
        };
        if rc != 0 {
            return Err(StoreError::OperationFailed(rc));
        }
        let mut bytes = out.as_slice();
        T::decode(&mut bytes)
            .filter(|_| bytes.is_empty())
            .ok_or(StoreError::InvalidRpcResponse(name))
    }
}

macro_rules! methods {
    ($($op:ident => $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        impl MooncakeStore {
            $(
                #[doc = concat!("Call the C++ MasterClient operation `", stringify!($op), "`.")]
                pub fn $name(&self, $($arg: $ty),*) -> RpcResult<$ret> {
                    #[allow(unused_mut)]
                    let mut args = Vec::new();
                    $($arg.encode(&mut args);)*
                    let method: &CStr = CStr::from_bytes_with_nul(
                        concat!(stringify!($op), "\0").as_bytes()
                    ).unwrap();
                    self.master_call(stringify!($op), method, &args)
                }
            )*
        }
    }
}

methods! {
    PublishGatherEndpoint => publish_gather_endpoint(owner: &str, endpoint: &str, remove: bool) -> ();
    ResolveGatherEndpoint => resolve_gather_endpoint(owner: &str) -> String;
    EngramControl => engram_control(request: &EngramControlRequest) -> EngramControlResponse;
    ExistKey => exist_key(object_key: &str) -> bool;
    ProbeKey => probe_key(object_key: &str) -> bool;
    BatchExistKey => batch_exist_key(object_keys: &[&str]) -> Vec<RpcResult<bool>>;
    BatchProbeKey => batch_probe_key(object_keys: &[&str], policy: &GrantLeasePolicy) -> Vec<RpcResult<bool>>;
    CalcCacheStats => calc_cache_stats() -> HashMap<CacheHitStat, f64>;
    BatchQueryIp => batch_query_ip(client_ids: &[Uuid]) -> HashMap<Uuid, Vec<String>>;
    BatchReplicaClear => batch_replica_clear(object_keys: &[&str], client_id: Uuid, segment_name: &str) -> Vec<String>;
    GetReplicaList => get_replica_list(object_key: &str) -> GetReplicaListResponse;
    GetReplicaListForTenant => get_replica_list_for_tenant(object_key: &str, tenant_id: &str) -> GetReplicaListResponse;
    GetReplicaListByRegex => get_replica_list_by_regex(pattern: &str) -> HashMap<String, Vec<ReplicaDescriptor>>;
    BatchGetReplicaList => batch_get_replica_list(object_keys: &[&str]) -> Vec<RpcResult<GetReplicaListResponse>>;
    BatchGetReplicaListForTenant => batch_get_replica_list_for_tenant(object_keys: &[&str], tenant_id: &str) -> Vec<RpcResult<GetReplicaListResponse>>;
    GetReplicaListReadOnly => get_replica_list_read_only(object_key: &str) -> GetReplicaListResponse;
    GetReplicaListReadOnlyForTenant => get_replica_list_read_only_for_tenant(object_key: &str, tenant_id: &str) -> GetReplicaListResponse;
    BatchGetReplicaListReadOnly => batch_get_replica_list_read_only(object_keys: &[&str]) -> Vec<RpcResult<GetReplicaListResponse>>;
    BatchGetReplicaListReadOnlyForTenant => batch_get_replica_list_read_only_for_tenant(object_keys: &[&str], tenant_id: &str) -> Vec<RpcResult<GetReplicaListResponse>>;
    PutStart => put_start(key: &str, slice_lengths: &[u64], config: &ReplicateConfig) -> Vec<ReplicaDescriptor>;
    BatchPutStart => batch_put_start(keys: &[&str], slice_lengths: &[Vec<u64>], config: &ReplicateConfig) -> Vec<RpcResult<Vec<ReplicaDescriptor>>>;
    ValidateColdWrite => validate_cold_write(request: &ColdWriteRequest) -> String;
    FinishColdWrite => finish_cold_write(request: &ColdWriteRequest) -> ();
    ReattachColdWrite => reattach_cold_write(owner: Uuid, request: &ColdWriteRequest) -> ();
    PutEnd => put_end(object_meta: &ObjectMeta, replica_type: ReplicaType) -> ();
    BatchPutEnd => batch_put_end(object_metas: &[ObjectMeta], replica_type: ReplicaType) -> Vec<RpcResult<()>>;
    PutRevoke => put_revoke(key: &str, replica_type: ReplicaType, shared_allocation_id: u64) -> ();
    BatchPutRevoke => batch_put_revoke(keys: &[&str], replica_type: ReplicaType, shared_allocation_ids: &[u64]) -> Vec<RpcResult<()>>;
    UpsertStart => upsert_start(key: &str, slice_lengths: &[u64], config: &ReplicateConfig) -> Vec<ReplicaDescriptor>;
    BatchUpsertStart => batch_upsert_start(keys: &[&str], slice_lengths: &[Vec<u64>], config: &ReplicateConfig) -> Vec<RpcResult<Vec<ReplicaDescriptor>>>;
    UpsertEnd => upsert_end(object_meta: &ObjectMeta, replica_type: ReplicaType) -> ();
    BatchUpsertEnd => batch_upsert_end(object_metas: &[ObjectMeta]) -> Vec<RpcResult<()>>;
    UpsertRevoke => upsert_revoke(key: &str, replica_type: ReplicaType) -> ();
    BatchUpsertRevoke => batch_upsert_revoke(keys: &[&str]) -> Vec<RpcResult<()>>;
    Remove => master_remove(key: &str, force: bool) -> ();
    RemoveByPrefixes => remove_by_prefixes(prefixes: &[&str], force: bool) -> i64;
    RemoveByRegex => master_remove_by_regex(pattern: &str, force: bool) -> i64;
    RemoveAll => master_remove_all(force: bool) -> i64;
    BatchUpdateSoftPin => batch_update_soft_pin(keys: &[&str], ttl_ms: u64) -> Vec<RpcResult<()>>;
    BatchRemove => batch_remove(keys: &[&str], force: bool) -> Vec<RpcResult<()>>;
    MountSegment => mount_segment(segment: &Segment) -> ();
    MountNoFSegment => mount_nof_segment(segment: &NoFSegment) -> ();
    ReMountSegment => remount_segment(segments: &[Segment]) -> ();
    ReMountNoFSegment => remount_nof_segment(segments: &[NoFSegment]) -> ();
    UnmountSegment => unmount_segment(segment_id: Uuid) -> ();
    GracefulUnmountSegment => graceful_unmount_segment(segment_id: Uuid, grace_period_ms: u64) -> ();
    UnmountNoFSegment => unmount_nof_segment(segment_id: Uuid) -> ();
    GetAllNoFSegments => get_all_nof_segments() -> Vec<NoFSegment>;
    GetNoFSegmentsByName => get_nof_segments_by_name(segment_name: &str) -> Vec<NoFSegmentOwnerInfo>;
    GetFsdir => get_fsdir() -> String;
    QuerySegmentStatusById => query_segment_status_by_id(segment_id: Uuid) -> SegmentStatus;
    GetStorageConfig => get_storage_config() -> GetStorageConfigResponse;
    Ping => ping() -> PingResponse;
    MountLocalDiskSegment => mount_local_disk_segment(client_id: Uuid, enable_offloading: bool, write_endpoint: &str) -> ();
    UnmountLocalDiskSegment => unmount_local_disk_segment(client_id: Uuid) -> ();
    OffloadObjectHeartbeat => offload_object_heartbeat(client_id: Uuid, enable_offloading: bool) -> Vec<OffloadTaskItem>;
    PollRemoveAll => poll_remove_all() -> bool;
    BeginWeightImport => begin_weight_import(request: &BeginWeightImportRequest) -> Result<WeightRevisionMetadata, WeightManagementError>;
    CommitWeightImport => commit_weight_import(request: &CommitWeightImportRequest) -> Result<WeightRevisionMetadata, WeightManagementError>;
    AbortWeightImport => abort_weight_import(request: &AbortWeightImportRequest) -> Result<WeightRevisionMetadata, WeightManagementError>;
    GetWeightRevision => get_weight_revision(request: &GetWeightRevisionRequest) -> Result<WeightRevisionView, WeightManagementError>;
    ListWeightRevisions => list_weight_revisions(request: &ListWeightRevisionsRequest) -> Result<ListWeightRevisionsResponse, WeightManagementError>;
    UpdateWeightPolicy => update_weight_policy(request: &UpdateWeightPolicyRequest) -> Result<WeightRevisionMetadata, WeightManagementError>;
    AcquireWeightRevisionLease => acquire_weight_revision_lease(request: &AcquireWeightRevisionLeaseRequest) -> Result<WeightRevisionLease, WeightManagementError>;
    RenewWeightRevisionLease => renew_weight_revision_lease(request: &RenewWeightRevisionLeaseRequest) -> Result<WeightRevisionLease, WeightManagementError>;
    ReleaseWeightRevisionLease => release_weight_revision_lease(request: &ReleaseWeightRevisionLeaseRequest) -> Result<(), WeightManagementError>;
    StartWeightResidencyOperation => start_weight_residency_operation(request: &StartWeightResidencyOperationRequest) -> Result<WeightResidencyOperation, WeightManagementError>;
    QueryWeightOperation => query_weight_operation(request: &QueryWeightOperationRequest) -> Result<WeightResidencyOperation, WeightManagementError>;
    DeleteWeightRevision => delete_weight_revision(request: &DeleteWeightRevisionRequest) -> Result<WeightRevisionMetadata, WeightManagementError>;
    ReportSsdCapacity => report_ssd_capacity(client_id: Uuid, ssd_total_capacity_bytes: i64) -> ();
    NotifyOffloadSuccess => notify_offload_success(client_id: Uuid, keys: &[&str], metadatas: &[StorageObjectMetadata]) -> ();
    NotifyOffloadSuccessForTasks => notify_offload_success_for_tasks(client_id: Uuid, tasks: &[OffloadTaskItem], metadatas: &[StorageObjectMetadata]) -> ();
    PromotionObjectHeartbeat => promotion_object_heartbeat(client_id: Uuid) -> Vec<PromotionTaskItem>;
    RegisterPrefetchTask => register_prefetch_task(client_id: Uuid, key: &str, tenant_id: &str) -> ();
    PromotionAllocStart => promotion_alloc_start(client_id: Uuid, key: &str, size: u64, preferred_segments: &[&str]) -> PromotionAllocStartResponse;
    PromotionAllocStartForTenant => promotion_alloc_start_for_tenant(client_id: Uuid, key: &str, tenant_id: &str, size: u64, preferred_segments: &[&str]) -> PromotionAllocStartResponse;
    NotifyPromotionFailure => notify_promotion_failure(client_id: Uuid, key: &str) -> ();
    NotifyPromotionFailureForTenant => notify_promotion_failure_for_tenant(client_id: Uuid, key: &str, tenant_id: &str) -> ();
    NotifyPromotionSuccess => notify_promotion_success(client_id: Uuid, key: &str) -> ();
    NotifyPromotionSuccessForTenant => notify_promotion_success_for_tenant(client_id: Uuid, key: &str, tenant_id: &str) -> ();
    CopyStart => copy_start(key: &str, src_segment: &str, tgt_segments: &[&str]) -> CopyStartResponse;
    CopyStartForTenant => copy_start_for_tenant(key: &str, tenant_id: &str, src_segment: &str, tgt_segments: &[&str]) -> CopyStartResponse;
    DynamicReplicaCopyStart => dynamic_replica_copy_start(key: &str, tenant_id: &str, src_segment: &str, tgt_segments: &[&str], dynamic_replication_lease_id: Uuid, dynamic_replication_version_epoch: u64) -> CopyStartResponse;
    CopyEnd => copy_end(key: &str) -> ();
    CopyEndForTenant => copy_end_for_tenant(key: &str, tenant_id: &str) -> ();
    DynamicReplicaCopyEnd => dynamic_replica_copy_end(key: &str, tenant_id: &str, dynamic_replication_lease_id: Uuid, dynamic_replication_version_epoch: u64) -> ();
    CopyRevoke => copy_revoke(key: &str) -> ();
    CopyRevokeForTenant => copy_revoke_for_tenant(key: &str, tenant_id: &str) -> ();
    DynamicReplicaCopyRevoke => dynamic_replica_copy_revoke(key: &str, tenant_id: &str, dynamic_replication_lease_id: Uuid, dynamic_replication_version_epoch: u64) -> ();
    MoveStart => move_start(key: &str, src_segment: &str, tgt_segment: &str) -> MoveStartResponse;
    MoveStartForTenant => move_start_for_tenant(key: &str, tenant_id: &str, src_segment: &str, tgt_segment: &str) -> MoveStartResponse;
    MoveEnd => move_end(key: &str) -> ();
    MoveEndForTenant => move_end_for_tenant(key: &str, tenant_id: &str) -> ();
    MoveRevoke => move_revoke(key: &str) -> ();
    MoveRevokeForTenant => move_revoke_for_tenant(key: &str, tenant_id: &str) -> ();
    CreateCopyTask => create_copy_task(key: &str, targets: &[&str]) -> Uuid;
    CreateCopyTaskForTenant => create_copy_task_for_tenant(key: &str, tenant_id: &str, targets: &[&str]) -> Uuid;
    CreateMoveTask => create_move_task(key: &str, source: &str, target: &str) -> Uuid;
    CreateMoveTaskForTenant => create_move_task_for_tenant(key: &str, tenant_id: &str, source: &str, target: &str) -> Uuid;
    QueryTask => query_task(task_id: Uuid) -> QueryTaskResponse;
    CancelTask => cancel_task(task_id: Uuid) -> ();
    IsTaskCancellationRequested => is_task_cancellation_requested(task_id: Uuid) -> bool;
    ListTasks => list_tasks(request: TaskListRequest) -> ListTasksResponse;
    CreateDrainJob => create_drain_job(request: &CreateDrainJobRequest) -> Uuid;
    CreateTimedDrainJob => create_timed_drain_job(request: &CreateDrainJobRequest, timeout_ms: u64) -> Uuid;
    QueryDrainJob => query_drain_job(job_id: Uuid) -> QueryJobResponse;
    ListDrainJobs => list_drain_jobs(request: &DrainJobListRequest) -> ListDrainJobsResponse;
    CancelDrainJob => cancel_drain_job(job_id: Uuid) -> ();
    FetchTasks => fetch_tasks(batch_size: u64) -> Vec<TaskAssignment>;
    MarkTaskToComplete => mark_task_to_complete(task_complete: &TaskCompleteRequest) -> ();
    InvalidateSharedKv => invalidate_shared_kv(key: &str, expected_allocation_id: u64) -> ();
    EvictDiskReplica => evict_disk_replica(key: &str, replica_type: ReplicaType) -> ();
    EvictDiskReplicaForTenant => evict_disk_replica_for_tenant(key: &str, tenant_id: &str, replica_type: ReplicaType) -> ();
    EvictDiskReplicaIfCurrent => evict_disk_replica_if_current(key: &str, tenant_id: &str, replica_type: ReplicaType, expected_replica_id: u64) -> bool;
    BatchEvictDiskReplica => batch_evict_disk_replica(keys: &[&str], replica_type: ReplicaType) -> Vec<RpcResult<()>>;
    BatchEvictDiskReplicaForTenant => batch_evict_disk_replica_for_tenant(keys: &[&str], tenant_id: &str, replica_type: ReplicaType) -> Vec<RpcResult<()>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_variants_preserve_payloads_and_reject_truncation() {
        let variants = [
            ReplicaLocation::Memory(MemoryDescriptor {
                buffer_descriptor: BufferDescriptor {
                    buffer_address: u64::MAX,
                    transport_endpoint: "worker:12".into(),
                    ..Default::default()
                },
                locality: Some(SegmentLocality {
                    numa_node: 2,
                    hca_names: vec!["nic".into()],
                }),
            }),
            ReplicaLocation::NoF(NoFDescriptor::default()),
            ReplicaLocation::Disk(DiskDescriptor {
                file_path: "路径".into(),
                object_size: 55,
            }),
            ReplicaLocation::LocalDisk(LocalDiskDescriptor {
                client_id: (7, 11),
                ..Default::default()
            }),
            ReplicaLocation::DistributedFs(DistributedFSDescriptor {
                shard_idx: -1,
                ..Default::default()
            }),
            ReplicaLocation::SharedKv(SharedKvDescriptor {
                allocation_id: 3,
                object_size: 9,
            }),
        ];
        for (index, variant) in variants.iter().enumerate() {
            let mut bytes = vec![];
            variant.encode(&mut bytes);
            assert_eq!(bytes[0], index as u8);
            for n in 0..bytes.len() {
                assert!(ReplicaLocation::decode(&mut &bytes[..n]).is_none());
            }
            let mut input = &bytes[..];
            assert_eq!(ReplicaLocation::decode(&mut input).as_ref(), Some(variant));
            assert!(input.is_empty());
        }
    }

    #[test]
    fn malformed_native_results_are_rejected() {
        assert!(ReplicaLocation::decode(&mut &[6][..]).is_none());
        assert!(ReplicaType::decode(&mut &99_i32.to_ne_bytes()[..]).is_none());
        assert!(Option::<u64>::decode(&mut &[2][..]).is_none());
        assert!(Vec::<u64>::decode(&mut &u64::MAX.to_ne_bytes()[..]).is_none());
        let mut invalid = 1_u64.to_ne_bytes().to_vec();
        invalid.push(255);
        assert!(String::decode(&mut &invalid[..]).is_none());
    }

    #[test]
    fn defaults_match_master_requests() {
        assert_eq!(ReplicateConfig::default().replica_num, 1);
        assert_eq!(GrantLeasePolicy::default().candidate_size, 1);
        assert_eq!(TaskListRequest::default().tenant_id, "default");
        assert_eq!(CreateDrainJobRequest::default().max_concurrency, 4);
        assert_eq!(WeightStoragePolicy::default().mixed_hot_ratio, 0.5);
        assert_eq!(ReplicaType::Dfs as i32, 100);
    }
}
