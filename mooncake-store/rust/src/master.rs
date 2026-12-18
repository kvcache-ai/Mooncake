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

//! Request and response types for [`MasterClient`](crate::MasterClient)
//! methods that operate directly on Master metadata.
//! In particular, a put start/end pair does not transfer any data.
//! Use the existing high-level put/get methods for ordinary object I/O.
//!
//! A batch returns one status per input, including errors. Weight operations
//! preserve both the outer RPC error and the inner management result.
//! Weight RPCs and `list_tasks` use the tenant bound at connection time,
//! overriding the tenant field on the request.
//! Methods ending in `_for_tenant` take the explicit C++ tenant overload.
//! A read-only replica lookup never grants a lease.

use std::collections::HashMap;
use std::hash::Hash;

use crate::{SoftPinAction, StoreError};

/// A transport, binding or Master error. Native error codes are preserved.
pub type RpcResult<T> = Result<T, StoreError>;

/// First and second halves of a C++ UUID, in that order.
pub type Uuid = (u64, u64);

macro_rules! record {
    ($name:ident { $($key:ident: $ty:ty $(= $default:expr)?,)* }) => {
        #[derive(Clone, Debug, PartialEq)]
        pub struct $name { $(pub $key: $ty,)* }

        impl Default for $name {
            fn default() -> Self {
                Self { $($key: record!(@default $($default)?),)* }
            }
        }

        impl Encode for $name {
            fn encode(&self, out: &mut Vec<u8>) {
                $(self.$key.encode(out);)*
            }
        }

        impl Decode for $name {
            fn decode(input: &mut &[u8]) -> Option<Self> {
                Some(Self { $($key: Decode::decode(input)?,)* })
            }
        }
    };
    (@default) => { Default::default() };
    (@default $expr:expr) => { $expr };
}

macro_rules! rpc_enum {
    ($name:ident { $first:ident = $val:literal $(, $other:ident = $n:literal)* }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
        #[repr(i32)]
        pub enum $name { #[default] $first = $val, $($other = $n,)* }
        rpc_enum!(@codec $name { $first = $val $(, $other = $n)* });
    };
    (@codec $name:ident { $($v:ident = $n:literal),* }) => {
        impl Encode for $name {
            fn encode(&self, out: &mut Vec<u8>) { (*self as i32).encode(out); }
        }
        impl Decode for $name {
            fn decode(input: &mut &[u8]) -> Option<Self> {
                match i32::decode(input)? {
                    $($n => Some(Self::$v),)*
                    _ => None,
                }
            }
        }
    };
}
rpc_enum!(@codec SoftPinAction { Preserve = 0, Enable = 1, Disable = 2 });
rpc_enum!(ReplicaType { Memory = 0, Disk = 1, LocalDisk = 2, NofSsd = 3, All = 4, Dfs = 100, SharedNvmeKv = 101 });
rpc_enum!(ReplicaStatus { Undefined = 0, Initialized = 1, Processing = 2, Complete = 3, Removed = 4, Failed = 5 });
rpc_enum!(ProbeLeaseMode { None = 0, LastHitOnly = 1 });
rpc_enum!(ObjectDataType { Unknown = 0, KvCache = 1, Tensor = 2, Weight = 3, Sample = 4, Activation = 5, Gradient = 6, OptimizerState = 7, Metadata = 8, General = 9 });
rpc_enum!(KVCacheKind { Unspecified = 0, Full = 1, Swa = 2, Dsa = 3, Indexer = 4, Mla = 5, Mamba = 6, Linear = 7 });
rpc_enum!(ClientStatus { Undefined = 0, Ok = 1, NeedRemount = 2 });
rpc_enum!(SegmentStatus { Undefined = 0, Ok = 1, Draining = 2, Drained = 3, GracefullyUnmounting = 4, Unmounting = 5 });
rpc_enum!(CacheHitStat { MemoryHits = 0, SsdHits = 1, MemoryTotal = 2, SsdTotal = 3, MemoryHitRate = 4, SsdHitRate = 5, OverallHitRate = 6, ValidGetRate = 7 });
rpc_enum!(TaskType { ReplicaCopy = 0, ReplicaMove = 1 });
rpc_enum!(TaskStatus { Pending = 0, Processing = 1, Failed = 2, Success = 3, Canceled = 4 });
rpc_enum!(JobType { Drain = 0 });
rpc_enum!(JobStatus { Created = 0, Planning = 1, Running = 2, Succeeded = 3, Failed = 4, Canceled = 5, Canceling = 6, TimedOut = 7 });
rpc_enum!(WeightAvailabilityState { Importing = 0, Ready = 1, Degraded = 2, Deleting = 3, Deleted = 4 });
rpc_enum!(WeightResidencyState { Unknown = 0, Hot = 1, Cold = 2, Mixed = 3, Absent = 4 });
rpc_enum!(WeightMigrationMode { Pinned = 0, Manual = 1, Auto = 2 });
rpc_enum!(WeightOperationKind { Migrating = 0, Repairing = 1 });
rpc_enum!(WeightManagementError { InvalidArgument = 1, NotFound = 2, Conflict = 3, StaleGeneration = 4, NotReady = 5, Busy = 6, LeaseExpired = 7, GenerationExhausted = 8, DurabilityFailed = 9, PolicyUnsatisfiable = 10 });

record! { GrantLeasePolicy {
    lease_mode: ProbeLeaseMode = ProbeLeaseMode::None,
    candidate_size: u64 = 1,
} }
record! { ObjectMeta {
    key: String,
    object_checksum: Option<u64>,
    shared_kv_allocation_id: u64,
} }
record! { SegmentLocality {
    numa_node: i32 = -1,
    hca_names: Vec<String>,
} }
record! { PhysicalPlacement {
    fabric_domain: String,
    rack: String,
    tray: String,
    physical_gpu: i32 = -1,
    numa_node: i32 = -1,
} }
record! { Segment {
    id: Uuid,
    name: String,
    base: u64,
    size: u64,
    te_endpoint: String,
    protocol: String,
    host_id: String,
    locality: Option<SegmentLocality>,
    physical_placement: Option<PhysicalPlacement>,
} }
record! { NoFSegment {
    id: Uuid,
    name: String,
    base: u64,
    size: u64,
    te_endpoint: String,
} }
record! { NoFSegmentOwnerInfo {
    segment_id: Uuid,
    client_id: Uuid,
} }
record! { StorageObjectMetadata {
    bucket_id: i64,
    offset: i64,
    key_size: i64,
    data_size: i64,
    transport_endpoint: String,
} }
record! { ReplicateConfig {
    replica_num: u64 = 1,
    nof_replica_num: u64,
    dfs_replica_num: u64,
    shared_nvme_kv_replica_num: u64,
    soft_pin_action: SoftPinAction = SoftPinAction::Preserve,
    soft_pin_ttl_ms: Option<u64>,
    with_hard_pin: bool,
    preferred_segments: Vec<String>,
    preferred_segment: String,
    preferred_nof_segments: Vec<String>,
    prefer_alloc_in_same_node: bool,
    data_type: ObjectDataType = ObjectDataType::Unknown,
    host_id: String,
    group_ids: Option<Vec<String>>,
    session_ids: Option<Vec<String>>,
    preferred_hca_names: Option<Vec<String>>,
    per_key_preferred_hca_names: Option<Vec<Vec<String>>>,
    residency_affinity_ids: Option<Vec<String>>,
    requester_self_id: Option<String>,
    fabric_domain: Option<String>,
    requester_placement: Option<PhysicalPlacement>,
    kv_cache_kinds: Option<Vec<KVCacheKind>>,
} }
record! { ColdWriteRequest {
    writer: Uuid,
    owner: Uuid,
    reservation: u64,
    tenant: String,
    key: String,
    size: u64,
    deadline_ms: i64,
    checksum: Option<u64>,
    ranged: bool,
    group_id: String,
} }
record! { OffloadTaskItem {
    tenant_id: String,
    key: String,
    size: i64,
    token: Option<u64>,
    managed_weight: bool,
} }
record! { PromotionTaskItem {
    tenant_id: String,
    key: String,
    size: i64,
} }
record! { MemoryDescriptor {
    buffer_descriptor: BufferDescriptor,
    locality: Option<SegmentLocality>,
} }
record! { NoFDescriptor {
    buffer_descriptor: BufferDescriptor,
} }
record! { DiskDescriptor {
    file_path: String,
    object_size: u64,
} }
record! { LocalDiskDescriptor {
    client_id: Uuid,
    object_size: u64,
    transport_endpoint: String,
    resolved_tenant_id: Option<String>,
} }
record! { DistributedFSDescriptor {
    file_path: String,
    offset: u64,
    object_size: u64,
    aligned_size: u64,
    shard_idx: i32,
} }
record! { SharedKvDescriptor {
    object_size: u64,
    allocation_id: u64,
} }
record! { ReadOnlyQueryResult {
    replicas: Vec<ReplicaDescriptor>,
    object_checksum: Option<u64>,
} }
record! { GetReplicaListResponse {
    replicas: Vec<ReplicaDescriptor>,
    lease_ttl_ms: u64,
    object_checksum: Option<u64>,
    resolved_tenant_id: Option<String>,
} }
record! { GetStorageConfigResponse {
    fsdir: String,
    enable_disk_eviction: bool,
    quota_bytes: u64,
} }
record! { PingResponse {
    view_version_id: i64,
    client_status: ClientStatus,
} }
record! { CopyStartResponse {
    source: ReplicaDescriptor,
    targets: Vec<ReplicaDescriptor>,
} }
record! { MoveStartResponse {
    source: ReplicaDescriptor,
    target: Option<ReplicaDescriptor>,
} }
record! { PromotionAllocStartResponse {
    memory_descriptor: ReplicaDescriptor,
} }
record! { TaskListRequest {
    tenant_id: String = "default".into(),
    status: Option<TaskStatus>,
    r#type: Option<TaskType>,
    assigned_client: Option<Uuid>,
    key: Option<String>,
    page_token: String,
    limit: u32 = 100,
} }
record! { QueryTaskResponse {
    id: Uuid,
    r#type: TaskType,
    status: TaskStatus,
    created_at_ms_epoch: i64,
    last_updated_at_ms_epoch: i64,
    assigned_client: Uuid,
    message: String,
} }
record! { ListTasksResponse {
    tasks: Vec<QueryTaskResponse>,
    next_page_token: String,
} }
record! { TaskAssignment {
    id: Uuid,
    r#type: TaskType,
    payload: Vec<u8>,
    created_at_ms_epoch: i64,
    max_retry_attempts: u32,
    retry_capacity_on_master: Option<bool>,
} }
record! { TaskCompleteRequest {
    id: Uuid,
    status: TaskStatus,
    message: String,
    target_allocation_failed: Option<bool>,
} }
record! { CreateDrainJobRequest {
    segments: Vec<String>,
    target_segments: Vec<String>,
    max_concurrency: u32 = 4,
} }
record! { QueryJobResponse {
    id: Uuid,
    r#type: JobType,
    status: JobStatus,
    created_at_ms_epoch: i64,
    last_updated_at_ms_epoch: i64,
    segments: Vec<String>,
    succeeded_units: u64,
    failed_units: u64,
    blocked_units: u64,
    active_units: u64,
    migrated_bytes: u64,
    message: String,
} }
record! { DrainJobListRequest {
    status: Option<JobStatus>,
    segment: Option<String>,
    page_token: String,
    limit: u32 = 100,
} }
record! { ListDrainJobsResponse {
    jobs: Vec<QueryJobResponse>,
    next_page_token: String,
} }
record! { EngramControlRequest {
    action: String,
    pool: String,
    node: String,
    incarnation: String,
    mode: String,
    group: String,
    shard: i32 = -1,
    group_size: i32,
    num_callers: i32,
    boot: String,
    generation: u64,
    key: String,
    value: Vec<u8>,
} }
record! { EngramControlResponse {
    error: String,
    retry: bool,
    full: bool,
    found: bool,
    group: String,
    shard: i32 = -1,
    group_size: i32,
    boot: String,
    generation: u64,
    value: Vec<u8>,
} }
record! { WeightRevisionIdentity {
    tenant_id: String = "default".into(),
    name_space: String,
    resource_id: String,
    revision: String,
    weight_generation: u64,
} }
record! { WeightManifestReference {
    manifest_key: String,
    manifest_sha256: String,
    payload_group_id: String,
    payload_keys_sha256: String,
    payload_count: u64,
    logical_bytes: u64,
} }
record! { WeightStoragePolicy {
    preferred_residency: WeightResidencyState = WeightResidencyState::Mixed,
    mixed_hot_ratio: f64 = 0.5,
    migration_mode: WeightMigrationMode = WeightMigrationMode::Manual,
} }
record! { WeightAffinityMappingEntry {
    key: String,
    size: u64,
    affinity_id: String,
} }
record! { WeightAffinitySummary {
    affinity_count: u64,
    affinity_digest: String,
} }
record! { WeightColdReplicaToken {
    key: String,
    size: u64,
    writer: Uuid,
    original_owner: Uuid,
    reservation: u64,
    checksum: Option<u64>,
    affinity_id: String,
    current_owner: Uuid,
} }
record! { WeightRevisionMetadata {
    identity: WeightRevisionIdentity,
    manifest: WeightManifestReference,
    policy: WeightStoragePolicy,
    availability: WeightAvailabilityState = WeightAvailabilityState::Importing,
    residency: WeightResidencyState = WeightResidencyState::Unknown,
    operation_id: Option<u64>,
    affinity_count: u64,
    affinity_digest: String,
    observed_hot_ratio: f64,
    metadata_generation: u64 = 1,
    created_at_ms: u64,
    updated_at_ms: u64,
    import_layout: Vec<WeightAffinityMappingEntry>,
    committed_cold_replicas: Vec<WeightColdReplicaToken>,
} }
record! { WeightRevisionLease {
    lease_id: u64,
    identity: WeightRevisionIdentity,
    holder: String,
    expires_at_ms: u64,
    fenced_metadata_generation: u64,
} }
record! { WeightResidencyOperation {
    operation_id: u64,
    identity: WeightRevisionIdentity,
    kind: WeightOperationKind = WeightOperationKind::Migrating,
    target_residency: WeightResidencyState = WeightResidencyState::Unknown,
    target_hot_ratio: Option<f64>,
    fenced_metadata_generation: u64,
    started_at_ms: u64,
    updated_at_ms: u64,
    processed_units: u64,
    total_units: u64,
    processed_bytes: u64,
    total_bytes: u64,
    cursor: String,
    message: String,
} }
record! { WeightRevisionView {
    metadata: WeightRevisionMetadata,
    active_lease_count: u64,
    nearest_lease_expiry_ms: Option<u64>,
} }
record! { BeginWeightImportRequest {
    identity: WeightRevisionIdentity,
    payload_group_id: String,
    expected_payload_count: u64,
    expected_logical_bytes: u64,
    policy: Option<WeightStoragePolicy>,
    affinity_summary: WeightAffinitySummary,
    payload_layout: Vec<WeightAffinityMappingEntry>,
} }
record! { CommitWeightImportRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
    manifest: WeightManifestReference,
} }
record! { AbortWeightImportRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
} }
record! { GetWeightRevisionRequest {
    identity: WeightRevisionIdentity,
} }
record! { ListWeightRevisionsRequest {
    tenant_id: String = "default".into(),
    name_space: String,
    resource_id: String,
    page_token: String,
    limit: u32 = 100,
} }
record! { ListWeightRevisionsResponse {
    revisions: Vec<WeightRevisionView>,
    next_page_token: String,
} }
record! { AcquireWeightRevisionLeaseRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
    holder: String,
    ttl_ms: u64,
} }
record! { RenewWeightRevisionLeaseRequest {
    tenant_id: String = "default".into(),
    lease_id: u64,
    ttl_ms: u64,
} }
record! { ReleaseWeightRevisionLeaseRequest {
    tenant_id: String = "default".into(),
    lease_id: u64,
} }
record! { StartWeightResidencyOperationRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
    target_residency: WeightResidencyState = WeightResidencyState::Unknown,
    mixed_hot_ratio: Option<f64>,
} }
record! { UpdateWeightPolicyRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
    policy: WeightStoragePolicy,
} }
record! { QueryWeightOperationRequest {
    tenant_id: String = "default".into(),
    operation_id: u64,
} }
record! { DeleteWeightRevisionRequest {
    identity: WeightRevisionIdentity,
    expected_metadata_generation: u64,
} }

record! { BufferDescriptor {
    size: u64,
    buffer_address: u64,
    protocol: String,
    transport_endpoint: String,
} }

record! { ReplicaDescriptor {
    id: u64,
    descriptor_variant: ReplicaLocation,
    status: ReplicaStatus,
} }

/// The tag is the C++ descriptor variant index, distinct from ReplicaType.
#[derive(Clone, Debug, PartialEq)]
pub enum ReplicaLocation {
    Memory(MemoryDescriptor),
    NoF(NoFDescriptor),
    Disk(DiskDescriptor),
    LocalDisk(LocalDiskDescriptor),
    DistributedFs(DistributedFSDescriptor),
    SharedKv(SharedKvDescriptor),
}

impl Default for ReplicaLocation {
    fn default() -> Self {
        Self::Memory(MemoryDescriptor::default())
    }
}

impl Encode for ReplicaLocation {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Memory(v) => {
                out.push(0);
                v.encode(out);
            }
            Self::NoF(v) => {
                out.push(1);
                v.encode(out);
            }
            Self::Disk(v) => {
                out.push(2);
                v.encode(out);
            }
            Self::LocalDisk(v) => {
                out.push(3);
                v.encode(out);
            }
            Self::DistributedFs(v) => {
                out.push(4);
                v.encode(out);
            }
            Self::SharedKv(v) => {
                out.push(5);
                v.encode(out);
            }
        }
    }
}

impl Decode for ReplicaLocation {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(match u8::decode(input)? {
            0 => Self::Memory(Decode::decode(input)?),
            1 => Self::NoF(Decode::decode(input)?),
            2 => Self::Disk(Decode::decode(input)?),
            3 => Self::LocalDisk(Decode::decode(input)?),
            4 => Self::DistributedFs(Decode::decode(input)?),
            5 => Self::SharedKv(Decode::decode(input)?),
            _ => return None,
        })
    }
}

// In-process v1 field layout. Keep in sync with rust/native/master_rpc.cpp.
// Decoding borrows the input only for the duration of the call.
pub(crate) trait Encode {
    fn encode(&self, out: &mut Vec<u8>);
}

pub(crate) trait Decode: Sized {
    fn decode(input: &mut &[u8]) -> Option<Self>;
}

macro_rules! number {
    ($($ty:ty),*) => {$(
        impl Encode for $ty {
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_ne_bytes());
            }
        }

        impl Decode for $ty {
            fn decode(input: &mut &[u8]) -> Option<Self> {
                let (head, rest) = input.split_at_checked(std::mem::size_of::<Self>())?;
                *input = rest;
                Some(Self::from_ne_bytes(head.try_into().ok()?))
            }
        }
    )*};
}
number!(u8, u32, i32, u64, i64, f64);

impl Encode for bool {
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}

impl Decode for bool {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        match u8::decode(input)? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}

impl<T: Encode + ?Sized> Encode for &T {
    fn encode(&self, out: &mut Vec<u8>) {
        (*self).encode(out);
    }
}

impl Encode for str {
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        out.extend_from_slice(self.as_bytes());
    }
}

impl Encode for String {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
}

impl Decode for String {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        let n = usize::try_from(u64::decode(input)?).ok()?;
        let (head, rest) = input.split_at_checked(n)?;
        *input = rest;
        Some(std::str::from_utf8(head).ok()?.to_owned())
    }
}

impl<T: Encode> Encode for [T] {
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u64).encode(out);
        for item in self {
            item.encode(out);
        }
    }
}

impl<T: Encode> Encode for Vec<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
}

fn count(input: &mut &[u8]) -> Option<usize> {
    let n = usize::try_from(u64::decode(input)?).ok()?;
    // Every element in a v1 collection occupies at least one byte.
    (n <= input.len()).then_some(n)
}

impl<T: Decode> Decode for Vec<T> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        (0..count(input)?).map(|_| T::decode(input)).collect()
    }
}

impl<K: Decode + Hash + Eq, V: Decode> Decode for HashMap<K, V> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        (0..count(input)?)
            .map(|_| <(K, V)>::decode(input))
            .collect()
    }
}

impl<T: Encode, U: Encode> Encode for (T, U) {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
    }
}

impl<T: Decode, U: Decode> Decode for (T, U) {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some((T::decode(input)?, U::decode(input)?))
    }
}

impl<T: Encode> Encode for Option<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.is_some().encode(out);
        if let Some(value) = self {
            value.encode(out);
        }
    }
}

impl<T: Decode> Decode for Option<T> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(if bool::decode(input)? {
            Some(T::decode(input)?)
        } else {
            None
        })
    }
}

impl Decode for () {
    fn decode(_: &mut &[u8]) -> Option<Self> {
        Some(())
    }
}

impl Decode for StoreError {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(Self::OperationFailed(i32::decode(input)?))
    }
}

impl<T: Decode, E: Decode> Decode for Result<T, E> {
    fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(if bool::decode(input)? {
            Ok(T::decode(input)?)
        } else {
            Err(E::decode(input)?)
        })
    }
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
