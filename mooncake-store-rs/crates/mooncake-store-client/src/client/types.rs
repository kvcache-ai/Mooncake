use mooncake_store_core::{ClientRuntimeId, ObjectKey, ObjectRoute, SegmentName};
use std::collections::HashMap;
use std::ffi::c_void;

pub use mooncake_store_route::placement::ObjectRef;

#[derive(Clone, Debug, Default)]
pub struct ReadQueryResultCache {
    entries: HashMap<ObjectKey, Option<ObjectRoute>>,
}

impl ReadQueryResultCache {
    pub(super) fn from_routes(
        entries: impl IntoIterator<Item = (ObjectKey, Option<ObjectRoute>)>,
    ) -> Self {
        Self {
            entries: entries.into_iter().collect(),
        }
    }

    /// A cached miss must not trigger a second directory lookup.
    pub(super) fn get(&self, key: &ObjectKey) -> Option<&Option<ObjectRoute>> {
        self.entries.get(key)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Merge another request-scoped cache into this one.
    ///
    /// Duplicate object keys use last-writer-wins semantics, matching
    /// `HashMap::extend`. This cache is only used within one high-level read
    /// request, so later entries are treated as the fresher observation.
    pub fn merge(&mut self, other: Self) {
        self.entries.extend(other.entries);
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NamespaceQuota {
    pub max_bytes: Option<u64>,
    pub max_objects: Option<usize>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ExecutionFairness {
    pub max_remote_batch_items_per_tenant: Option<usize>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BandwidthShaping {
    pub max_remote_batch_bytes: Option<usize>,
    pub max_remote_batch_burst_items: Option<usize>,
    pub max_inflight_bytes_per_batch: Option<u64>,
}

/// Bounds owner-local publications that still need exact route confirmation.
///
/// The limit is enforced by the allocation owner before a remote reserve takes
/// physical memory. It only applies while asynchronous publication tracking is
/// unhealthy; normal finalized writes do not accumulate in this ledger.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AllocationLifecycleConfig {
    pub max_pending_publications: usize,
    pub max_pending_publication_bytes: u64,
}

impl Default for AllocationLifecycleConfig {
    fn default() -> Self {
        Self {
            max_pending_publications: 8192,
            max_pending_publication_bytes: 1024 * 1024 * 1024,
        }
    }
}

impl AllocationLifecycleConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn max_pending_publications(mut self, max_pending_publications: usize) -> Self {
        self.max_pending_publications = max_pending_publications.max(1);
        self
    }

    pub fn max_pending_publication_bytes(mut self, max_pending_publication_bytes: u64) -> Self {
        self.max_pending_publication_bytes = max_pending_publication_bytes.max(1);
        self
    }
}

impl BandwidthShaping {
    pub fn new() -> Self {
        Self {
            max_remote_batch_bytes: None,
            max_remote_batch_burst_items: None,
            max_inflight_bytes_per_batch: None,
        }
    }

    pub fn max_remote_batch_bytes(mut self, max_remote_batch_bytes: usize) -> Self {
        self.max_remote_batch_bytes = Some(max_remote_batch_bytes.max(1));
        self
    }

    pub fn max_remote_batch_burst_items(mut self, max_remote_batch_burst_items: usize) -> Self {
        self.max_remote_batch_burst_items = Some(max_remote_batch_burst_items.max(1));
        self
    }

    pub fn max_inflight_bytes_per_batch(mut self, max_inflight_bytes_per_batch: u64) -> Self {
        self.max_inflight_bytes_per_batch = Some(max_inflight_bytes_per_batch.max(1));
        self
    }
}

impl ExecutionFairness {
    pub fn new() -> Self {
        Self {
            max_remote_batch_items_per_tenant: None,
        }
    }

    pub fn max_remote_batch_items_per_tenant(
        mut self,
        max_remote_batch_items_per_tenant: usize,
    ) -> Self {
        self.max_remote_batch_items_per_tenant = Some(max_remote_batch_items_per_tenant.max(1));
        self
    }
}

impl NamespaceQuota {
    pub fn new() -> Self {
        Self {
            max_bytes: None,
            max_objects: None,
        }
    }

    pub fn max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = Some(max_bytes.max(1));
        self
    }

    pub fn max_objects(mut self, max_objects: usize) -> Self {
        self.max_objects = Some(max_objects.max(1));
        self
    }
}

pub use mooncake_store_route::placement::ReplicationPolicy;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum ExplicitMigrationMode {
    Copy,
    Move,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum ReplicaReadSelector {
    Segment(SegmentName),
    /// Select the cold tier backing replica for a cold read (SSD restore).
    #[allow(dead_code)] // cold restore read path
    ColdBacking,
    DrainDevice(String),
    /// Explicit owner+segment selection; current production path uses segment-only.
    #[allow(dead_code)] // explicit replica migration
    OwnerAndSegment {
        owner: ClientRuntimeId,
        segment_name: SegmentName,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ExplicitMigrationPlan {
    pub(super) mode: ExplicitMigrationMode,
    pub(super) source: ReplicaReadSelector,
    pub(super) target_segments: Vec<SegmentName>,
    pub(super) all_or_nothing: bool,
}

#[derive(Clone, Debug)]
pub struct PutRequest<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub value: &'a [u8],
    pub policy: Option<ReplicationPolicy>,
}

impl<'a> PutRequest<'a> {
    pub fn new(key: &'a str, value: &'a [u8]) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
            value,
            policy: None,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }

    pub fn replication(mut self, policy: ReplicationPolicy) -> Self {
        self.policy = Some(policy);
        self
    }
}

#[derive(Clone, Debug)]
pub struct PutFromRequest<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub buffer: *const c_void,
    pub size: usize,
    pub policy: Option<ReplicationPolicy>,
}

impl<'a> PutFromRequest<'a> {
    pub fn new(key: &'a str, buffer: *const c_void, size: usize) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
            buffer,
            size,
            policy: None,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }

    pub fn replication(mut self, policy: ReplicationPolicy) -> Self {
        self.policy = Some(policy);
        self
    }
}

#[derive(Debug)]
pub struct GetRequest<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub buffer: &'a mut [u8],
}

pub struct MultiBufferPutRequest<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub buffers: &'a [&'a [u8]],
    pub policy: Option<ReplicationPolicy>,
}

impl<'a> MultiBufferPutRequest<'a> {
    pub fn new(key: &'a str, buffers: &'a [&'a [u8]]) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
            buffers,
            policy: None,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }

    pub fn replication(mut self, policy: ReplicationPolicy) -> Self {
        self.policy = Some(policy);
        self
    }
}

pub struct MultiBufferGetRequest<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub buffers: &'a mut [&'a mut [u8]],
}

impl<'a> MultiBufferGetRequest<'a> {
    pub fn new(key: &'a str, buffers: &'a mut [&'a mut [u8]]) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
            buffers,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }
}

impl<'a> GetRequest<'a> {
    pub fn new(key: &'a str, buffer: &'a mut [u8]) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
            buffer,
        }
    }

    pub fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn domain(mut self, domain: &'a str) -> Self {
        self.domain = Some(domain);
        self
    }

    pub fn object_set(mut self, object_set: &'a str) -> Self {
        self.object_set = Some(object_set);
        self
    }

    pub fn qos_tier(mut self, qos_tier: &'a str) -> Self {
        self.qos_tier = Some(qos_tier);
        self
    }
}
