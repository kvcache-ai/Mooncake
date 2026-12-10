#[derive(Clone, Copy, Debug)]
pub struct ObjectRef<'a> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
}

impl<'a> ObjectRef<'a> {
    pub fn new(key: &'a str) -> Self {
        Self {
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            key,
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

#[derive(Clone, Debug, Default)]
pub struct ReadQueryResultCache {
    entries: HashMap<ObjectKey, Option<ObjectRoute>>,
}

impl ReadQueryResultCache {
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicationPolicy {
    pub replica_count: Option<usize>,
    pub with_soft_pin: bool,
    pub preferred_segments: Vec<SegmentName>,
    pub preferred_storage_owners: Vec<String>,
    pub prefer_alloc_in_same_node: bool,
    pub prefer_local: bool,
}

impl Default for ReplicationPolicy {
    fn default() -> Self {
        Self {
            replica_count: None,
            with_soft_pin: false,
            preferred_segments: Vec::new(),
            preferred_storage_owners: Vec::new(),
            prefer_alloc_in_same_node: false,
            prefer_local: true,
        }
    }
}

impl ReplicationPolicy {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn replica_count(mut self, replica_count: usize) -> Self {
        self.replica_count = Some(replica_count);
        self
    }

    pub fn with_soft_pin(mut self, with_soft_pin: bool) -> Self {
        self.with_soft_pin = with_soft_pin;
        self
    }

    pub fn prefer_alloc_in_same_node(mut self, prefer_alloc_in_same_node: bool) -> Self {
        self.prefer_alloc_in_same_node = prefer_alloc_in_same_node;
        self
    }

    pub fn prefer_local(mut self, prefer_local: bool) -> Self {
        self.prefer_local = prefer_local;
        self
    }

    pub fn preferred_segment(mut self, segment: impl Into<String>) -> Self {
        self.preferred_segments.push(SegmentName::new(segment));
        self
    }

    pub fn preferred_segments<I, S>(mut self, segments: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.preferred_segments = segments
            .into_iter()
            .map(SegmentName::new)
            .collect::<Vec<_>>();
        self
    }

    pub fn preferred_storage_owner(mut self, owner: impl Into<String>) -> Self {
        self.preferred_storage_owners.push(owner.into());
        self
    }

    pub fn preferred_storage_owners<I, S>(mut self, owners: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.preferred_storage_owners = owners.into_iter().map(Into::into).collect::<Vec<_>>();
        self
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ExplicitMigrationMode {
    Copy,
    Move,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReplicaReadSelector {
    Segment(SegmentName),
    /// Select the cold tier backing replica for a cold read (SSD restore).
    #[allow(dead_code)] // cold restore read path
    ColdBacking,
    /// Explicit owner+segment selection; current production path uses segment-only.
    #[allow(dead_code)] // explicit replica migration
    OwnerAndSegment {
        owner: ClientRuntimeId,
        segment_name: SegmentName,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExplicitMigrationPlan {
    pub mode: ExplicitMigrationMode,
    pub source: ReplicaReadSelector,
    pub target_segments: Vec<SegmentName>,
    pub all_or_nothing: bool,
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

#[derive(Clone, Copy)]
enum MultiBufferPutSource<'a> {
    Slices(&'a [&'a [u8]]),
    Raw {
        addresses: &'a [usize],
        sizes: &'a [usize],
    },
}

/// Multi-buffer PUT request backed by borrowed host slices.
///
/// ```
/// use mooncake_store_client::MultiBufferPutRequest;
///
/// let mut request = MultiBufferPutRequest {
///     tenant: None, domain: None, object_set: None, qos_tier: None,
///     key: "page", buffers: &[b"first"], policy: None,
/// };
/// request.buffers = &[b"second", b"third"];
/// assert_eq!(request.buffers.len(), 2);
/// assert_eq!(request.host_buffers(), Some(request.buffers));
/// ```
pub type MultiBufferPutRequest<'a> = MultiBufferPutRow<'a, &'a [&'a [u8]]>;

/// Source view used by the shared host/device batch executor. Raw spans enter
/// through the unsafe constructor so a safe caller cannot invent addresses.
#[derive(Clone, Copy)]
pub struct MultiBufferPutBuffers<'a>(MultiBufferPutSource<'a>);

impl<'a> From<&'a [&'a [u8]]> for MultiBufferPutBuffers<'a> {
    fn from(buffers: &'a [&'a [u8]]) -> Self {
        Self(MultiBufferPutSource::Slices(buffers))
    }
}

// Kept inside the private client module: only host slices and the checked raw
// descriptor may determine how the executor reads a span.
pub trait PutBufferStorage<'a>: Copy + Into<MultiBufferPutBuffers<'a>> {}
impl<'a> PutBufferStorage<'a> for &'a [&'a [u8]] {}
impl<'a> PutBufferStorage<'a> for MultiBufferPutBuffers<'a> {}

pub struct MultiBufferPutRow<'a, B> {
    pub tenant: Option<&'a str>,
    pub domain: Option<&'a str>,
    pub object_set: Option<&'a str>,
    pub qos_tier: Option<&'a str>,
    pub key: &'a str,
    pub buffers: B,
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

    /// A request borrowing caller-owned host or device memory.
    ///
    /// # Safety
    /// Each nonempty span must point to readable memory that remains live and
    /// unmodified for every use, including any outstanding transport access.
    /// After a remote submission or completion error (including timeout), keep
    /// the backing allocation and registration until the transport is quiescent.
    pub unsafe fn from_raw_parts(
        key: &'a str,
        addresses: &'a [usize],
        sizes: &'a [usize],
    ) -> Result<MultiBufferPutRow<'a, MultiBufferPutBuffers<'a>>> {
        if addresses.len() != sizes.len() {
            return Err(StoreError::InvalidState(
                "unequal PUT fragment counts".into(),
            ));
        }
        Ok(MultiBufferPutRow {
            key,
            buffers: MultiBufferPutBuffers(MultiBufferPutSource::Raw { addresses, sizes }),
            tenant: None,
            domain: None,
            object_set: None,
            qos_tier: None,
            policy: None,
        })
    }
}

impl<'a, B: PutBufferStorage<'a>> MultiBufferPutRow<'a, B> {

    /// Borrow the original slices when this request was built with `new`.
    pub fn host_buffers(&self) -> Option<&'a [&'a [u8]]> {
        match self.buffers.into().0 {
            MultiBufferPutSource::Slices(buffers) => Some(buffers),
            MultiBufferPutSource::Raw { .. } => None,
        }
    }

    pub fn buffer_count(&self) -> usize {
        match self.buffers.into().0 {
            MultiBufferPutSource::Slices(buffers) => buffers.len(),
            MultiBufferPutSource::Raw { addresses, .. } => addresses.len(),
        }
    }

    fn spans(&self) -> impl Iterator<Item = (*mut c_void, usize)> + '_ {
        (0..self.buffer_count()).map(|i| match self.buffers.into().0 {
            MultiBufferPutSource::Slices(buffers) => {
                (buffers[i].as_ptr().cast_mut().cast(), buffers[i].len())
            }
            MultiBufferPutSource::Raw { addresses, sizes } => {
                (addresses[i] as *mut c_void, sizes[i])
            }
        })
    }

    fn input_bytes(&self) -> u64 {
        self.spans()
            .fold(0u64, |n, (_, size)| n.saturating_add(size as u64))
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
