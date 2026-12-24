use serde::de::{Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::marker::PhantomData;

use crate::cold_tier::ColdBackingRoute;
use crate::compat::CompatibilityDescriptor;
use crate::identity::{
    ClientEndpointSet, ClientRuntimeId, LogicalObjectId, NamespaceScope, DEFAULT_DOMAIN,
    DEFAULT_OBJECT_SET,
};
use crate::lifecycle::ClientLifecycleState;
use crate::nof::NofBackingRoute;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct ObjectKey(pub String);

impl ObjectKey {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn from_scope(scope: &NamespaceScope, logical_key: &str) -> Self {
        if scope.domain == DEFAULT_DOMAIN && scope.object_set == DEFAULT_OBJECT_SET {
            return Self::new(format!(
                "{}::{}",
                encode_key_component(&scope.tenant),
                encode_key_component(logical_key)
            ));
        }
        Self::new(format!(
            "{}::ns/{}/{}/{}",
            encode_key_component(&scope.tenant),
            encode_key_component(&scope.domain),
            encode_key_component(&scope.object_set),
            encode_key_component(logical_key)
        ))
    }

    pub fn from_logical_id(id: &LogicalObjectId) -> Self {
        Self::from_scope(&id.scope, &id.logical_key)
    }
}

fn encode_key_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len() * 2);
    for byte in value.as_bytes() {
        match byte {
            b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' | b'-' | b'_' | b'.' => {
                encoded.push(*byte as char);
            }
            _ => {
                use std::fmt::Write as _;
                let _ = write!(&mut encoded, "%{byte:02X}");
            }
        }
    }
    encoded
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct SegmentName(pub String);

impl SegmentName {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

#[derive(
    Copy, Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize,
)]
pub struct RouteVersion(pub u64);

impl RouteVersion {
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RouteState {
    Active,
    Deleting,
    /// Legacy: no longer produced by local remove/eviction paths.
    /// Retained for wire compatibility with older peers and handoff protocol.
    Tombstone,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplicaTier {
    Dram,
    Nvme,
    File,
    Unknown,
}

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum SegmentLifecycleState {
    #[default]
    Active,
    Draining,
    Retired,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicaRoute {
    pub owner: ClientRuntimeId,
    pub segment_name: SegmentName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocation_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    #[serde(default)]
    pub segment_offset: u64,
    pub length: u64,
    pub checksum: Option<u64>,
    pub tier: ReplicaTier,
    pub priority: u16,
}

impl ReplicaRoute {
    pub fn same_allocation(&self, replica: &ReplicaRoute) -> bool {
        self.owner == replica.owner
            && self.segment_name == replica.segment_name
            && self.segment_offset == replica.segment_offset
            && self.allocation_id == replica.allocation_id
            && replica.allocation_id.is_some_and(|id| id != 0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RouteUpdateResult {
    pub applied: bool,
    pub current: Option<ObjectRoute>,
    /// Embedded directories may retain the version of a removed route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_version: Option<RouteVersion>,
    /// Rolling-upgrade compatibility with authorities that still retain
    /// unbounded version floors. New authorities always return `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_floor: Option<RouteVersion>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RouteUpdate {
    pub key: ObjectKey,
    pub expected: Option<RouteVersion>,
    pub next: Option<ObjectRoute>,
}

/// Persistent object retention metadata. Snapshot cleanup explicitly uses force removal.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ObjectStoragePolicy {
    #[serde(default)]
    pub with_hard_pin: bool,
    #[serde(default)]
    pub group_ids: Vec<String>,
    #[serde(default)]
    pub data_type: String,
}

impl ObjectStoragePolicy {
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ObjectRoute {
    pub key: ObjectKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<NamespaceScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sharing_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos_tier: Option<String>,
    pub version: RouteVersion,
    pub state: RouteState,
    pub compatibility: CompatibilityDescriptor,
    pub replicas: Vec<ReplicaRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cold_backing: Option<ColdBackingRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nof_backing: Option<NofBackingRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_policy: Option<Box<ObjectStoragePolicy>>,
}

impl ObjectRoute {
    pub fn is_hard_pinned(&self) -> bool {
        self.storage_policy
            .as_ref()
            .is_some_and(|policy| policy.with_hard_pin)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClientLease {
    pub runtime: ClientRuntimeId,
    pub state: ClientLifecycleState,
    pub compatibility: CompatibilityDescriptor,
    pub endpoints: ClientEndpointSet,
    pub expires_at_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentAnnouncement {
    pub owner: ClientRuntimeId,
    pub segment_name: SegmentName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_segment_descriptor: Option<String>,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    #[serde(
        default,
        deserialize_with = "deserialize_segment_target_chunks_or_object"
    )]
    pub target_chunks: Vec<SegmentTargetChunk>,
    #[serde(default)]
    pub state: SegmentLifecycleState,
    #[serde(default = "default_segment_alignment_bytes")]
    pub alignment_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_string_vec_or_object")]
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentTargetChunk {
    pub logical_offset: u64,
    pub target_offset: u64,
    pub length_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentReservation {
    pub owner: ClientRuntimeId,
    pub segment_name: SegmentName,
    pub offset_bytes: u64,
    pub length_bytes: u64,
    #[serde(default)]
    pub allocation_id: u64,
}

/// Identifies one allocator generation that may be referenced by a route.
///
/// A zero allocation id is intentionally not representable as a reclaimable
/// identity. Callers must retain legacy replicas without a generation fence.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct AllocationRouteIdentity {
    pub owner: ClientRuntimeId,
    pub segment_name: SegmentName,
    pub offset_bytes: u64,
    pub length_bytes: u64,
    pub allocation_id: u64,
}

impl AllocationRouteIdentity {
    /// Matches the physical allocation start. A length or generation mismatch
    /// at the same start is a conflict, never proof that the allocation is absent.
    pub fn matches_replica_start(&self, replica: &ReplicaRoute) -> bool {
        self.owner == replica.owner
            && self.segment_name == replica.segment_name
            && self.offset_bytes == replica.segment_offset
    }

    pub fn matches_replica(&self, replica: &ReplicaRoute) -> bool {
        self.matches_replica_start(replica)
            && self.length_bytes == replica.length
            && replica.allocation_id == Some(self.allocation_id)
    }
}

/// One authority's payload-free observation for an allocation identity.
///
/// `Conflict` includes a different generation or length at the same physical
/// allocation start. Reclaim callers must treat it the same as a live reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AllocationRouteReferenceState {
    Absent,
    Exact,
    Conflict,
}

/// One authority's exact allocation observation for background lifecycle recovery.
///
/// `route_key` is present only for a single exact active route. Multiple matching
/// keys are reported as `Conflict` so a reclaim caller remains fail-closed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AllocationRouteReference {
    pub state: AllocationRouteReferenceState,
    pub route_key: Option<ObjectKey>,
}

impl AllocationRouteReference {
    pub fn absent() -> Self {
        Self {
            state: AllocationRouteReferenceState::Absent,
            route_key: None,
        }
    }

    pub fn exact(route_key: ObjectKey) -> Self {
        Self {
            state: AllocationRouteReferenceState::Exact,
            route_key: Some(route_key),
        }
    }

    pub fn conflict() -> Self {
        Self {
            state: AllocationRouteReferenceState::Conflict,
            route_key: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum RouteControlMode {
    MetadataOnly,
    #[default]
    EmbeddedWrh,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub enum RoutePolicyDomain {
    #[default]
    Default,
    Tenant(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoutePolicy {
    pub route_topk: u32,
    pub route_control: RouteControlMode,
    pub created_by: ClientRuntimeId,
    pub created_at_ms: u64,
}

impl RoutePolicy {
    pub fn semantically_matches(&self, other: &Self) -> bool {
        self.route_topk == other.route_topk && self.route_control == other.route_control
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct TenantPolicyScope {
    pub tenant: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_set: Option<String>,
}

impl TenantPolicyScope {
    pub fn new(
        tenant: impl Into<String>,
        domain: Option<impl Into<String>>,
        object_set: Option<impl Into<String>>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            domain: domain.map(Into::into),
            object_set: object_set.map(Into::into),
        }
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self.tenant.is_empty() {
            return Err(crate::StoreError::InvalidState(
                "tenant policy scope tenant must not be empty".to_string(),
            ));
        }
        if self.object_set.is_some() && self.domain.is_none() {
            return Err(crate::StoreError::InvalidState(
                "tenant policy scope object_set requires domain".to_string(),
            ));
        }
        Ok(())
    }

    pub fn validate_root_only(&self, context: &str) -> crate::Result<()> {
        self.validate()?;
        if self.domain.is_some() || self.object_set.is_some() {
            return Err(crate::StoreError::InvalidState(format!(
                "{context} currently supports tenant root scope only"
            )));
        }
        Ok(())
    }

    pub fn matches_namespace(&self, scope: &crate::NamespaceScope) -> bool {
        if self.tenant != scope.tenant {
            return false;
        }
        if self
            .domain
            .as_deref()
            .is_some_and(|domain| domain != scope.domain)
        {
            return false;
        }
        if self
            .object_set
            .as_deref()
            .is_some_and(|object_set| object_set != scope.object_set)
        {
            return false;
        }
        true
    }

    pub fn specificity(&self) -> usize {
        1 + usize::from(self.domain.is_some()) + usize::from(self.object_set.is_some())
    }

    pub fn ancestors(scope: &crate::NamespaceScope) -> [Self; 3] {
        [
            Self::new(scope.tenant.clone(), None::<String>, None::<String>),
            Self::new(
                scope.tenant.clone(),
                Some(scope.domain.clone()),
                None::<String>,
            ),
            Self::new(
                scope.tenant.clone(),
                Some(scope.domain.clone()),
                Some(scope.object_set.clone()),
            ),
        ]
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantRoutePolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_topk: Option<u32>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_objects: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum TenantObjectAccountingState {
    #[default]
    Active,
    Deleted,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum TenantQuotaReservationState {
    #[default]
    Pending,
    Finalized,
    Aborted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaState {
    pub scope: TenantPolicyScope,
    pub version: u64,
    pub used_bytes: u64,
    pub used_objects: u64,
    pub pending_reserved_bytes: u64,
    pub pending_reserved_objects: u64,
    pub updated_at_ms: u64,
    pub updated_by: String,
}

impl TenantQuotaState {
    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate_root_only("tenant quota state")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantObjectAccounting {
    pub key: ObjectKey,
    pub scope: TenantPolicyScope,
    pub version: u64,
    pub committed_length: u64,
    pub route_version: Option<RouteVersion>,
    pub state: TenantObjectAccountingState,
    pub last_writer: String,
    pub updated_at_ms: u64,
}

impl TenantObjectAccounting {
    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate_root_only("tenant object accounting")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaReservation {
    pub reservation_id: String,
    pub scope: TenantPolicyScope,
    pub key: ObjectKey,
    pub version: u64,
    pub expected_object_version: Option<u64>,
    pub delta_bytes: i64,
    pub delta_objects: i64,
    pub state: TenantQuotaReservationState,
    pub expires_at_ms: u64,
    pub created_at_ms: u64,
    pub writer_runtime: ClientRuntimeId,
}

impl TenantQuotaReservation {
    pub fn validate(&self) -> crate::Result<()> {
        if self.reservation_id.is_empty() {
            return Err(crate::StoreError::InvalidState(
                "tenant quota reservation_id must not be empty".to_string(),
            ));
        }
        self.scope.validate_root_only("tenant quota reservation")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaReservationRequest {
    pub reservation_id: String,
    pub scope: TenantPolicyScope,
    pub key: ObjectKey,
    pub expected_object_version: Option<u64>,
    pub delta_bytes: i64,
    pub delta_objects: i64,
    pub limit: TenantQuotaPolicy,
    pub expires_at_ms: u64,
    pub created_at_ms: u64,
    pub writer_runtime: ClientRuntimeId,
}

impl TenantQuotaReservationRequest {
    pub fn validate(&self) -> crate::Result<()> {
        if self.reservation_id.is_empty() {
            return Err(crate::StoreError::InvalidState(
                "tenant quota reservation request_id must not be empty".to_string(),
            ));
        }
        self.scope
            .validate_root_only("tenant quota reservation request")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaReservationOutcome {
    pub quota: TenantQuotaState,
    pub object: Option<TenantObjectAccounting>,
    pub reservation: TenantQuotaReservation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaFinalizeRequest {
    pub reservation_id: String,
    pub expected_object_version: Option<u64>,
    pub committed_length: Option<u64>,
    pub route_version: Option<RouteVersion>,
    pub state: TenantObjectAccountingState,
    pub updated_at_ms: u64,
    pub updated_by: String,
}

impl TenantQuotaFinalizeRequest {
    pub fn validate(&self) -> crate::Result<()> {
        if self.reservation_id.is_empty() {
            return Err(crate::StoreError::InvalidState(
                "tenant quota finalize reservation_id must not be empty".to_string(),
            ));
        }
        match (self.state, self.committed_length) {
            (TenantObjectAccountingState::Active, Some(_)) => Ok(()),
            (TenantObjectAccountingState::Deleted, None) => Ok(()),
            (TenantObjectAccountingState::Active, None) => Err(crate::StoreError::InvalidState(
                "tenant quota finalize active object requires committed_length".to_string(),
            )),
            (TenantObjectAccountingState::Deleted, Some(_)) => {
                Err(crate::StoreError::InvalidState(
                    "tenant quota finalize deleted object must not carry committed_length"
                        .to_string(),
                ))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaFinalizeOutcome {
    pub quota: TenantQuotaState,
    pub object: Option<TenantObjectAccounting>,
    pub reservation: TenantQuotaReservation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantQuotaAbortOutcome {
    pub quota: TenantQuotaState,
    pub reservation: TenantQuotaReservation,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantExecutionFairnessPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_remote_batch_items_per_tenant: Option<usize>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantBandwidthShapingPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_remote_batch_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_remote_batch_burst_items: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inflight_bytes_per_batch: Option<u64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantPlacementPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_replica_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer_local: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer_alloc_in_same_node: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_storage_owners: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_segments: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantPolicySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing: Option<TenantRoutePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<TenantQuotaPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fairness: Option<TenantExecutionFairnessPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shaping: Option<TenantBandwidthShapingPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<TenantPlacementPolicy>,
}

impl TenantPolicySpec {
    pub fn merged_with(&self, overlay: &Self) -> Self {
        Self {
            routing: Some(merge_routing_policy(
                self.routing.as_ref(),
                overlay.routing.as_ref(),
            ))
            .filter(|policy| policy.route_topk.is_some()),
            quota: Some(merge_quota_policy(
                self.quota.as_ref(),
                overlay.quota.as_ref(),
            ))
            .filter(|policy| policy.max_bytes.is_some() || policy.max_objects.is_some()),
            fairness: Some(merge_fairness_policy(
                self.fairness.as_ref(),
                overlay.fairness.as_ref(),
            ))
            .filter(|policy| policy.max_remote_batch_items_per_tenant.is_some()),
            shaping: Some(merge_shaping_policy(
                self.shaping.as_ref(),
                overlay.shaping.as_ref(),
            ))
            .filter(|policy| {
                policy.max_remote_batch_bytes.is_some()
                    || policy.max_remote_batch_burst_items.is_some()
                    || policy.max_inflight_bytes_per_batch.is_some()
            }),
            placement: Some(merge_placement_policy(
                self.placement.as_ref(),
                overlay.placement.as_ref(),
            ))
            .filter(|policy| {
                policy.default_replica_count.is_some()
                    || policy.prefer_local.is_some()
                    || policy.prefer_alloc_in_same_node.is_some()
                    || policy.preferred_storage_owners.is_some()
                    || policy.preferred_segments.is_some()
            }),
        }
    }

    pub fn resolve_for_scope<'a>(
        policies: impl IntoIterator<Item = &'a TenantPolicy>,
        scope: &crate::NamespaceScope,
    ) -> Self {
        let mut resolved = Self::default();
        let mut matching = policies
            .into_iter()
            .filter(|policy| policy.scope.matches_namespace(scope))
            .collect::<Vec<_>>();
        matching.sort_by_key(|policy| policy.scope.specificity());
        for policy in matching {
            resolved = resolved.merged_with(&policy.spec);
        }
        resolved
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TenantPolicy {
    pub scope: TenantPolicyScope,
    pub spec: TenantPolicySpec,
    pub version: u64,
    pub updated_at_ms: u64,
    pub updated_by: String,
}

impl TenantPolicy {
    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate()
    }
}

fn merge_routing_policy(
    base: Option<&TenantRoutePolicy>,
    overlay: Option<&TenantRoutePolicy>,
) -> TenantRoutePolicy {
    TenantRoutePolicy {
        route_topk: overlay
            .and_then(|policy| policy.route_topk)
            .or(base.and_then(|policy| policy.route_topk)),
    }
}

fn merge_quota_policy(
    base: Option<&TenantQuotaPolicy>,
    overlay: Option<&TenantQuotaPolicy>,
) -> TenantQuotaPolicy {
    TenantQuotaPolicy {
        max_bytes: overlay
            .and_then(|policy| policy.max_bytes)
            .or(base.and_then(|policy| policy.max_bytes)),
        max_objects: overlay
            .and_then(|policy| policy.max_objects)
            .or(base.and_then(|policy| policy.max_objects)),
    }
}

fn merge_fairness_policy(
    base: Option<&TenantExecutionFairnessPolicy>,
    overlay: Option<&TenantExecutionFairnessPolicy>,
) -> TenantExecutionFairnessPolicy {
    TenantExecutionFairnessPolicy {
        max_remote_batch_items_per_tenant: overlay
            .and_then(|policy| policy.max_remote_batch_items_per_tenant)
            .or(base.and_then(|policy| policy.max_remote_batch_items_per_tenant)),
    }
}

fn merge_shaping_policy(
    base: Option<&TenantBandwidthShapingPolicy>,
    overlay: Option<&TenantBandwidthShapingPolicy>,
) -> TenantBandwidthShapingPolicy {
    TenantBandwidthShapingPolicy {
        max_remote_batch_bytes: overlay
            .and_then(|policy| policy.max_remote_batch_bytes)
            .or(base.and_then(|policy| policy.max_remote_batch_bytes)),
        max_remote_batch_burst_items: overlay
            .and_then(|policy| policy.max_remote_batch_burst_items)
            .or(base.and_then(|policy| policy.max_remote_batch_burst_items)),
        max_inflight_bytes_per_batch: overlay
            .and_then(|policy| policy.max_inflight_bytes_per_batch)
            .or(base.and_then(|policy| policy.max_inflight_bytes_per_batch)),
    }
}

fn merge_placement_policy(
    base: Option<&TenantPlacementPolicy>,
    overlay: Option<&TenantPlacementPolicy>,
) -> TenantPlacementPolicy {
    TenantPlacementPolicy {
        default_replica_count: overlay
            .and_then(|policy| policy.default_replica_count)
            .or(base.and_then(|policy| policy.default_replica_count)),
        prefer_local: overlay
            .and_then(|policy| policy.prefer_local)
            .or(base.and_then(|policy| policy.prefer_local)),
        prefer_alloc_in_same_node: overlay
            .and_then(|policy| policy.prefer_alloc_in_same_node)
            .or(base.and_then(|policy| policy.prefer_alloc_in_same_node)),
        preferred_storage_owners: overlay
            .and_then(|policy| policy.preferred_storage_owners.clone())
            .or(base.and_then(|policy| policy.preferred_storage_owners.clone())),
        preferred_segments: overlay
            .and_then(|policy| policy.preferred_segments.clone())
            .or(base.and_then(|policy| policy.preferred_segments.clone())),
    }
}

fn default_segment_alignment_bytes() -> u64 {
    1
}

fn deserialize_segment_target_chunks_or_object<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<SegmentTargetChunk>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_vec_or_object(deserializer, "a segment target chunk array or an object")
}

pub(crate) fn deserialize_string_vec_or_object<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_vec_or_object(deserializer, "a string array or an object")
}

fn deserialize_vec_or_object<'de, D, T>(
    deserializer: D,
    expected: &'static str,
) -> std::result::Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct VecOrObjectVisitor<T> {
        expected: &'static str,
        _item: PhantomData<T>,
    }

    impl<'de, T> Visitor<'de> for VecOrObjectVisitor<T>
    where
        T: Deserialize<'de>,
    {
        type Value = Vec<T>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.expected)
        }

        fn visit_seq<A>(self, mut sequence: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut items = Vec::new();
            while let Some(item) = sequence.next_element()? {
                items.push(item);
            }
            Ok(items)
        }

        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut items = Vec::new();
            while let Some((_key, value)) = map.next_entry::<IgnoredAny, T>()? {
                items.push(value);
            }
            Ok(items)
        }
    }

    deserializer.deserialize_any(VecOrObjectVisitor {
        expected,
        _item: PhantomData,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        default_segment_alignment_bytes, ObjectKey, ObjectRoute, ReplicaRoute, ReplicaTier,
        RoutePolicy, RouteState, RouteVersion, SegmentAnnouncement, SegmentLifecycleState,
        SegmentName, SegmentReservation, SegmentTargetChunk, TenantObjectAccountingState,
        TenantPolicyScope, TenantPolicySpec, TenantQuotaFinalizeRequest, TenantQuotaPolicy,
        TenantRoutePolicy,
    };
    use crate::NamespaceScope;
    use crate::{
        scoped_logical_object_id, scoped_object_key, ClientEndpointSet, ClientEpoch, ClientLease,
        ClientLifecycleState, ClientRuntimeId, CompatibilityDescriptor, RouteControlMode,
        METRICS_PORT_LABEL,
    };

    #[test]
    fn object_and_segment_name_helpers_wrap_strings_directly() {
        assert_eq!(ObjectKey::new("alpha").0, "alpha");
        assert_eq!(SegmentName::new("segment-a").0, "segment-a");
    }

    #[test]
    fn object_key_can_be_derived_from_namespace_scope() {
        let scope = NamespaceScope::new("tenant-a", "domain-a", "set-a");
        assert_eq!(
            ObjectKey::from_scope(&scope, "logical-a").0,
            "tenant-a::ns/domain-a/set-a/logical-a"
        );
        assert_eq!(
            ObjectKey::from_logical_id(&scoped_logical_object_id("tenant-a", "logical-a")),
            scoped_object_key("tenant-a", "logical-a")
        );
    }

    #[test]
    fn default_namespace_object_key_keeps_legacy_format() {
        let scope = NamespaceScope::with_defaults(Some("tenant-a"), None, None);
        assert_eq!(
            ObjectKey::from_scope(&scope, "logical-a").0,
            "tenant-a::logical-a"
        );
    }

    #[test]
    fn default_namespace_object_key_encodes_components_without_collisions() {
        let tenant_delimiter_in_key = NamespaceScope::with_defaults(Some("a"), None, None);
        let delimiter_in_tenant = NamespaceScope::with_defaults(Some("a::b"), None, None);

        let key_a = ObjectKey::from_scope(&tenant_delimiter_in_key, "b::c");
        let key_b = ObjectKey::from_scope(&delimiter_in_tenant, "c");

        assert_eq!(key_a.0, "a::b%3A%3Ac");
        assert_eq!(key_b.0, "a%3A%3Ab::c");
        assert_ne!(key_a, key_b);
    }

    #[test]
    fn non_default_namespace_object_key_includes_full_scope() {
        let scope_a = NamespaceScope::new("tenant-a", "domain-a", "set-a");
        let scope_b = NamespaceScope::new("tenant-a", "domain-b", "set-b");
        let key_a = ObjectKey::from_scope(&scope_a, "logical-a");
        let key_b = ObjectKey::from_scope(&scope_b, "logical-a");
        assert_ne!(key_a, key_b);
        assert_eq!(key_a.0, "tenant-a::ns/domain-a/set-a/logical-a");
        assert_eq!(key_b.0, "tenant-a::ns/domain-b/set-b/logical-a");
    }

    #[test]
    fn non_default_namespace_object_key_percent_encodes_components() {
        let scope = NamespaceScope::new("tenant/a", "domain b", "set::c");
        assert_eq!(
            ObjectKey::from_scope(&scope, "logical/key").0,
            "tenant%2Fa::ns/domain%20b/set%3A%3Ac/logical%2Fkey"
        );
    }

    #[test]
    fn object_set_uri_like_checkpoint_is_percent_encoded() {
        let object_set = "CHECKPOINT=oss://example-bucket/example-path/checkpoint-500/";
        let scope = NamespaceScope::new("tenant-a", "domain-a", object_set);
        assert_eq!(
            ObjectKey::from_scope(&scope, "weights/model.safetensors").0,
            "tenant-a::ns/domain-a/CHECKPOINT%3Doss%3A%2F%2Fexample-bucket%2Fexample-path%2Fcheckpoint-500%2F/weights%2Fmodel.safetensors"
        );
    }

    #[test]
    fn route_version_next_saturates_at_max_value() {
        assert_eq!(RouteVersion(9).next(), RouteVersion(10));
        assert_eq!(RouteVersion(u64::MAX).next(), RouteVersion(u64::MAX));
    }

    #[test]
    fn segment_announcement_defaults_state_and_alignment_for_serde() {
        let announcement: SegmentAnnouncement = serde_json::from_value(json!({
            "owner": {
                "stable_id": "runtime-a",
                "epoch": 1
            },
            "segment_name": "segment-a",
            "capacity_bytes": 4096,
            "used_bytes": 1024,
            "tags": ["storage"]
        }))
        .expect("announcement should deserialize");
        assert_eq!(announcement.state, SegmentLifecycleState::Active);
        assert_eq!(
            announcement.alignment_bytes,
            default_segment_alignment_bytes()
        );
    }

    #[test]
    fn segment_announcement_deserializes_empty_object_tags_for_redis_compat() {
        let announcement: SegmentAnnouncement = serde_json::from_value(json!({
            "owner": {
                "stable_id": "runtime-a",
                "epoch": 1
            },
            "segment_name": "segment-a",
            "capacity_bytes": 4096,
            "used_bytes": 0,
            "tags": {}
        }))
        .expect("announcement should deserialize");
        assert!(announcement.tags.is_empty());
    }

    #[test]
    fn segment_announcement_deserializes_empty_object_target_chunks_for_redis_compat() {
        let announcement: SegmentAnnouncement = serde_json::from_value(json!({
            "owner": {
                "stable_id": "runtime-a",
                "epoch": 1
            },
            "segment_name": "segment-a",
            "capacity_bytes": 4096,
            "used_bytes": 0,
            "target_chunks": {},
            "tags": []
        }))
        .expect("announcement should deserialize");
        assert!(announcement.target_chunks.is_empty());
    }

    #[test]
    fn segment_announcement_deserializes_object_target_chunks_for_redis_compat() {
        let announcement: SegmentAnnouncement = serde_json::from_value(json!({
            "owner": {
                "stable_id": "runtime-a",
                "epoch": 1
            },
            "segment_name": "segment-a",
            "capacity_bytes": 4096,
            "used_bytes": 0,
            "target_chunks": {
                "1": {
                    "logical_offset": 0,
                    "target_offset": 8192,
                    "length_bytes": 4096
                }
            },
            "tags": []
        }))
        .expect("announcement should deserialize");
        assert_eq!(
            announcement.target_chunks,
            vec![SegmentTargetChunk {
                logical_offset: 0,
                target_offset: 8192,
                length_bytes: 4096,
            }]
        );
    }

    #[test]
    fn client_lease_round_trip_keeps_runtime_contract() {
        let lease = ClientLease {
            runtime: ClientRuntimeId::new("runtime-a", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints: ClientEndpointSet::default(),
            expires_at_ms: 42,
        };
        let encoded = serde_json::to_value(&lease).expect("lease should serialize");
        let decoded: ClientLease =
            serde_json::from_value(encoded).expect("lease should deserialize");
        assert_eq!(
            decoded.runtime,
            ClientRuntimeId::new("runtime-a", ClientEpoch(1))
        );
        assert_eq!(decoded.state, ClientLifecycleState::Active);
        assert_eq!(decoded.expires_at_ms, 42);
    }

    #[test]
    fn client_lease_metrics_port_is_compatible_label_extension() {
        let mut endpoints = ClientEndpointSet::default();
        endpoints
            .labels
            .insert(METRICS_PORT_LABEL.to_string(), "19300".to_string());
        let lease = ClientLease {
            runtime: ClientRuntimeId::new("runtime-a", ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            compatibility: CompatibilityDescriptor::default(),
            endpoints,
            expires_at_ms: 42,
        };
        let encoded = serde_json::to_value(&lease).expect("lease should serialize");

        assert!(encoded.get(METRICS_PORT_LABEL).is_none());
        assert_eq!(
            encoded
                .pointer(&format!("/endpoints/labels/{METRICS_PORT_LABEL}"))
                .and_then(|value| value.as_str()),
            Some("19300")
        );
        let decoded: ClientLease =
            serde_json::from_value(encoded).expect("lease should deserialize");
        assert_eq!(
            decoded
                .endpoints
                .labels
                .get(METRICS_PORT_LABEL)
                .map(String::as_str),
            Some("19300")
        );
    }

    // --- Adversarial: TenantPolicyScope validation matrix ---------------

    #[test]
    fn tenant_policy_scope_accepts_valid_combinations() {
        TenantPolicyScope::new("t", None::<String>, None::<String>)
            .validate()
            .expect("root scope");
        TenantPolicyScope::new("t", Some("d"), None::<String>)
            .validate()
            .expect("tenant + domain");
        TenantPolicyScope::new("t", Some("d"), Some("s"))
            .validate()
            .expect("tenant + domain + set");
    }

    #[test]
    fn tenant_policy_scope_rejects_empty_tenant() {
        assert!(TenantPolicyScope::new("", None::<String>, None::<String>)
            .validate()
            .is_err());
    }

    #[test]
    fn tenant_policy_scope_rejects_object_set_without_domain() {
        assert!(TenantPolicyScope::new("t", None::<String>, Some("s"))
            .validate()
            .is_err());
    }

    #[test]
    fn tenant_policy_scope_specificity_increases_with_depth() {
        assert_eq!(
            TenantPolicyScope::new("t", None::<String>, None::<String>).specificity(),
            1
        );
        assert_eq!(
            TenantPolicyScope::new("t", Some("d"), None::<String>).specificity(),
            2
        );
        assert_eq!(
            TenantPolicyScope::new("t", Some("d"), Some("s")).specificity(),
            3
        );
    }

    #[test]
    fn tenant_policy_scope_matches_namespace_with_partial_scope() {
        let ns = crate::NamespaceScope::new("t", "d", "s");
        assert!(TenantPolicyScope::new("t", None::<String>, None::<String>).matches_namespace(&ns));
        assert!(TenantPolicyScope::new("t", Some("d"), None::<String>).matches_namespace(&ns));
        assert!(!TenantPolicyScope::new("t", Some("other"), None::<String>).matches_namespace(&ns));
        assert!(TenantPolicyScope::new("t", Some("d"), Some("s")).matches_namespace(&ns));
        assert!(!TenantPolicyScope::new("t", Some("d"), Some("other")).matches_namespace(&ns));
    }

    #[test]
    fn tenant_policy_scope_ancestors_produces_three_levels() {
        let ns = crate::NamespaceScope::new("t", "d", "s");
        let ancestors = TenantPolicyScope::ancestors(&ns);
        assert_eq!(ancestors.len(), 3);
        assert!(ancestors[0].domain.is_none());
        assert!(ancestors[1].domain.is_some());
        assert!(ancestors[1].object_set.is_none());
        assert!(ancestors[2].object_set.is_some());
    }

    // --- Adversarial: TenantQuotaFinalizeRequest state-length matrix ----

    #[test]
    fn tenant_quota_finalize_request_validates_state_length_combinations() {
        TenantQuotaFinalizeRequest {
            reservation_id: "r".to_string(),
            expected_object_version: None,
            committed_length: Some(100),
            route_version: None,
            state: TenantObjectAccountingState::Active,
            updated_at_ms: 0,
            updated_by: "w".to_string(),
        }
        .validate()
        .expect("active with length");

        assert!(matches!(
            TenantQuotaFinalizeRequest {
                reservation_id: "r".to_string(),
                expected_object_version: None,
                committed_length: None,
                route_version: None,
                state: TenantObjectAccountingState::Active,
                updated_at_ms: 0,
                updated_by: "w".to_string(),
            }
            .validate()
            .unwrap_err(),
            crate::StoreError::InvalidState(_)
        ));

        TenantQuotaFinalizeRequest {
            reservation_id: "r".to_string(),
            expected_object_version: None,
            committed_length: None,
            route_version: None,
            state: TenantObjectAccountingState::Deleted,
            updated_at_ms: 0,
            updated_by: "w".to_string(),
        }
        .validate()
        .expect("deleted without length");

        assert!(matches!(
            TenantQuotaFinalizeRequest {
                reservation_id: "r".to_string(),
                expected_object_version: None,
                committed_length: Some(100),
                route_version: None,
                state: TenantObjectAccountingState::Deleted,
                updated_at_ms: 0,
                updated_by: "w".to_string(),
            }
            .validate()
            .unwrap_err(),
            crate::StoreError::InvalidState(_)
        ));
    }

    #[test]
    fn tenant_quota_finalize_request_rejects_empty_reservation_id() {
        let err = TenantQuotaFinalizeRequest {
            reservation_id: String::new(),
            expected_object_version: None,
            committed_length: Some(1),
            route_version: None,
            state: TenantObjectAccountingState::Active,
            updated_at_ms: 0,
            updated_by: "w".to_string(),
        }
        .validate()
        .unwrap_err();
        assert!(matches!(err, crate::StoreError::InvalidState(_)));
    }

    // --- Adversarial: policy-spec merge semantics -----------------------

    #[test]
    fn tenant_policy_spec_merge_overlay_wins_per_field() {
        let base = TenantPolicySpec {
            quota: Some(TenantQuotaPolicy {
                max_bytes: Some(100),
                max_objects: Some(10),
            }),
            routing: Some(TenantRoutePolicy {
                route_topk: Some(3),
            }),
            ..Default::default()
        };
        let overlay = TenantPolicySpec {
            quota: Some(TenantQuotaPolicy {
                max_bytes: Some(200),
                max_objects: None,
            }),
            routing: Some(TenantRoutePolicy {
                route_topk: Some(5),
            }),
            ..Default::default()
        };
        let merged = base.merged_with(&overlay);
        let q = merged.quota.as_ref().unwrap();
        assert_eq!(q.max_bytes, Some(200));
        assert_eq!(q.max_objects, Some(10));
        let r = merged.routing.as_ref().unwrap();
        assert_eq!(r.route_topk, Some(5));
    }

    #[test]
    fn tenant_policy_spec_merge_empty_overlay_preserves_base() {
        let base = TenantPolicySpec {
            quota: Some(TenantQuotaPolicy {
                max_bytes: Some(100),
                max_objects: Some(10),
            }),
            ..Default::default()
        };
        let merged = base.merged_with(&TenantPolicySpec::default());
        assert_eq!(merged.quota.as_ref().unwrap().max_bytes, Some(100));
    }

    // --- Adversarial: RoutePolicy semantic equality ---------------------

    #[test]
    fn route_policy_semantic_match_ignores_creator_metadata() {
        let a = RoutePolicy {
            route_topk: 3,
            route_control: RouteControlMode::MetadataOnly,
            created_by: ClientRuntimeId::new("a", ClientEpoch(1)),
            created_at_ms: 100,
        };
        let b = RoutePolicy {
            route_topk: 3,
            route_control: RouteControlMode::MetadataOnly,
            created_by: ClientRuntimeId::new("b", ClientEpoch(2)),
            created_at_ms: 200,
        };
        assert!(a.semantically_matches(&b));
        let c = RoutePolicy {
            route_topk: 5,
            ..a.clone()
        };
        assert!(!a.semantically_matches(&c));
    }

    // --- Adversarial: ObjectRoute serde with / without optional fields ---

    #[test]
    fn object_route_serde_round_trip_with_all_optional_fields_populated() {
        let route = ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new("tenant::key"),
            namespace: Some(crate::NamespaceScope::new("t", "d", "s")),
            logical_key: Some("key".to_string()),
            canonical_key: Some("t/d/s/key".to_string()),
            sharing_scope: Some("shared".to_string()),
            qos_tier: Some("premium".to_string()),
            version: RouteVersion(42),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("node", ClientEpoch(1)),
                segment_name: SegmentName::new("seg"),
                allocation_id: Some(42),
                offset: Some(0),
                segment_offset: 0,
                length: 1024,
                checksum: None,
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        };
        let encoded = serde_json::to_string(&route).unwrap();
        let decoded: ObjectRoute = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, route);
    }

    #[test]
    fn object_route_serde_accepts_legacy_replica_without_offset() {
        let encoded = r#"{
            "key":"tenant::key",
            "version":1,
            "state":"Active",
            "compatibility":{
                "store_api_version":1,
                "metadata_schema_version":1,
                "transport_api_version":1,
                "capabilities":[],
                "store_api_minor_version":0
            },
            "replicas":[{
                "owner":{"stable_id":"node","epoch":1},
                "segment_name":"seg",
                "segment_offset":64,
                "length":16,
                "checksum":null,
                "tier":"Dram",
                "priority":0
            }]
        }"#;

        let decoded: ObjectRoute = serde_json::from_str(encoded).unwrap();
        assert_eq!(decoded.replicas[0].offset, None);
        assert_eq!(decoded.replicas[0].allocation_id, None);
        assert_eq!(decoded.replicas[0].segment_offset, 64);
    }

    #[test]
    fn object_route_preserves_snapshot_storage_policy() {
        let encoded = json!({
            "key": "tenant::weights/revision/manifest",
            "version": 1,
            "state": "Active",
            "compatibility": CompatibilityDescriptor::default(),
            "replicas": [],
            "storage_policy": {
                "with_hard_pin": true,
                "group_ids": ["weights/revision"],
                "data_type": "metadata"
            }
        });
        let route: ObjectRoute = serde_json::from_value(encoded.clone()).unwrap();
        let persisted = serde_json::to_value(route).unwrap();
        assert_eq!(persisted["storage_policy"], encoded["storage_policy"]);
    }

    #[test]
    fn segment_reservation_serde_accepts_legacy_payload_without_allocation_id() {
        let encoded = r#"{
            "owner":{"stable_id":"node","epoch":1},
            "segment_name":"seg",
            "offset_bytes":64,
            "length_bytes":16
        }"#;

        let decoded: SegmentReservation = serde_json::from_str(encoded).unwrap();
        assert_eq!(decoded.allocation_id, 0);
    }

    #[test]
    fn object_route_serde_round_trip_without_optional_fields() {
        let route = ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new("tenant::bare"),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(1),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: Vec::<ReplicaRoute>::new(),
            cold_backing: None,
            nof_backing: None,
        };
        let encoded = serde_json::to_string(&route).unwrap();
        let decoded: ObjectRoute = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, route);
    }
}
