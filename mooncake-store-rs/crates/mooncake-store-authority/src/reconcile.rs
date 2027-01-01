//! Ordering and repair rules shared by full reads, listings and presence probes.
use std::collections::BTreeMap;
use std::fmt::Write as _;

use mooncake_store_core::{
    AllocationRouteReference, AllocationRouteReferenceState, ObjectKey, ObjectRoute, ReplicaRoute,
    ReplicaTier, RouteState, RouteVersion,
};
use tracing::warn;

use crate::{RouteAuthorityPresence, RouteAuthorityRecord, RouteCasRequest, RouteMetricsSink};

const ROUTE_REPAIR_MISSING_AUTHORITY: &str = "route_repair_missing_authority";
const ROUTE_REPAIR_STALE_AUTHORITY: &str = "route_repair_stale_authority";
const ROUTE_REPAIR_DIVERGENT_AUTHORITY: &str = "route_repair_divergent_authority";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteAuthorityValue {
    Route(Box<ObjectRoute>),
    DeleteMarker(RouteVersion),
}

impl RouteAuthorityValue {
    pub fn version(&self) -> RouteVersion {
        match self {
            Self::Route(route) => route.version,
            Self::DeleteMarker(version) => *version,
        }
    }

    pub fn into_route(self) -> Option<ObjectRoute> {
        match self {
            Self::Route(route) => Some(*route),
            Self::DeleteMarker(_) => None,
        }
    }
}

#[derive(Clone, Default)]
pub enum RouteAuthorityObservation {
    #[default]
    Unobserved,
    Missing,
    Present(RouteAuthorityValue),
}

impl RouteAuthorityObservation {
    pub fn repair_request(
        key: &ObjectKey,
        best: &RouteAuthorityValue,
        observed: &RouteAuthorityObservation,
    ) -> Option<RouteCasRequest> {
        let expected = match observed {
            RouteAuthorityObservation::Missing => {
                <dyn RouteMetricsSink>::route_repair(ROUTE_REPAIR_MISSING_AUTHORITY);
                None
            }
            RouteAuthorityObservation::Present(current) if current.version() < best.version() => {
                <dyn RouteMetricsSink>::route_repair(ROUTE_REPAIR_STALE_AUTHORITY);
                Some(current.version())
            }
            RouteAuthorityObservation::Present(current)
                if current.version() == best.version() && current != best =>
            {
                <dyn RouteMetricsSink>::route_repair(ROUTE_REPAIR_DIVERGENT_AUTHORITY);
                Some(current.version())
            }
            _ => return None,
        };
        Some(match best {
            RouteAuthorityValue::Route(route) => RouteCasRequest {
                key: key.clone(),
                expected,
                next: Some(route.as_ref().clone()),
            },
            RouteAuthorityValue::DeleteMarker(version) => RouteCasRequest {
                key: key.clone(),
                expected: Some(*version),
                next: None,
            },
        })
    }
}

impl RouteAuthorityValue {
    pub fn merge_into(
        current: &mut Option<RouteAuthorityValue>,
        candidate: RouteAuthorityValue,
        authority: &str,
        key: &ObjectKey,
        readable: impl Fn(&ObjectRoute) -> bool,
    ) {
        let Some(existing) = current.as_mut() else {
            *current = Some(candidate);
            return;
        };
        if candidate.version() > existing.version() {
            *existing = candidate;
            return;
        }
        if candidate.version() != existing.version() {
            return;
        }
        match (existing, candidate) {
            (existing, RouteAuthorityValue::DeleteMarker(version)) => {
                *existing = RouteAuthorityValue::DeleteMarker(version);
            }
            (RouteAuthorityValue::Route(existing), RouteAuthorityValue::Route(candidate)) => {
                if prefer_candidate(existing, &candidate, authority, key, readable) {
                    *existing = candidate;
                }
            }
            (RouteAuthorityValue::DeleteMarker(_), RouteAuthorityValue::Route(_)) => {}
        }
    }
}

fn prefer_candidate(
    existing: &ObjectRoute,
    candidate: &ObjectRoute,
    authority: &str,
    key: &ObjectKey,
    readable: impl Fn(&ObjectRoute) -> bool,
) -> bool {
    if candidate.version != existing.version {
        return candidate.version > existing.version;
    }
    if existing == candidate {
        return false;
    }
    // Keep the pending deletion and its backing descriptors until cleanup completes.
    let choose_candidate = match (
        candidate.state == RouteState::Deleting,
        existing.state == RouteState::Deleting,
    ) {
        (true, false) => true,
        (false, true) => false,
        _ => match (readable(candidate), readable(existing)) {
            (true, false) => true,
            (false, true) => false,
            _ => canonical_route_key(candidate) < canonical_route_key(existing),
        },
    };
    warn!(
        key = %key.0,
        authority,
        version = candidate.version.0,
        canonical = if choose_candidate { "candidate" } else { "existing" },
        "route authorities disagree on the same route version; choosing canonical route"
    );
    choose_candidate
}

impl RouteAuthorityValue {
    pub fn merge_listing(
        routes: &mut BTreeMap<String, ObjectRoute>,
        candidate: ObjectRoute,
        authority: &str,
        readable: impl Fn(&ObjectRoute) -> bool,
    ) {
        if routes.get(&candidate.key.0).is_none_or(|existing| {
            prefer_candidate(existing, &candidate, authority, &candidate.key, readable)
        }) {
            routes.insert(candidate.key.0.clone(), candidate);
        }
    }

    /// Replica confirmation keeps the newest positive proof, including
    /// references that are absent from other authorities.
    pub fn confirm_reference(
        referenced: &mut Option<ObjectRoute>,
        record: RouteAuthorityRecord,
        replica: &ReplicaRoute,
    ) {
        if let Some(Self::Route(route)) = record.resolve() {
            if referenced
                .as_ref()
                .is_none_or(|current| route.version > current.version)
                && route
                    .replicas
                    .iter()
                    .any(|candidate| candidate.same_allocation(replica))
            {
                *referenced = Some(*route);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoutePresenceVersion {
    Live(RouteVersion),
    Delete(RouteVersion),
}

impl RoutePresenceVersion {
    pub fn is_live(self) -> bool {
        matches!(self, Self::Live(_))
    }

    pub fn version(self) -> RouteVersion {
        match self {
            Self::Live(version) | Self::Delete(version) => version,
        }
    }

    pub fn merge_into(resolved: &mut Option<Self>, candidate: Self) {
        if resolved.is_none_or(|current| {
            candidate.version() > current.version()
                || (candidate.version() == current.version()
                    && !candidate.is_live()
                    && current.is_live())
        }) {
            *resolved = Some(candidate);
        }
    }
}

impl From<RouteAuthorityValue> for RoutePresenceVersion {
    fn from(value: RouteAuthorityValue) -> Self {
        match value {
            RouteAuthorityValue::Route(route) if route.state == RouteState::Active => {
                Self::Live(route.version)
            }
            RouteAuthorityValue::Route(route) => Self::Delete(route.version),
            RouteAuthorityValue::DeleteMarker(version) => Self::Delete(version),
        }
    }
}

impl RouteAuthorityPresence {
    /// For an equal version a delete always dominates a live record.
    pub fn resolve(self) -> Option<RoutePresenceVersion> {
        match (self.live_version, self.delete_version) {
            (Some(live), Some(delete)) if live <= delete => {
                <dyn RouteMetricsSink>::delete_marker_event("route_marker_conflict", 1);
                Some(RoutePresenceVersion::Delete(delete))
            }
            (Some(live), _) => Some(RoutePresenceVersion::Live(live)),
            (None, delete) => delete.map(RoutePresenceVersion::Delete),
        }
    }
}

impl RouteAuthorityRecord {
    /// Merges allocation observations from a sharded route directory. A route is
    /// present only on its ranked authorities, so `Exact` from those authorities
    /// naturally coexists with `Absent` from the remaining authorities. The exact
    /// key is then verified by `confirm_replica_reference` before lifecycle state
    /// is finalized.
    pub fn merge_allocation_reference(
        previous: Option<&AllocationRouteReference>,
        observed: AllocationRouteReference,
    ) -> AllocationRouteReference {
        let Some(previous) = previous else {
            return observed;
        };
        if previous.state == AllocationRouteReferenceState::Conflict
            || observed.state == AllocationRouteReferenceState::Conflict
        {
            return AllocationRouteReference::conflict();
        }
        match (previous.state, observed.state) {
            (AllocationRouteReferenceState::Absent, AllocationRouteReferenceState::Absent) => {
                AllocationRouteReference::absent()
            }
            (AllocationRouteReferenceState::Absent, AllocationRouteReferenceState::Exact)
                if observed.route_key.is_some() =>
            {
                observed
            }
            (AllocationRouteReferenceState::Exact, AllocationRouteReferenceState::Absent)
                if previous.route_key.is_some() =>
            {
                previous.clone()
            }
            (AllocationRouteReferenceState::Exact, AllocationRouteReferenceState::Exact)
                if previous.route_key.is_some() && previous.route_key == observed.route_key =>
            {
                previous.clone()
            }
            _ => AllocationRouteReference::conflict(),
        }
    }

    pub fn merge_allocation_state(
        previous: Option<AllocationRouteReferenceState>,
        observed: AllocationRouteReferenceState,
    ) -> AllocationRouteReferenceState {
        match previous {
            None => observed,
            Some(previous) if previous == observed => previous,
            Some(_) => AllocationRouteReferenceState::Conflict,
        }
    }

    /// Never use an incomplete negative observation as permission to reclaim.
    pub fn finish_allocation_reference(
        reference: AllocationRouteReference,
        incomplete: bool,
    ) -> AllocationRouteReference {
        if incomplete && reference.state == AllocationRouteReferenceState::Absent {
            AllocationRouteReference::conflict()
        } else {
            reference
        }
    }

    pub fn resolve(self) -> Option<RouteAuthorityValue> {
        let presence = RouteAuthorityPresence {
            live_version: self.route.as_ref().map(|route| route.version),
            delete_version: self.delete_version,
        };
        match presence.resolve()? {
            RoutePresenceVersion::Live(_) => self
                .route
                .map(|route| RouteAuthorityValue::Route(Box::new(route))),
            RoutePresenceVersion::Delete(version) => {
                Some(RouteAuthorityValue::DeleteMarker(version))
            }
        }
    }
}

fn route_state_rank(state: RouteState) -> u8 {
    match state {
        RouteState::Active => 0,
        RouteState::Deleting => 1,
        RouteState::Tombstone => 2,
    }
}

fn replica_tier_rank(tier: ReplicaTier) -> u8 {
    match tier {
        ReplicaTier::Dram => 0,
        ReplicaTier::Nvme => 1,
        ReplicaTier::File => 2,
        ReplicaTier::Unknown => 3,
    }
}

fn canonical_route_key(route: &ObjectRoute) -> String {
    let mut key = String::new();
    let _ = write!(
        key,
        "{}|{}|{}|{}|{}|{}|{}|",
        route.key.0,
        route.version.0,
        route_state_rank(route.state),
        route.compatibility.store_api_version,
        route.compatibility.store_api_minor_version,
        route.compatibility.metadata_schema_version,
        route.compatibility.transport_api_version,
    );
    for capability in &route.compatibility.capabilities {
        key.push_str(capability);
        key.push(',');
    }
    key.push('|');
    for replica in &route.replicas {
        append_replica_key(&mut key, replica);
    }
    key
}

fn append_replica_key(key: &mut String, replica: &ReplicaRoute) {
    let offset = replica
        .offset
        .map(|offset| offset.to_string())
        .unwrap_or_else(|| "legacy".to_string());
    let allocation_id = replica
        .allocation_id
        .filter(|allocation_id| *allocation_id != 0)
        .map(|allocation_id| format!("0:{allocation_id:020}"))
        .unwrap_or_else(|| "1:legacy".to_string());
    let _ = write!(
        key,
        "{}|{}|{}|{}|{}|{}|{}|{}|{};",
        replica.owner,
        replica.segment_name.0,
        allocation_id,
        offset,
        replica.segment_offset,
        replica.length,
        replica.checksum.unwrap_or_default(),
        replica_tier_rank(replica.tier),
        replica.priority,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEpoch, ClientRuntimeId, CompatibilityDescriptor, ReplicaRoute, ReplicaTier,
        RouteState, RouteVersion, SegmentName,
    };

    fn merge_fresher_route(
        current: &mut Option<ObjectRoute>,
        candidate: ObjectRoute,
        authority: &str,
        key: &ObjectKey,
        readable: impl Fn(&ObjectRoute) -> bool,
    ) {
        let mut resolved = current
            .take()
            .map(|route| RouteAuthorityValue::Route(Box::new(route)));
        RouteAuthorityValue::merge_into(
            &mut resolved,
            RouteAuthorityValue::Route(Box::new(candidate)),
            authority,
            key,
            readable,
        );
        *current = resolved.and_then(RouteAuthorityValue::into_route);
    }

    fn test_route(key: &str, version: u64) -> ObjectRoute {
        ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new(key.to_string()),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(version),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
                segment_name: SegmentName::new("seg".to_string()),
                allocation_id: None,
                segment_offset: 0,
                length: 100,
                checksum: Some(42),
                offset: Some(0),
                tier: ReplicaTier::Dram,
                priority: 0,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    fn test_route_different_replica(key: &str, version: u64) -> ObjectRoute {
        ObjectRoute {
            storage_policy: None,
            key: ObjectKey::new(key.to_string()),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(version),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            replicas: vec![ReplicaRoute {
                owner: ClientRuntimeId::new("other-owner", ClientEpoch(1)),
                segment_name: SegmentName::new("other-seg".to_string()),
                allocation_id: None,
                segment_offset: 0,
                length: 200,
                checksum: Some(99),
                offset: Some(0),
                tier: ReplicaTier::Nvme,
                priority: 1,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    #[test]
    fn repair_request_missing_generates_insert() {
        let best = RouteAuthorityValue::Route(Box::new(test_route("key-a", 3)));
        let result = RouteAuthorityObservation::repair_request(
            &ObjectKey::new("key-a".to_string()),
            &best,
            &RouteAuthorityObservation::Missing,
        );
        let req = result.expect("should generate repair");
        assert_eq!(req.expected, None);
        assert_eq!(req.next.as_ref().unwrap().version, RouteVersion(3));
    }

    #[test]
    fn repair_request_stale_generates_update() {
        let stale = test_route("key-a", 1);
        let best = RouteAuthorityValue::Route(Box::new(test_route("key-a", 3)));
        let result = RouteAuthorityObservation::repair_request(
            &ObjectKey::new("key-a".to_string()),
            &best,
            &RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(stale))),
        );
        let req = result.expect("should generate repair");
        assert_eq!(req.expected, Some(RouteVersion(1)));
        assert_eq!(req.next.as_ref().unwrap().version, RouteVersion(3));
    }

    #[test]
    fn repair_request_divergent_same_version() {
        let divergent = test_route_different_replica("key-a", 3);
        let best = RouteAuthorityValue::Route(Box::new(test_route("key-a", 3)));
        let result = RouteAuthorityObservation::repair_request(
            &ObjectKey::new("key-a".to_string()),
            &best,
            &RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(divergent))),
        );
        let req = result.expect("should generate repair for divergent");
        assert_eq!(req.expected, Some(RouteVersion(3)));
    }

    #[test]
    fn repair_request_up_to_date_returns_none() {
        let best = RouteAuthorityValue::Route(Box::new(test_route("key-a", 3)));
        let result = RouteAuthorityObservation::repair_request(
            &ObjectKey::new("key-a".to_string()),
            &best,
            &RouteAuthorityObservation::Present(best.clone()),
        );
        assert!(result.is_none());
    }

    #[test]
    fn merge_fresher_route_higher_version_wins() {
        let mut current = Some(test_route("key", 1));
        let candidate = test_route("key", 5);
        merge_fresher_route(
            &mut current,
            candidate.clone(),
            "auth-a",
            &ObjectKey::new("key".to_string()),
            |_| true,
        );
        assert_eq!(current.unwrap().version, RouteVersion(5));
    }

    #[test]
    fn merge_fresher_route_lower_version_loses() {
        let mut current = Some(test_route("key", 5));
        let candidate = test_route("key", 2);
        merge_fresher_route(
            &mut current,
            candidate,
            "auth-a",
            &ObjectKey::new("key".to_string()),
            |_| true,
        );
        assert_eq!(current.unwrap().version, RouteVersion(5));
    }

    #[test]
    fn merge_fresher_route_none_gets_filled() {
        let mut current: Option<ObjectRoute> = None;
        let candidate = test_route("key", 1);
        merge_fresher_route(
            &mut current,
            candidate.clone(),
            "auth-a",
            &ObjectKey::new("key".to_string()),
            |_| true,
        );
        assert_eq!(current.unwrap().version, RouteVersion(1));
    }

    #[test]
    fn merge_fresher_route_preserves_allocation_generation_over_legacy_copy() {
        let mut legacy = test_route("key", 1);
        legacy.replicas[0].allocation_id = None;
        let mut generated = legacy.clone();
        generated.replicas[0].allocation_id = Some(7);

        let mut current = Some(legacy);
        merge_fresher_route(
            &mut current,
            generated,
            "auth-a",
            &ObjectKey::new("key".to_string()),
            |_| true,
        );

        assert_eq!(current.unwrap().replicas[0].allocation_id, Some(7));
    }

    #[test]
    fn merge_route_listing_dedup_by_key() {
        let mut routes = BTreeMap::new();
        let old = test_route("key-x", 1);
        let new = test_route("key-x", 3);
        RouteAuthorityValue::merge_listing(&mut routes, old, "auth-a", |_| true);
        RouteAuthorityValue::merge_listing(&mut routes, new, "auth-b", |_| true);
        assert_eq!(routes.len(), 1);
        assert_eq!(routes["key-x"].version, RouteVersion(3));
    }

    #[test]
    fn delete_marker_wins_same_version_in_both_merge_orders() {
        let key = ObjectKey::new("key");
        let live = RouteAuthorityValue::Route(Box::new(test_route("key", 3)));
        let marker = RouteAuthorityValue::DeleteMarker(RouteVersion(3));
        for (first, second) in [(live.clone(), marker.clone()), (marker.clone(), live)] {
            let mut current = Some(first);
            RouteAuthorityValue::merge_into(&mut current, second, "authority", &key, |_| true);
            assert_eq!(current, Some(marker.clone()));
        }
    }

    #[test]
    fn newer_live_route_supersedes_delete_marker_in_both_merge_orders() {
        let key = ObjectKey::new("key");
        let live = test_route("key", 4);
        let value = RouteAuthorityValue::Route(Box::new(live.clone()));
        let marker = RouteAuthorityValue::DeleteMarker(RouteVersion(3));
        for (first, second) in [(marker.clone(), value.clone()), (value, marker)] {
            let mut current = Some(first);
            RouteAuthorityValue::merge_into(&mut current, second, "authority", &key, |_| true);
            assert_eq!(
                current.and_then(RouteAuthorityValue::into_route),
                Some(live.clone())
            );
        }
    }

    #[test]
    fn authority_merge_preserves_allocation_generation_over_legacy_copy() {
        let key = ObjectKey::new("key");
        let legacy = test_route("key", 4);
        let mut generated = legacy.clone();
        generated.replicas[0].allocation_id = Some(7);
        let mut current = Some(RouteAuthorityValue::Route(Box::new(legacy)));
        RouteAuthorityValue::merge_into(
            &mut current,
            RouteAuthorityValue::Route(Box::new(generated.clone())),
            "authority",
            &key,
            |_| true,
        );
        assert_eq!(
            current.and_then(RouteAuthorityValue::into_route),
            Some(generated)
        );
    }

    #[test]
    fn delete_marker_repairs_missing_and_stale_without_wrapping_a_route() {
        let key = ObjectKey::new("key");
        let marker = RouteAuthorityValue::DeleteMarker(RouteVersion(3));
        for observed in [
            RouteAuthorityObservation::Missing,
            RouteAuthorityObservation::Present(RouteAuthorityValue::Route(Box::new(test_route(
                "key", 1,
            )))),
        ] {
            let request = RouteAuthorityObservation::repair_request(&key, &marker, &observed)
                .expect("marker needs repair");
            assert_eq!(request.key, key);
            assert_eq!(request.expected, Some(RouteVersion(3)));
            assert_eq!(request.next, None);
        }
    }

    #[test]
    fn equally_versioned_routes_prefer_readable_replicas_in_either_order() {
        let a = test_route("key", 3);
        let b = test_route_different_replica("key", 3);
        let key = a.key.clone();
        for (first, second) in [(a.clone(), b.clone()), (b.clone(), a.clone())] {
            let mut current = Some(RouteAuthorityValue::Route(Box::new(first)));
            RouteAuthorityValue::merge_into(
                &mut current,
                RouteAuthorityValue::Route(Box::new(second)),
                "peer",
                &key,
                |route| route.replicas == b.replicas,
            );
            assert_eq!(
                current.and_then(RouteAuthorityValue::into_route),
                Some(b.clone())
            );
        }
    }

    #[test]
    fn non_active_route_is_a_delete_presence_version() {
        let mut route = test_route("key", 7);
        route.state = RouteState::Deleting;
        assert_eq!(
            RoutePresenceVersion::from(RouteAuthorityValue::Route(Box::new(route))),
            RoutePresenceVersion::Delete(RouteVersion(7))
        );
    }

    #[test]
    fn deleting_route_wins_equal_version_active_route_in_both_orders() {
        let key = ObjectKey::new("key");
        let active = test_route("key", 8);
        let mut deleting = active.clone();
        deleting.state = RouteState::Deleting;
        let deleting = RouteAuthorityValue::Route(Box::new(deleting));
        let active = RouteAuthorityValue::Route(Box::new(active));
        for (first, second) in [
            (active.clone(), deleting.clone()),
            (deleting.clone(), active),
        ] {
            let mut current = Some(first);
            RouteAuthorityValue::merge_into(&mut current, second, "authority", &key, |_| true);
            assert_eq!(current, Some(deleting.clone()));
        }
    }
}
