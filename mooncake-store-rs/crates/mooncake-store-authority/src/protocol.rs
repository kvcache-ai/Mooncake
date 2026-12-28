//! Conditional publication, fenced deletion and mirror propagation.
use crate::{CasResult, RouteCasRequest, RouteMetricsSink};
use mooncake_store_core::{
    ClientLease, ClientStableId, ObjectKey, ObjectRoute, Result, RouteState, RouteVersion,
    StoreError,
};

impl dyn crate::RouteCas {
    pub fn successor(version: RouteVersion) -> RouteVersion {
        version.next()
    }

    pub fn next_version(previous: Option<RouteVersion>) -> RouteVersion {
        previous.map(Self::successor).unwrap_or(RouteVersion(1))
    }

    pub fn next_for_publish(
        current: Option<&ObjectRoute>,
        lookup_marker: impl FnOnce() -> Option<RouteVersion>,
    ) -> RouteVersion {
        Self::next_version(current.map(|route| route.version).or_else(lookup_marker))
    }

    /// Only missing records need a second lookup. Keep request order and duplicates.
    pub fn next_for_batch(
        current: &[Option<ObjectRoute>],
        keys: &[ObjectKey],
        lookup_markers: impl FnOnce(&[ObjectKey]) -> Vec<Option<RouteVersion>>,
    ) -> Vec<RouteVersion> {
        debug_assert_eq!(current.len(), keys.len());
        let missing: Vec<_> = current
            .iter()
            .zip(keys)
            .filter(|(route, _)| route.is_none())
            .map(|(_, key)| key.clone())
            .collect();
        let mut markers = lookup_markers(&missing).into_iter();
        current
            .iter()
            .map(|route| Self::next_for_publish(route.as_ref(), || markers.next().flatten()))
            .collect()
    }

    /// Advance the version before removal so a delayed successor cannot
    /// resurrect the deleted route. Compaction must target that exact fence.
    pub fn delete_with_version_fence(
        current: &ObjectRoute,
        mut submit: impl FnMut(RouteVersion, Option<&ObjectRoute>) -> Result<CasResult>,
    ) -> Result<CasResult> {
        let mut fence = current.clone();
        fence.version = Self::successor(current.version);
        fence.state = RouteState::Tombstone;
        fence.replicas.clear();
        fence.cold_backing = None;
        fence.nof_backing = None;
        let result = submit(current.version, Some(&fence))?;
        if result.applied {
            // The marker survives compaction. A lost cleanup race must not undo success.
            if let Err(error) = submit(fence.version, None) {
                tracing::warn!(key = %current.key.0, version = fence.version.0, %error, "route fence compaction failed");
            }
        }
        Ok(result)
    }

    pub fn is_delete_marker(request: &RouteCasRequest) -> bool {
        request
            .next
            .as_ref()
            .is_none_or(|route| route.state == RouteState::Tombstone)
    }

    pub fn is_versioned_delete(request: &RouteCasRequest) -> bool {
        request.next.is_none() && request.expected.is_some()
    }

    pub fn delete_fanout_limit(topk: usize) -> usize {
        topk.saturating_mul(2)
    }

    /// Propagate a committed change only. Deletions also reach retained members.
    pub fn visit_mirrors(
        request: &RouteCasRequest,
        result: &CasResult,
        served: &ClientStableId,
        selected: &[ClientLease],
        deletion_targets: impl FnOnce() -> Vec<ClientLease>,
        mut visit: impl FnMut(&ClientLease, RouteCasRequest),
    ) {
        if !result.applied {
            return;
        }
        let deletion = Self::is_delete_marker(request);
        let targets;
        let replicas = if deletion {
            targets = deletion_targets();
            targets.as_slice()
        } else {
            selected
        };
        for peer in replicas {
            if &peer.runtime.stable_id == served {
                continue;
            }
            let update = if deletion {
                RouteCasRequest {
                    key: request.key.clone(),
                    expected: result.delete_version.or(request.expected),
                    next: None,
                }
            } else {
                request.clone()
            };
            visit(peer, update);
        }
    }

    pub fn mirror_attempts(
        requests: &[RouteCasRequest],
        delete_attempts: impl FnOnce() -> usize,
    ) -> usize {
        if requests.iter().any(Self::is_delete_marker) {
            delete_attempts()
        } else {
            1
        }
    }

    pub fn mirror_on_shutdown(
        route: ObjectRoute,
        local: &ClientStableId,
    ) -> Option<RouteCasRequest> {
        // A remaining local replica after drain signals a missed migration mirror.
        if route
            .replicas
            .iter()
            .any(|replica| &replica.owner.stable_id == local)
        {
            return None;
        }
        Some(RouteCasRequest {
            key: route.key.clone(),
            expected: None,
            next: Some(route),
        })
    }

    pub fn merge_delete_marker(
        current: Option<RouteVersion>,
        candidate: Option<RouteVersion>,
    ) -> Option<RouteVersion> {
        current.max(candidate)
    }

    pub fn can_retry_locally(error: &StoreError) -> bool {
        matches!(
            error,
            StoreError::NotFound(message) if message.contains("no reachable mirrored route authority")
        )
    }

    /// A create conflict without a live object may expose a retained delete
    /// version, a legacy floor, or require a fresh lookup.
    pub fn retry_create_version(
        result: &CasResult,
        expected: Option<RouteVersion>,
        attempted: RouteVersion,
        lookup: impl FnOnce() -> RouteVersion,
    ) -> Option<RouteVersion> {
        if result.applied || expected.is_some() || result.current.is_some() {
            return None;
        }
        if result.delete_version.is_none() && result.version_floor.is_some() {
            <dyn RouteMetricsSink>::delete_marker_event("legacy_floor_retry", 1);
        }
        let version = Self::recreate_version(result, lookup);
        (version > attempted).then_some(version)
    }

    fn recreate_version(result: &CasResult, lookup: impl FnOnce() -> RouteVersion) -> RouteVersion {
        result
            .delete_version
            .or(result.version_floor)
            .map(Self::successor)
            .unwrap_or_else(lookup)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovered_route_local_retry_only_covers_unreachable_authority() {
        assert!(<dyn crate::RouteCas>::can_retry_locally(
            &StoreError::NotFound(
                "no reachable mirrored route authority for recover-key".to_string()
            )
        ));
        assert!(!<dyn crate::RouteCas>::can_retry_locally(
            &StoreError::NotFound("different missing object".to_string())
        ));
        assert!(!<dyn crate::RouteCas>::can_retry_locally(
            &StoreError::InvalidState("route codec rejected manifest".to_string())
        ));
        assert!(!<dyn crate::RouteCas>::can_retry_locally(
            &StoreError::Metadata("redis authentication failed".to_string())
        ));
    }
}
