//! Object retention, snapshot and replay policy shared by both route modes.
use mooncake_store_core::{
    ObjectRoute, Result, RouteState, RouteUpdateResult, RouteVersion, StoreError,
};

pub(super) struct Publication;

impl Publication {
    pub(super) fn check_publish_target(current: Option<&ObjectRoute>, key: &str) -> Result<()> {
        if current.is_some_and(|route| route.state == RouteState::Deleting) {
            return Err(StoreError::Conflict(format!(
                "object deletion is still in progress for key {key}"
            )));
        }
        Ok(())
    }

    pub(super) fn check_overwrite(
        current: &ObjectRoute,
        policy: &mooncake_store_core::ObjectStoragePolicy,
        key: &str,
    ) -> Result<()> {
        if current.is_hard_pinned() || policy.with_hard_pin {
            return Err(StoreError::Conflict(format!(
                "immutable snapshot object already exists for key {key}"
            )));
        }
        Ok(())
    }

    pub(super) fn snapshot_matches(
        route: &ObjectRoute,
        policy: &mooncake_store_core::ObjectStoragePolicy,
        length: usize,
        readable: impl FnOnce(&ObjectRoute) -> bool,
    ) -> bool {
        let existing_length = route
            .replicas
            .iter()
            .min_by_key(|replica| replica.priority)
            .map(|replica| replica.length)
            .or_else(|| route.cold_backing.as_ref().map(|backing| backing.length))
            .or_else(|| route.nof_backing.as_ref().map(|backing| backing.length));
        policy.with_hard_pin
            && route.storage_policy.as_deref() == Some(policy)
            && route.state == RouteState::Active
            && existing_length == Some(length as u64)
            && readable(route)
    }

    /// Replays succeed when the current version already covers the update.
    pub(super) fn ensure_at_least(
        route: &ObjectRoute,
        current: Option<ObjectRoute>,
        submit: impl FnOnce(Option<RouteVersion>) -> Result<RouteUpdateResult>,
    ) -> Result<()> {
        let covers = |current: &ObjectRoute| current.version >= route.version;
        if current.as_ref().is_some_and(covers) {
            return Ok(());
        }
        let result = submit(current.map(|current| current.version))?;
        if result.applied || result.current.as_ref().is_some_and(covers) {
            return Ok(());
        }
        Err(StoreError::Conflict(format!(
            "route {} update lost to older route version",
            route.key.0
        )))
    }
}
