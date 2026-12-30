//! Restore cold and managed NoF backing from local manifests.
use mooncake_store_core::{
    ColdBackingRoute, ObjectKey, ObjectRoute, Result, RouteVersion, StoreError,
};

use mooncake_store_core::RouteUpdateResult;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::client) enum RecoveredBackingKind {
    Cold,
    Nof,
}

pub(in crate::client) enum RecoveredObjectOutcome {
    Registered,
    AlreadyConsistent,
    Superseded,
}

pub(super) struct RouteRecovery<'a> {
    pub key: &'a ObjectKey,
    pub version: RouteVersion,
    pub kind: RecoveredBackingKind,
    pub backing: ColdBackingRoute,
}

fn recovered_backing_is_consistent(
    current: &ObjectRoute,
    manifest_backing: &mooncake_store_core::ColdBackingRoute,
    backing_kind: RecoveredBackingKind,
) -> bool {
    match backing_kind {
        RecoveredBackingKind::Cold => current.cold_backing.as_ref().is_some_and(|backing| {
            backing.cold_tier_id == manifest_backing.cold_tier_id
                && backing.object_locator == manifest_backing.object_locator
                && backing.owner == manifest_backing.owner
                && backing.state == mooncake_store_core::ColdBackingState::Materialized
        }),
        RecoveredBackingKind::Nof => current.nof_backing.as_ref().is_some_and(|backing| {
            (backing.target_id == manifest_backing.cold_tier_id
                && backing.object_locator == manifest_backing.object_locator
                && backing.owner == manifest_backing.owner
                || backing.replicas.iter().any(|replica| {
                    replica.target_id == manifest_backing.cold_tier_id
                        && replica.object_locator == manifest_backing.object_locator
                        && replica.owner == manifest_backing.owner
                }))
                && backing.state == mooncake_store_core::ColdBackingState::Materialized
        }),
    }
}

impl RecoveredBackingKind {
    pub(super) fn apply(
        self,
        route: &mut ObjectRoute,
        manifest_backing: &mooncake_store_core::ColdBackingRoute,
    ) {
        match self {
            RecoveredBackingKind::Cold => {
                route.cold_backing = Some(manifest_backing.clone());
                route.nof_backing = None;
            }
            RecoveredBackingKind::Nof => {
                route.cold_backing = None;
                let Some(backing) = route.nof_backing.as_mut() else {
                    route.nof_backing = Some(mooncake_store_core::NofBackingRoute::from_cold(
                        manifest_backing,
                    ));
                    return;
                };
                backing.length = manifest_backing.length;
                backing.checksum = manifest_backing.checksum;
                backing.state = mooncake_store_core::ColdBackingState::Materialized;
                if backing.target_id == manifest_backing.cold_tier_id {
                    backing.owner = manifest_backing.owner.clone();
                    backing.object_locator = manifest_backing.object_locator.clone();
                } else if let Some(replica) = backing
                    .replicas
                    .iter_mut()
                    .find(|replica| replica.target_id == manifest_backing.cold_tier_id)
                {
                    replica.owner = manifest_backing.owner.clone();
                    replica.object_locator = manifest_backing.object_locator.clone();
                } else {
                    backing
                        .replicas
                        .push(mooncake_store_core::NofBackingReplica {
                            target_id: manifest_backing.cold_tier_id.clone(),
                            owner: manifest_backing.owner.clone(),
                            object_locator: manifest_backing.object_locator.clone(),
                        });
                }
            }
        }
    }
}
impl RouteRecovery<'_> {
    pub(super) fn matches_nof_object(
        current: &ObjectRoute,
        manifest_backing: &mooncake_store_core::ColdBackingRoute,
    ) -> bool {
        if let Some(backing) = current.nof_backing.as_ref() {
            return backing.length == manifest_backing.length
                && backing.checksum == manifest_backing.checksum;
        }
        if let Some(backing) = current.cold_backing.as_ref() {
            return backing.length == manifest_backing.length
                && backing.checksum == manifest_backing.checksum;
        }
        if current.replicas.is_empty() {
            // A long-failure downline intentionally leaves an empty logical route so the same
            // physical record can rebuild it when the target returns.
            return true;
        }
        current.replicas.iter().any(|replica| {
            replica.length == manifest_backing.length
                && replica.checksum == manifest_backing.checksum
        })
    }
}
fn recovered_nof_disposition(
    current: &ObjectRoute,
    manifest_backing: &mooncake_store_core::ColdBackingRoute,
) -> Option<RecoveredObjectOutcome> {
    if current.state == mooncake_store_core::RouteState::Tombstone {
        return Some(RecoveredObjectOutcome::Superseded);
    }
    current
        .nof_backing
        .as_ref()
        .is_some_and(|backing| {
            backing.state == mooncake_store_core::ColdBackingState::PendingDelete
                && ((backing.target_id == manifest_backing.cold_tier_id
                    && backing.object_locator == manifest_backing.object_locator)
                    || backing.replicas.iter().any(|replica| {
                        replica.target_id == manifest_backing.cold_tier_id
                            && replica.object_locator == manifest_backing.object_locator
                    }))
        })
        .then_some(RecoveredObjectOutcome::AlreadyConsistent)
}

impl RouteRecovery<'_> {
    pub(super) fn reconcile(
        self,
        observed: Option<ObjectRoute>,
        recovery_hint: impl FnOnce() -> Result<Option<ObjectRoute>>,
        initial: impl FnOnce() -> ObjectRoute,
        submit: impl Fn(Option<RouteVersion>, &ObjectRoute) -> Result<RouteUpdateResult>,
    ) -> Result<RecoveredObjectOutcome> {
        let manifest_backing = self.backing;
        let backing_kind = self.kind;
        let repair_current = |mut current: ObjectRoute| -> Result<RecoveredObjectOutcome> {
            for _ in 0..16 {
                if backing_kind == RecoveredBackingKind::Nof {
                    if let Some(outcome) = recovered_nof_disposition(&current, &manifest_backing) {
                        return Ok(outcome);
                    }
                }
                if recovered_backing_is_consistent(&current, &manifest_backing, backing_kind) {
                    return Ok(RecoveredObjectOutcome::AlreadyConsistent);
                }
                if backing_kind == RecoveredBackingKind::Nof
                    && !Self::matches_nof_object(&current, &manifest_backing)
                {
                    return Ok(RecoveredObjectOutcome::Superseded);
                }

                let mut next = current.clone();
                next.version = current.version.next();
                backing_kind.apply(&mut next, &manifest_backing);
                let cas = submit(Some(current.version), &next)?;
                if cas.applied {
                    tracing::info!(
                        route_key = %self.key.0,
                        current_version = current.version.0,
                        recovered_version = self.version.0,
                        cold_tier_id = %manifest_backing.cold_tier_id,
                        object_locator = %manifest_backing.object_locator,
                        had_cold_backing = current.cold_backing.is_some(),
                        had_nof_backing = current.nof_backing.is_some(),
                        "startup cold-tier manifest recovery: repaired route from disk manifest"
                    );
                    return Ok(RecoveredObjectOutcome::Registered);
                }
                tracing::warn!(
                    route_key = %self.key.0,
                    current_version = current.version.0,
                    recovered_version = self.version.0,
                    conflict_version = ?cas.current.as_ref().map(|route| route.version.0),
                    "startup cold-tier manifest recovery: route repair CAS conflict"
                );
                if backing_kind == RecoveredBackingKind::Cold {
                    return Ok(RecoveredObjectOutcome::Superseded);
                }
                let Some(observed) = cas.current else {
                    return Err(StoreError::Conflict(format!(
                        "managed NoF recovery lost route {} during repair",
                        self.key.0
                    )));
                };
                current = observed;
            }
            Err(StoreError::Conflict(format!(
                "cold-tier recovery could not reconcile concurrent updates for route {}",
                self.key.0
            )))
        };

        if let Some(current) = observed {
            return repair_current(current);
        }

        let route = if let Some(current) = recovery_hint()? {
            if backing_kind == RecoveredBackingKind::Nof {
                if let Some(outcome) = recovered_nof_disposition(&current, &manifest_backing) {
                    return Ok(outcome);
                }
            }
            if backing_kind == RecoveredBackingKind::Nof
                && !Self::matches_nof_object(&current, &manifest_backing)
            {
                return Ok(RecoveredObjectOutcome::Superseded);
            }
            let mut next = current;
            backing_kind.apply(&mut next, &manifest_backing);
            next
        } else {
            initial()
        };
        let cas = submit(None, &route)?;
        if cas.applied {
            tracing::info!(
                route_key = %self.key.0,
                route_version = self.version.0,
                cold_tier_id = %manifest_backing.cold_tier_id,
                object_locator = %manifest_backing.object_locator,
                "startup cold-tier manifest recovery: registered disk-backed route"
            );
            Ok(RecoveredObjectOutcome::Registered)
        } else if let Some(current) = cas.current {
            tracing::info!(
                route_key = %self.key.0,
                route_version = self.version.0,
                current_version = current.version.0,
                had_cold_backing = current.cold_backing.is_some(),
                "startup cold-tier manifest recovery: create CAS conflict, repairing current route from disk manifest"
            );
            repair_current(current)
        } else {
            tracing::info!(
                route_key = %self.key.0,
                route_version = self.version.0,
                "startup cold-tier manifest recovery: superseded by newer version on disk"
            );
            Ok(RecoveredObjectOutcome::Superseded)
        }
    }
}
