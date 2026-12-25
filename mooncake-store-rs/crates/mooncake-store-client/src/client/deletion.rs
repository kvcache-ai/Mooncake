use mooncake_store_core::{
    ClientStableId, ColdBackingState, HandoffKind, HandoffPlan, ObjectRoute, Result, RouteState,
    StoreError,
};

/// Storage work the client must perform as part of a logical delete.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RouteDeleteAction {
    Remove,
    MarkCold,
    RearmCold,
    MarkNof,
    ResumeNof,
}

impl RouteDeleteAction {
    pub(super) fn prepare(
        current: Option<ObjectRoute>,
        force: bool,
        has_nof: bool,
        tenant: &str,
        key: &str,
    ) -> Result<Option<(ObjectRoute, Self)>> {
        let missing = || {
            if force {
                Ok(None)
            } else {
                Err(StoreError::NotFound(format!("tenant={tenant} key={key}")))
            }
        };
        let Some(route) = current else {
            return missing();
        };
        if route.is_hard_pinned() && !force {
            return Err(StoreError::Conflict(format!(
                "snapshot object requires explicit force removal: tenant={tenant} key={key}"
            )));
        }
        let action = match (route.state, has_nof, route.cold_backing.is_some()) {
            (RouteState::Active, true, _) => Self::MarkNof,
            (RouteState::Active, false, true) => Self::MarkCold,
            (RouteState::Active, false, false) => Self::Remove,
            (RouteState::Deleting, true, _) => Self::ResumeNof,
            (RouteState::Deleting, false, true) => Self::RearmCold,
            _ => return missing(),
        };
        Ok(Some((route, action)))
    }

    pub(super) fn prepare_reclaim(self) -> bool {
        matches!(self, Self::Remove | Self::MarkCold | Self::MarkNof)
    }

    pub(super) fn requires_provider_delete(self) -> bool {
        matches!(self, Self::MarkNof | Self::ResumeNof)
    }

    pub(super) fn deleting_route(self, current: &ObjectRoute) -> ObjectRoute {
        debug_assert!(matches!(self, Self::MarkCold | Self::MarkNof));
        let mut deleting = current.clone();
        deleting.version = current.version.next();
        deleting.state = RouteState::Deleting;
        if self == Self::MarkCold {
            if let Some(backing) = deleting.cold_backing.as_mut() {
                backing.state = ColdBackingState::PendingDelete;
            }
        }
        deleting
    }

    fn route_delete_can_follow_rollout_handoff(
        previous: &ObjectRoute,
        current: &ObjectRoute,
        mut handoff_for: impl FnMut(&ClientStableId) -> Option<HandoffPlan>,
    ) -> bool {
        if current.state != RouteState::Active
            || previous.compatibility != current.compatibility
            || previous.replicas.len() != current.replicas.len()
        {
            return false;
        }

        let mut changed_replica = false;
        let mut handoffs =
            std::collections::BTreeMap::<String, Option<mooncake_store_core::HandoffPlan>>::new();
        for (before, after) in previous.replicas.iter().zip(current.replicas.iter()) {
            if before.owner.stable_id != after.owner.stable_id
                || before.length != after.length
                || before.checksum.is_none()
                || before.checksum != after.checksum
                || before.tier != after.tier
                || before.priority != after.priority
            {
                return false;
            }
            if before.owner == after.owner {
                continue;
            }
            if after.owner.epoch <= before.owner.epoch {
                return false;
            }

            changed_replica = true;
            let handoff = handoffs
                .entry(before.owner.stable_id.0.clone())
                .or_insert_with(|| handoff_for(&before.owner.stable_id));
            let Some(handoff) = handoff.as_ref() else {
                return false;
            };
            if !matches!(
                handoff.kind,
                HandoffKind::HotUpgrade | HandoffKind::HotStandbyPromotion
            ) || handoff.from != before.owner
                || handoff.to != after.owner
            {
                return false;
            }
        }

        changed_replica
    }

    fn route_delete_can_follow_cold_restore(previous: &ObjectRoute, current: &ObjectRoute) -> bool {
        if previous.state != RouteState::Active
            || current.state != RouteState::Active
            || !previous.replicas.is_empty()
            || current.replicas.is_empty()
            || current.version <= previous.version
        {
            return false;
        }

        let mut restored = current.clone();
        restored.version = previous.version;
        restored.replicas.clear();
        restored == *previous
    }

    pub(super) fn after_conflict(
        previous: &ObjectRoute,
        current: Option<ObjectRoute>,
        force: bool,
        can_retry: bool,
        tenant: &str,
        key: &str,
        handoff_for: impl FnMut(&ClientStableId) -> Option<HandoffPlan>,
    ) -> Result<Option<ObjectRoute>> {
        match current {
            Some(current)
                if force
                    && can_retry
                    && (Self::route_delete_can_follow_cold_restore(previous, &current)
                        || Self::route_delete_can_follow_rollout_handoff(
                            previous,
                            &current,
                            handoff_for,
                        )) =>
            {
                Ok(Some(current))
            }
            Some(current) if current.state == RouteState::Active => Err(StoreError::Conflict(
                format!("route delete lost race for tenant={tenant} key={key}"),
            )),
            _ if force => Ok(None),
            _ => Err(StoreError::NotFound(format!("tenant={tenant} key={key}"))),
        }
    }
}
