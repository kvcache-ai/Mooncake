use std::sync::Arc;

use mooncake_store_core::{
    ClientLease, ClientLifecycleState, ClientRuntimeId, HandoffKind, HandoffPlan, MetadataBackend,
    Result, SegmentAnnouncement, SegmentLifecycleState, SegmentName, StoreError,
};

// Multiple registry handles can publish the same runtime. Only the set of active
// editors is locked. The backend and label owner run without holding the mutex.
static EDITORS: parking_lot::Mutex<std::collections::BTreeSet<ClientRuntimeId>> =
    parking_lot::Mutex::new(std::collections::BTreeSet::new());
static EDIT_FINISHED: parking_lot::Condvar = parking_lot::Condvar::new();

struct LeaseEdit(ClientRuntimeId);

impl LeaseEdit {
    fn acquire(runtime: &ClientRuntimeId) -> Self {
        let mut active = EDITORS.lock();
        while active.contains(runtime) {
            EDIT_FINISHED.wait(&mut active);
        }
        active.insert(runtime.clone());
        Self(runtime.clone())
    }
}

impl Drop for LeaseEdit {
    fn drop(&mut self) {
        EDITORS.lock().remove(&self.0);
        EDIT_FINISHED.notify_all();
    }
}

/// Access to a tenant's node leases, segment announcements and handoff plans.
#[derive(Clone)]
pub struct NodeRegistry {
    metadata: Arc<dyn MetadataBackend>,
    managed_labels: &'static [&'static str],
}

impl NodeRegistry {
    pub fn new(metadata: Arc<dyn MetadataBackend>) -> Self {
        Self {
            metadata,
            managed_labels: &[],
        }
    }

    /// Labels maintained outside the heartbeat channel must survive delayed renewals.
    pub fn with_managed_labels(mut self, labels: &'static [&'static str]) -> Self {
        self.managed_labels = labels;
        self
    }

    pub fn allocate_client_lease(&self, template: &ClientLease) -> Result<ClientRuntimeId> {
        self.metadata.allocate_client_lease(template)
    }

    pub fn publish_lease(&self, lease: &mut ClientLease) -> Result<()> {
        if self
            .managed_labels
            .iter()
            .all(|key| !lease.endpoints.labels.contains_key(*key))
        {
            return self.metadata.upsert_client_lease(lease);
        }
        let _edit = LeaseEdit::acquire(&lease.runtime);
        if let Some(current) = self.current_for_edit(&lease.runtime) {
            for &key in self.managed_labels {
                if let Some(value) = current.endpoints.labels.get(key) {
                    lease.endpoints.labels.insert(key.to_owned(), value.clone());
                } else {
                    lease.endpoints.labels.remove(key);
                }
            }
        }
        self.metadata.upsert_client_lease(lease)
    }

    /// Serialize a label owner's read-modify-write with heartbeats for the same runtime.
    /// Return the attempted lease even on failure so shutdown can withdraw it locally.
    pub fn edit_lease(
        &self,
        runtime: &ClientRuntimeId,
        edit: impl FnOnce(Option<ClientLease>) -> Option<ClientLease>,
    ) -> Option<(ClientLease, Result<()>)> {
        let _edit = LeaseEdit::acquire(runtime);
        let lease = edit(self.current_for_edit(runtime))?;
        let result = self.metadata.upsert_client_lease(&lease);
        Some((lease, result))
    }

    fn current_for_edit(&self, runtime: &ClientRuntimeId) -> Option<ClientLease> {
        self.get_client_lease(runtime).unwrap_or_else(|error| {
            tracing::warn!(%runtime, %error, "could not refresh managed lease labels");
            None
        })
    }

    pub fn get_client_lease(&self, runtime: &ClientRuntimeId) -> Result<Option<ClientLease>> {
        self.metadata.get_client_lease(runtime)
    }

    pub fn get_live_runtime_by_stable_id(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> Result<Option<ClientLease>> {
        self.metadata.get_live_runtime_by_stable_id(stable_id)
    }

    pub fn list_live_clients(&self) -> Result<Vec<ClientLease>> {
        self.metadata.list_live_clients()
    }

    /// Only a reachable, active peer can prevent takeover of its segment.
    pub fn validate_segment_owner(
        &self,
        local: &ClientLease,
        segment: &SegmentName,
        mut reachable: impl FnMut(&ClientLease) -> Result<bool>,
    ) -> Result<()> {
        for remote in self.list_live_clients()? {
            if remote.runtime == local.runtime || remote.state != ClientLifecycleState::Active {
                continue;
            }
            let lease_names_segment = remote
                .endpoints
                .segment_name
                .as_ref()
                .is_some_and(|name| name == segment);
            let metadata_names_segment = self
                .get_segment(&remote.runtime, segment)?
                .filter(|announcement| announcement.state == SegmentLifecycleState::Active)
                .is_some();
            if !lease_names_segment && !metadata_names_segment {
                continue;
            }
            if !reachable(&remote)? {
                continue;
            }
            return Err(StoreError::Conflict(format!(
                "segment {} is already owned by live runtime {}",
                segment.0, remote.runtime
            )));
        }
        Ok(())
    }

    pub fn publish_segments(&self, announcements: &[SegmentAnnouncement]) -> Result<()> {
        for announcement in announcements {
            self.metadata.publish_segment(announcement)?;
        }
        Ok(())
    }

    pub fn publish_segment(&self, segment: &SegmentAnnouncement) -> Result<()> {
        self.metadata.publish_segment(segment)
    }

    pub fn unpublish_segment(&self, owner: &ClientRuntimeId, segment: &SegmentName) -> Result<()> {
        self.metadata.unpublish_segment(owner, segment)
    }

    pub fn get_segment(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
    ) -> Result<Option<SegmentAnnouncement>> {
        self.metadata.get_segment(owner, segment)
    }

    pub fn list_segments(
        &self,
        owner: Option<&ClientRuntimeId>,
    ) -> Result<Vec<SegmentAnnouncement>> {
        self.metadata.list_segments(owner)
    }

    pub fn update_segment_state(
        &self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> Result<()> {
        self.metadata.update_segment_state(owner, segment, next)
    }

    pub fn plan_handoff(
        &self,
        runtime: &ClientRuntimeId,
        successor_epoch: mooncake_store_core::ClientEpoch,
        kind: HandoffKind,
        barrier_version: u64,
        created_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<HandoffPlan> {
        let plan = HandoffPlan {
            stable_id: runtime.stable_id.clone(),
            from: runtime.clone(),
            to: ClientRuntimeId {
                stable_id: runtime.stable_id.clone(),
                epoch: successor_epoch,
            },
            kind,
            barrier_version,
            created_at_ms,
            deadline_ms,
        };
        self.metadata.put_handoff(&plan)?;
        Ok(plan)
    }

    pub fn get_handoff(
        &self,
        stable_id: &mooncake_store_core::ClientStableId,
    ) -> Result<Option<HandoffPlan>> {
        self.metadata.get_handoff(stable_id)
    }

    pub fn targeted_handoff(
        &self,
        runtime: &ClientRuntimeId,
        current: ClientLifecycleState,
        now_ms: impl FnOnce() -> u64,
    ) -> Result<Option<HandoffPlan>> {
        if current != ClientLifecycleState::Standby {
            return Ok(None);
        }
        Ok(self.get_handoff(&runtime.stable_id)?.filter(|handoff| {
            handoff.to == *runtime
                && matches!(
                    handoff.kind,
                    HandoffKind::HotUpgrade | HandoffKind::HotStandbyPromotion
                )
                && handoff
                    .deadline_ms
                    .is_none_or(|deadline| now_ms() <= deadline)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{ClientEndpointSet, ClientEpoch, CompatibilityDescriptor};
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    fn lease(id: &str) -> ClientLease {
        ClientLease {
            runtime: ClientRuntimeId::new(id, ClientEpoch(1)),
            state: ClientLifecycleState::Active,
            expires_at_ms: u64::MAX,
            compatibility: CompatibilityDescriptor::mooncake_v1(),
            endpoints: ClientEndpointSet::default(),
        }
    }

    #[test]
    fn segment_conflicts_require_a_reachable_owner_and_an_active_announcement() {
        let nodes = NodeRegistry::new(Arc::new(InMemoryMetadataBackend::new()));
        let mut owner = lease("owner");
        let local = lease("successor");
        nodes.publish_lease(&mut owner).unwrap();
        let name = SegmentName::new("pool");
        nodes
            .publish_segments(&[SegmentAnnouncement {
                owner: owner.runtime.clone(),
                segment_name: name.clone(),
                transport_endpoint: None,
                transport_segment_descriptor: None,
                capacity_bytes: 4096,
                used_bytes: 0,
                target_chunks: Vec::new(),
                state: SegmentLifecycleState::Active,
                alignment_bytes: 64,
                tags: Vec::new(),
            }])
            .unwrap();
        assert!(matches!(
            nodes.validate_segment_owner(&local, &name, |_| Ok(true)),
            Err(StoreError::Conflict(_))
        ));
        nodes
            .validate_segment_owner(&local, &name, |_| Ok(false))
            .unwrap();
        nodes
            .update_segment_state(&owner.runtime, &name, SegmentLifecycleState::Draining)
            .unwrap();
        nodes
            .validate_segment_owner(&local, &name, |_| panic!("draining segment"))
            .unwrap();
        nodes.unpublish_segment(&owner.runtime, &name).unwrap();
        assert!(nodes.get_segment(&owner.runtime, &name).unwrap().is_none());
    }

    #[test]
    fn handoff_requires_the_intended_standby_and_includes_the_deadline() {
        let nodes = NodeRegistry::new(Arc::new(InMemoryMetadataBackend::new()));
        let current = lease("worker").runtime;
        let plan = nodes
            .plan_handoff(
                &current,
                ClientEpoch(2),
                HandoffKind::HotUpgrade,
                4,
                100,
                Some(200),
            )
            .unwrap();
        let standby = ClientLifecycleState::Standby;
        assert_eq!(
            nodes
                .targeted_handoff(&plan.to, standby, || 199)
                .unwrap()
                .as_ref(),
            Some(&plan)
        );
        assert_eq!(
            nodes
                .targeted_handoff(&plan.to, standby, || 200)
                .unwrap()
                .as_ref(),
            Some(&plan)
        );
        assert!(nodes
            .targeted_handoff(&plan.to, standby, || 201)
            .unwrap()
            .is_none());
        assert!(nodes
            .targeted_handoff(&current, standby, || 101)
            .unwrap()
            .is_none());
        assert!(nodes
            .targeted_handoff(&plan.to, ClientLifecycleState::Active, || 101)
            .unwrap()
            .is_none());
    }
}
