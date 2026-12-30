use std::collections::BTreeSet;

use mooncake_store_core::{
    ClientRuntimeId, Result, SegmentName, StoreError, TenantPlacementPolicy,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicationPolicy {
    pub storage_policy: mooncake_store_core::ObjectStoragePolicy,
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
            storage_policy: mooncake_store_core::ObjectStoragePolicy::default(),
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

    pub fn storage_policy(mut self, policy: mooncake_store_core::ObjectStoragePolicy) -> Self {
        self.storage_policy = policy;
        self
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

#[derive(Clone, Debug)]
pub struct ResolvedReplicationPolicy {
    pub storage_policy: mooncake_store_core::ObjectStoragePolicy,
    pub replica_count: usize,
    pub required_preferred_segments: Vec<SegmentName>,
    pub hint_preferred_segments: Vec<SegmentName>,
    pub preferred_storage_runtimes: Vec<ClientRuntimeId>,
    pub prefer_local: bool,
}

impl ReplicationPolicy {
    pub fn default_replica_count(
        placement: Option<&TenantPlacementPolicy>,
        fallback: usize,
    ) -> usize {
        placement
            .and_then(|policy| policy.default_replica_count)
            .map_or(fallback, |count| count.max(1))
    }

    /// Resolve explicit segment requirements before advisory tenant hints.
    pub fn resolve(
        mut self,
        placement: Option<&TenantPlacementPolicy>,
        default_replica_count: usize,
        resolve_owners: impl FnOnce(&[String]) -> Result<Vec<ClientRuntimeId>>,
    ) -> Result<ResolvedReplicationPolicy> {
        let request_preferred_segments = self.preferred_segments;
        let mut hint_preferred_segments = Vec::new();
        if let Some(placement) = placement {
            if self.preferred_storage_owners.is_empty() {
                if let Some(owners) = placement.preferred_storage_owners.as_ref() {
                    self.preferred_storage_owners = owners.clone();
                }
            }
            if request_preferred_segments.is_empty() {
                if let Some(segments) = placement.preferred_segments.as_ref() {
                    hint_preferred_segments =
                        segments.iter().cloned().map(SegmentName::new).collect();
                }
            }
            if let Some(prefer_local) = placement.prefer_local {
                self.prefer_local = prefer_local;
            }
            if let Some(prefer_same_node) = placement.prefer_alloc_in_same_node {
                self.prefer_alloc_in_same_node = prefer_same_node;
            }
        }
        let replica_count = self.replica_count.unwrap_or(default_replica_count);
        if replica_count == 0 {
            return Err(StoreError::InvalidState(
                "replica_count must be greater than zero".to_string(),
            ));
        }

        let required_preferred_segments =
            Self::resolve_preferred_segments(&request_preferred_segments, true)?;
        let hint_preferred_segments =
            Self::resolve_preferred_segments(&hint_preferred_segments, false)?;

        let (required_preferred_segments, hint_preferred_segments) = if self.with_soft_pin {
            let mut hints = required_preferred_segments;
            hints.extend(hint_preferred_segments);
            (Vec::new(), hints)
        } else {
            (required_preferred_segments, hint_preferred_segments)
        };
        Ok(ResolvedReplicationPolicy {
            storage_policy: self.storage_policy,
            replica_count,
            required_preferred_segments,
            hint_preferred_segments,
            preferred_storage_runtimes: resolve_owners(&self.preferred_storage_owners)?,
            prefer_local: self.prefer_local || self.prefer_alloc_in_same_node,
        })
    }

    fn resolve_preferred_segments(
        segments: &[SegmentName],
        reject_duplicates: bool,
    ) -> Result<Vec<SegmentName>> {
        let mut resolved = Vec::with_capacity(segments.len());
        let mut seen = BTreeSet::new();
        for segment in segments {
            if !seen.insert(segment.clone()) {
                if reject_duplicates {
                    return Err(StoreError::Conflict(format!(
                        "duplicate preferred segment {}",
                        segment.0
                    )));
                }
                continue;
            }
            resolved.push(segment.clone());
        }
        Ok(resolved)
    }
}
