use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{ClientRuntimeId, ColdBackingState, ObjectRoute, RouteState};

/// Name and epoch index for the current readable membership.
///
/// Built once when membership refreshes the filter, then queried by a borrowed
/// owner name. Building a ClientRuntimeId per replica would allocate a String
/// on the existence path.
#[derive(Clone, Debug, Default)]
pub struct ReadableOwners {
    by_name: BTreeMap<Arc<str>, Epochs>,
}

#[derive(Clone, Debug)]
enum Epochs {
    One(u64),
    Many(Box<[u64]>),
}

impl ReadableOwners {
    pub fn from_runtimes(runtimes: BTreeSet<ClientRuntimeId>) -> Self {
        let mut grouped: BTreeMap<Arc<str>, Vec<u64>> = BTreeMap::new();
        for runtime in runtimes {
            grouped
                .entry(Arc::from(runtime.stable_id.0.as_str()))
                .or_default()
                .push(runtime.epoch.0);
        }
        let by_name = grouped
            .into_iter()
            .map(|(name, mut epochs)| {
                epochs.sort_unstable();
                epochs.dedup();
                let epochs = if epochs.len() == 1 {
                    Epochs::One(epochs[0])
                } else {
                    Epochs::Many(epochs.into_boxed_slice())
                };
                (name, epochs)
            })
            .collect();
        Self { by_name }
    }

    pub fn contains(&self, name: &str, epoch: u64) -> bool {
        match self.by_name.get(name) {
            Some(Epochs::One(value)) => *value == epoch,
            Some(Epochs::Many(values)) => values.binary_search(&epoch).is_ok(),
            None => false,
        }
    }

    /// A materialized cold copy can be served by this owner or a later epoch.
    pub fn contains_at_or_after(&self, name: &str, epoch: u64) -> bool {
        match self.by_name.get(name) {
            Some(Epochs::One(value)) => *value >= epoch,
            Some(Epochs::Many(values)) => values.last().is_some_and(|value| *value >= epoch),
            None => false,
        }
    }

    pub fn route_is_readable(&self, route: &ObjectRoute) -> bool {
        if route.state != RouteState::Active {
            return false;
        }
        route
            .replicas
            .iter()
            .any(|replica| self.contains(replica.owner.stable_id.0.as_str(), replica.owner.epoch.0))
            || route
                .nof_backing
                .as_ref()
                .is_some_and(|nof| nof.state == ColdBackingState::Materialized)
            || route.cold_backing.as_ref().is_some_and(|cold| {
                cold.state == ColdBackingState::Materialized
                    && (self
                        .contains_at_or_after(cold.owner.stable_id.0.as_str(), cold.owner.epoch.0)
                        || cold.replicas.iter().any(|replica| {
                            self.contains_at_or_after(
                                replica.owner.stable_id.0.as_str(),
                                replica.owner.epoch.0,
                            )
                        }))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClientEpoch;

    #[test]
    fn readable_owners_distinguish_epochs_of_the_same_runtime() {
        let owners = ReadableOwners::from_runtimes(BTreeSet::from([
            ClientRuntimeId::new("runtime-a", ClientEpoch(1)),
            ClientRuntimeId::new("runtime-a", ClientEpoch(4)),
            ClientRuntimeId::new("runtime-b", ClientEpoch(2)),
        ]));
        assert!(owners.contains("runtime-a", 1));
        assert!(owners.contains("runtime-a", 4));
        assert!(!owners.contains("runtime-a", 2));
        assert!(owners.contains("runtime-b", 2));
        assert!(!owners.contains("runtime-c", 2));
        assert!(!ReadableOwners::default().contains("runtime-a", 1));
        assert!(owners.contains_at_or_after("runtime-a", 1));
        assert!(owners.contains_at_or_after("runtime-a", 2));
        assert!(owners.contains_at_or_after("runtime-a", 4));
        assert!(!owners.contains_at_or_after("runtime-a", 5));
        assert!(!owners.contains_at_or_after("runtime-b", 3));
        assert!(!ReadableOwners::default().contains_at_or_after("runtime-a", 1));
    }
}
