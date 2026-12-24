use crate::RouteGaugeSnapshot;
use mooncake_store_core::{ClientRuntimeId, ObjectKey, ReplicaTier};
use std::collections::BTreeMap;

impl RouteGaugeSnapshot {
    pub(crate) fn update_resolved(
        &mut self,
        key: &ObjectKey,
        old: Option<&[(ClientRuntimeId, ReplicaTier)]>,
        next: Option<&[(ClientRuntimeId, ReplicaTier)]>,
    ) {
        match (old.is_some(), next.is_some()) {
            (false, true) => {
                let tenant = object_key_tenant(&key.0);
                if let Some(count) = self.objects_by_tenant.get_mut(tenant) {
                    *count += 1;
                } else {
                    self.objects_by_tenant.insert(tenant.to_owned(), 1);
                }
            }
            (true, false) => {
                let tenant = object_key_tenant(&key.0);
                let count = self
                    .objects_by_tenant
                    .get_mut(tenant)
                    .expect("missing route tenant contribution");
                *count -= 1;
                if *count == 0 {
                    self.objects_by_tenant.remove(tenant);
                }
            }
            _ => {}
        }

        // Version, placement offsets and checksums do not affect these gauges.
        if old.zip(next).is_some_and(|(old, next)| {
            old.len() == next.len()
                && old
                    .iter()
                    .zip(next.iter())
                    .all(|(old, next)| old.0 == next.0 && old.1 == next.1)
        }) {
            return;
        }

        if let Some(replicas) = old {
            for (owner, tier) in replicas {
                let tiers = self
                    .replicas_by_runtime
                    .get_mut(owner)
                    .expect("missing route runtime contribution");
                let tier = replica_tier_label(*tier);
                let count = tiers
                    .get_mut(tier)
                    .expect("missing route tier contribution");
                *count -= 1;
                if *count == 0 {
                    tiers.remove(tier);
                }
                if tiers.is_empty() {
                    self.replicas_by_runtime.remove(owner);
                }
            }
        }
        if let Some(replicas) = next {
            for (owner, tier) in replicas {
                let tier = replica_tier_label(*tier);
                match self.replicas_by_runtime.get_mut(owner) {
                    Some(tiers) => *tiers.entry(tier).or_default() += 1,
                    None => {
                        self.replicas_by_runtime
                            .insert(owner.clone(), BTreeMap::from([(tier, 1)]));
                    }
                }
            }
        }
    }
}

fn object_key_tenant(key: &str) -> &str {
    key.split_once("::")
        .or_else(|| key.split_once('/'))
        .map(|(tenant, _)| tenant)
        .unwrap_or("default")
}

fn replica_tier_label(tier: ReplicaTier) -> &'static str {
    match tier {
        ReplicaTier::Dram => "dram",
        ReplicaTier::Nvme => "nvme",
        ReplicaTier::File => "file",
        ReplicaTier::Unknown => "unknown",
    }
}
