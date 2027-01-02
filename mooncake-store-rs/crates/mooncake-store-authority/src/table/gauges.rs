use crate::RouteGaugeSnapshot;
use mooncake_store_core::{ClientEpoch, ClientRuntimeId, ObjectKey};
use std::collections::BTreeMap;

use super::stored::{CompactReplica, Interner};

impl RouteGaugeSnapshot {
    pub(crate) fn increment_object(&mut self, key: &ObjectKey) {
        let tenant = object_key_tenant(&key.0);
        if let Some(count) = self.objects_by_tenant.get_mut(tenant) {
            *count += 1;
        } else {
            self.objects_by_tenant.insert(tenant.to_owned(), 1);
        }
    }

    pub(crate) fn decrement_object(&mut self, key: &ObjectKey) {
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

    pub(super) fn replicas_gauge_equal(
        intern: &Interner,
        old: &[CompactReplica],
        next: &[CompactReplica],
    ) -> bool {
        old.len() == next.len()
            && old.iter().zip(next.iter()).all(|(old, next)| {
                old.tier == next.tier
                    && old.epoch == next.epoch
                    && (old.owner_id == next.owner_id
                        || intern.get(old.owner_id) == intern.get(next.owner_id))
            })
    }

    pub(super) fn add_replicas(&mut self, intern: &Interner, replicas: &[CompactReplica]) {
        for replica in replicas {
            let owner =
                ClientRuntimeId::new(intern.get(replica.owner_id), ClientEpoch(replica.epoch));
            let tier = replica_tier_label_u8(replica.tier);
            match self.replicas_by_runtime.get_mut(&owner) {
                Some(tiers) => *tiers.entry(tier).or_default() += 1,
                None => {
                    self.replicas_by_runtime
                        .insert(owner, BTreeMap::from([(tier, 1)]));
                }
            }
        }
    }

    pub(super) fn sub_replicas(&mut self, intern: &Interner, replicas: &[CompactReplica]) {
        for replica in replicas {
            let owner =
                ClientRuntimeId::new(intern.get(replica.owner_id), ClientEpoch(replica.epoch));
            let tier = replica_tier_label_u8(replica.tier);
            let tiers = self
                .replicas_by_runtime
                .get_mut(&owner)
                .expect("missing route runtime contribution");
            let count = tiers
                .get_mut(tier)
                .expect("missing route tier contribution");
            *count -= 1;
            if *count == 0 {
                tiers.remove(tier);
            }
            if tiers.is_empty() {
                self.replicas_by_runtime.remove(&owner);
            }
        }
    }

    pub(super) fn update_replicas(
        &mut self,
        intern: &Interner,
        old: &[CompactReplica],
        next: &[CompactReplica],
    ) {
        if Self::replicas_gauge_equal(intern, old, next) {
            return;
        }
        if old.len() == 1 && next.len() == 1 {
            let old_rep = &old[0];
            let next_rep = &next[0];
            if old_rep.epoch == next_rep.epoch
                && (old_rep.owner_id == next_rep.owner_id
                    || intern.get(old_rep.owner_id) == intern.get(next_rep.owner_id))
            {
                let owner =
                    ClientRuntimeId::new(intern.get(old_rep.owner_id), ClientEpoch(old_rep.epoch));
                let old_tier = replica_tier_label_u8(old_rep.tier);
                let next_tier = replica_tier_label_u8(next_rep.tier);
                if let Some(tiers) = self.replicas_by_runtime.get_mut(&owner) {
                    if let Some(count) = tiers.get_mut(old_tier) {
                        *count -= 1;
                        if *count == 0 {
                            tiers.remove(old_tier);
                        }
                    }
                    *tiers.entry(next_tier).or_default() += 1;
                } else {
                    self.replicas_by_runtime
                        .insert(owner, BTreeMap::from([(next_tier, 1)]));
                }
                return;
            }
        }
        self.sub_replicas(intern, old);
        self.add_replicas(intern, next);
    }
}

fn object_key_tenant(key: &str) -> &str {
    key.split_once("::")
        .or_else(|| key.split_once('/'))
        .map(|(tenant, _)| tenant)
        .unwrap_or("default")
}

fn replica_tier_label_u8(tier: u8) -> &'static str {
    match tier {
        0 => "dram",
        1 => "nvme",
        2 => "file",
        _ => "unknown",
    }
}
