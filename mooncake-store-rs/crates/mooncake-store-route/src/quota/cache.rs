//! Tenant-root quota policies shared by clients in one route namespace.
use std::collections::{BTreeMap, BTreeSet};

use mooncake_store_core::{MetadataBackend, Result, TenantQuotaPolicy};
use parking_lot::Mutex;

const REFRESH_MS: u64 = 1_000;
const IDLE_MS: u64 = 30_000;

#[derive(Clone, Debug)]
struct Entry {
    quota: Option<TenantQuotaPolicy>,
    refreshed_at_ms: u64,
    last_accessed_ms: u64,
}

#[derive(Default)]
pub struct QuotaPolicyCache {
    entries: Mutex<BTreeMap<String, Entry>>,
}

impl QuotaPolicyCache {
    /// Cache misses as well as limits so unconfigured tenants can avoid a backend read.
    pub fn seed(&self, tenant: String, quota: Option<TenantQuotaPolicy>, now: u64) {
        self.entries.lock().insert(
            tenant,
            Entry {
                quota,
                refreshed_at_ms: now,
                last_accessed_ms: now,
            },
        );
    }

    fn lookup(
        entries: &mut BTreeMap<String, Entry>,
        tenant: &str,
        now: u64,
    ) -> Option<Option<TenantQuotaPolicy>> {
        let entry = entries.get_mut(tenant)?;
        entry.last_accessed_ms = now;
        (now.saturating_sub(entry.refreshed_at_ms) <= REFRESH_MS).then(|| entry.quota.clone())
    }

    pub(super) fn load(
        &self,
        metadata: &dyn MetadataBackend,
        tenant: &str,
        now: u64,
    ) -> Result<Option<TenantQuotaPolicy>> {
        if let Some(quota) = Self::lookup(&mut self.entries.lock(), tenant, now) {
            return Ok(quota);
        }
        let tenant = tenant.to_owned();
        Ok(self
            .fetch(metadata, std::slice::from_ref(&tenant), now)?
            .pop()
            .flatten())
    }

    pub(super) fn any_limit(
        &self,
        metadata: &dyn MetadataBackend,
        tenants: BTreeSet<&str>,
        now: u64,
    ) -> Result<bool> {
        let mut missing = Vec::new();
        let mut configured = false;
        {
            let mut entries = self.entries.lock();
            for tenant in tenants {
                match Self::lookup(&mut entries, tenant, now) {
                    Some(quota) => configured |= quota.is_some(),
                    None => missing.push(tenant.to_owned()),
                }
            }
        }
        let fetched = self.fetch(metadata, &missing, now)?;
        Ok(configured || fetched.iter().any(Option::is_some))
    }

    /// Drop idle tenants before collecting recently used entries that need a refresh.
    pub(super) fn due_tenants(&self, now: u64) -> Vec<String> {
        let mut entries = self.entries.lock();
        entries.retain(|_, entry| now.saturating_sub(entry.last_accessed_ms) <= IDLE_MS);
        entries
            .iter_mut()
            .filter_map(|(tenant, entry)| {
                (now.saturating_sub(entry.refreshed_at_ms) > REFRESH_MS
                    && now.saturating_sub(entry.last_accessed_ms) <= REFRESH_MS)
                    .then(|| {
                        entry.last_accessed_ms = now;
                        tenant.clone()
                    })
            })
            .collect()
    }

    /// Keep metadata I/O outside the cache lock. Each response belongs to its input scope.
    pub(super) fn fetch(
        &self,
        metadata: &dyn MetadataBackend,
        tenants: &[String],
        now: u64,
    ) -> Result<Vec<Option<TenantQuotaPolicy>>> {
        if tenants.is_empty() {
            return Ok(Vec::new());
        }
        let scopes = tenants
            .iter()
            .map(|tenant| super::tenant_scope(tenant))
            .collect::<Vec<_>>();
        let policies = metadata.get_tenant_policies(&scopes)?;
        let mut entries = self.entries.lock();
        Ok(tenants
            .iter()
            .zip(policies)
            .map(|(tenant, policy)| {
                let quota = policy.and_then(|policy| policy.spec.quota);
                entries.insert(
                    tenant.clone(),
                    Entry {
                        quota: quota.clone(),
                        refreshed_at_ms: now,
                        last_accessed_ms: now,
                    },
                );
                quota
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;

    #[test]
    fn warm_negative_entries_refresh_only_while_in_use() {
        let cache = QuotaPolicyCache::default();
        let metadata = InMemoryMetadataBackend::new();
        cache.seed("idle".into(), None, 0);
        cache.seed("busy".into(), None, 0);
        assert_eq!(cache.load(&metadata, "busy", REFRESH_MS).unwrap(), None);
        assert_eq!(cache.due_tenants(REFRESH_MS + 1), ["busy"]);
        cache.due_tenants(IDLE_MS + 1);
        assert!(!cache.entries.lock().contains_key("idle"));
        assert!(cache.entries.lock().contains_key("busy"));
    }

    #[test]
    fn batch_fetches_missing_tenants_even_when_a_cached_tenant_has_a_limit() {
        let cache = QuotaPolicyCache::default();
        let metadata = InMemoryMetadataBackend::new();
        cache.seed(
            "configured".into(),
            Some(TenantQuotaPolicy {
                max_objects: Some(1),
                max_bytes: None,
            }),
            0,
        );
        assert!(cache
            .any_limit(&metadata, BTreeSet::from(["configured", "other"]), 1)
            .unwrap());
        assert!(cache.entries.lock().contains_key("other"));
    }
}
