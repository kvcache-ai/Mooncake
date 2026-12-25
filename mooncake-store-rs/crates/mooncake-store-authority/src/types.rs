use std::collections::BTreeMap;

use mooncake_store_core::{ClientRuntimeId, ObjectRoute, RouteVersion};

/// Authority-local state for one object key.
///
/// A record may temporarily contain both a live route and a delete version while
/// authorities converge. Callers must prefer the delete version when it is
/// greater than or equal to the live route version.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RouteAuthorityRecord {
    /// The live route currently retained by this authority, if any.
    pub route: Option<ObjectRoute>,
    /// The highest retained delete version for the key, if any.
    pub delete_version: Option<RouteVersion>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RouteAuthorityPresence {
    pub live_version: Option<RouteVersion>,
    pub delete_version: Option<RouteVersion>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteOwnerPage {
    pub routes: Vec<ObjectRoute>,
    /// The final route key returned by this page. Callers resume strictly after it.
    pub next_cursor: Option<String>,
    /// The owner-local route epoch used to validate the complete paged scan.
    pub snapshot_epoch: Option<u64>,
}

impl RouteOwnerPage {
    /// Maximum number of routes in a page. Also used when the requested limit is zero.
    pub const DEFAULT_PAGE_SIZE: usize = 256;

    pub fn empty() -> Self {
        Self {
            routes: Vec::new(),
            next_cursor: None,
            snapshot_epoch: None,
        }
    }
}

/// Aggregate counts of locally retained authority entries, including mirrors.
///
/// Distinct authority tables contribute independently, even for the same object
/// key. Counts include non-Tombstone routes and retain duplicate replica entries.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RouteGaugeSnapshot {
    /// Route counts by tenant, using the existing scoped-key tenant convention.
    pub objects_by_tenant: BTreeMap<String, u64>,
    /// Replica counts by owner and tier (`dram`, `nvme`, `file`, or `unknown`).
    pub replicas_by_runtime: BTreeMap<ClientRuntimeId, BTreeMap<&'static str, u64>>,
}

impl RouteGaugeSnapshot {
    pub fn merge(&mut self, other: &Self) {
        for (tenant, count) in &other.objects_by_tenant {
            *self.objects_by_tenant.entry(tenant.clone()).or_default() += *count;
        }
        for (runtime, tiers) in &other.replicas_by_runtime {
            let counts = self.replicas_by_runtime.entry(runtime.clone()).or_default();
            for (tier, count) in tiers {
                *counts.entry(*tier).or_default() += *count;
            }
        }
    }
}
