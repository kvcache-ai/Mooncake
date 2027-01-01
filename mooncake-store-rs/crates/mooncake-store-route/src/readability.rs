//! Membership snapshots shared by centralized clients and the embedded mesh.
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use mooncake_store_core::{ClientRuntimeId, ObjectRoute, ReadableOwners};

type ReadableRuntimes = Arc<ReadableOwners>;

fn filters() -> &'static DashMap<String, ReadableRuntimes> {
    static FILTERS: OnceLock<DashMap<String, ReadableRuntimes>> = OnceLock::new();
    FILTERS.get_or_init(DashMap::new)
}

pub fn update_readable_filter(namespace: &str, filter: Option<BTreeSet<ClientRuntimeId>>) {
    if let Some(filter) = filter {
        let filter = ReadableOwners::from_runtimes(filter);
        filters().insert(namespace.to_owned(), Arc::new(filter));
    } else {
        filters().remove(namespace);
    }
}

pub fn is_readable_filter_active(namespace: &str) -> bool {
    filters().contains_key(namespace)
}

pub(crate) fn readable_filter(namespace: &str) -> Option<ReadableRuntimes> {
    filters()
        .get(namespace)
        .map(|entry| Arc::clone(entry.value()))
}

pub fn route_has_readable_replicas(namespace: &str, route: &ObjectRoute) -> bool {
    readable_filter(namespace).is_none_or(|readable| readable.route_is_readable(route))
}
