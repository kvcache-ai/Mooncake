use super::RemoteAccess;
use crate::client::{resolve_report_owners, SharedLiveClientCache};
use mooncake_store_core::{ClientLease, ClientRuntimeId, ObjectKey, ObjectRoute, Result};
use mooncake_store_lifecycle::NodeRegistry;
use mooncake_store_route::reporting::RouteReportTransport;
use std::collections::{BTreeMap, BTreeSet};

pub(in crate::client) struct ReportPeers {
    pub(in crate::client) owner: std::sync::Arc<crate::client::StorageOwnerState>,
    pub(in crate::client) nodes: NodeRegistry,
    pub(in crate::client) remote: RemoteAccess,
    pub(in crate::client) cache: SharedLiveClientCache,
}

impl RouteReportTransport for ReportPeers {
    fn check_unknown_publications(&self) {
        self.owner.check_unknown_publications();
    }

    fn resolve_owners(
        &self,
        wanted: &BTreeSet<ClientRuntimeId>,
        refresh: Option<&'static str>,
    ) -> Result<BTreeMap<ClientRuntimeId, ClientLease>> {
        resolve_report_owners(&self.nodes, &self.cache, wanted, refresh)
    }
    fn report_hits(&self, owner: &ClientLease, keys: &[ObjectKey]) -> Result<usize> {
        self.remote.rpc.batch_report_route_hits(owner, keys)
    }
    fn track_routes(&self, owner: &ClientLease, routes: &[ObjectRoute]) -> Result<usize> {
        self.remote.rpc.batch_track_replica_routes(owner, routes)
    }
}
