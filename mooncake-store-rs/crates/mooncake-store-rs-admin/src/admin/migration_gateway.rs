//! Stateless routing of migration requests to the coordinating Store runtime.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mooncake_store_client::migration_task_owner;
use mooncake_store_core::{ClientStableId, MetadataBackend, StoreError, DEFAULT_TENANT};

use super::{
    AdminResult, ControlPlaneAdminRpc, RouteMigrationMode, RouteMigrationTaskListResponse,
    RouteMigrationTaskStatusResponse, RouteMigrationTaskSubmitRequest,
};

pub(super) trait MigrationGateway: Send + Sync {
    fn submit(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> AdminResult<RouteMigrationTaskStatusResponse>;
    fn get(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse>;
    fn list(&self, tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse>;
}

pub(super) struct StoreGateway {
    pub(super) metadata: Arc<dyn MetadataBackend>,
    pub(super) rpc: Arc<ControlPlaneAdminRpc>,
}

impl StoreGateway {
    fn tenant(&self, tenant: &str) -> AdminResult<Arc<dyn MetadataBackend>> {
        self.metadata.for_tenant(tenant).ok_or_else(|| {
            StoreError::Unsupported(format!("migration metadata cannot bind tenant {tenant}"))
        })
    }
}

impl MigrationGateway for StoreGateway {
    fn submit(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> AdminResult<RouteMigrationTaskStatusResponse> {
        mooncake_store_client::migration::validate_route_migration_request(mode, &request)?;
        let backend = self.tenant(&request.tenant)?;
        let tenant = request.tenant.clone();
        // Resolve the coordinator before sending. An ambiguous RPC outcome must never
        // cause submission to a second node.
        let coordinator = match backend
            .get_live_runtime_by_stable_id(&ClientStableId::new(request.authority.as_str()))?
        {
            Some(lease) => lease,
            None => {
                super::resolve_live_lease_from_backend(backend.as_ref(), &request.task_executor)?
            }
        };
        let reply = self.rpc.client()?.submit_route_migration(
            &coordinator,
            request.into_rpc(backend.route_namespace(), mode),
        )?;
        let (task_tenant, owner) = migration_task_owner(&reply.task_id)?;
        if task_tenant != tenant
            || owner != coordinator.runtime
            || reply.request.as_ref().is_none_or(|task| {
                task.tenant != tenant || task.namespace != backend.route_namespace()
            })
        {
            return Err(StoreError::Transport(
                "migration reply does not match the selected coordinator".into(),
            ));
        }
        reply.try_into()
    }

    fn get(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse> {
        let (tenant, owner) = migration_task_owner(task_id)?;
        let backend = self.tenant(&tenant)?;
        let lease = backend.get_client_lease(&owner)?.ok_or_else(|| {
            StoreError::NotFound(format!("migration coordinator {owner} is no longer live"))
        })?;
        let response: RouteMigrationTaskStatusResponse = self
            .rpc
            .client()?
            .get_route_migration(&lease, task_id)?
            .try_into()?;
        if response.tenant != tenant || response.namespace != backend.route_namespace() {
            return Err(StoreError::NotFound(format!(
                "route migration task {task_id} was not found"
            )));
        }
        Ok(response)
    }

    fn list(&self, tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse> {
        const MAX_COORDINATORS: usize = 1024;
        let tenants = match tenant.or_else(|| self.metadata.bound_tenant()) {
            Some(tenant) => BTreeSet::from([tenant.to_owned()]),
            None => {
                let mut indexed = self
                    .metadata
                    .list_tenants()?
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                indexed.insert(DEFAULT_TENANT.to_owned());
                indexed
            }
        };
        if tenants.len() > MAX_COORDINATORS {
            return Err(StoreError::InvalidState(
                "too many migration scopes, specify a tenant".into(),
            ));
        }
        let mut nodes = BTreeMap::new();
        for tenant in tenants {
            let backend = self.tenant(&tenant)?;
            let namespace = backend.route_namespace();
            for lease in backend.list_live_clients_bounded(MAX_COORDINATORS)? {
                if !lease
                    .endpoints
                    .labels
                    .contains_key(mooncake_store_client::MIGRATION_COORDINATOR_LABEL)
                {
                    continue;
                }
                nodes.insert((namespace.clone(), lease.runtime.clone()), lease);
                if nodes.len() > MAX_COORDINATORS {
                    return Err(StoreError::InvalidState(
                        "too many migration coordinators, specify a tenant".into(),
                    ));
                }
            }
        }
        let mut tasks = Vec::new();
        for ((namespace, _), lease) in nodes {
            for item in self.rpc.client()?.list_route_migrations(&lease)? {
                let task: RouteMigrationTaskStatusResponse = item.try_into()?;
                if task.namespace == namespace && tenant.is_none_or(|t| t == task.tenant) {
                    tasks.push(task);
                }
            }
        }
        tasks.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.task_id.cmp(&b.task_id))
        });
        Ok(RouteMigrationTaskListResponse {
            count: tasks.len(),
            tasks,
        })
    }
}
