//! Stateless routing of migration requests to the coordinating Store runtime.
use std::sync::Arc;
use std::thread;

use mooncake_store_client::migration_task_owner;
use mooncake_store_core::{
    ClientLease, ClientStableId, MetadataBackend, StoreError, DEFAULT_TENANT,
};

use super::{
    AdminResult, ControlPlaneAdminRpc, RouteMigrationMode, RouteMigrationTaskListResponse,
    RouteMigrationTaskPage, RouteMigrationTaskStatusResponse, RouteMigrationTaskSubmitRequest,
};

pub(super) trait MigrationGateway: Send + Sync {
    fn submit(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> AdminResult<RouteMigrationTaskStatusResponse>;
    fn get(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse>;
    fn cancel(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse>;
    fn list(&self, tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse>;
    fn list_page(
        &self,
        tenant: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> AdminResult<RouteMigrationTaskPage>;
}

pub(super) struct StoreGateway {
    pub(super) metadata: Arc<dyn MetadataBackend>,
    pub(super) rpc: Arc<ControlPlaneAdminRpc>,
}

impl StoreGateway {
    fn by_id(&self, task_id: &str, cancel: bool) -> AdminResult<RouteMigrationTaskStatusResponse> {
        let (tenant, owner) = migration_task_owner(task_id)?;
        let backend = self.tenant(&tenant)?;
        let lease = backend.get_client_lease(&owner)?.ok_or_else(|| {
            StoreError::NotFound(format!("migration coordinator {owner} is no longer live"))
        })?;
        let rpc = self.rpc.client()?;
        let response: RouteMigrationTaskStatusResponse = if cancel {
            rpc.cancel_route_migration(&lease, task_id)?
        } else {
            rpc.get_route_migration(&lease, task_id)?
        }
        .try_into()?;
        if response.tenant != tenant || response.namespace != backend.route_namespace() {
            return Err(StoreError::NotFound(format!(
                "route migration task {task_id} was not found"
            )));
        }
        Ok(response)
    }

    fn tenant(&self, tenant: &str) -> AdminResult<Arc<dyn MetadataBackend>> {
        self.metadata.for_tenant(tenant).ok_or_else(|| {
            StoreError::Unsupported(format!("migration metadata cannot bind tenant {tenant}"))
        })
    }
}

// The cursor stores one discovery position, never a growing map of visited nodes.
// It cannot supply a peer address. Every request resolves current tenant leases.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    scope: Option<String>,
    tenants: Option<String>,
    tenant_index: usize,
    clients: Option<String>,
    node_index: usize,
    after: String,
}

const FANOUT: usize = 8;

struct Coordinator {
    tenant: String,
    namespace: String,
    lease: ClientLease,
    position: Cursor,
}

impl StoreGateway {
    fn discover(&self, start: Cursor) -> AdminResult<(Vec<Coordinator>, Option<Cursor>)> {
        let (mut tenants, more) = match &start.scope {
            Some(tenant) => (vec![tenant.clone()], None),
            None => {
                let (mut names, next) = self
                    .metadata
                    .list_tenants_page(start.tenants.as_deref(), FANOUT)?;
                names.retain(|name| name != DEFAULT_TENANT);
                if start.tenants.is_none() {
                    names.insert(0, DEFAULT_TENANT.to_string());
                }
                (names, next)
            }
        };
        tenants.sort();
        tenants.dedup();
        let mut found = Vec::new();
        for (i, tenant) in tenants.into_iter().enumerate().skip(start.tenant_index) {
            let backend = self.tenant(&tenant)?;
            let resumed = i == start.tenant_index;
            let clients = if resumed { start.clients.clone() } else { None };
            let (leases, next) = backend.list_live_clients_page(clients.as_deref(), FANOUT)?;
            let offset = if resumed { start.node_index } else { 0 };
            for (index, lease) in leases.into_iter().enumerate().skip(offset) {
                if !lease
                    .endpoints
                    .labels
                    .contains_key(mooncake_store_client::MIGRATION_COORDINATOR_LABEL)
                {
                    continue;
                }
                let position = Cursor {
                    scope: start.scope.clone(),
                    tenants: start.tenants.clone(),
                    tenant_index: i,
                    clients: clients.clone(),
                    node_index: index,
                    after: if resumed && index == offset {
                        start.after.clone()
                    } else {
                        String::new()
                    },
                };
                if found.len() == FANOUT {
                    return Ok((found, Some(position)));
                }
                if !position.after.is_empty() {
                    let (owner_tenant, owner) = migration_task_owner(&position.after)?;
                    if owner_tenant != tenant || owner != lease.runtime {
                        return Err(StoreError::Conflict(
                            "coordinator changed during pagination".into(),
                        ));
                    }
                }
                found.push(Coordinator {
                    tenant: tenant.clone(),
                    namespace: backend.route_namespace(),
                    lease,
                    position,
                });
            }
            if next.is_some() {
                return Ok((
                    found,
                    Some(Cursor {
                        scope: start.scope,
                        tenants: start.tenants,
                        tenant_index: i,
                        clients: next,
                        ..Cursor::default()
                    }),
                ));
            }
        }
        Ok((
            found,
            more.map(|cursor| Cursor {
                tenants: Some(cursor),
                ..Cursor::default()
            }),
        ))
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
            None if mode == RouteMigrationMode::Drain => {
                return Err(StoreError::NotFound("device owner is not live".into()));
            }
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
        self.by_id(task_id, false)
    }

    fn cancel(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse> {
        self.by_id(task_id, true)
    }

    fn list(&self, tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse> {
        let page = self.list_page(tenant, None, 256)?;
        if page.next_cursor.is_some() {
            return Err(StoreError::InvalidState(
                "migration task list is paginated; specify tenant, limit, and cursor".into(),
            ));
        }
        Ok(RouteMigrationTaskListResponse {
            count: page.count,
            tasks: page.tasks,
        })
    }

    fn list_page(
        &self,
        tenant: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> AdminResult<RouteMigrationTaskPage> {
        if !(1..=256).contains(&limit) {
            return Err(StoreError::InvalidState(
                "migration page limit must be in 1..=256".into(),
            ));
        }
        let scope = tenant
            .or_else(|| self.metadata.bound_tenant())
            .map(str::to_owned);
        let start: Cursor = match cursor {
            Some(text) => serde_json::from_str(text)
                .map_err(|_| StoreError::InvalidState("invalid migration cursor".into()))?,
            None => Cursor {
                scope: scope.clone(),
                ..Cursor::default()
            },
        };
        if start.scope != scope || start.tenant_index > FANOUT || start.node_index >= FANOUT {
            return Err(StoreError::InvalidState(
                "migration cursor does not match query".into(),
            ));
        }
        let (nodes, mut resume) = self.discover(start)?;
        let mut tasks = Vec::new();
        if !nodes.is_empty() {
            let client = self.rpc.client()?;
            let replies = thread::scope(|scope| {
                let mut jobs = Vec::new();
                for node in &nodes {
                    let job = thread::Builder::new()
                        .spawn_scoped(scope, move || {
                            client.list_route_migrations_page(
                                &node.lease,
                                &node.position.after,
                                limit as u32,
                            )
                        })
                        .map_err(|err| {
                            StoreError::Transport(format!("cannot start migration query: {err}"))
                        })?;
                    jobs.push(job);
                }
                jobs.into_iter()
                    .map(|job| {
                        job.join().map_err(|_| {
                            StoreError::Transport("migration query worker panicked".into())
                        })?
                    })
                    .collect::<AdminResult<Vec<_>>>()
            })?;
            for (node, (items, next)) in nodes.into_iter().zip(replies) {
                let mut position = node.position;
                let mut remaining = next.is_some();
                for item in items {
                    let task: RouteMigrationTaskStatusResponse = item.try_into()?;
                    let (tenant, owner) = migration_task_owner(&task.task_id)?;
                    if tenant != node.tenant
                        || owner != node.lease.runtime
                        || task.namespace != node.namespace
                        || task.tenant != tenant
                    {
                        return Err(StoreError::Transport(
                            "migration reply outside requested scope".into(),
                        ));
                    }
                    if tasks.len() == limit {
                        remaining = true;
                        break;
                    }
                    position.after = task.task_id.clone();
                    tasks.push(task);
                }
                if remaining {
                    resume = Some(position);
                    break;
                }
            }
        }
        let next_cursor = resume
            .map(|cursor| serde_json::to_string(&cursor))
            .transpose()
            .map_err(|err| StoreError::InvalidState(err.to_string()))?;
        Ok(RouteMigrationTaskPage {
            count: tasks.len(),
            tasks,
            next_cursor,
        })
    }
}
