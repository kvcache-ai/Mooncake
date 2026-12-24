//! Test-only adapter for the node-owned migration queue.
//!
//! The production AdminService talks to a Store node through the migration RPC.
//! This adapter keeps the existing service tests local while exercising the same
//! client-owned queue and the same executor RPC failure sequences.

use super::*;

use mooncake_store_client::migration::{
    MigrationDriver, MigrationExecutionProbe, MigrationTaskManager,
};

use std::sync::atomic::{AtomicU64, Ordering};

struct TestMigrationDriver {
    backend: StoreBackends,
    rpc: Arc<dyn AdminPeerRpc>,
}

impl TestMigrationDriver {
    fn tenant_backend(&self, tenant: &str) -> AdminResult<StoreBackends> {
        self.backend.for_tenant(tenant).ok_or_else(|| {
            StoreError::Unsupported(format!(
                "metadata backend {} does not support tenant-scoped migration queries",
                self.backend.metadata.route_namespace()
            ))
        })
    }

    fn resolve_executor(&self, tenant: &str, stable_id: &str) -> AdminResult<ClientLease> {
        let backend = self.tenant_backend(tenant)?;
        let mut leases = backend
            .metadata
            .list_live_clients()?
            .into_iter()
            .filter(|lease| lease.runtime.stable_id.0 == stable_id)
            .collect::<Vec<_>>();
        leases.sort_by(|left, right| {
            right
                .runtime
                .epoch
                .0
                .cmp(&left.runtime.epoch.0)
                .then_with(|| right.expires_at_ms.cmp(&left.expires_at_ms))
        });
        leases.into_iter().next().ok_or_else(|| {
            StoreError::NotFound(format!("live client lease for {stable_id} was not found"))
        })
    }

    fn namespace(&self, tenant: &str) -> AdminResult<String> {
        Ok(self.tenant_backend(tenant)?.metadata.route_namespace())
    }

    fn route_authorities(&self, tenant: &str, preferred: &str) -> AdminResult<Vec<ClientLease>> {
        let backend = self.tenant_backend(tenant)?;
        let mut leases = backend
            .metadata
            .list_live_clients()?
            .into_iter()
            .filter(|lease| lease.endpoints.labels.get("route").map(String::as_str) == Some("true"))
            .collect::<Vec<_>>();
        leases.sort_by(|left, right| {
            (
                left.runtime.stable_id.0 != preferred,
                left.runtime.stable_id.0.clone(),
                u64::MAX - left.runtime.epoch.0,
                u64::MAX - left.expires_at_ms,
            )
                .cmp(&(
                    right.runtime.stable_id.0 != preferred,
                    right.runtime.stable_id.0.clone(),
                    u64::MAX - right.runtime.epoch.0,
                    u64::MAX - right.expires_at_ms,
                ))
        });
        let mut seen = std::collections::BTreeSet::new();
        let authorities = leases
            .into_iter()
            .filter(|lease| seen.insert(lease.runtime.stable_id.0.clone()))
            .collect::<Vec<_>>();
        if authorities.is_empty() {
            return Err(StoreError::NotFound(
                "no live route-capable client lease was found".to_string(),
            ));
        }
        Ok(authorities)
    }
}

impl MigrationDriver for TestMigrationDriver {
    fn submit(&self, request: control_plane_pb::SubmitMigrationTaskRequest) -> AdminResult<String> {
        let tenant = request.tenant.clone();
        let lease = self.resolve_executor(&tenant, &request.task_executor)?;
        self.rpc.submit_migration_task(&lease, request)
    }

    fn status(
        &self,
        tenant: &str,
        executor: &str,
        request: control_plane_pb::GetMigrationExecutionStatusRequest,
    ) -> AdminResult<MigrationExecutionProbe> {
        let lease = self.resolve_executor(tenant, executor)?;
        self.rpc.get_migration_execution_status(&lease, request)
    }

    fn lookup_route(
        &self,
        request: &RouteMigrationTaskStatusResponse,
    ) -> AdminResult<Option<ObjectRoute>> {
        let backend = self.tenant_backend(&request.tenant)?;
        let object_key = ObjectKey::from_logical_id(&LogicalObjectId::new(
            NamespaceScope::with_defaults(
                Some(request.tenant.as_str()),
                request.domain.as_deref(),
                request.object_set.as_deref(),
            ),
            request.key.clone(),
        ));
        if let Ok(authorities) = self.route_authorities(&request.tenant, &request.authority) {
            for authority in authorities {
                if let Ok(Some(route)) = self.rpc.get_route(
                    &authority,
                    &request.namespace,
                    &authority.runtime.stable_id,
                    &object_key,
                ) {
                    return Ok(Some(route));
                }
            }
        }
        backend.routes.get_object_route(&object_key)
    }
}

pub(super) struct TestMigrationNode {
    manager: MigrationTaskManager,
    driver: Arc<TestMigrationDriver>,
    next_task_id: AtomicU64,
}

impl TestMigrationNode {
    pub(super) fn new(
        backend: StoreBackends,
        rpc: Arc<dyn AdminPeerRpc>,
        config: MigrationQueueConfig,
    ) -> Self {
        let driver = Arc::new(TestMigrationDriver { backend, rpc });
        Self {
            manager: MigrationTaskManager::new(driver.clone(), config)
                .expect("test migration queue should start"),
            driver,
            next_task_id: AtomicU64::new(1),
        }
    }
}

impl MigrationGateway for TestMigrationNode {
    fn submit(
        &self,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> AdminResult<RouteMigrationTaskStatusResponse> {
        validate_route_migration_request(mode, &request)?;
        let task_id = format!(
            "route-migration-{}",
            self.next_task_id.fetch_add(1, Ordering::Relaxed)
        );
        let namespace = self.driver.namespace(&request.tenant)?;
        self.manager.submit(task_id, namespace, mode, request)
    }

    fn get(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse> {
        self.manager.get(task_id)
    }

    fn list(&self, _tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse> {
        Ok(self.manager.list())
    }
}
