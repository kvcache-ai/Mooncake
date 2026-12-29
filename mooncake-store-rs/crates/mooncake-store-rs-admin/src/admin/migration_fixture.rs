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

impl mooncake_store_client::migration::DrainDevice for TestMigrationDriver {
    fn begin(&self, id: &str) -> AdminResult<()> {
        let metadata = self.backend.metadata.as_ref();
        let current = require_device(metadata, id)?;
        let mut update = ColdTierDeviceUpdate::new(now_ms());
        update.expected_updated_at_ms = Some(current.updated_at_ms);
        update.state = Some(ColdTierDeviceState::Draining);
        metadata.update_cold_tier_device(id, update)?;
        Ok(())
    }
    fn inflight(&self, id: &str) -> AdminResult<bool> {
        Ok(require_device(self.backend.metadata.as_ref(), id)?.reserved_bytes != 0)
    }
    fn page(
        &self,
        id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> AdminResult<(Vec<ObjectRoute>, Option<String>)> {
        self.backend
            .routes
            .list_object_routes_by_cold_backing_page(id, cursor, limit)
    }
    fn reclaim(&self, id: &str, route: &ObjectRoute) -> AdminResult<bool> {
        let routes = self.backend.routes.as_ref();
        let device = require_device(self.backend.metadata.as_ref(), id)?;
        let lease =
            resolve_live_lease_from_backend(self.backend.metadata.as_ref(), &device.stable_id)?;
        let mut pending = route.clone();
        pending.version = route.version.next();
        pending.cold_backing.as_mut().unwrap().state = ColdBackingState::PendingDelete;
        if !routes
            .compare_exchange(&route.key, Some(route.version), Some(&pending))?
            .applied
        {
            return Ok(false);
        }
        if self.rpc.manual_cold_tier_gc(&lease, id, 1)? != 1 {
            return Ok(false);
        }
        let mut hot = pending.clone();
        hot.version = pending.version.next();
        hot.cold_backing = None;
        Ok(routes
            .compare_exchange(&route.key, Some(pending.version), Some(&hot))?
            .applied)
    }
}

impl MigrationDriver for TestMigrationDriver {
    fn drain_device(&self) -> AdminResult<&dyn mooncake_store_client::migration::DrainDevice> {
        Ok(self)
    }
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

    fn cancel(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse> {
        self.manager.cancel_drain(task_id)
    }

    fn get(&self, task_id: &str) -> AdminResult<RouteMigrationTaskStatusResponse> {
        self.manager.get(task_id)
    }

    fn list(&self, _tenant: Option<&str>) -> AdminResult<RouteMigrationTaskListResponse> {
        Ok(self.manager.list())
    }

    fn list_page(
        &self,
        _tenant: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> AdminResult<RouteMigrationTaskPage> {
        let mut tasks = self.manager.list().tasks;
        tasks.sort_by(|left, right| left.task_id.cmp(&right.task_id));
        let start = cursor
            .and_then(|cursor| tasks.iter().position(|task| task.task_id == cursor))
            .map_or(0, |index| index + 1);
        let page = tasks
            .into_iter()
            .skip(start)
            .take(limit)
            .collect::<Vec<_>>();
        let next_cursor = if start + page.len() < self.manager.list().count {
            page.last().map(|task| task.task_id.clone())
        } else {
            None
        };
        Ok(RouteMigrationTaskPage {
            count: page.len(),
            tasks: page,
            next_cursor,
        })
    }
}
