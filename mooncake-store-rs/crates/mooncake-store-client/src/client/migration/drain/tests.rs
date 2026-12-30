use super::*;
use crate::control_plane_pb::{
    GetMigrationExecutionStatusRequest, MigrationExecutionState, SubmitMigrationTaskRequest,
};
use crate::migration::{MigrationExecutionProbe, MigrationTaskManager};
use mooncake_store_core::{
    ClientEpoch, ClientRuntimeId, ColdBackingRoute, CompatibilityDescriptor, ObjectKey, RouteState,
    RouteVersion, DEFAULT_TENANT,
};
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

#[derive(Default)]
struct Driver {
    remaining: Mutex<BTreeSet<String>>,
    draining: AtomicBool,
    busy: AtomicBool,
    blocked: AtomicBool,
    pending: Mutex<BTreeSet<String>>,
}

fn cold(key: &str) -> ObjectRoute {
    ObjectRoute {
        storage_policy: None,
        key: ObjectKey::new(key),
        namespace: None,
        logical_key: Some(key.into()),
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![],
        nof_backing: None,
        cold_backing: Some(ColdBackingRoute {
            owner: ClientRuntimeId::new("owner", ClientEpoch(1)),
            cold_tier_id: "disk".into(),
            object_locator: key.into(),
            length: 1,
            checksum: None,
            state: ColdBackingState::Materialized,
            replicas: vec![],
        }),
    }
}

impl DrainDevice for Driver {
    fn begin(&self, _: &str) -> Result<()> {
        self.draining.store(true, Ordering::Release);
        Ok(())
    }
    fn page(
        &self,
        _: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)> {
        assert!(self.draining.load(Ordering::Acquire));
        assert_eq!(limit, WINDOW);
        let items = self.remaining.lock();
        let mut keys = items
            .iter()
            .filter(|k| cursor.is_none_or(|c| k.as_str() > c));
        let page = keys
            .by_ref()
            .take(limit)
            .map(|k| cold(k))
            .collect::<Vec<_>>();
        let next = keys.next().map(|_| page.last().unwrap().key.0.clone());
        Ok((page, next))
    }
    fn reclaim(&self, _: &str, _: &ObjectRoute) -> Result<bool> {
        panic!("cold-only object must move first")
    }
    fn inflight(&self, _: &str) -> Result<bool> {
        Ok(self.busy.load(Ordering::Acquire))
    }
}

impl MigrationDriver for Driver {
    fn drain_device(&self) -> Result<&dyn DrainDevice> {
        Ok(self)
    }
    fn submit(&self, req: SubmitMigrationTaskRequest) -> Result<String> {
        if self.blocked.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Backpressure("busy".into()));
        }
        assert_eq!(req.source_segment, "disk");
        assert_eq!(
            req.mode,
            crate::control_plane_pb::MigrationMode::DrainMove as i32
        );
        let mut pending = self.pending.lock();
        assert!(pending.insert(req.key.clone()));
        assert!(pending.len() <= WINDOW);
        Ok(req.key)
    }
    fn status(
        &self,
        _: &str,
        _: &str,
        req: GetMigrationExecutionStatusRequest,
    ) -> Result<MigrationExecutionProbe> {
        assert!(self.pending.lock().remove(&req.execution_id));
        assert!(self.remaining.lock().remove(&req.execution_id));
        Ok(MigrationExecutionProbe {
            state: MigrationExecutionState::Succeeded,
            attempts: 1,
            last_error: String::new(),
        })
    }
    fn lookup_route(&self, task: &Task) -> Result<Option<ObjectRoute>> {
        Ok(self
            .remaining
            .lock()
            .contains(&task.key)
            .then(|| cold(&task.key)))
    }
}

fn submit(manager: &MigrationTaskManager, id: &str) -> Task {
    manager
        .submit(
            id.into(),
            "ns".into(),
            RouteMigrationMode::Drain,
            RouteMigrationTaskSubmitRequest {
                tenant: DEFAULT_TENANT.into(),
                authority: "owner".into(),
                key: "disk".into(),
                domain: None,
                object_set: None,
                source_segment: COLD_TIER_MIGRATION_SOURCE_SEGMENT.into(),
                target_segments: vec!["hot".into()],
                task_executor: "worker".into(),
                max_retries: Some(3),
            },
        )
        .unwrap()
}

fn wait(manager: &MigrationTaskManager, expected: State) -> Task {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let task = manager.get("task").unwrap();
        if task.state == expected {
            return task;
        }
        assert!(
            Instant::now() < deadline && task.state != State::Failed,
            "unexpected task {task:?}"
        );
        std::thread::yield_now();
    }
}

#[test]
fn one_device_task_moves_more_than_the_queue_limit_with_backpressure() {
    let driver = Arc::new(Driver::default());
    driver
        .remaining
        .lock()
        .extend((0..1100).map(|i| format!("item-{i:04}")));
    driver.blocked.store(true, Ordering::Release);
    let manager = MigrationTaskManager::new(
        driver.clone(),
        MigrationQueueConfig {
            retry_base_delay: Duration::from_millis(1),
            poll_interval: Duration::from_millis(1),
            ..Default::default()
        },
    )
    .unwrap();
    let first = submit(&manager, "task");
    assert_eq!(first.state, State::Pending);
    assert_eq!(submit(&manager, "repeat").task_id, first.task_id);
    let progress = wait(&manager, State::Succeeded).drain.unwrap();
    assert_eq!(progress.scanned, 1100);
    assert_eq!(progress.migrated, 1100);
    assert_eq!(progress.in_flight, 0);
    assert_eq!(manager.list().count, 1);
    assert!(driver.remaining.lock().is_empty());
    assert!(driver.pending.lock().is_empty());
}

#[test]
fn cancellation_does_not_reenable_a_device_awaiting_inflight_io() {
    let driver = Arc::new(Driver::default());
    driver.busy.store(true, Ordering::Release);
    let manager = MigrationTaskManager::new(
        driver.clone(),
        MigrationQueueConfig {
            retry_base_delay: Duration::from_millis(100),
            ..Default::default()
        },
    )
    .unwrap();
    submit(&manager, "task");
    wait(&manager, State::RetryWait);
    manager.cancel_drain("task").unwrap();
    wait(&manager, State::Cancelled);
    assert!(driver.draining.load(Ordering::Acquire));
}

#[test]
fn a_busy_device_exhausts_its_budget_without_false_success() {
    let driver = Arc::new(Driver::default());
    driver.busy.store(true, Ordering::Release);
    let manager = MigrationTaskManager::new(
        driver.clone(),
        MigrationQueueConfig {
            retry_base_delay: Duration::from_millis(1),
            ..Default::default()
        },
    )
    .unwrap();
    submit(&manager, "task");
    assert!(wait(&manager, State::Failed)
        .last_error
        .contains("outstanding reservations"));
    assert!(driver.draining.load(Ordering::Acquire));
}
