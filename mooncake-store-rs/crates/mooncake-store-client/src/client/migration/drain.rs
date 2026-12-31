//! Device evacuations share one coordinator record per device. Object moves
//! use the same executor and retry rules as standalone migrations.
use std::sync::atomic::{AtomicBool, Ordering};

use super::{
    now_ms, Arc, MigrationDriver, MigrationQueueConfig, Record, RouteMigrationMode,
    RouteMigrationTaskState as State, RouteMigrationTaskStatusResponse as Task,
    RouteMigrationTaskSubmitRequest,
};
use mooncake_store_core::{
    ColdBackingState, ObjectRoute, Result, StoreError, COLD_TIER_MIGRATION_SOURCE_SEGMENT,
};

const WINDOW: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainPhase {
    Preparing,
    Scanning,
    Migrating,
    Reclaiming,
    Verifying,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DrainProgress {
    pub device_id: String,
    pub phase: DrainPhase,
    pub scanned: u64,
    pub migrated: u64,
    pub reclaimed: u64,
    pub in_flight: u64,
}

impl DrainProgress {
    pub(super) fn new(device_id: String) -> Self {
        Self {
            device_id,
            phase: DrainPhase::Preparing,
            scanned: 0,
            migrated: 0,
            reclaimed: 0,
            in_flight: 0,
        }
    }
}

/// Device operations run on the owner. The coordinator controls scheduling.
pub trait DrainDevice {
    fn begin(&self, device_id: &str) -> Result<()>;
    fn page(
        &self,
        device_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectRoute>, Option<String>)>;
    fn reclaim(&self, device_id: &str, route: &ObjectRoute) -> Result<bool>;
    fn inflight(&self, device_id: &str) -> Result<bool>;
}

#[derive(Clone, Debug, Default)]
pub(super) struct Drain {
    cursor: Option<String>,
    children: Vec<Record>,
    completed: Vec<Task>,
    cancelled: Arc<AtomicBool>,
    failure: Option<String>,
    failures: u32,
    rescans: u32,
}

impl Drain {
    pub(super) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub(super) fn advance(
        &mut self,
        task: &mut Task,
        driver: &dyn MigrationDriver,
        config: &MigrationQueueConfig,
    ) {
        task.next_retry_at_ms = None;
        task.state = State::Running;
        let mut progress = task.drain.take().expect("device task has progress");
        let result = self.step(task, &mut progress, driver, config);
        progress.in_flight = self.children.len() as u64;
        task.drain = Some(progress);
        match result {
            Ok(()) => {
                self.failures = 0;
                if task.state != State::Failed {
                    task.last_error.clear();
                }
            }
            Err(error) => {
                self.failures = self.failures.saturating_add(1);
                task.last_error = error.to_string();
                if self.failures >= task.max_retries
                    || matches!(
                        error,
                        StoreError::Unsupported(_)
                            | StoreError::InvalidState(_)
                            | StoreError::StaleEpoch(_)
                    )
                {
                    task.state = State::Failed;
                } else {
                    task.state = State::RetryWait;
                    let delay = config
                        .retry_base_delay
                        .saturating_mul(1 << (self.failures - 1).min(16))
                        .min(config.retry_max_delay);
                    task.next_retry_at_ms = Some(now_ms().saturating_add(delay.as_millis() as u64));
                }
            }
        }
    }

    fn step(
        &mut self,
        task: &mut Task,
        progress: &mut DrainProgress,
        driver: &dyn MigrationDriver,
        config: &MigrationQueueConfig,
    ) -> Result<()> {
        // Stop admitting work on cancellation or failure. Keep polling accepted
        // executions so a second drain cannot race their completion.
        if !self.children.is_empty() {
            let now = now_ms();
            self.children.retain_mut(|child| {
                if (self.cancelled.load(Ordering::Acquire) || self.failure.is_some())
                    && child.response.execution_id.is_none()
                {
                    return false;
                }
                if child.response.next_retry_at_ms.is_some_and(|due| due > now) {
                    return true;
                }
                child.advance_object(driver, config, Some(&progress.device_id));
                match child.response.state {
                    State::Succeeded => {
                        progress.migrated += 1;
                        self.completed.push(child.response.clone());
                        false
                    }
                    State::Failed | State::Cancelled => {
                        self.failure.get_or_insert_with(|| {
                            format!(
                                "move {} failed: {}",
                                child.response.key, child.response.last_error
                            )
                        });
                        false
                    }
                    _ => true,
                }
            });
            if !self.children.is_empty() {
                return Ok(());
            }
            if self.cursor.is_none() {
                progress.phase = DrainPhase::Verifying;
            }
        }
        if let Some(error) = self.failure.take() {
            task.last_error = error;
            task.state = State::Failed;
            return Ok(());
        }
        if self.cancelled.load(Ordering::Acquire) {
            task.state = State::Cancelled;
            return Ok(());
        }
        let device = driver.drain_device()?;
        let id = &progress.device_id;
        if progress.phase == DrainPhase::Preparing {
            task.attempts = task.attempts.saturating_add(1);
            device.begin(id)?;
            progress.phase = DrainPhase::Scanning;
            task.next_retry_at_ms = Some(now_ms());
            return Ok(());
        }
        let reserved = device.inflight(id)?;
        if reserved {
            return Err(StoreError::Backpressure(
                "device still has outstanding reservations".into(),
            ));
        }
        // Only the owner may detach the backing. Re-read the live version
        // after the executor publishes its target before attempting the CAS.
        while let Some(child) = self.completed.last() {
            progress.phase = DrainPhase::Reclaiming;
            if let Some(route) = driver.lookup_route(child)? {
                if route
                    .cold_backing
                    .as_ref()
                    .is_some_and(|backing| backing.cold_tier_id == *id)
                {
                    if !device.reclaim(id, &route)? {
                        return Err(StoreError::Backpressure(format!(
                            "awaiting hot replica for {}",
                            child.key
                        )));
                    }
                    progress.reclaimed += 1;
                }
            }
            self.completed.pop();
            if self.cursor.is_none() {
                progress.phase = DrainPhase::Verifying;
            }
        }
        let (routes, next) = device.page(id, self.cursor.as_deref(), WINDOW)?;
        if routes.len() > WINDOW || (next.is_some() && next == self.cursor) {
            return Err(StoreError::InvalidState("invalid device index page".into()));
        }
        if progress.phase == DrainPhase::Verifying {
            if !routes.is_empty() {
                self.rescans = self.rescans.saturating_add(1);
                if self.rescans >= task.max_retries {
                    return Err(StoreError::InvalidState(
                        "verification still found device references after drain".into(),
                    ));
                }
                self.cursor = None;
                progress.phase = DrainPhase::Scanning;
                return Err(StoreError::Backpressure(
                    "device still has route references".into(),
                ));
            }
            self.cursor = next;
            if self.cursor.is_none() {
                if device.inflight(id)? {
                    return Err(StoreError::Backpressure(
                        "device still has outstanding reservations".into(),
                    ));
                }
                task.state = State::Succeeded;
            } else {
                task.next_retry_at_ms = Some(now_ms());
            }
            return Ok(());
        }

        let mut moves = Vec::new();
        for route in &routes {
            if self.cancelled.load(Ordering::Acquire) {
                task.state = State::Cancelled;
                return Ok(());
            }
            let Some(backing) = route.cold_backing.as_ref() else {
                continue;
            };
            if backing.cold_tier_id != *id {
                return Err(StoreError::Conflict(
                    "device index contains a secondary backing".into(),
                ));
            }
            if route.state == mooncake_store_core::RouteState::Active
                && backing.state == ColdBackingState::Materialized
                && route.replicas.is_empty()
            {
                if task.target_segments.is_empty() {
                    return Err(StoreError::InvalidState(
                        "cold-only objects require a migration target".into(),
                    ));
                }
                let scope = route.namespace.clone().unwrap_or_default();
                if scope.tenant != task.tenant {
                    return Err(StoreError::InvalidState(
                        "device route belongs to another tenant".into(),
                    ));
                }
                let request = RouteMigrationTaskSubmitRequest {
                    authority: route
                        .sharing_scope
                        .clone()
                        .unwrap_or_else(|| task.tenant.clone()),
                    tenant: task.tenant.clone(),
                    domain: Some(scope.domain),
                    object_set: Some(scope.object_set),
                    key: route
                        .logical_key
                        .clone()
                        .unwrap_or_else(|| route.key.0.clone()),
                    source_segment: COLD_TIER_MIGRATION_SOURCE_SEGMENT.to_string(),
                    target_segments: task.target_segments.clone(),
                    task_executor: task.task_executor.clone(),
                    max_retries: Some(task.max_retries),
                };
                moves.push(Record {
                    response: Task::new(
                        task.task_id.clone(),
                        task.namespace.clone(),
                        RouteMigrationMode::Move,
                        request,
                        task.max_retries,
                        now_ms(),
                    ),
                    status_failures: 0,
                    drain: None,
                });
            } else {
                progress.phase = DrainPhase::Reclaiming;
                if !device.reclaim(id, route)? {
                    return Err(StoreError::Backpressure(format!(
                        "device backing {} not yet reclaimable",
                        route.key.0
                    )));
                }
                progress.reclaimed += 1;
            }
        }
        progress.scanned += routes.len() as u64;
        self.cursor = next;
        self.children = moves;
        progress.phase = if !self.children.is_empty() {
            DrainPhase::Migrating
        } else if self.cursor.is_none() {
            DrainPhase::Verifying
        } else {
            DrainPhase::Scanning
        };
        task.next_retry_at_ms = Some(now_ms());
        Ok(())
    }
}

#[cfg(test)]
mod tests;
