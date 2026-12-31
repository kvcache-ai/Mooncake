//! Node-local migration queue and executor.
mod control;
mod drain;
mod executor;
use drain::Drain;
pub use drain::{DrainDevice, DrainPhase, DrainProgress};

pub use control::migration_task_owner;
pub(in crate::client) use control::NodeMigrations;
pub(in crate::client) use executor::{LocalMigrationAdapter, LocalMigrationExecutionContext};
#[cfg(test)]
pub(in crate::client) use executor::{MigrationExecutionRecord, MigrationWorkItem};

use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::control_plane_pb;
use mooncake_store_core::{ObjectRoute, Result, StoreError};

const MAX_TASKS: usize = 1024;
const DEFAULT_MAX_RETRIES: u32 = 5;
const DEFAULT_RETRY_BASE: Duration = Duration::from_secs(3);
const DEFAULT_RETRY_MAX: Duration = Duration::from_secs(30);
const DEFAULT_POLL: Duration = Duration::from_millis(100);
const ENV_RETRIES: &str = "MC_STORE_ADMIN_MIGRATION_MAX_RETRIES";
const ENV_RETRY_BASE: &str = "MC_STORE_ADMIN_MIGRATION_RETRY_BASE_DELAY_MS";
const ENV_RETRY_MAX: &str = "MC_STORE_ADMIN_MIGRATION_RETRY_MAX_DELAY_MS";
const ENV_POLL: &str = "MC_STORE_ADMIN_MIGRATION_POLL_INTERVAL_MS";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationQueueConfig {
    pub default_max_retries: u32,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
    pub poll_interval: Duration,
}

impl Default for MigrationQueueConfig {
    fn default() -> Self {
        Self {
            default_max_retries: DEFAULT_MAX_RETRIES,
            retry_base_delay: DEFAULT_RETRY_BASE,
            retry_max_delay: DEFAULT_RETRY_MAX,
            poll_interval: DEFAULT_POLL,
        }
    }
}

impl MigrationQueueConfig {
    pub fn from_env() -> Result<Self> {
        let mut c = Self::default();
        if let Some(v) = env_u32(ENV_RETRIES)? {
            c.default_max_retries = v.max(1);
        }
        if let Some(v) = env_ms(ENV_RETRY_BASE)? {
            c.retry_base_delay = v.max(Duration::from_millis(1));
        }
        if let Some(v) = env_ms(ENV_RETRY_MAX)? {
            c.retry_max_delay = v.max(c.retry_base_delay);
        }
        if let Some(v) = env_ms(ENV_POLL)? {
            c.poll_interval = v.max(Duration::from_millis(1));
        }
        Ok(c)
    }
}

#[derive(Clone, Debug)]
pub struct MigrationExecutionProbe {
    pub state: control_plane_pb::MigrationExecutionState,
    pub attempts: u32,
    pub last_error: String,
}

pub trait MigrationDriver: Send + Sync {
    fn drain_device(&self) -> Result<&dyn DrainDevice> {
        Err(StoreError::Unsupported("device drain unavailable".into()))
    }

    fn submit(&self, request: control_plane_pb::SubmitMigrationTaskRequest) -> Result<String>;
    fn status(
        &self,
        tenant: &str,
        executor: &str,
        request: control_plane_pb::GetMigrationExecutionStatusRequest,
    ) -> Result<MigrationExecutionProbe>;
    fn lookup_route(
        &self,
        request: &RouteMigrationTaskStatusResponse,
    ) -> Result<Option<ObjectRoute>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteMigrationMode {
    Drain,
    Copy,
    Move,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteMigrationTaskState {
    Pending,
    Dispatching,
    Running,
    RetryWait,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteMigrationTaskSubmitRequest {
    pub authority: String,
    pub tenant: String,
    #[serde(default)]
    pub domain: Option<String>,
    #[serde(default)]
    pub object_set: Option<String>,
    pub key: String,
    pub source_segment: String,
    pub target_segments: Vec<String>,
    pub task_executor: String,
    pub max_retries: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RouteMigrationTaskStatusResponse {
    pub task_id: String,
    pub namespace: String,
    pub authority: String,
    pub tenant: String,
    pub domain: Option<String>,
    pub object_set: Option<String>,
    pub key: String,
    pub mode: RouteMigrationMode,
    pub source_segment: String,
    pub target_segments: Vec<String>,
    pub task_executor: String,
    pub state: RouteMigrationTaskState,
    pub attempts: u32,
    pub max_retries: u32,
    pub execution_id: Option<String>,
    pub next_retry_at_ms: Option<u64>,
    pub last_error: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain: Option<DrainProgress>,
}

impl RouteMigrationTaskStatusResponse {
    fn new(
        task_id: String,
        namespace: String,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
        default_retries: u32,
        now: u64,
    ) -> Self {
        Self {
            task_id,
            namespace,
            authority: request.authority,
            tenant: request.tenant,
            domain: request.domain,
            object_set: request.object_set,
            key: request.key.clone(),
            mode,
            source_segment: request.source_segment,
            target_segments: request.target_segments,
            task_executor: request.task_executor,
            state: RouteMigrationTaskState::Pending,
            attempts: 0,
            max_retries: request.max_retries.unwrap_or(default_retries).max(1),
            execution_id: None,
            next_retry_at_ms: None,
            last_error: String::new(),
            created_at_ms: now,
            updated_at_ms: now,
            drain: (mode == RouteMigrationMode::Drain)
                .then(|| DrainProgress::new(request.key.clone())),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RouteMigrationTaskListResponse {
    pub count: usize,
    pub tasks: Vec<RouteMigrationTaskStatusResponse>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteCompletionCheck {
    Pending,
    Completed,
    Conflict(String),
}

#[derive(Clone, Debug)]
struct Record {
    response: RouteMigrationTaskStatusResponse,
    status_failures: u32,
    drain: Option<Box<Drain>>,
}

#[derive(Default)]
struct Tasks {
    records: BTreeMap<String, Record>,
    due: BTreeSet<(u64, String)>,
    finished: VecDeque<String>,
    // The same lock guards admission and release of a device's active drain.
    draining: BTreeMap<(String, String), String>,
}

#[derive(Clone)]
pub struct MigrationTaskManager {
    tasks: Arc<Mutex<Tasks>>,
    wake: mpsc::SyncSender<()>,
    config: MigrationQueueConfig,
}

impl MigrationTaskManager {
    pub fn new(driver: Arc<dyn MigrationDriver>, config: MigrationQueueConfig) -> Result<Self> {
        let tasks = Arc::new(Mutex::new(Tasks::default()));
        let (wake, notifications) = mpsc::sync_channel(1);
        let queue = Self {
            tasks: tasks.clone(),
            wake,
            config: config.clone(),
        };
        thread::Builder::new()
            .name("store-migration-coordinator".into())
            .spawn(move || run_queue(tasks, driver, config, notifications))
            .map_err(|error| {
                StoreError::Transport(format!("cannot start migration coordinator: {error}"))
            })?;
        Ok(queue)
    }

    pub fn submit(
        &self,
        task_id: String,
        namespace: String,
        mode: RouteMigrationMode,
        request: RouteMigrationTaskSubmitRequest,
    ) -> Result<RouteMigrationTaskStatusResponse> {
        validate_route_migration_request(mode, &request)?;
        let now = now_ms();
        let response = RouteMigrationTaskStatusResponse::new(
            task_id.clone(),
            namespace,
            mode,
            request,
            self.config.default_max_retries,
            now,
        );
        let mut tasks = self.tasks.lock();
        let device = (mode == RouteMigrationMode::Drain)
            .then(|| (response.tenant.clone(), response.key.clone()));
        if let Some(id) = device.as_ref().and_then(|key| tasks.draining.get(key)) {
            let current = &tasks.records[id].response;
            if current.task_executor == response.task_executor
                && current.target_segments == response.target_segments
                && current.max_retries == response.max_retries
            {
                return Ok(current.clone());
            }
            return Err(StoreError::Conflict(
                "a different drain is already active for this device".into(),
            ));
        }
        if tasks.records.contains_key(&task_id) {
            return Err(StoreError::Conflict(format!(
                "duplicate migration task {task_id}"
            )));
        }
        if tasks.records.len() >= MAX_TASKS {
            let id = tasks
                .finished
                .pop_front()
                .ok_or_else(|| StoreError::Backpressure("migration queue is full".into()))?;
            tasks.records.remove(&id);
        }
        // A pending wakeup covers all new entries. The worker takes the lock before reading them.
        if let Err(mpsc::TrySendError::Disconnected(())) = self.wake.try_send(()) {
            return Err(StoreError::Transport(
                "migration coordinator has stopped".into(),
            ));
        }
        if let Some(key) = device {
            tasks.draining.insert(key, task_id.clone());
        }
        tasks.due.insert((now, task_id.clone()));
        tasks.records.insert(
            task_id,
            Record {
                response: response.clone(),
                status_failures: 0,
                drain: (mode == RouteMigrationMode::Drain).then(Box::default),
            },
        );
        Ok(response)
    }

    pub fn get(&self, id: &str) -> Result<RouteMigrationTaskStatusResponse> {
        self.tasks
            .lock()
            .records
            .get(id)
            .map(|record| record.response.clone())
            .ok_or_else(|| StoreError::NotFound(format!("route migration task {id} was not found")))
    }

    pub fn cancel_drain(&self, id: &str) -> Result<RouteMigrationTaskStatusResponse> {
        let mut tasks = self.tasks.lock();
        let record = tasks
            .records
            .get(id)
            .ok_or_else(|| StoreError::NotFound(format!("unknown task {id}")))?;
        if record.response.mode != RouteMigrationMode::Drain {
            return Err(StoreError::Unsupported(
                "only device drains support cancellation".into(),
            ));
        }
        let reply = record.response.clone();
        if let Some(drain) = &record.drain {
            drain.cancel();
            if let Some(due) = reply.next_retry_at_ms {
                if tasks.due.remove(&(due, id.to_owned())) {
                    tasks.due.insert((now_ms(), id.to_owned()));
                    if let Err(mpsc::TrySendError::Disconnected(())) = self.wake.try_send(()) {
                        return Err(StoreError::Transport(
                            "coordinator stopped during cancellation".into(),
                        ));
                    }
                }
            }
        }
        Ok(reply)
    }

    fn page(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<RouteMigrationTaskStatusResponse>, Option<String>)> {
        use std::ops::Bound::{Excluded, Unbounded};
        if !(1..=256).contains(&limit) {
            return Err(StoreError::InvalidState(
                "task page limit must be in 1..=256".into(),
            ));
        }
        let tasks = self.tasks.lock();
        let mut iter = tasks.records.range::<str, _>((Excluded(after), Unbounded));
        let page: Vec<_> = iter
            .by_ref()
            .take(limit as usize)
            .map(|(_, record)| record.response.clone())
            .collect();
        let cursor = iter
            .next()
            .and_then(|_| page.last().map(|task| task.task_id.clone()));
        Ok((page, cursor))
    }

    pub fn list(&self) -> RouteMigrationTaskListResponse {
        let mut tasks = self
            .tasks
            .lock()
            .records
            .values()
            .map(|record| record.response.clone())
            .collect::<Vec<_>>();
        tasks.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.task_id.cmp(&b.task_id))
        });
        RouteMigrationTaskListResponse {
            count: tasks.len(),
            tasks,
        }
    }
}

// Only the worker updates existing records. Never hold the task lock during executor or route I/O.
fn run_queue(
    tasks: Arc<Mutex<Tasks>>,
    driver: Arc<dyn MigrationDriver>,
    config: MigrationQueueConfig,
    notifications: mpsc::Receiver<()>,
) {
    loop {
        if matches!(
            notifications.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ) {
            return;
        }
        let mut queue = tasks.lock();
        let now = now_ms();
        match queue.due.first() {
            None => {
                drop(queue);
                if notifications.recv().is_err() {
                    return;
                }
            }
            Some((due, _)) if *due > now => {
                let delay = Duration::from_millis(*due - now);
                drop(queue);
                if matches!(
                    notifications.recv_timeout(delay),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ) {
                    return;
                }
            }
            _ => {
                let (_, id) = queue.due.pop_first().expect("checked nonempty queue");
                let mut record = queue.records[&id].clone();
                drop(queue);
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    record.advance(driver.as_ref(), &config);
                }))
                .is_err()
                {
                    record.response.state = RouteMigrationTaskState::Failed;
                    record.response.last_error = "migration coordinator operation panicked".into();
                }
                let status = &mut record.response;
                status.updated_at_ms = now_ms();
                let mut queue = tasks.lock();
                match status.state {
                    RouteMigrationTaskState::Succeeded
                    | RouteMigrationTaskState::Failed
                    | RouteMigrationTaskState::Cancelled => {
                        if record.drain.take().is_some() {
                            queue
                                .draining
                                .remove(&(status.tenant.clone(), status.key.clone()));
                        }
                        queue.finished.push_back(id.clone());
                    }
                    _ => {
                        let next = status.next_retry_at_ms.unwrap_or_else(|| {
                            status
                                .updated_at_ms
                                .saturating_add(config.poll_interval.as_millis().max(1) as u64)
                        });
                        queue.due.insert((next, id.clone()));
                    }
                }
                queue.records.insert(id, record);
            }
        }
    }
}

impl Record {
    fn advance(&mut self, driver: &dyn MigrationDriver, config: &MigrationQueueConfig) {
        if let Some(drain) = self.drain.as_mut() {
            drain.advance(&mut self.response, driver, config);
            return;
        }
        self.advance_object(driver, config, None);
    }

    fn advance_object(
        &mut self,
        driver: &dyn MigrationDriver,
        config: &MigrationQueueConfig,
        drain_device: Option<&str>,
    ) {
        use control_plane_pb::MigrationExecutionState as Execution;
        use RouteMigrationTaskState as State;
        let task = &mut self.response;
        task.next_retry_at_ms = None;
        let (error, poll_failure) = if let Some(id) = task.execution_id.as_ref() {
            let request = control_plane_pb::GetMigrationExecutionStatusRequest {
                namespace: task.namespace.clone(),
                authority: task.authority.clone(),
                execution_id: id.clone(),
            };
            match driver.status(&task.tenant, &task.task_executor, request) {
                Err(error) => (error.to_string(), true),
                Ok(status) => {
                    let state = match status.state {
                        Execution::Pending | Execution::Dispatching => Some(State::Dispatching),
                        Execution::Running | Execution::RetryWait => Some(State::Running),
                        Execution::Succeeded => Some(State::Succeeded),
                        Execution::Failed | Execution::Cancelled | Execution::Unspecified => None,
                    };
                    if let Some(state) = state {
                        task.state = state;
                        task.attempts = task.attempts.max(status.attempts);
                        task.last_error = status.last_error;
                        self.status_failures = 0;
                        return;
                    }
                    let error = if status.last_error.is_empty() {
                        format!("task executor reported {:?}", status.state)
                    } else {
                        status.last_error
                    };
                    (error, false)
                }
            }
        } else {
            task.attempts = task.attempts.saturating_add(1);
            let mut request = task.execution_request();
            if let Some(device) = drain_device {
                request.mode = control_plane_pb::MigrationMode::DrainMove as i32;
                request.source_segment = device.to_owned();
            }
            match driver.submit(request) {
                Ok(id) => {
                    task.execution_id = Some(id);
                    task.state = State::Dispatching;
                    task.last_error.clear();
                    self.status_failures = 0;
                    return;
                }
                Err(error) => (error.to_string(), false),
            }
        };

        // A lost response may conceal a committed migration. Check the live route first.
        let completion = match driver.lookup_route(task) {
            Ok(route) => evaluate_route_completion(task, route.as_ref()),
            Err(lookup_error) => {
                tracing::warn!(task_id = %task.task_id, %lookup_error, "migration route check failed");
                RouteCompletionCheck::Pending
            }
        };
        match completion {
            RouteCompletionCheck::Completed => {
                task.state = State::Succeeded;
                task.last_error.clear();
            }
            RouteCompletionCheck::Conflict(message) => {
                task.state = State::Failed;
                task.last_error = format!("{error}; {message}");
            }
            RouteCompletionCheck::Pending => {
                task.last_error = error;
                let attempts = if poll_failure {
                    self.status_failures = self.status_failures.saturating_add(1);
                    self.status_failures
                } else {
                    task.attempts
                };
                if attempts >= task.max_retries {
                    task.state = State::Failed;
                } else {
                    // Poll the same execution after a status error. Only failed work is resubmitted.
                    if !poll_failure {
                        self.status_failures = 0;
                        task.execution_id = None;
                    }
                    task.state = State::RetryWait;
                    let multiplier = 1u32 << attempts.saturating_sub(1).min(16);
                    let delay = config
                        .retry_base_delay
                        .saturating_mul(multiplier)
                        .min(config.retry_max_delay);
                    task.next_retry_at_ms = Some(now_ms().saturating_add(delay.as_millis() as u64));
                }
            }
        }
    }
}

pub fn validate_route_migration_request(
    mode: RouteMigrationMode,
    request: &RouteMigrationTaskSubmitRequest,
) -> Result<()> {
    if request.authority.trim().is_empty() {
        return Err(StoreError::InvalidState(
            "route migration task is missing authority".to_string(),
        ));
    }
    if request.tenant.trim().is_empty() {
        return Err(StoreError::InvalidState(
            "route migration task is missing tenant".to_string(),
        ));
    }
    if request.key.trim().is_empty() {
        return Err(StoreError::InvalidState(
            "route migration task is missing key".to_string(),
        ));
    }
    if request.source_segment.trim().is_empty() {
        return Err(StoreError::InvalidState(
            "route migration task is missing source_segment".to_string(),
        ));
    }
    if request.task_executor.trim().is_empty() {
        return Err(StoreError::InvalidState(
            "route migration task is missing task_executor".to_string(),
        ));
    }
    if request.max_retries == Some(0) {
        return Err(StoreError::InvalidState(
            "route migration task max_retries must be greater than zero".to_string(),
        ));
    }
    match mode {
        RouteMigrationMode::Drain
            if request.source_segment
                != mooncake_store_core::COLD_TIER_MIGRATION_SOURCE_SEGMENT
                || request.target_segments.len() > 1
                || request
                    .target_segments
                    .iter()
                    .any(|segment| segment.trim().is_empty()) =>
        {
            Err(StoreError::InvalidState(
                "device drain requires a cold source and at most one target".into(),
            ))
        }
        RouteMigrationMode::Copy if request.target_segments.is_empty() => {
            Err(StoreError::InvalidState(
                "route migration copy tasks require at least one target_segment".to_string(),
            ))
        }
        RouteMigrationMode::Move if request.target_segments.len() != 1 => {
            Err(StoreError::InvalidState(
                "route migration move tasks require exactly one target_segment".to_string(),
            ))
        }
        _ => Ok(()),
    }
}

pub fn evaluate_route_completion(
    record: &RouteMigrationTaskStatusResponse,
    route: Option<&ObjectRoute>,
) -> RouteCompletionCheck {
    let Some(route) = route else {
        return RouteCompletionCheck::Pending;
    };
    let has_source =
        if record.source_segment == mooncake_store_core::COLD_TIER_MIGRATION_SOURCE_SEGMENT {
            route.cold_backing.is_some()
        } else {
            route
                .replicas
                .iter()
                .any(|replica| replica.segment_name.0 == record.source_segment)
        };
    let target_matches = record
        .target_segments
        .iter()
        .map(|target| {
            route
                .replicas
                .iter()
                .any(|replica| replica.segment_name.0 == *target)
        })
        .collect::<Vec<_>>();
    match record.mode {
        RouteMigrationMode::Drain => RouteCompletionCheck::Pending,
        RouteMigrationMode::Copy => {
            if has_source && target_matches.iter().all(|present| *present) {
                RouteCompletionCheck::Completed
            } else if target_matches.iter().any(|present| *present) || !has_source {
                RouteCompletionCheck::Conflict(
                    "route migration copy requires source visibility plus all requested targets"
                        .to_string(),
                )
            } else {
                RouteCompletionCheck::Pending
            }
        }
        RouteMigrationMode::Move => {
            let has_target = target_matches.first().copied().unwrap_or(false);
            if has_target
                && (!has_source
                    || record.source_segment
                        == mooncake_store_core::COLD_TIER_MIGRATION_SOURCE_SEGMENT)
            {
                RouteCompletionCheck::Completed
            } else if has_target && has_source {
                RouteCompletionCheck::Conflict(
                    "route migration move left both source and target replicas visible".to_string(),
                )
            } else if !has_target && !has_source {
                RouteCompletionCheck::Conflict(
                    "route migration move lost the source replica before the target became visible"
                        .to_string(),
                )
            } else {
                RouteCompletionCheck::Pending
            }
        }
    }
}

fn env_u32(name: &str) -> Result<Option<u32>> {
    match std::env::var(name) {
        Ok(v) => v
            .parse()
            .map(Some)
            .map_err(|e| StoreError::InvalidState(format!("invalid {name} value {v:?}: {e}"))),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(e) => Err(StoreError::InvalidState(format!(
            "failed to read {name}: {e}"
        ))),
    }
}
fn env_ms(name: &str) -> Result<Option<Duration>> {
    Ok(env_u32(name)?.map(|v| Duration::from_millis(v as u64)))
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should advance")
        .as_millis() as u64
}
