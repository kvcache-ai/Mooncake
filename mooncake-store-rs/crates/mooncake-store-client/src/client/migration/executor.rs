//! Single-attempt execution on the selected storage node.
use crate::client::*;
use crate::control_plane::{control_address_label, pb, MigrationExecutionStatus, MigrationService};

#[derive(Clone, Debug)]
pub(in crate::client) struct MigrationExecutionRecord {
    pub(in crate::client) state: pb::MigrationExecutionState,
    pub(in crate::client) attempts: u32,
    pub(in crate::client) last_error: String,
}

#[derive(Clone)]
pub(in crate::client) struct MigrationWorkItem {
    pub(in crate::client) execution_id: String,
    pub(in crate::client) request: pb::SubmitMigrationTaskRequest,
}

#[derive(Clone)]
pub(in crate::client) struct LocalMigrationExecutionContext {
    pub(in crate::client) executor_stable_id: ClientStableId,
    pub(in crate::client) base_lease: ClientLease,
    pub(in crate::client) helpers: HelperClientFactory,
    pub(in crate::client) transport_factory: Option<Arc<dyn StoreTransportFactory>>,
    pub(in crate::client) default_tenant: String,
    pub(in crate::client) local_memory: LocalMemoryConfig,
    pub(in crate::client) write_mode: WriteMode,
    pub(in crate::client) route_control: RouteControlMode,
    pub(in crate::client) route_topk: usize,
    pub(in crate::client) transfer_stall_timeout: Duration,
    pub(in crate::client) request_timeout_override: Option<Duration>,
    pub(in crate::client) executions: Arc<Mutex<BTreeMap<String, MigrationExecutionRecord>>>,
}

fn panic_payload_message(payload: Box<dyn std::any::Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => match payload.downcast::<&'static str>() {
            Ok(message) => (*message).to_string(),
            Err(_) => "migration worker panicked".to_string(),
        },
    }
}

impl LocalMigrationExecutionContext {
    fn update_execution(
        &self,
        execution_id: &str,
        state: pb::MigrationExecutionState,
        attempts: u32,
        last_error: String,
    ) {
        self.executions.lock().insert(
            execution_id.to_string(),
            MigrationExecutionRecord {
                state,
                attempts,
                last_error,
            },
        );
    }

    fn build_helper_writer(&self, execution_id: &str) -> Result<StoreClient> {
        let Some(factory) = self.transport_factory.clone() else {
            return Err(StoreError::Unsupported(
                "migration helper writer requires a transport factory".to_string(),
            ));
        };

        let helper_stable_id = format!(
            "{}-migration-helper-{}",
            self.executor_stable_id.0, execution_id
        );
        let helper_segment_name = format!(
            "{}-segment-{}",
            helper_stable_id.replace(':', "-"),
            self.base_lease.runtime.epoch.0
        );
        let helper_transport = factory.create(&helper_segment_name)?;
        let helper_expiry_ms = self
            .base_lease
            .expires_at_ms
            .max(now_ms().saturating_add(30_000));

        let mut builder = self
            .helpers
            .builder(helper_stable_id)
            .state(ClientLifecycleState::Active)
            .activate_on_local_memory_registration()
            .tenant(self.default_tenant.clone())
            .compatibility(self.base_lease.compatibility.clone())
            .local_memory(self.local_memory.clone())
            .transport(helper_transport)
            .transport_factory(factory)
            .route_control(self.route_control)
            .route_topk(self.route_topk)
            .transfer_timeout(self.transfer_stall_timeout)
            .startup_prewarm_max_delay(Duration::ZERO);
        if let Some(timeout) = self.request_timeout_override {
            builder = builder.request_timeout(timeout);
        }

        let mut labels = self.base_lease.endpoints.labels.clone();
        labels.remove(control_address_label());
        labels.insert("storage".to_string(), "false".to_string());
        labels.insert("route".to_string(), "false".to_string());
        for (key, value) in labels {
            builder = builder.label(key, value);
        }

        if let WriteMode::Routed {
            planner,
            replica_count,
        } = &self.write_mode
        {
            builder = builder.routed_writes(planner.clone(), *replica_count);
        }

        let helper = builder.build(helper_expiry_ms)?;
        helper.register_local_memory()?;
        Ok(helper)
    }

    fn build_task_plan(
        &self,
        request: &pb::SubmitMigrationTaskRequest,
    ) -> Result<(LogicalObjectId, ExplicitMigrationPlan)> {
        let mode = match pb::MigrationMode::try_from(request.mode) {
            Ok(pb::MigrationMode::Copy) => ExplicitMigrationMode::Copy,
            Ok(pb::MigrationMode::Move | pb::MigrationMode::DrainMove) => {
                ExplicitMigrationMode::Move
            }
            Ok(pb::MigrationMode::Drain | pb::MigrationMode::Unspecified) => {
                return Err(StoreError::InvalidState(
                    "migration task is missing mode".to_string(),
                ));
            }
            Err(_) => {
                return Err(StoreError::InvalidState(format!(
                    "migration task has invalid mode value {}",
                    request.mode
                )));
            }
        };
        let object_id = LogicalObjectId::new(
            NamespaceScope::with_defaults(
                Some(request.tenant.as_str()),
                (!request.domain.is_empty()).then_some(request.domain.as_str()),
                (!request.object_set.is_empty()).then_some(request.object_set.as_str()),
            ),
            request.key.as_str(),
        );
        let plan = ExplicitMigrationPlan {
            mode,
            source: if request.mode == pb::MigrationMode::DrainMove as i32 {
                ReplicaReadSelector::DrainDevice(request.source_segment.clone())
            } else {
                ReplicaReadSelector::Segment(SegmentName::new(request.source_segment.clone()))
            },
            target_segments: request
                .target_segments
                .iter()
                .cloned()
                .map(SegmentName::new)
                .collect(),
            all_or_nothing: true,
        };
        Ok((object_id, plan))
    }

    fn execute_task(&self, execution_id: String, request: pb::SubmitMigrationTaskRequest) {
        self.update_execution(
            &execution_id,
            pb::MigrationExecutionState::Running,
            1,
            String::new(),
        );
        let result = (|| -> Result<()> {
            let helper = self.build_helper_writer(&execution_id)?;
            let (object_id, plan) = self.build_task_plan(&request)?;
            helper.execute_explicit_route_migration(&object_id, &plan)?;
            Ok(())
        })();
        match result {
            Ok(()) => self.update_execution(
                &execution_id,
                pb::MigrationExecutionState::Succeeded,
                1,
                String::new(),
            ),
            Err(error) => self.update_execution(
                &execution_id,
                pb::MigrationExecutionState::Failed,
                1,
                error.to_string(),
            ),
        }
    }
}

#[derive(Clone)]
pub(in crate::client) struct LocalMigrationAdapter {
    pub(in crate::client) executor_stable_id: ClientStableId,
    pub(in crate::client) executor_epoch: u64,
    pub(in crate::client) executions: Arc<Mutex<BTreeMap<String, MigrationExecutionRecord>>>,
    pub(in crate::client) next_execution_id: Arc<AtomicU64>,
    pub(in crate::client) task_sender: std::sync::mpsc::Sender<MigrationWorkItem>,
}

impl LocalMigrationAdapter {
    pub(in crate::client) fn new(context: LocalMigrationExecutionContext) -> Self {
        let executor_epoch = context.base_lease.runtime.epoch.0;
        let executions = context.executions.clone();
        let next_execution_id = Arc::new(AtomicU64::new(1));
        let (task_sender, task_receiver) = std::sync::mpsc::channel::<MigrationWorkItem>();
        let worker_context = context.clone();
        let worker_name = format!("store-migration-{}", context.executor_stable_id.0);
        if let Err(error) = std::thread::Builder::new()
            .name(worker_name)
            .spawn(move || {
                let mut completed = std::collections::VecDeque::new();
                while let Ok(work_item) = task_receiver.recv() {
                    worker_context.update_execution(
                        &work_item.execution_id,
                        pb::MigrationExecutionState::Dispatching,
                        1,
                        String::new(),
                    );
                    let execution_id = work_item.execution_id.clone();
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        worker_context.execute_task(work_item.execution_id, work_item.request);
                    }));
                    if let Err(payload) = result {
                        worker_context.update_execution(
                            &execution_id,
                            pb::MigrationExecutionState::Failed,
                            1,
                            format!(
                                "migration execution panicked: {}",
                                panic_payload_message(payload)
                            ),
                        );
                    }
                    // Device drains can stream more moves than the task history retains.
                    completed.push_back(execution_id);
                    if completed.len() > super::MAX_TASKS {
                        if let Some(id) = completed.pop_front() {
                            worker_context.executions.lock().remove(&id);
                        }
                    }
                }
            })
        {
            warn!(
                executor = %context.executor_stable_id,
                error = %error,
                "failed to spawn local migration worker"
            );
        }

        Self {
            executor_stable_id: context.executor_stable_id,
            executor_epoch,
            executions,
            next_execution_id,
            task_sender,
        }
    }
}

impl MigrationService for LocalMigrationAdapter {
    fn submit_task(&self, request: &pb::SubmitMigrationTaskRequest) -> Result<String> {
        if request.task_executor != self.executor_stable_id.0 {
            return Err(StoreError::InvalidState(format!(
                "migration task targets executor {} but request was submitted to {}",
                request.task_executor, self.executor_stable_id
            )));
        }

        let sequence = self.next_execution_id.fetch_add(1, Ordering::SeqCst);
        let execution_id = format!(
            "{}-e{}-{sequence}",
            self.executor_stable_id.0, self.executor_epoch
        );
        let mut executions = self.executions.lock();
        if executions.len() >= 2 * super::MAX_TASKS {
            return Err(StoreError::Backpressure(
                "migration executor queue is full".into(),
            ));
        }
        executions.insert(
            execution_id.clone(),
            MigrationExecutionRecord {
                state: pb::MigrationExecutionState::Pending,
                attempts: 0,
                last_error: String::new(),
            },
        );
        drop(executions);
        let send_result = self
            .task_sender
            .send(MigrationWorkItem {
                execution_id: execution_id.clone(),
                request: request.clone(),
            })
            .map_err(|_| {
                StoreError::Transport(
                    "migration task executor worker is not accepting new tasks".to_string(),
                )
            });
        if let Err(error) = send_result {
            self.executions.lock().insert(
                execution_id.clone(),
                MigrationExecutionRecord {
                    state: pb::MigrationExecutionState::Failed,
                    attempts: 0,
                    last_error: error.to_string(),
                },
            );
            return Err(error);
        }
        Ok(execution_id)
    }

    fn get_execution_status(&self, execution_id: &str) -> Result<MigrationExecutionStatus> {
        let record = self
            .executions
            .lock()
            .get(execution_id)
            .cloned()
            .ok_or_else(|| {
                StoreError::NotFound(format!(
                    "migration execution {} is not known by {}",
                    execution_id, self.executor_stable_id
                ))
            })?;
        Ok(MigrationExecutionStatus {
            state: record.state,
            attempts: record.attempts,
            last_error: record.last_error,
        })
    }
}
