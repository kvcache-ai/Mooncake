//! Cold tier restore singleflight and promotion queue impls.

use super::*;

impl ColdRestoreSingleflight {
    pub(super) fn new(max_distinct_flights: usize) -> Self {
        Self {
            state: StdMutex::new(ColdRestoreSingleflightState::default()),
            max_distinct_flights: max_distinct_flights.max(1),
        }
    }

    pub(super) fn begin(
        self: &Arc<Self>,
        key: ColdRestoreFlightKey,
    ) -> ColdRestoreFlightRegistration {
        let (registration, metric_result) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(flight) = state.flights.get(&key) {
                flight.waiters.fetch_add(1, Ordering::Relaxed);
                (
                    ColdRestoreFlightRegistration::Waiter(flight.clone()),
                    "waiter",
                )
            } else if state.flights.len() >= self.max_distinct_flights {
                (ColdRestoreFlightRegistration::Rejected, "rejected")
            } else {
                let flight = Arc::new(ColdRestoreFlight {
                    state: StdMutex::new(ColdRestoreFlightState::default()),
                    completed: StdCondvar::new(),
                    waiters: AtomicUsize::new(0),
                });
                state.flights.insert(key.clone(), flight.clone());
                (
                    ColdRestoreFlightRegistration::Leader(ColdRestoreFlightLeader {
                        key,
                        flight,
                        singleflight: self.clone(),
                        completed: false,
                    }),
                    "leader",
                )
            }
        };
        crate::observability::registry::record_cold_restore_singleflight("begin", metric_result);
        registration
    }

    pub(super) fn wait(&self, flight: &ColdRestoreFlight) -> Result<Arc<Vec<u8>>> {
        let mut state = flight.state.lock().unwrap_or_else(|e| e.into_inner());
        while state.result.is_none() {
            state = flight
                .completed
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
        let result = state.result.as_ref().cloned().unwrap_or_else(|| {
            Err(StoreError::InvalidState(
                "cold restore flight result missing after wake".to_string(),
            ))
        });
        crate::observability::registry::record_cold_restore_singleflight(
            "wait",
            if result.is_ok() { "ok" } else { "error" },
        );
        result
    }

    fn finish(
        &self,
        key: &ColdRestoreFlightKey,
        flight: &ColdRestoreFlight,
        result: Result<Arc<Vec<u8>>>,
    ) {
        let metric_result = if result.is_ok() { "ok" } else { "error" };
        {
            let mut flight_state = flight.state.lock().unwrap_or_else(|e| e.into_inner());
            flight_state.result = Some(result);
        }
        flight.completed.notify_all();
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.flights.remove(key);
        }
        crate::observability::registry::record_cold_restore_singleflight("finish", metric_result);
    }
}

impl ColdRestoreFlightLeader {
    pub(super) fn finish(mut self, result: Result<Arc<Vec<u8>>>) -> Result<Arc<Vec<u8>>> {
        self.singleflight
            .finish(&self.key, &self.flight, result.clone());
        self.completed = true;
        result
    }
}

impl Drop for ColdRestoreFlightLeader {
    fn drop(&mut self) {
        if !self.completed {
            self.singleflight.finish(
                &self.key,
                &self.flight,
                Err(StoreError::InvalidState(
                    "cold restore leader exited before publishing result".to_string(),
                )),
            );
        }
    }
}

impl RestorePromotionQueue {
    pub(super) fn new(limit: usize, batch_limit: usize, max_in_flight: usize) -> Self {
        Self {
            state: Mutex::new(RestorePromotionQueueState::default()),
            idle: parking_lot::Condvar::new(),
            limit: limit.max(1),
            batch_limit: batch_limit.max(1),
            max_in_flight: max_in_flight.max(1),
        }
    }

    pub(super) fn from_rate_limits(rate_limits: ColdTierRateLimitConfig) -> Self {
        Self::new(
            rate_limits.restore_promotion_queue_limit,
            rate_limits.restore_promotion_batch_limit,
            rate_limits.restore_promotion_max_in_flight,
        )
    }

    pub(super) fn push(&self, task: RestorePromotionTask) -> RestorePromotionPushOutcome {
        let mut state = self.state.lock();
        if state.shutdown {
            return RestorePromotionPushOutcome::Shutdown;
        }
        if state.keys.contains(&task.key) {
            return RestorePromotionPushOutcome::Duplicate;
        }
        if state.in_flight.contains(&task.key) {
            return RestorePromotionPushOutcome::InFlight;
        }
        if state.entries.len() >= self.limit {
            return RestorePromotionPushOutcome::Full;
        }
        state.keys.insert(task.key.clone());
        state.entries.push_back(task);
        RestorePromotionPushOutcome::Accepted
    }

    pub(super) fn take_ready_batch(&self) -> Vec<RestorePromotionTask> {
        let mut state = self.state.lock();
        if state.worker_active {
            return Vec::new();
        }
        let tasks = self.take_ready_batch_locked(&mut state);
        if !tasks.is_empty() {
            state.worker_active = true;
        }
        tasks
    }

    pub(super) fn take_next_worker_batch(&self) -> Vec<RestorePromotionTask> {
        let mut state = self.state.lock();
        if !state.worker_active || state.shutdown {
            return Vec::new();
        }
        self.take_ready_batch_locked(&mut state)
    }

    fn take_ready_batch_locked(
        &self,
        state: &mut RestorePromotionQueueState,
    ) -> Vec<RestorePromotionTask> {
        if state.entries.is_empty() {
            return Vec::new();
        }
        let available_in_flight = self.max_in_flight.saturating_sub(state.in_flight.len());
        if available_in_flight == 0 {
            return Vec::new();
        }
        let take = self
            .batch_limit
            .min(available_in_flight)
            .min(state.entries.len());
        let tasks = state.entries.drain(..take).collect::<Vec<_>>();
        for task in &tasks {
            state.keys.remove(&task.key);
            state.in_flight.insert(task.key.clone());
        }
        tasks
    }

    pub(super) fn complete(&self, key: &RestorePromotionKey) {
        let mut state = self.state.lock();
        state.in_flight.remove(key);
        if state.in_flight.is_empty() && !state.worker_active {
            self.idle.notify_all();
        }
    }

    pub(super) fn abort_worker_batch(&self, tasks: Vec<RestorePromotionTask>) {
        let mut state = self.state.lock();
        for task in tasks.into_iter().rev() {
            state.in_flight.remove(&task.key);
            if !state.shutdown && !state.keys.contains(&task.key) {
                state.keys.insert(task.key.clone());
                state.entries.push_front(task);
            }
        }
        state.worker_active = false;
        self.idle.notify_all();
    }

    pub(super) fn finish_worker(&self) {
        let mut state = self.state.lock();
        state.worker_active = false;
        if state.in_flight.is_empty() {
            self.idle.notify_all();
        }
    }

    pub(super) fn shutdown(&self) {
        // Set shutdown flag FIRST to prevent the worker from picking up new batches.
        // Without this, wait_for_worker_idle can spin forever because the worker
        // keeps draining and refilling from the queue.
        {
            let mut state = self.state.lock();
            state.shutdown = true;
            state.entries.clear();
            state.keys.clear();
        }
        self.idle.notify_all();
        // Wait for in-flight tasks to complete, with a timeout to avoid hanging
        // if the worker is stuck in a transport write or metadata operation.
        self.wait_for_worker_idle_bounded(Duration::from_secs(5));
    }

    pub(super) fn wait_for_worker_idle(&self) {
        self.wait_for_worker_idle_bounded(Duration::from_secs(30));
    }

    fn wait_for_worker_idle_bounded(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock();
        while state.worker_active || !state.in_flight.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                tracing::warn!(
                    timeout_ms = timeout.as_millis() as u64,
                    "restore promotion queue shutdown timed out waiting for worker idle"
                );
                return;
            }
            let result = self.idle.wait_for(&mut state, remaining);
            if result.timed_out() && (state.worker_active || !state.in_flight.is_empty()) {
                tracing::warn!(
                    timeout_ms = timeout.as_millis() as u64,
                    "restore promotion queue shutdown timed out waiting for worker idle"
                );
                return;
            }
        }
    }
}

impl Default for RestorePromotionQueue {
    fn default() -> Self {
        Self::from_rate_limits(ColdTierRateLimitConfig::default())
    }
}

impl Default for ColdRestoreSingleflight {
    fn default() -> Self {
        Self::new(ColdTierRateLimitConfig::default().restore_max_distinct_flights)
    }
}

impl StoreState {
    /// Augment `SegmentInfo` with buffers derived from cached `target_chunks`.
    ///
    /// When the staging pool's memory is adopted by the transport but not
    /// reflected in the transport's segment info (as seen by remote readers),
    /// this bridges the gap: target_chunks from the cold restore gRPC reply
    /// describe the staging pool's actual memory layout.
    ///
    /// For normal DRAM reads, all target_chunks are already within the
    /// existing SegmentInfo buffers, so this is a no-op.
    pub(super) fn augment_segment_info_from_metadata(
        info: &mut std::sync::Arc<SegmentInfo>,
        metadata: Option<&super::state_core::SegmentTransportMetadata>,
    ) {
        let Some(metadata) = metadata else {
            return;
        };
        let needs_augmentation = metadata.target_chunks.iter().any(|chunk| {
            let chunk_end = chunk.target_offset.saturating_add(chunk.length_bytes);
            !info.buffers.iter().any(|buf| {
                let buf_end = buf.base.saturating_add(buf.length);
                chunk.target_offset >= buf.base && chunk_end <= buf_end
            })
        });
        if !needs_augmentation {
            return;
        }
        let info = std::sync::Arc::make_mut(info);
        for chunk in &metadata.target_chunks {
            let chunk_end = chunk.target_offset.saturating_add(chunk.length_bytes);
            let already_covered = info.buffers.iter().any(|buf| {
                let buf_end = buf.base.saturating_add(buf.length);
                chunk.target_offset >= buf.base && chunk_end <= buf_end
            });
            if !already_covered {
                info.buffers.push(SegmentBuffer {
                    base: chunk.target_offset,
                    length: chunk.length_bytes,
                    location: String::new(),
                });
            }
        }
    }

    pub(super) fn augment_segment_info_from_target_metadata(
        &self,
        info: &mut std::sync::Arc<SegmentInfo>,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
    ) {
        let metadata = self.cached_segment_target_metadata(owner, segment_name);
        Self::augment_segment_info_from_metadata(info, metadata.as_deref());
    }
}
