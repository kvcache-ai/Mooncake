use super::*;
use crate::{MooncakeCompatibilityFacade, StoreClient};
use mooncake_store_core::{ClientEpoch, CompatibilityDescriptor};
use mooncake_store_rs_transport::{SegmentBuffer, SegmentKind, TransferProgress};
use mooncake_store_rs_transport::{TransferBatchHints, TransferRequest};
use parking_lot::Mutex;
use std::ffi::c_void;
use std::sync::Arc;

#[derive(Default)]
struct CountingTransportState {
    open_calls: usize,
    close_calls: usize,
    info_calls: usize,
    cached_descriptors: Vec<(String, String)>,
}

#[derive(Default, Clone)]
struct CountingTransport {
    state: Arc<Mutex<CountingTransportState>>,
}

impl CountingTransport {
    fn counts(&self) -> (usize, usize, usize) {
        let state = self.state.lock();
        (state.open_calls, state.close_calls, state.info_calls)
    }

    fn cached_descriptors(&self) -> Vec<(String, String)> {
        self.state.lock().cached_descriptors.clone()
    }
}

impl StoreTransport for CountingTransport {
    fn segment_name(&self) -> Result<String> {
        Ok("counting-segment".to_string())
    }

    fn rpc_server_address(&self) -> Result<(String, u16)> {
        Ok(("127.0.0.1".to_string(), 0))
    }

    fn open_segment(&self, _segment_name: &str) -> Result<u64> {
        let mut state = self.state.lock();
        state.open_calls += 1;
        Ok(7)
    }

    fn close_segment(&self, _handle: u64) -> Result<()> {
        self.state.lock().close_calls += 1;
        Ok(())
    }

    fn get_segment_info(&self, _handle: u64) -> Result<SegmentInfo> {
        let mut state = self.state.lock();
        state.info_calls += 1;
        Ok(SegmentInfo {
            kind: SegmentKind::Memory,
            buffers: vec![SegmentBuffer {
                base: 64,
                length: 4096,
                location: "cpu:0".to_string(),
            }],
        })
    }

    fn cache_remote_segment_descriptor(
        &self,
        segment_name: &str,
        descriptor_json: &str,
    ) -> Result<()> {
        self.state
            .lock()
            .cached_descriptors
            .push((segment_name.to_string(), descriptor_json.to_string()));
        Ok(())
    }

    fn allocate_memory(&self, _size: usize, _location: &str) -> Result<*mut c_void> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }

    fn free_memory(&self, _addr: *mut c_void) -> Result<()> {
        Ok(())
    }

    fn register_memory(&self, _addr: *mut c_void, _size: usize) -> Result<()> {
        Ok(())
    }

    fn unregister_memory(&self, _addr: *mut c_void, _size: usize) -> Result<()> {
        Ok(())
    }

    fn allocate_batch(&self, _batch_size: usize) -> Result<u64> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }

    fn free_batch(&self, _batch_id: u64) -> Result<()> {
        Ok(())
    }

    fn submit(&self, _batch_id: u64, _requests: &[TransferRequest]) -> Result<()> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }

    fn submit_with_hints(
        &self,
        _batch_id: u64,
        _requests: &[TransferRequest],
        _hints: &TransferBatchHints,
    ) -> Result<()> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }

    fn task_status(&self, _batch_id: u64, _task_id: usize) -> Result<TransferProgress> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }

    fn overall_status(&self, _batch_id: u64) -> Result<TransferProgress> {
        Err(StoreError::Unsupported("unused in test".to_string()))
    }
}

#[test]
fn open_segment_with_info_reuses_cached_segment_info() {
    let transport = CountingTransport::default();
    let state = Mutex::new(StoreState::default());

    let (handle_a, info_a) = StoreState::open_segment_with_info(&state, &transport, "remote-a")
        .expect("first open should succeed");
    let (handle_b, info_b) = StoreState::open_segment_with_info(&state, &transport, "remote-a")
        .expect("cached open should succeed");

    assert_eq!(handle_a, handle_b);
    assert!(Arc::ptr_eq(&info_a, &info_b));
    assert_eq!(transport.counts(), (1, 0, 1));

    let removed = state.lock().invalidate_remote_segment("remote-a");
    assert_eq!(removed, vec![handle_a]);
    StoreState::close_segment_handles(&transport, removed);
    let (_handle_c, _info_c) = StoreState::open_segment_with_info(&state, &transport, "remote-a")
        .expect("reopen after invalidation should succeed");

    assert_eq!(transport.counts(), (2, 1, 2));
}

#[test]
fn invalidate_remote_segment_clears_cached_transport_endpoint_handle() {
    let transport = CountingTransport::default();
    let state = Mutex::new(StoreState::default());
    let owner = ClientRuntimeId::new("remote-owner", ClientEpoch(1));
    let segment_name = SegmentName::new("logical-segment");
    state.lock().cache_segment_target_metadata(
        &owner,
        &segment_name,
        &[],
        Some("10.0.0.8:12001".to_string()),
        None,
    );

    StoreState::open_segment_with_info(&state, &transport, "10.0.0.8:12001")
        .expect("endpoint open should succeed");
    let removed = state.lock().invalidate_remote_segment(&segment_name.0);
    StoreState::close_segment_handles(&transport, removed);
    assert!(state
        .lock()
        .cached_segment_target_metadata(&owner, &segment_name)
        .is_none());
    StoreState::open_segment_with_info(&state, &transport, "10.0.0.8:12001")
        .expect("endpoint should reopen after logical invalidation");

    assert_eq!(transport.counts(), (2, 1, 2));
}

#[test]
fn preload_remote_segment_descriptor_uses_exact_transport_endpoint_metadata() {
    let transport = CountingTransport::default();
    let state = Mutex::new(StoreState::default());
    let owner = ClientRuntimeId::new("remote-owner", ClientEpoch(1));
    let primary = SegmentName::new("logical-segment");
    let extra = SegmentName::new("logical-segment-ext-1");
    {
        let mut guard = state.lock();
        guard.cache_segment_target_metadata(
            &owner,
            &primary,
            &[],
            Some("10.0.0.8:12001".to_string()),
            Some("primary-descriptor".to_string()),
        );
        guard.cache_segment_target_metadata(
            &owner,
            &extra,
            &[],
            Some("10.0.0.8:12002".to_string()),
            Some("extra-descriptor".to_string()),
        );
    }

    StoreState::open_segment_with_info(&state, &transport, "10.0.0.8:12002")
        .expect("endpoint open should succeed");

    assert_eq!(
        transport.cached_descriptors(),
        vec![("10.0.0.8:12002".to_string(), "extra-descriptor".to_string())]
    );
}

#[test]
fn cache_segment_target_metadata_and_segment_info_share_arc_without_cloning() {
    let transport = CountingTransport::default();
    let state = Mutex::new(StoreState::default());
    let owner = ClientRuntimeId::new("remote-owner", ClientEpoch(1));
    let segment_name = SegmentName::new("shared-seg");
    let chunks = vec![SegmentTargetChunk {
        logical_offset: 0,
        target_offset: 4096,
        length_bytes: 8192,
    }];

    let cached = {
        let mut guard = state.lock();
        guard.cache_segment_target_metadata(
            &owner,
            &segment_name,
            &chunks,
            Some("10.0.0.9:13001".to_string()),
            Some("desc-v1".to_string()),
        )
    };
    let looked_up = state
        .lock()
        .cached_segment_target_metadata(&owner, &segment_name)
        .expect("metadata should be cached");
    let open_alias = state
        .lock()
        .segment_open_metadata
        .get("10.0.0.9:13001")
        .expect("endpoint alias should be cached")
        .clone();
    let logical_alias = state
        .lock()
        .segment_open_metadata
        .get("shared-seg")
        .expect("logical alias should be cached")
        .clone();
    assert!(Arc::ptr_eq(&cached, &looked_up));
    assert!(Arc::ptr_eq(&cached, &open_alias));
    assert!(Arc::ptr_eq(&cached, &logical_alias));

    let (_, info_first) =
        StoreState::open_segment_with_info(&state, &transport, "10.0.0.9:13001").unwrap();
    let (_, info_second) =
        StoreState::open_segment_with_info(&state, &transport, "10.0.0.9:13001").unwrap();
    let info_cached = state
        .lock()
        .cached_segment_info("10.0.0.9:13001")
        .expect("segment info should be cached");
    assert!(Arc::ptr_eq(&info_first, &info_second));
    assert!(Arc::ptr_eq(&info_first, &info_cached));
}

#[derive(Default)]
struct ProbeTestTransport {
    next_handle: std::sync::atomic::AtomicU64,
    open_delay_ms: u64,
    block_open_name: Option<String>,
    fail_info_handle: Option<u64>,
    opened_handles: Mutex<Vec<u64>>,
    closed_handles: Mutex<Vec<u64>>,
    probe_entered: Arc<(Mutex<usize>, parking_lot::Condvar)>,
    allow_probe: Arc<(Mutex<bool>, parking_lot::Condvar)>,
}

impl ProbeTestTransport {
    fn new(start_handle: u64) -> Self {
        Self {
            next_handle: std::sync::atomic::AtomicU64::new(start_handle),
            ..Self::default()
        }
    }
}

impl StoreTransport for ProbeTestTransport {
    fn segment_name(&self) -> Result<String> {
        Ok("probe-test-seg".to_string())
    }
    fn rpc_server_address(&self) -> Result<(String, u16)> {
        Ok(("127.0.0.1".to_string(), 0))
    }
    fn open_segment(&self, segment_name: &str) -> Result<u64> {
        let handle = self
            .next_handle
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.opened_handles.lock().push(handle);
        if self.open_delay_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(self.open_delay_ms));
        }
        if self.block_open_name.as_deref() == Some(segment_name)
            || self.block_open_name.as_deref() == Some("*")
        {
            let (lock, cv) = &*self.probe_entered;
            *lock.lock() += 1;
            cv.notify_all();
            let (done_lock, done_cv) = &*self.allow_probe;
            let mut done = done_lock.lock();
            done_cv.wait_while(&mut done, |ready| !*ready);
        }
        Ok(handle)
    }
    fn close_segment(&self, handle: u64) -> Result<()> {
        self.closed_handles.lock().push(handle);
        Ok(())
    }
    fn get_segment_info(&self, handle: u64) -> Result<SegmentInfo> {
        if self.fail_info_handle == Some(handle) {
            let (lock, cv) = &*self.probe_entered;
            *lock.lock() += 1;
            cv.notify_all();
            let (done_lock, done_cv) = &*self.allow_probe;
            let mut ready = done_lock.lock();
            done_cv.wait_while(&mut ready, |flag| !*flag);
            return Err(StoreError::Transport("stale segment handle".to_string()));
        }
        Ok(SegmentInfo {
            kind: SegmentKind::Memory,
            buffers: vec![SegmentBuffer {
                base: handle * 4096,
                length: 4096,
                location: "cpu:0".to_string(),
            }],
        })
    }
    fn allocate_memory(&self, _size: usize, _location: &str) -> Result<*mut c_void> {
        Err(StoreError::Unsupported("unused".to_string()))
    }
    fn free_memory(&self, _addr: *mut c_void) -> Result<()> {
        Ok(())
    }
    fn register_memory(&self, _addr: *mut c_void, _size: usize) -> Result<()> {
        Ok(())
    }
    fn unregister_memory(&self, _addr: *mut c_void, _size: usize) -> Result<()> {
        Ok(())
    }
    fn allocate_batch(&self, _batch_size: usize) -> Result<u64> {
        Err(StoreError::Unsupported("unused".to_string()))
    }
    fn free_batch(&self, _batch_id: u64) -> Result<()> {
        Ok(())
    }
    fn submit(&self, _batch_id: u64, _requests: &[TransferRequest]) -> Result<()> {
        Err(StoreError::Unsupported("unused".to_string()))
    }
    fn task_status(&self, _batch_id: u64, _task_id: usize) -> Result<TransferProgress> {
        Err(StoreError::Unsupported("unused".to_string()))
    }
    fn overall_status(&self, _batch_id: u64) -> Result<TransferProgress> {
        Err(StoreError::Unsupported("unused".to_string()))
    }
}

#[test]
fn open_segment_with_info_does_not_block_state_lock_during_slow_probe() {
    let transport = Arc::new(ProbeTestTransport {
        block_open_name: Some("slow-seg".to_string()),
        ..ProbeTestTransport::new(1)
    });
    let state = Arc::new(Mutex::new(StoreState::default()));
    let owner = ClientRuntimeId::new("fast-owner", ClientEpoch(1));
    let fast_seg = SegmentName::new("fast-seg");
    state.lock().cache_segment_target_metadata(
        &owner,
        &fast_seg,
        &[],
        Some("fast-endpoint".to_string()),
        None,
    );
    let (fast_handle, fast_info) =
        StoreState::open_segment_with_info(&state, transport.as_ref(), "fast-endpoint")
            .expect("pre-warm fast segment");

    let slow_state = Arc::clone(&state);
    let slow_transport = Arc::clone(&transport);
    let slow_thread = std::thread::spawn(move || {
        StoreState::open_segment_with_info(&slow_state, slow_transport.as_ref(), "slow-seg")
    });

    {
        let (lock, cv) = &*transport.probe_entered;
        let mut entered = lock.lock();
        cv.wait_while(&mut entered, |count| *count == 0);
    }

    let (got_handle, got_info) =
        StoreState::open_segment_with_info(&state, transport.as_ref(), "fast-endpoint")
            .expect("unrelated fast segment must open without waiting for slow probe");
    assert_eq!(got_handle, fast_handle);
    assert!(Arc::ptr_eq(&got_info, &fast_info));
    assert!(state
        .lock()
        .cached_segment_target_metadata(&owner, &fast_seg)
        .is_some());

    {
        let (done_lock, done_cv) = &*transport.allow_probe;
        *done_lock.lock() = true;
        done_cv.notify_all();
    }
    assert!(slow_thread.join().expect("slow probe should join").is_ok());
}

#[test]
fn open_segment_with_info_deduplicates_concurrent_cold_opens_without_handle_leaks() {
    let transport = Arc::new(ProbeTestTransport {
        open_delay_ms: 15,
        ..ProbeTestTransport::new(100)
    });
    let state = Arc::new(Mutex::new(StoreState::default()));
    let barrier = Arc::new(std::sync::Barrier::new(8));

    let mut handles = Vec::new();
    std::thread::scope(|scope| {
        let mut joins = Vec::new();
        for _ in 0..8 {
            let state = Arc::clone(&state);
            let transport = Arc::clone(&transport);
            let barrier = Arc::clone(&barrier);
            joins.push(scope.spawn(move || {
                barrier.wait();
                StoreState::open_segment_with_info(&state, transport.as_ref(), "cold-seg")
                    .expect("concurrent cold open should succeed")
            }));
        }
        for join in joins {
            handles.push(join.join().expect("worker should not panic"));
        }
    });

    let (winning_handle, winning_info) = &handles[0];
    for (handle, info) in &handles {
        assert_eq!(handle, winning_handle);
        assert!(Arc::ptr_eq(info, winning_info));
    }
    let opened = transport.opened_handles.lock().clone();
    let closed = transport.closed_handles.lock().clone();
    assert!(!closed.contains(winning_handle));
    assert_eq!(closed.len() + 1, opened.len());
    assert_eq!(
        state.lock().remote_segments.get("cold-seg").copied(),
        Some(*winning_handle)
    );
}

#[test]
fn open_segment_with_info_retries_cleanly_when_invalidated_mid_probe() {
    let transport = Arc::new(ProbeTestTransport {
        block_open_name: Some("*".to_string()),
        ..ProbeTestTransport::new(1)
    });
    let state = Arc::new(Mutex::new(StoreState::default()));

    let probe_state = Arc::clone(&state);
    let probe_transport = Arc::clone(&transport);
    let probe_thread = std::thread::spawn(move || {
        StoreState::open_segment_with_info(&probe_state, probe_transport.as_ref(), "10.0.0.1:9000")
    });

    {
        let (lock, cv) = &*transport.probe_entered;
        let mut entered = lock.lock();
        cv.wait_while(&mut entered, |count| *count == 0);
    }

    {
        let mut guard = state.lock();
        let removed = guard.invalidate_remote_segment("logical-race-seg");
        StoreState::close_segment_handles(transport.as_ref(), removed);
    }

    {
        let (done_lock, done_cv) = &*transport.allow_probe;
        *done_lock.lock() = true;
        done_cv.notify_all();
    }

    let (final_handle, _) = probe_thread
        .join()
        .expect("probe thread should join")
        .expect("probe should retry cleanly after invalidation");
    assert_eq!(final_handle, 2);
    assert!(transport.closed_handles.lock().contains(&1));
    assert_eq!(
        state.lock().remote_segments.get("10.0.0.1:9000").copied(),
        Some(2)
    );
}

#[test]
fn open_segment_with_info_refreshes_stale_cached_handle_without_double_close() {
    let transport = Arc::new(ProbeTestTransport {
        fail_info_handle: Some(1),
        ..ProbeTestTransport::new(2)
    });
    let state = Arc::new(Mutex::new(StoreState::default()));
    state
        .lock()
        .remote_segments
        .insert("stale-ep".to_string(), 1);

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    std::thread::scope(|scope| {
        let mut joins = Vec::new();
        for _ in 0..2 {
            let state = Arc::clone(&state);
            let transport = Arc::clone(&transport);
            let barrier = Arc::clone(&barrier);
            joins.push(scope.spawn(move || {
                barrier.wait();
                StoreState::open_segment_with_info(&state, transport.as_ref(), "stale-ep")
                    .expect("refresh after stale handle should succeed")
            }));
        }
        {
            let (lock, cv) = &*transport.probe_entered;
            let mut count = lock.lock();
            cv.wait_while(&mut count, |n| *n < 2);
        }
        {
            let (done_lock, done_cv) = &*transport.allow_probe;
            *done_lock.lock() = true;
            done_cv.notify_all();
        }
        for join in joins {
            handles.push(join.join().expect("worker should not panic"));
        }
    });

    let winning_handle = handles[0].0;
    assert!(winning_handle >= 2);
    assert_eq!(handles[1].0, winning_handle);
    assert!(Arc::ptr_eq(&handles[0].1, &handles[1].1));
    assert_eq!(
        state.lock().remote_segments.get("stale-ep").copied(),
        Some(winning_handle)
    );
    let opened = transport.opened_handles.lock().clone();
    let closed = transport.closed_handles.lock().clone();
    assert_eq!(closed.iter().filter(|&&handle| handle == 1).count(), 1);
    assert!(closed.iter().all(|&handle| handle != winning_handle));
    for handle in opened {
        if handle != winning_handle {
            assert_eq!(
                closed
                    .iter()
                    .filter(|&&closed_handle| closed_handle == handle)
                    .count(),
                1
            );
        }
    }
}

#[test]
fn cache_stale_detects_segment_handle_error() {
    let error = StoreError::Transport("stale segment handle".to_string());
    assert!(
        remote_segment_cache_stale(&error),
        "errors containing 'segment handle' should be detected as stale"
    );
}

#[test]
fn cache_stale_detects_outside_segment_error() {
    let error = StoreError::Transport(
        "segment offset 53686206464 length 1540096 is outside segment \
         sm-16--487fdbe0-ext-1 (total_capacity=34359738368, num_buffers=1)"
            .to_string(),
    );
    assert!(
        remote_segment_cache_stale(&error),
        "'outside segment' errors should trigger cache refresh"
    );
}

#[test]
fn cache_stale_rejects_unrelated_transport_error() {
    let error = StoreError::Transport("connection refused".to_string());
    assert!(
        !remote_segment_cache_stale(&error),
        "unrelated transport errors should not be treated as stale cache"
    );
}

#[test]
fn cache_stale_rejects_allocator_error() {
    let error = StoreError::Allocator("out of memory".to_string());
    assert!(
        !remote_segment_cache_stale(&error),
        "allocator errors should not be treated as stale cache"
    );
}

#[test]
fn cache_refreshable_accepts_transport_errors() {
    let error = StoreError::Transport("any transport error".to_string());
    assert!(remote_segment_cache_refreshable(&error));
}

#[test]
fn cache_refreshable_accepts_not_found_errors() {
    let error = StoreError::NotFound("segment not found".to_string());
    assert!(remote_segment_cache_refreshable(&error));
}

#[test]
fn cache_refreshable_rejects_allocator_errors() {
    let error = StoreError::Allocator("allocator failure".to_string());
    assert!(!remote_segment_cache_refreshable(&error));
}
fn test_runtime() -> ClientRuntimeId {
    ClientRuntimeId::new("test-owner", ClientEpoch(1))
}

fn test_route(key: &str, runtime: &ClientRuntimeId) -> ObjectRoute {
    ObjectRoute {
        storage_policy: None,
        key: ObjectKey(key.to_string()),
        namespace: None,
        logical_key: None,
        canonical_key: None,
        sharing_scope: None,
        qos_tier: None,
        version: RouteVersion(1),
        state: RouteState::Active,
        compatibility: CompatibilityDescriptor::default(),
        replicas: vec![ReplicaRoute {
            owner: runtime.clone(),
            segment_name: SegmentName("seg-0".to_string()),
            allocation_id: None,
            offset: Some(0),
            segment_offset: 0,
            length: 1024,
            checksum: None,
            tier: ReplicaTier::Dram,
            priority: 0,
        }],
        cold_backing: None,
        nof_backing: None,
    }
}

fn eviction_fixture(name: &str) -> Result<(StoreClient, ObjectRoute, AllocationIdentity)> {
    use crate::{LocalMemoryConfig, RouteControlMode, StoreClientBuilder};
    use mooncake_store_core::ClientLifecycleState;
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;
    use mooncake_store_test_utils::transport::TestTransport;

    let client = StoreClientBuilder::new(Arc::new(InMemoryMetadataBackend::new()), name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .route_control(RouteControlMode::EmbeddedWrh)
        .transport(Arc::new(TestTransport::new(name)))
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(128)
                .scratch_bytes(4096)
                .alignment(1)
                .eviction_poll_interval(std::time::Duration::ZERO),
        )
        .build(now_ms() + 30_000)?;
    client.register_local_memory()?;
    let route = client.put("victim", &[1; 64])?;
    client.storage_owner.track_route(&route);
    let replica = &route.replicas[0];
    let identity = AllocationIdentity {
        segment_name: replica.segment_name.clone(),
        offset_bytes: replica.segment_offset,
        length_bytes: replica.length,
        allocation_id: replica.allocation_id.expect("local allocation has an ID"),
    };
    Ok((client, route, identity))
}

#[test]
fn evict_all_does_not_recount_an_allocation_unpinned_during_confirmation() -> Result<()> {
    let (client, route, identity) = eviction_fixture("pin-drop")?;
    let owner = &client.storage_owner;
    let other = client.put("other", &[2; 64])?;
    owner.track_route(&other);
    owner.allocator.lock().pin_allocation(&identity)?;
    assert_eq!(client.debug_evict_all()?.evicted, 2);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 64);

    // A delayed offload notification puts the old route back in CLOCK.
    // Its last pin drops between queuing the stale entry and confirming it.
    owner.sync_route(&route);
    let stale = owner
        .hot_replicas
        .clock
        .lock()
        .entry_ids_for_key(&route.key);
    assert_eq!(stale.len(), 1);
    owner.begin_historical_candidate_confirmation(&stale[0]);
    assert!(owner.pending_evictions.lock().contains_key(&identity));
    owner.allocator.lock().unpin_allocation(&identity)?;
    assert_eq!(owner.allocator.lock().usage_bytes().0, 0);
    let result = client.debug_evict_all()?;
    assert_eq!(result.evicted, 0);
    assert!(result.completed);
    assert!(owner.pending_evictions.lock().is_empty());
    Ok(())
}

#[test]
fn eviction_confirmation_does_not_count_or_free_a_reused_span() -> Result<()> {
    let (client, _, identity) = eviction_fixture("reused-span")?;
    let owner = &client.storage_owner;
    owner.allocator.lock().pin_allocation(&identity)?;
    assert_eq!(client.debug_evict_all()?.evicted, 1);
    owner.begin_untracked_candidate_confirmation(&identity);
    assert!(owner.pending_evictions.lock().contains_key(&identity));
    owner.allocator.lock().unpin_allocation(&identity)?;

    // The span has been reserved again but its new route is not published yet.
    let replacement = owner.allocator.lock().reserve_any(&owner.runtime, 64)?;
    assert_eq!(replacement.offset_bytes, identity.offset_bytes);
    assert_ne!(replacement.allocation_id, identity.allocation_id);
    assert_eq!(owner.process_pending_evictions(1)?, 0);
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(owner.allocator.lock().usage_bytes().0, 64);
    assert_eq!(
        owner.allocator.lock().allocation_id(&AllocationSpan {
            segment_name: replacement.segment_name,
            offset_bytes: replacement.offset_bytes,
            length_bytes: replacement.length_bytes,
        }),
        Some(replacement.allocation_id)
    );
    Ok(())
}

#[test]
fn eviction_clean_reserve_retries_after_untracked_candidate_disappears() -> Result<()> {
    let (client, _, identity) = eviction_fixture("clean-after-unpin")?;
    let owner = &client.storage_owner;
    owner.allocator.lock().pin_allocation(&identity)?;
    assert_eq!(client.debug_evict_all()?.evicted, 1);
    let keep = client.put("keep", &[2; 64])?;
    owner.track_route(&keep);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 128);

    owner.begin_untracked_candidate_confirmation(&identity);
    assert!(owner.pending_evictions.lock().contains_key(&identity));
    owner.allocator.lock().unpin_allocation(&identity)?;
    let reserved = owner
        .evict_one_clean_and_reserve_bounded(64, Some(&identity.segment_name))?
        .expect("the span freed during confirmation should be reusable");
    assert_eq!(client.query_route("keep")?, Some(keep));
    assert_eq!(reserved.offset_bytes, identity.offset_bytes);
    assert_ne!(reserved.allocation_id, identity.allocation_id);
    assert!(owner.pending_evictions.lock().is_empty());
    Ok(())
}

#[test]
fn eviction_batch_counts_only_new_releases_after_unpin() -> Result<()> {
    let (client, _, identity) = eviction_fixture("mixed-after-unpin")?;
    let owner = &client.storage_owner;
    owner.allocator.lock().pin_allocation(&identity)?;
    assert_eq!(client.debug_evict_all()?.evicted, 1);
    let other = client.put("other", &[2; 64])?;
    owner.track_route(&other);
    assert!(
        owner
            .route_ops
            .delete_route(&other.key, Some(other.version))?
            .applied
    );
    let victim = owner
        .hot_replicas
        .clock
        .lock()
        .entry_ids_for_key(&other.key);
    owner.begin_historical_candidate_confirmation(&victim[0]);
    owner.begin_untracked_candidate_confirmation(&identity);
    assert_eq!(owner.pending_evictions.lock().len(), 2);
    owner.allocator.lock().unpin_allocation(&identity)?;

    assert_eq!(owner.process_pending_evictions(2)?, 1);
    assert_eq!(owner.allocator.lock().usage_bytes().0, 0);
    assert!(owner.pending_evictions.lock().is_empty());
    Ok(())
}

#[test]
fn eviction_counts_applied_route_cas_when_local_release_wins_the_race() -> Result<()> {
    let (client, route, identity) = eviction_fixture("applied-cas")?;
    let owner = &client.storage_owner;
    let victim = owner
        .hot_replicas
        .clock
        .lock()
        .entry_ids_for_key(&route.key);
    assert_eq!(victim.len(), 1);
    let token = owner
        .begin_eviction(&victim[0], &route, 0, None)?
        .expect("local replica should be evictable");
    assert!(
        owner
            .route_ops
            .delete_route(&route.key, Some(route.version))?
            .applied
    );

    // The route was actually deleted, but another path released the allocation
    // before this eviction could finish its local bookkeeping.
    owner.allocator.lock().release(
        &owner.runtime,
        &identity.segment_name,
        identity.offset_bytes,
        identity.length_bytes,
        identity.allocation_id,
    )?;
    assert!(owner.commit_eviction(&token)?.evicted);
    assert!(owner.pending_evictions.lock().is_empty());
    assert_eq!(client.debug_evict_all()?.evicted, 0);
    Ok(())
}

#[test]
fn clock_reuses_slots_after_mixed_replica_and_key_removal() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let mut route = test_route("multi", &runtime);
    let mut second = route.replicas[0].clone();
    second.segment_offset = 1024;
    route.replicas.push(second);
    clock.track_route(&route, &runtime);
    let id = clock.entries[0].as_ref().unwrap().id.clone();
    clock.remove_id(&id);
    clock.remove_id(&id);
    clock.remove_key(&route.key);
    clock.remove_key(&route.key);
    assert_eq!(clock.free_slots.len(), 2);
    clock.track_route(&test_route("new-a", &runtime), &runtime);
    clock.track_route(&test_route("new-b", &runtime), &runtime);
    assert_eq!(clock.entries.len(), 2);
    assert!(clock.free_slots.is_empty());
    assert_eq!(clock.by_id.len(), 2);
    assert_eq!(clock.by_key.len(), 2);
    assert!(clock.entries.iter().all(Option::is_some));
}

#[test]
fn clock_slot_reuse_preserves_live_indexes_during_churn() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let mut live = BTreeSet::new();
    let mut seed = 7u64;
    for _ in 0..4096 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let route = test_route(&format!("key-{}", (seed >> 32) % 64), &runtime);
        if seed & 1 == 0 {
            clock.sync_route(&route, &runtime);
            live.insert(route.key.clone());
        } else {
            clock.untrack_route(&route, &runtime);
            live.remove(&route.key);
        }
        let vacant = clock.free_slots.iter().copied().collect::<BTreeSet<_>>();
        assert_eq!(vacant.len(), clock.free_slots.len());
        assert_eq!(clock.by_key.keys().cloned().collect::<BTreeSet<_>>(), live);
        assert_eq!(clock.by_id.len(), live.len());
        for (index, entry) in clock.entries.iter().enumerate() {
            match entry {
                Some(entry) => {
                    assert!(!vacant.contains(&index));
                    assert_eq!(clock.by_id.get(&entry.id), Some(&index));
                    assert!(clock.by_key[&entry.id.route_key].contains(&index));
                }
                None => assert!(vacant.contains(&index)),
            }
        }
    }
    assert!(clock.entries.len() <= 64);
}

#[test]
fn clock_scan_continues_past_a_chunk_and_respects_segment_affinity() {
    let runtime = test_runtime();
    let tracker = HotReplicaTracker::default();
    let target = SegmentName("target".to_string());
    for i in 0..HotReplicaTracker::CLOCK_SCAN_CHUNK {
        tracker.track_route(&test_route(&format!("other-{i}"), &runtime), &runtime);
    }
    let mut route = test_route("last", &runtime);
    route.replicas[0].segment_name = target.clone();
    tracker.track_route(&route, &runtime);
    tracker.mark_hot_keys(std::slice::from_ref(&route.key));

    let pick = || tracker.pick_victim(Some(&target), ColdTierEvictionPriorityPolicy::Clock, 0);
    assert_eq!(pick().unwrap().route_key, route.key);
    assert_eq!(tracker.clock.lock().hand, 0);
    tracker.untrack_route(&route, &runtime);
    assert!(pick().is_none());
}

#[test]
fn clock_scan_rechecks_reused_slots_between_chunks() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let first = test_route("first", &runtime);
    let old = test_route("old", &runtime);
    clock.track_route(&first, &runtime);
    clock.track_route(&old, &runtime);
    clock.mark_hot_keys(std::slice::from_ref(&first.key));
    let mut scan = ClockScan::new(clock.entries.len());
    assert!(clock.scan_clock(None, 1, &mut scan).is_none());
    clock.untrack_route(&old, &runtime);
    let new = test_route("new", &runtime);
    clock.track_fresh_route(&new, &runtime);
    assert!(clock.scan_clock(None, 2, &mut scan).is_none());
    assert_eq!(
        clock.scan_clock(None, 1, &mut scan).unwrap().route_key,
        new.key
    );
}

#[test]
fn clock_scan_preserves_initial_ring_on_growth() {
    let runtime = test_runtime();
    let tracker = HotReplicaTracker::default();
    let target = test_route("target", &runtime);
    // The only matching entry requires the very last step of the third pass.
    tracker
        .clock
        .lock()
        .entries
        .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK, || None);
    tracker.track_route(&target, &runtime);
    tracker.mark_hot_keys(std::slice::from_ref(&target.key));
    let mut other = test_route("other", &runtime);
    other.replicas[0].segment_name = SegmentName::new("other");
    *tracker.before_handoff.lock() = Some(Box::new(move |clock| {
        clock.track_route(&other, &runtime);
    }));

    let victim = tracker.pick_victim(
        Some(&target.replicas[0].segment_name),
        ColdTierEvictionPriorityPolicy::Clock,
        0,
    );
    assert_eq!(victim.unwrap().route_key, target.key);
    assert_eq!(
        tracker.clock.lock().entries.len(),
        HotReplicaTracker::CLOCK_SCAN_CHUNK + 2
    );
}

#[test]
fn clock_scan_bounds_reheating_and_skips_retries_for_missing_segments() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Exactly one chunk per pass. Reheat after the first or second pass,
    // on every handoff, or search for a segment with no matching entry.
    for (reheat, missing, expected_passes) in
        [(1, false, 4), (2, false, 5), (0, false, 5), (0, true, 3)]
    {
        let runtime = test_runtime();
        let tracker = HotReplicaTracker::default();
        let target = test_route("target", &runtime);
        tracker.track_route(&target, &runtime);
        tracker.mark_hot_keys(std::slice::from_ref(&target.key));
        tracker
            .clock
            .lock()
            .entries
            .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK, || None);
        let count = Arc::new(AtomicUsize::new(0));
        let handoffs = count.clone();
        let key = target.key.clone();
        *tracker.before_handoff.lock() = Some(Box::new(move |clock| {
            let pass = handoffs.fetch_add(1, Ordering::Relaxed) + 1;
            assert!(pass < expected_passes);
            if reheat == 0 || pass == reheat {
                clock.mark_hot_keys(std::slice::from_ref(&key));
            }
        }));
        let segment = SegmentName::new("absent");
        let victim = tracker.pick_victim(
            missing.then_some(&segment),
            ColdTierEvictionPriorityPolicy::Clock,
            0,
        );
        assert_eq!(
            victim.map(|id| id.route_key),
            (reheat != 0).then_some(target.key)
        );
        assert_eq!(count.load(Ordering::Relaxed) + 1, expected_passes);
    }
}

#[test]
fn clock_reservation_rechecks_identity_and_prefers_cold_entries() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for replace in [false, true] {
        let tracker = HotReplicaTracker::default();
        let runtime = test_runtime();
        let hot = test_route("hot", &runtime);
        let cold = test_route("cold", &runtime);
        tracker.track_route(&hot, &runtime);
        tracker.track_route(&cold, &runtime);
        tracker.untrack_route(&cold, &runtime);
        tracker.mark_hot_keys(std::slice::from_ref(&hot.key));
        tracker
            .clock
            .lock()
            .entries
            .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK, || None);
        let pass = AtomicUsize::new(0);
        let cold_key = cold.key.clone();
        *tracker.before_handoff.lock() = Some(Box::new(move |clock| {
            if pass.fetch_add(1, Ordering::Relaxed) == 3 {
                if replace {
                    clock.untrack_route(&hot, &runtime);
                    let mut replacement = hot.clone();
                    replacement.replicas[0].allocation_id = Some(99);
                    clock.track_fresh_route(&replacement, &runtime);
                } else {
                    clock.track_route(&cold, &runtime);
                }
            } else {
                clock.mark_hot_keys(std::slice::from_ref(&hot.key));
            }
        }));
        let choice = tracker.select_victim(
            None,
            ColdTierEvictionPriorityPolicy::Clock,
            0,
            ReadCreditPolicy::AllowOneOverride,
        );
        if replace {
            assert!(choice.is_none());
        } else {
            assert!(matches!(choice, Some(ClockChoice::Cold(id)) if id.route_key == cold_key));
        }
    }
}

#[test]
fn clock_scan_stops_if_ring_shrinks() {
    check_invalidated_fallback(true);
}

#[test]
fn clock_reservation_skips_hit_after_last_visit() {
    check_invalidated_fallback(false);
}

fn check_invalidated_fallback(shrink: bool) {
    let tracker = HotReplicaTracker::default();
    let runtime = test_runtime();
    let hot = test_route("hot", &runtime);
    tracker.track_route(&hot, &runtime);
    tracker.mark_hot_keys(std::slice::from_ref(&hot.key));
    let mut clock = tracker.clock.lock();
    clock
        .entries
        .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK + 1, || None);
    drop(clock);
    *tracker.before_handoff.lock() = Some(Box::new(move |clock| {
        // One handoff after the first chunk, one at each wrap. The
        // fifth visit to slot zero precedes the last handoff.
        if shrink {
            clock.entries.truncate(1);
        } else {
            clock.mark_hot_keys(std::slice::from_ref(&hot.key));
        }
    }));
    assert!(tracker
        .select_victim(
            None,
            ColdTierEvictionPriorityPolicy::Clock,
            0,
            ReadCreditPolicy::AllowOneOverride,
        )
        .is_none());
}

#[test]
fn clock_scan_allows_updates_but_excludes_other_pickers() {
    let tracker = HotReplicaTracker::default();
    let runtime = test_runtime();
    let route = test_route("hot", &runtime);
    tracker.track_route(&route, &runtime);
    tracker.mark_hot_keys(std::slice::from_ref(&route.key));

    let handoff = Arc::new(parking_lot::Condvar::new());
    let notify = handoff.clone();
    *tracker.before_handoff.lock() = Some(Box::new(move |_| {
        notify.notify_one();
    }));

    std::thread::scope(|scope| {
        // Hold clock until wait_for queues us. Notifying while the picker
        // holds clock requeues us on that mutex before its first bump.
        let mut clock = tracker.clock.lock();
        clock
            .entries
            .resize_with(HotReplicaTracker::CLOCK_SCAN_CHUNK + 1, || None);
        let picker =
            scope.spawn(|| tracker.pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0));
        let wait = handoff.wait_for(&mut clock, std::time::Duration::from_secs(5));
        assert!(!wait.timed_out(), "picker did not reach the clock handoff");
        assert!(tracker.selection.try_lock().is_none());
        clock.mark_hot_keys(&[route.key]);
        drop(clock);
        assert!(picker.join().unwrap().is_some());
    });
}

#[test]
fn clock_reused_slots_reset_heat_without_resetting_scan_cursors() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let hot = test_route("hot", &runtime);
    let removed_hot = test_route("removed-hot", &runtime);
    let removed_fresh = test_route("removed-fresh", &runtime);
    clock.track_route(&hot, &runtime);
    clock.track_route(&removed_hot, &runtime);
    clock.track_fresh_route(&removed_fresh, &runtime);
    clock.mark_hot_keys(&[hot.key.clone(), removed_hot.key.clone()]);
    clock.hand = 2;
    clock.stale_reclaim_hand = 1;
    clock.remove_key(&removed_hot.key);
    clock.untrack_route(&removed_fresh, &runtime);

    let cold = test_route("new-cold", &runtime);
    let fresh = test_route("new-fresh", &runtime);
    clock.track_route(&cold, &runtime);
    clock.track_fresh_route(&fresh, &runtime);
    assert_eq!(clock.entries.len(), 3);
    assert_eq!((clock.hand, clock.stale_reclaim_hand), (2, 1));
    let cold_entry = clock.entries[clock.by_key[&cold.key][0]].as_ref().unwrap();
    assert!(!cold_entry.hot && !cold_entry.fresh_write);
    assert_eq!(cold_entry.hot_credit, 0);
    let hot_entry = clock.entries[clock.by_key[&hot.key][0]].as_ref().unwrap();
    assert_eq!(
        hot_entry.hot_credit,
        StorageClockState::READ_HOT_CLOCK_CREDIT
    );

    // Reuse may change the order of equally cold entries, but must not
    // transfer a removed entry's heat or bypass the fresh-write grace.
    let victim = clock.pick_victim_clock(None).unwrap();
    assert_eq!(victim.route_key, cold.key);
    clock.remove_id(&victim);
    let victim = clock.pick_victim_clock(None).unwrap();
    assert_eq!(victim.route_key, fresh.key);
    clock.remove_id(&victim);
    let victim = clock.pick_victim_clock(None).unwrap();
    assert_eq!(victim.route_key, hot.key);
    clock.remove_id(&victim);
    assert!(clock.pick_victim_clock(None).is_none());
    assert!(clock.reclaim_candidate_keys(None, 3).is_empty());
}

#[test]
fn clock_nof_resync_reuses_slots_and_removes_stale_targets() {
    let runtime = test_runtime();
    let mut route = test_route("nof-reuse", &runtime);
    route.replicas.clear();
    route.nof_backing = Some(mooncake_store_core::NofBackingRoute {
        owner: runtime.clone(),
        target_id: "primary".to_string(),
        object_locator: "primary-locator".to_string(),
        length: 1024,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: vec![mooncake_store_core::NofBackingReplica {
            owner: runtime.clone(),
            target_id: "secondary".to_string(),
            object_locator: "secondary-locator".to_string(),
        }],
    });
    let mut clock = StorageClockState::default();
    clock.sync_nof_route(&route, &runtime, true);
    for _ in 0..8 {
        clock.sync_nof_route(&route, &runtime, false);
        assert_eq!(clock.entries.len(), 2);
        assert_eq!(clock.by_id.len(), 2);
        assert!(clock.free_slots.is_empty());
    }
    route.nof_backing.as_mut().unwrap().replicas.clear();
    clock.sync_nof_route(&route, &runtime, false);
    assert_eq!(clock.free_slots.len(), 1);
    assert!(clock
        .pick_victim_clock(Some(&nof_backing_clock_segment("secondary")))
        .is_none());
    let victim = clock
        .pick_victim_clock(Some(&nof_backing_clock_segment("primary")))
        .unwrap();
    assert_eq!(victim.route_key, route.key);
    clock.remove_id(&victim);
    clock.remove_key(&route.key);
    assert_eq!(clock.free_slots.len(), 2);
    assert!(clock.by_id.is_empty() && clock.by_key.is_empty());
}

#[test]
fn clock_rebuild_discards_old_vacancies() {
    let runtime = test_runtime();
    let tracker = HotReplicaTracker::default();
    for key in ["old-a", "old-b", "old-c"] {
        tracker.track_route(&test_route(key, &runtime), &runtime);
    }
    tracker.remove_key(&ObjectKey::new("old-c"));
    assert_eq!(tracker.clock.lock().free_slots, vec![2]);

    tracker.rebuild(&[test_route("rebuilt", &runtime)], &runtime);
    assert!(tracker.clock.lock().free_slots.is_empty());
    tracker.track_route(&test_route("after-rebuild", &runtime), &runtime);
    let clock = tracker.clock.lock();
    assert_eq!(clock.entries.len(), 2);
    assert_eq!(clock.by_id.len(), 2);
    assert!(clock.entries.iter().all(Option::is_some));
}

#[test]
fn tracked_route_hits_do_not_accumulate_pending_hot_keys() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();

    for round in 0..100 {
        let key = format!("object-{round}");
        let route = test_route(&key, &runtime);
        clock.track_route(&route, &runtime);
        clock.mark_hot_keys(&[ObjectKey(key)]);
    }

    assert_eq!(
        clock.pending_hot_keys.len(),
        0,
        "hits for already tracked routes should be applied directly"
    );
}

#[test]
fn pending_route_hit_is_consumed_when_route_arrives() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let mut route = test_route("delayed-route", &runtime);
    let mut second_replica = route.replicas[0].clone();
    second_replica.segment_name = SegmentName("seg-1".to_string());
    route.replicas.push(second_replica);

    clock.mark_hot_keys(std::slice::from_ref(&route.key));
    assert_eq!(clock.pending_hot_keys.len(), 1);

    clock.track_route(&route, &runtime);

    assert!(clock.pending_hot_keys.is_empty());
    assert_eq!(
        clock
            .entries
            .iter()
            .filter_map(Option::as_ref)
            .filter(|entry| entry.hot)
            .count(),
        2,
        "the pending hit should mark every local replica hot"
    );
}

#[test]
fn removed_clock_slots_are_recorded_for_constant_time_reuse() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let first = test_route("first", &runtime);
    let second = test_route("second", &runtime);
    clock.track_route(&first, &runtime);
    clock.track_route(&second, &runtime);

    clock.remove_key(&first.key);

    assert_eq!(clock.free_slots, vec![0]);

    let third = test_route("third", &runtime);
    clock.track_route(&third, &runtime);

    assert!(clock.free_slots.is_empty());
    assert_eq!(clock.entries.len(), 2, "the vacant slot should be reused");
    let mut occupied_slots = clock.by_id.values().copied().collect::<Vec<_>>();
    occupied_slots.sort_unstable();
    assert_eq!(occupied_slots, vec![0, 1]);
}

#[test]
fn rebuild_without_clear_degrades_clock_to_all_hot() {
    let runtime = test_runtime();

    let mut clock = StorageClockState::default();
    let mut routes = Vec::new();
    for index in 0..8 {
        let route = test_route(&format!("k-{index}"), &runtime);
        clock.track_route(&route, &runtime);
        routes.push(route);
    }
    for index in 0..8 {
        clock
            .pending_hot_keys
            .insert(ObjectKey(format!("k-{index}")));
    }
    assert_eq!(clock.pending_hot_keys.len(), 8);

    // Simulate rebuild WITHOUT clearing pending_hot_keys (old behavior).
    let mut rebuilt = StorageClockState {
        pending_hot_keys: clock.pending_hot_keys.clone(),
        ..StorageClockState::default()
    };
    for route in &routes {
        rebuilt.track_route(route, &runtime);
    }

    let cold_before_rotation = rebuilt
        .entries
        .iter()
        .filter_map(Option::as_ref)
        .filter(|entry| !entry.hot)
        .count();
    assert_eq!(
        cold_before_rotation, 0,
        "without clear, every rebuilt entry starts hot — clock loses temporal discrimination"
    );
}

#[test]
fn rebuild_with_fresh_clock_restores_cold_entries() {
    let runtime = test_runtime();

    let mut clock = StorageClockState::default();
    let mut routes = Vec::new();
    for index in 0..8 {
        let route = test_route(&format!("k-{index}"), &runtime);
        clock.track_route(&route, &runtime);
        routes.push(route);
    }
    for index in 0..8 {
        clock.mark_hot_keys(&[ObjectKey(format!("k-{index}"))]);
    }

    // Simulate rebuild WITHOUT inheriting pending_hot_keys (fixed behavior).
    let mut rebuilt = StorageClockState::default();
    for route in &routes {
        rebuilt.track_route(route, &runtime);
    }

    let cold_count = rebuilt
        .entries
        .iter()
        .filter_map(Option::as_ref)
        .filter(|entry| !entry.hot)
        .count();
    assert_eq!(
        cold_count, 8,
        "fresh rebuild starts all entries cold — no stale hotness inherited"
    );

    // After rebuild, mark_hot_keys only protects genuinely active keys.
    rebuilt.mark_hot_keys(&[ObjectKey("k-0".to_string())]);

    let hot_count = rebuilt
        .entries
        .iter()
        .filter_map(Option::as_ref)
        .filter(|entry| entry.hot)
        .count();
    assert_eq!(
        hot_count, 1,
        "only k-0 is hot — clock distinguishes one genuinely active key"
    );

    // pick_victim should return a cold entry, never the hot k-0.
    let victim = rebuilt
        .pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0)
        .expect("should find a cold victim");
    assert_ne!(
        victim.route_key,
        ObjectKey("k-0".to_string()),
        "genuinely hot key k-0 must survive eviction"
    );
}

#[test]
fn rebuilt_storage_clocks_are_stable_per_runtime_and_desynchronized_across_runtimes() {
    let runtime_a = ClientRuntimeId::new("storage-owner-a", ClientEpoch(1));
    let runtime_a_same = ClientRuntimeId::new("storage-owner-a", ClientEpoch(1));
    let runtime_a_next_epoch = ClientRuntimeId::new("storage-owner-a", ClientEpoch(2));
    let runtime_b = ClientRuntimeId::new("storage-owner-b", ClientEpoch(1));
    let runtime_c = ClientRuntimeId::new("storage-owner-c", ClientEpoch(1));
    let first_batch = |runtime: &ClientRuntimeId| {
        let routes = (0..4096)
            .map(|index| test_route(&format!("shared-{index:04}"), runtime))
            .collect::<Vec<_>>();
        let tracker = HotReplicaTracker::default();
        tracker.rebuild(&routes, runtime);
        (0..BACKGROUND_EVICTION_BATCH_SIZE)
            .map(|_| {
                tracker
                    .pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0)
                    .expect("runtime should select a full eviction batch")
                    .route_key
            })
            .collect::<BTreeSet<_>>()
    };

    let victims_a = first_batch(&runtime_a);
    let victims_a_rebuilt = first_batch(&runtime_a_same);
    let victims_a_next_epoch = first_batch(&runtime_a_next_epoch);
    let victims_b = first_batch(&runtime_b);
    let victims_c = first_batch(&runtime_c);

    assert_eq!(victims_a.len(), BACKGROUND_EVICTION_BATCH_SIZE);
    assert_eq!(victims_a, victims_a_rebuilt);
    assert_ne!(victims_a, victims_a_next_epoch);
    assert_eq!(victims_b.len(), BACKGROUND_EVICTION_BATCH_SIZE);
    assert_eq!(victims_c.len(), BACKGROUND_EVICTION_BATCH_SIZE);
    assert!(
        victims_a.is_disjoint(&victims_b)
            && victims_a.is_disjoint(&victims_c)
            && victims_b.is_disjoint(&victims_c),
        "replica owners with the same ordered routes must start with disjoint eviction batches"
    );
}

#[test]
fn stale_reclaim_candidate_cursor_advances_with_scan_limit() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    for index in 0..3 {
        let route = test_route(&format!("k-{index}"), &runtime);
        clock.track_route(&route, &runtime);
    }

    assert_eq!(
        clock.reclaim_candidate_keys(None, 1),
        vec![ObjectKey("k-0".to_string())]
    );
    assert_eq!(
        clock.reclaim_candidate_keys(None, 1),
        vec![ObjectKey("k-1".to_string())]
    );
    assert_eq!(
        clock.reclaim_candidate_keys(None, 1),
        vec![ObjectKey("k-2".to_string())]
    );
    assert_eq!(
        clock.reclaim_candidate_keys(None, 1),
        vec![ObjectKey("k-0".to_string())],
        "bounded reclaim pre-pass should make cursor progress instead of rescanning one key"
    );
}

#[test]
fn sync_route_after_fresh_rebuild_does_not_resurrect_stale_hotness() {
    let runtime = test_runtime();

    let mut clock = StorageClockState::default();
    let mut routes = Vec::new();
    for index in 0..4 {
        let route = test_route(&format!("k-{index}"), &runtime);
        clock.track_route(&route, &runtime);
        routes.push(route);
    }
    clock.mark_hot_keys(&[
        ObjectKey("k-0".to_string()),
        ObjectKey("k-1".to_string()),
        ObjectKey("k-2".to_string()),
        ObjectKey("k-3".to_string()),
    ]);

    // Rebuild with fresh clock (no inherited pending_hot_keys).
    let mut rebuilt = StorageClockState::default();
    for route in &routes {
        rebuilt.track_route(route, &runtime);
    }

    // Simulate CAS failure: sync_route re-inserts k-2.
    rebuilt.sync_route(&routes[2], &runtime);

    let k2_entry = rebuilt
        .entries
        .iter()
        .filter_map(Option::as_ref)
        .find(|entry| entry.id.route_key == ObjectKey("k-2".to_string()))
        .expect("k-2 should be tracked after sync_route");
    assert!(
        !k2_entry.hot,
        "sync_route must not resurrect stale hotness for k-2 after fresh rebuild"
    );
}

#[test]
fn fresh_writes_get_one_clock_grace_but_read_hot_still_wins() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let hot_route = test_route("hot", &runtime);
    let fresh_route = test_route("fresh", &runtime);

    clock.track_fresh_route(&hot_route, &runtime);
    clock.track_fresh_route(&fresh_route, &runtime);
    clock.mark_hot_keys(std::slice::from_ref(&hot_route.key));

    let victim = clock
        .pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0)
        .expect("clock should pick a victim after grace expires");
    assert_eq!(
        victim.route_key, fresh_route.key,
        "read-hot routes should outlive write-fresh routes during the same CLOCK scan"
    );
}

#[test]
fn read_hot_route_gets_more_clock_credit_than_fresh_write() {
    let runtime = test_runtime();
    let mut clock = StorageClockState::default();
    let hot_route = test_route("hot", &runtime);
    let fresh_a = test_route("fresh-a", &runtime);
    let fresh_b = test_route("fresh-b", &runtime);

    clock.track_fresh_route(&hot_route, &runtime);
    clock.track_fresh_route(&fresh_a, &runtime);
    clock.track_fresh_route(&fresh_b, &runtime);
    clock.mark_hot_keys(std::slice::from_ref(&hot_route.key));

    let first = clock
        .pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0)
        .expect("clock should evict a fresh route before read-hot route");
    let second = clock
        .pick_victim(None, ColdTierEvictionPriorityPolicy::Clock, 0)
        .expect("clock should still evict fresh routes before read-hot route");

    assert_ne!(first.route_key, hot_route.key);
    assert_ne!(second.route_key, hot_route.key);
}

#[test]
fn managed_nof_clock_tracks_only_locally_owned_targets() {
    let runtime = test_runtime();
    let remote = ClientRuntimeId::new("remote-owner", ClientEpoch(1));
    let mut route = test_route("managed-nof", &runtime);
    route.replicas.clear();
    route.nof_backing = Some(mooncake_store_core::NofBackingRoute {
        owner: runtime.clone(),
        target_id: "nof-local".to_string(),
        object_locator: "local-locator".to_string(),
        length: 1024,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: vec![mooncake_store_core::NofBackingReplica {
            owner: remote,
            target_id: "nof-remote".to_string(),
            object_locator: "remote-locator".to_string(),
        }],
    });

    let mut clock = StorageClockState::default();
    let unrelated = ObjectKey("unrelated".to_string());
    clock.mark_tracked_hot_keys(std::slice::from_ref(&unrelated));
    assert!(clock.pending_hot_keys.is_empty());

    clock.sync_nof_route(&route, &runtime, false);
    clock.mark_tracked_hot_keys(&[route.key.clone(), unrelated.clone()]);
    assert!(!clock.pending_hot_keys.contains(&unrelated));
    assert!(clock
        .entries
        .iter()
        .filter_map(Option::as_ref)
        .any(|entry| entry.id.route_key == route.key && entry.hot));

    let mut pending_delete = route.clone();
    pending_delete.nof_backing.as_mut().unwrap().state =
        mooncake_store_core::ColdBackingState::PendingDelete;
    clock.sync_nof_route(&pending_delete, &runtime, false);
    assert!(
        !clock.by_key.contains_key(&route.key),
        "a non-materialized update must remove the old NoF clock entry"
    );

    clock.sync_nof_route(&route, &runtime, false);
    let mut without_nof = route.clone();
    without_nof.nof_backing = None;
    clock.sync_nof_route(&without_nof, &runtime, false);
    assert!(
        !clock.by_key.contains_key(&route.key),
        "removing NoF backing must remove the old NoF clock entry"
    );

    clock.sync_nof_route(&route, &runtime, false);

    let victim = clock
        .pick_victim(
            Some(&nof_backing_clock_segment("nof-local")),
            ColdTierEvictionPriorityPolicy::Clock,
            0,
        )
        .expect("locally owned NoF target should be tracked");
    assert_eq!(victim.route_key, route.key);
    assert!(clock
        .pick_victim(
            Some(&nof_backing_clock_segment("nof-remote")),
            ColdTierEvictionPriorityPolicy::Clock,
            0,
        )
        .is_none());
}

#[test]
fn nof_clock_consumes_read_before_tracking_for_all_local_targets() {
    let runtime = test_runtime();
    let remote = ClientRuntimeId::new("remote-owner", ClientEpoch(1));
    let mut route = test_route("managed-nof-read-before-track", &runtime);
    route.replicas.clear();
    route.nof_backing = Some(mooncake_store_core::NofBackingRoute {
        owner: runtime.clone(),
        target_id: "nof-local-primary".to_string(),
        object_locator: "local-primary-locator".to_string(),
        length: 1024,
        checksum: None,
        state: mooncake_store_core::ColdBackingState::Materialized,
        replicas: vec![
            mooncake_store_core::NofBackingReplica {
                owner: runtime.clone(),
                target_id: "nof-local-replica".to_string(),
                object_locator: "local-replica-locator".to_string(),
            },
            mooncake_store_core::NofBackingReplica {
                owner: remote,
                target_id: "nof-remote".to_string(),
                object_locator: "remote-locator".to_string(),
            },
        ],
    });

    let mut clock = StorageClockState::default();
    clock.mark_hot_keys(std::slice::from_ref(&route.key));
    assert!(clock.pending_hot_keys.contains(&route.key));

    clock.sync_nof_route(&route, &runtime, false);

    assert!(!clock.pending_hot_keys.contains(&route.key));
    let indices = clock
        .by_key
        .get(&route.key)
        .expect("local NoF targets should be tracked");
    assert_eq!(indices.len(), 2);
    for index in indices {
        let entry = clock
            .entries
            .get(*index)
            .and_then(Option::as_ref)
            .expect("tracked NoF target should have a clock entry");
        assert!(entry.hot);
        assert_eq!(entry.hot_credit, StorageClockState::READ_HOT_CLOCK_CREDIT);
        assert!(!entry.fresh_write);
    }

    clock.sync_nof_route(&route, &runtime, false);

    let indices = clock
        .by_key
        .get(&route.key)
        .expect("local NoF targets should remain tracked");
    for index in indices {
        let entry = clock
            .entries
            .get(*index)
            .and_then(Option::as_ref)
            .expect("tracked NoF target should have a clock entry");
        assert!(!entry.hot);
        assert_eq!(entry.hot_credit, 0);
        assert!(!entry.fresh_write);
    }
}
