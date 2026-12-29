use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mooncake_store_core::{ClientLifecycleState, Result, SegmentName, StoreError};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;
use mooncake_store_rs_transport::{SegmentInfo, TransferProgress, TransferRequest, TransferStatus};
use mooncake_store_test_utils::transport::TestTransport;
use parking_lot::{Condvar, Mutex};

use crate::transport::StoreTransport;
use crate::{
    BandwidthShaping, MooncakeCompatibilityFacade, PlacementPlanner, ReadQueryResultCache,
    RouteControlMode, StoreClient, StoreClientBuilder,
};

use super::{
    storage_config_with_bytes, storage_config_with_layout, test_future_expiry_ms,
    ReplicaWriteTarget,
};

const SCRATCH_BYTES: usize = 256;

#[derive(Clone, Copy, PartialEq)]
enum DelayPoint {
    Submit,
    Completion,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum FailurePoint {
    Allocate,
    Submit,
    Poll,
    Timeout,
    Free,
}

#[derive(Default)]
struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Gate {
    fn pause(&self) {
        let mut state = self.state.lock();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            let timeout = self.changed.wait_for(&mut state, Duration::from_secs(10));
            assert!(
                !timeout.timed_out() || state.1,
                "test did not release the delayed transfer"
            );
        }
    }

    fn wait_until_paused(&self) -> bool {
        let mut state = self.state.lock();
        while !state.0 {
            if self
                .changed
                .wait_for(&mut state, Duration::from_secs(10))
                .timed_out()
                && !state.0
            {
                return false;
            }
        }
        true
    }

    fn release(&self) {
        self.state.lock().1 = true;
        self.changed.notify_all();
    }
}

struct DelayedTransport {
    inner: TestTransport,
    point: DelayPoint,
    armed: AtomicBool,
    delay_calls: AtomicUsize,
    delay_calls_to_skip: AtomicUsize,
    gate: Arc<Gate>,
    failure: Mutex<Option<FailurePoint>>,
}

impl DelayedTransport {
    fn pause_once(&self, point: DelayPoint) {
        if self.point == point
            && self.delay_calls.fetch_add(1, Ordering::SeqCst)
                == self.delay_calls_to_skip.load(Ordering::SeqCst)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.gate.pause();
        }
    }
}

impl StoreTransport for DelayedTransport {
    fn segment_name(&self) -> Result<String> {
        self.inner.segment_name()
    }

    fn rpc_server_address(&self) -> Result<(String, u16)> {
        self.inner.rpc_server_address()
    }

    fn open_segment(&self, name: &str) -> Result<u64> {
        self.inner.open_segment(name)
    }

    fn close_segment(&self, handle: u64) -> Result<()> {
        self.inner.close_segment(handle)
    }

    fn get_segment_info(&self, handle: u64) -> Result<SegmentInfo> {
        self.inner.get_segment_info(handle)
    }

    fn allocate_memory(&self, size: usize, location: &str) -> Result<*mut c_void> {
        self.inner.allocate_memory(size, location)
    }

    fn free_memory(&self, addr: *mut c_void) -> Result<()> {
        self.inner.free_memory(addr)
    }

    fn max_registration_bytes(&self) -> Option<usize> {
        self.inner.max_registration_bytes()
    }

    fn register_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.register_memory(addr, size)
    }

    fn unregister_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.unregister_memory(addr, size)
    }

    fn allocate_batch(&self, size: usize) -> Result<u64> {
        if *self.failure.lock() == Some(FailurePoint::Allocate) {
            return Err(StoreError::Transport("injected allocation failure".into()));
        }
        self.inner.allocate_batch(size)
    }

    fn free_batch(&self, batch: u64) -> Result<()> {
        self.pause_once(DelayPoint::Free);
        self.inner.free_batch(batch)?;
        if *self.failure.lock() == Some(FailurePoint::Free) {
            return Err(StoreError::Transport("injected cleanup failure".into()));
        }
        Ok(())
    }

    fn submit(&self, batch: u64, requests: &[TransferRequest]) -> Result<()> {
        // Consume the source only after another PUT has had a chance to stage
        // its payload. The default TestTransport copies synchronously and
        // otherwise hides reuse of a released scratch reservation.
        self.pause_once(DelayPoint::Submit);
        if *self.failure.lock() == Some(FailurePoint::Submit) {
            return Err(StoreError::Transport("injected submit failure".into()));
        }
        self.inner.submit(batch, requests)
    }

    fn task_status(&self, batch: u64, task: usize) -> Result<TransferProgress> {
        self.inner.task_status(batch, task)
    }

    fn overall_status(&self, batch: u64) -> Result<TransferProgress> {
        self.pause_once(DelayPoint::Completion);
        match *self.failure.lock() {
            Some(FailurePoint::Poll) => {
                return Err(StoreError::Transport("injected poll failure".into()))
            }
            Some(FailurePoint::Timeout) => {
                return Ok(TransferProgress {
                    status: TransferStatus::Pending,
                    transferred_bytes: 0,
                })
            }
            _ => {}
        }
        self.inner.overall_status(batch)
    }
}

fn clients(point: DelayPoint) -> (StoreClient, StoreClient, Arc<DelayedTransport>) {
    clients_with_storage(point, RouteControlMode::EmbeddedWrh, 0)
}

fn clients_with_storage(
    point: DelayPoint,
    mode: RouteControlMode,
    bytes: usize,
) -> (StoreClient, StoreClient, Arc<DelayedTransport>) {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let base_transport = TestTransport::new("scratch-owner-segment");
    let gate = Arc::new(Gate::default());
    let transport = Arc::new(DelayedTransport {
        inner: base_transport.peer("scratch-writer-segment"),
        point,
        armed: AtomicBool::new(true),
        delay_calls: AtomicUsize::new(0),
        delay_calls_to_skip: AtomicUsize::new(0),
        gate: gate.clone(),
        failure: Mutex::new(None),
    });
    let owner = StoreClientBuilder::new(metadata.clone(), "scratch-owner")
        .state(ClientLifecycleState::Active)
        .route_control(mode)
        .label("storage", "true")
        .segment_name("scratch-owner-segment")
        .transport(Arc::new(base_transport))
        .local_memory(storage_config_with_bytes(4096))
        .build(test_future_expiry_ms())
        .unwrap();
    owner.register_local_memory().unwrap();
    let writer = StoreClientBuilder::new(metadata.clone(), "scratch-writer")
        .state(ClientLifecycleState::Active)
        .route_control(mode)
        .label("storage", if bytes == 0 { "false" } else { "true" })
        .segment_name("scratch-writer-segment")
        .transport(transport.clone())
        .transport_factory(transport.inner.factory())
        .local_memory(storage_config_with_layout(bytes, SCRATCH_BYTES, 1))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        )
        .bandwidth_shaping(BandwidthShaping::new().max_remote_batch_burst_items(1))
        .request_timeout(Duration::from_secs(15))
        .build(test_future_expiry_ms())
        .unwrap();
    writer.register_local_memory().unwrap();
    (owner, writer, transport)
}

fn check_ranges(reader: &StoreClient, cache: Option<&ReadQueryResultCache>, expected: [u8; 3]) {
    let mut out = [0u8; 3];
    let ptr = out.as_mut_ptr();
    reader.register_buffer(ptr.cast(), 3).unwrap();
    let zero: &[&[usize]] = &[&[0]];
    let one: &[&[usize]] = &[&[1]];
    // Each destination is one byte of the registered array.
    let results = unsafe {
        reader.get_into_ranges_with_query_cache(
            "default",
            &[ptr, ptr.add(1), ptr.add(2)],
            &[1; 3],
            &[&["A"], &["B"], &["A"]],
            &[zero; 3],
            &[zero; 3],
            &[one; 3],
            cache,
        )
    };
    reader.unregister_buffer(ptr.cast(), 3).unwrap();
    assert_eq!(out, expected);
    let b = if expected[1] == 0 { -1 } else { 1 };
    assert_eq!(results, [vec![vec![1]], vec![vec![b]], vec![vec![1]]]);
}

#[test]
fn ranged_read_batches_only_uncached_routes() {
    use RouteControlMode::{EmbeddedWrh, MetadataOnly};
    for mode in [EmbeddedWrh, MetadataOnly] {
        let (mut reader, _writer, _) = clients_with_storage(DelayPoint::Submit, mode, 0);
        reader.put("A", b"A").unwrap();
        let cache = reader
            .batch_query_read_cache_in_tenant("default", &["A", "B"])
            .unwrap();
        reader.put("B", b"B").unwrap();
        let calls = Arc::new(super::CountingRouteDirectory::new(
            reader.route_directory.clone(),
        ));
        reader.route_directory = calls.clone();
        check_ranges(&reader, Some(&cache), *b"A\0A");
        assert_eq!(calls.full_reads(), 0);
        check_ranges(&reader, None, *b"ABA");
        assert_eq!(calls.get_object_routes_calls(), 1);
        assert_eq!(calls.full_reads(), 1);
    }
}

#[test]
fn ranged_read_rejects_reused_allocations() {
    use RouteControlMode::{EmbeddedWrh, MetadataOnly};
    for mode in [EmbeddedWrh, MetadataOnly] {
        for (remote, rebuild) in [(true, false), (false, false), (false, true)] {
            let (owner, reader, delayed) = clients_with_storage(DelayPoint::Submit, mode, 4096);
            let store = if remote { &owner } else { &reader };
            let put = |client: &StoreClient, key: &str| {
                let target = client.runtime_id().storage_key();
                let policy = crate::ReplicationPolicy::new().preferred_storage_owner(target);
                let route = client
                    .put_with_policy(key, key.as_bytes(), &policy)
                    .unwrap();
                assert_eq!(&route.replicas[0].owner, client.runtime_id());
                route
            };
            put(&owner, "A");
            let b = &put(store, "B").replicas[0];
            std::thread::scope(|s| {
                s.spawn(|| check_ranges(&reader, None, *b"A\0A"));
                // Hold A in flight while C takes B's exact slot.
                assert!(delayed.gate.wait_until_paused());
                let used = store.allocator.lock().usage_bytes().0;
                store.remove("B", false).unwrap();
                store.flush_all_reclaims().unwrap();
                // The background worker may already have claimed B's deletion.
                let start = std::time::Instant::now();
                while store.allocator.lock().usage_bytes().0 == used {
                    assert!(
                        start.elapsed() < Duration::from_secs(2),
                        "B was not reclaimed"
                    );
                    store.storage_owner.process_pending_deletes(1).unwrap();
                    std::thread::sleep(Duration::from_millis(1));
                }
                if rebuild {
                    let extra = store.expand_local_memory(4096).unwrap().segment_name;
                    for name in [&b.segment_name, &extra] {
                        store.drain_segment(name).unwrap();
                        assert!(store.retire_segment(name).unwrap());
                    }
                    store.expand_local_memory(4096).unwrap();
                }
                let c = &put(store, "C").replicas[0];
                assert_eq!(b.owner, c.owner);
                assert_eq!(b.segment_name, c.segment_name);
                assert_eq!(b.segment_offset, c.segment_offset);
                assert_eq!(b.length, c.length);
                assert!(b.allocation_id.is_some());
                assert_eq!(b.allocation_id == c.allocation_id, rebuild);
                delayed.gate.release();
            });
        }
    }
}

#[test]
fn ranged_read_unpins_after_last_use_across_buffers() {
    let (owner, reader, delayed) =
        clients_with_storage(DelayPoint::Submit, RouteControlMode::EmbeddedWrh, 4096);
    let put = |client: &StoreClient, key: &str, value: &[u8]| {
        let policy = crate::ReplicationPolicy::new()
            .preferred_storage_owner(client.runtime_id().storage_key());
        let route = client.put_with_policy(key, value, &policy).unwrap();
        assert_eq!(&route.replicas[0].owner, client.runtime_id());
    };
    put(&owner, "B", b"B");
    put(&reader, "A", b"A");
    put(&reader, "C", b"C");
    std::thread::scope(|s| {
        let read = s.spawn(|| {
            let mut out = [0u8; 4];
            let ptr = out.as_mut_ptr();
            reader.register_buffer(ptr.cast(), 4).unwrap();
            let zero: &[&[usize]] = &[&[0]];
            let one: &[&[usize]] = &[&[1]];
            // SAFETY: Both destinations are disjoint parts of the registered array.
            let results = unsafe {
                reader.get_into_ranges_with_query_cache(
                    "default",
                    &[ptr, ptr.add(3)],
                    &[3, 1],
                    &[&["A", "C", "B"], &["A"]],
                    &[&[&[0], &[1], &[2]], zero],
                    &[&[&[0], &[0], &[0]], zero],
                    &[&[&[1], &[1], &[1]], one],
                    None,
                )
            };
            reader.unregister_buffer(ptr.cast(), 4).unwrap();
            assert_eq!(results, [vec![vec![1]; 3], vec![vec![1]]]);
            assert_eq!(out, *b"ACBA");
        });
        assert!(delayed.gate.wait_until_paused());
        // B is in flight. Only A is still needed by the second buffer.
        let pins = reader.allocator.lock().allocation_pins.len();
        reader.remove("A", false).unwrap();
        reader.flush_all_reclaims().unwrap();
        reader.storage_owner.process_pending_deletes(1).unwrap();
        put(&reader, "A", b"Z");
        delayed.gate.release();
        read.join().unwrap();
        assert_eq!(pins, 1);
    });
    assert!(reader.allocator.lock().allocation_pins.is_empty());
    assert_eq!(reader.get("A").unwrap(), b"Z");
}

fn overlapping_puts(point: DelayPoint, split_transfers: bool, delay_calls_to_skip: usize) {
    let (owner, writer, transport) = clients(point);
    let gate = &transport.gate;
    transport
        .delay_calls_to_skip
        .store(delay_calls_to_skip, Ordering::SeqCst);
    // Change the request split cap after registration so the scratch pool is
    // still a single region; the 64-byte payload spans four transfer requests.
    if split_transfers {
        transport.inner.set_max_registration_bytes(Some(16));
    }
    let first = [0x31; 64];
    let second = [0xa7; 64];
    let (paused, paused_batches, reserved, first_result, second_result) =
        std::thread::scope(|scope| {
            let first_write = scope.spawn(|| writer.put("first", &first));
            let paused = gate.wait_until_paused();
            let paused_batches = transport.inner.submitted_batch_sizes().len();
            let reserved = writer
                .state
                .lock()
                .memory_ref()
                .unwrap()
                .plan_scratch(&[SCRATCH_BYTES])
                .is_err();
            let second_result = writer.put("second", &second);
            gate.release();
            (
                paused,
                paused_batches,
                reserved,
                first_write.join().unwrap(),
                second_result,
            )
        });
    assert!(paused, "first PUT must reach the controlled delay");
    first_result.expect("first PUT should complete");
    second_result.expect("second PUT should complete while the first is delayed");
    // The synthetic split cap must not change the owner's view of the memory
    // registered before the test enabled request splitting.
    transport.inner.set_max_registration_bytes(None);
    assert_eq!(owner.get("first").unwrap(), first);
    assert_eq!(owner.get("second").unwrap(), second);
    assert!(
        reserved,
        "in-flight PUT must retain its scratch reservation"
    );
    writer
        .state
        .lock()
        .memory_ref()
        .unwrap()
        .plan_scratch(&[SCRATCH_BYTES])
        .expect("completed writes must release all scratch space");
    if split_transfers {
        assert_eq!(paused_batches, delay_calls_to_skip + 1);
        assert!(transport.inner.submitted_batch_sizes().len() >= 8);
    }
}

#[test]
fn concurrent_remote_put_keeps_scratch_until_submit_consumes_it() {
    overlapping_puts(DelayPoint::Submit, false, 0);
}

#[test]
fn concurrent_remote_put_keeps_scratch_until_completion() {
    overlapping_puts(DelayPoint::Completion, false, 0);
}

#[test]
fn chunked_remote_put_keeps_scratch_through_batch_cleanup() {
    overlapping_puts(DelayPoint::Free, true, 0);
}

#[test]
fn chunked_remote_put_keeps_scratch_through_final_batch_cleanup() {
    // Four 16-byte chunks: allow the first three to finish before pausing the
    // final cleanup and trying to reuse the scratch pool from another PUT.
    overlapping_puts(DelayPoint::Free, true, 3);
}

#[test]
fn remote_put_releases_scratch_on_error_return() {
    // This transport does not leave asynchronous I/O behind: even its timeout
    // mode has already copied the payload. This checks reservation cleanup,
    // not the native engines' deferred-cleanup/timeout safety contract.
    for (failure, expected) in [
        (FailurePoint::Allocate, "injected allocation failure"),
        (FailurePoint::Submit, "injected submit failure"),
        (FailurePoint::Poll, "injected poll failure"),
        (FailurePoint::Timeout, "stalled"),
        (FailurePoint::Free, "injected cleanup failure"),
    ] {
        let (owner, mut writer, transport) = clients(DelayPoint::Submit);
        transport.armed.store(false, Ordering::SeqCst);
        writer.transfer_stall_timeout = Duration::from_millis(5);
        let target = ReplicaWriteTarget {
            storage_runtime: owner.runtime_id().clone(),
            segment_name: SegmentName::new("scratch-owner-segment"),
            transport_endpoint: None,
            target_chunks: Vec::new(),
        };
        let reservation = owner
            .allocator
            .lock()
            .reserve_any(owner.runtime_id(), 64)
            .unwrap();
        *transport.failure.lock() = Some(failure);
        let error = writer
            .write_reserved_replicas(&[target], &[reservation], &[7; 64], None)
            .expect_err("the injected transfer failure should reach the caller");
        assert!(
            matches!(&error, StoreError::Transport(message) if message.contains(expected)),
            "expected {failure:?}, got {error:?}"
        );
        *transport.failure.lock() = None;
        writer
            .state
            .lock()
            .memory_ref()
            .unwrap()
            .plan_scratch(&[SCRATCH_BYTES])
            .expect("an error return must release its scratch reservation");
        assert!(transport.inner.state.lock().live_batches.is_empty());
    }
}

#[test]
fn registered_remote_put_does_not_reserve_scratch() {
    let (owner, writer, transport) = clients(DelayPoint::Submit);
    transport.armed.store(false, Ordering::SeqCst);
    let scratch = writer
        .state
        .lock()
        .memory_ref()
        .unwrap()
        .plan_scratch(&[SCRATCH_BYTES])
        .unwrap();
    let mut payload = [0x53; 64];
    writer
        .register_buffer(payload.as_mut_ptr().cast(), payload.len())
        .unwrap();
    let result = writer.put_from("registered", payload.as_ptr().cast(), payload.len());
    writer
        .unregister_buffer(payload.as_mut_ptr().cast(), payload.len())
        .unwrap();
    result.expect("registered sources should work with no available scratch space");
    assert_eq!(owner.get("registered").unwrap(), payload);
    drop(scratch);
}
