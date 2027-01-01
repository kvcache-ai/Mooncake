use std::collections::BTreeMap;
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex};

use mooncake_store_core::{ClientLifecycleState, Result, StoreError};
use mooncake_store_rs_metadata::InMemoryMetadataBackend;
use mooncake_store_rs_transport::{SegmentInfo, TransferProgress, TransferRequest, TransferStatus};
use mooncake_store_test_utils::transport::TestTransport;
use parking_lot::Mutex;

use crate::transport::StoreTransport;
use crate::{
    BandwidthShaping, MooncakeCompatibilityFacade, PlacementPlanner, StoreClient,
    StoreClientBuilder,
};

use super::{storage_config_with_bytes, test_future_expiry_ms};

struct AllocatePauseGate {
    state: StdMutex<(bool, bool)>,
    cvar: Condvar,
}

impl AllocatePauseGate {
    fn new() -> Self {
        Self {
            state: StdMutex::new((false, false)),
            cvar: Condvar::new(),
        }
    }

    fn pause_and_wait(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.0 = true;
        self.cvar.notify_all();
        while !guard.1 {
            guard = self.cvar.wait(guard).unwrap();
        }
    }

    fn wait_until_paused(&self) {
        let mut guard = self.state.lock().unwrap();
        while !guard.0 {
            guard = self.cvar.wait(guard).unwrap();
        }
    }

    fn release(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.1 = true;
        self.cvar.notify_all();
    }
}

struct CountingTransport {
    inner: TestTransport,
    allocate_calls: AtomicUsize,
    submit_calls: AtomicUsize,
    submitted_requests: AtomicUsize,
    fail_if_remote_offset_in: Mutex<Option<(u64, u64)>>,
    fail_open_segment_name: Mutex<Option<String>>,
    opened_segments: Mutex<Vec<String>>,
    skip_next_submit_copy: AtomicBool,
    fail_next_overall_status: AtomicBool,
    fail_free_batch: AtomicBool,
    validate_registered_source: AtomicBool,
    registered_ranges: Mutex<BTreeMap<usize, usize>>,
    pause_next_allocate: Mutex<Option<Arc<AllocatePauseGate>>>,
}

impl CountingTransport {
    fn from_inner(inner: TestTransport) -> Self {
        Self {
            inner,
            allocate_calls: AtomicUsize::new(0),
            submit_calls: AtomicUsize::new(0),
            submitted_requests: AtomicUsize::new(0),
            fail_if_remote_offset_in: Mutex::new(None),
            fail_open_segment_name: Mutex::new(None),
            opened_segments: Mutex::new(Vec::new()),
            skip_next_submit_copy: AtomicBool::new(false),
            fail_next_overall_status: AtomicBool::new(false),
            fail_free_batch: AtomicBool::new(false),
            validate_registered_source: AtomicBool::new(false),
            registered_ranges: Mutex::new(BTreeMap::new()),
            pause_next_allocate: Mutex::new(None),
        }
    }

    fn new(name: &str) -> Self {
        Self::from_inner(TestTransport::new(name))
    }

    fn reset_counts(&self) {
        self.allocate_calls.store(0, Ordering::SeqCst);
        self.submit_calls.store(0, Ordering::SeqCst);
        self.submitted_requests.store(0, Ordering::SeqCst);
        self.opened_segments.lock().clear();
    }
}

impl StoreTransport for CountingTransport {
    fn segment_name(&self) -> Result<String> {
        self.inner.segment_name()
    }

    fn rpc_server_address(&self) -> Result<(String, u16)> {
        self.inner.rpc_server_address()
    }

    fn open_segment(&self, name: &str) -> Result<u64> {
        self.opened_segments.lock().push(name.to_string());
        if self
            .fail_open_segment_name
            .lock()
            .as_deref()
            .is_some_and(|blocked| blocked == name)
        {
            return Err(StoreError::Transport(format!(
                "injected open_segment failure for {name}"
            )));
        }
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
        self.inner.register_memory(addr, size)?;
        self.registered_ranges.lock().insert(addr as usize, size);
        Ok(())
    }

    fn unregister_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.unregister_memory(addr, size)?;
        self.registered_ranges.lock().remove(&(addr as usize));
        Ok(())
    }

    fn allocate_batch(&self, size: usize) -> Result<u64> {
        self.allocate_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.pause_next_allocate.lock().take();
        if let Some(gate) = gate {
            gate.pause_and_wait();
        }
        self.inner.allocate_batch(size)
    }

    fn free_batch(&self, batch: u64) -> Result<()> {
        let result = self.inner.free_batch(batch);
        if self.fail_free_batch.load(Ordering::SeqCst) {
            return Err(StoreError::Transport(
                "injected free_batch failure".to_string(),
            ));
        }
        result
    }

    fn submit(&self, batch: u64, requests: &[TransferRequest]) -> Result<()> {
        self.submit_calls.fetch_add(1, Ordering::SeqCst);
        self.submitted_requests
            .fetch_add(requests.len(), Ordering::SeqCst);
        if self.validate_registered_source.load(Ordering::SeqCst) {
            let ranges = self.registered_ranges.lock();
            for req in requests {
                let start = req.source as usize;
                let end = start.saturating_add(req.length as usize);
                let covered = ranges
                    .iter()
                    .any(|(&base, &len)| start >= base && end <= base.saturating_add(len));
                if !covered {
                    return Err(StoreError::Transport(format!(
                        "destination buffer {:p} (len={}) is not registered",
                        req.source, req.length
                    )));
                }
            }
        }
        if let Some((fail_start, fail_end)) = *self.fail_if_remote_offset_in.lock() {
            if requests
                .iter()
                .any(|req| req.target_offset >= fail_start && req.target_offset < fail_end)
            {
                return Err(StoreError::Transport(
                    "injected remote range read failure".to_string(),
                ));
            }
        }
        if self.skip_next_submit_copy.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        self.inner.submit(batch, requests)
    }

    fn task_status(&self, batch: u64, task: usize) -> Result<TransferProgress> {
        self.inner.task_status(batch, task)
    }

    fn overall_status(&self, batch: u64) -> Result<TransferProgress> {
        if self.fail_next_overall_status.swap(false, Ordering::SeqCst) {
            return Ok(TransferProgress {
                status: TransferStatus::Failed,
                transferred_bytes: 0,
            });
        }
        self.inner.overall_status(batch)
    }
}

fn build_remote_pair(
    shaping: Option<BandwidthShaping>,
) -> (StoreClient, StoreClient, Arc<CountingTransport>) {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let owner_transport = TestTransport::new("range-batch-owner-seg");
    let reader_transport = Arc::new(CountingTransport::from_inner(
        owner_transport.peer("range-batch-reader-seg"),
    ));
    let owner = StoreClientBuilder::new(metadata.clone(), "range-batch-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .segment_name("range-batch-owner-seg")
        .transport(Arc::new(owner_transport))
        .local_memory(storage_config_with_bytes(64 * 1024))
        .build(test_future_expiry_ms())
        .expect("owner should build");
    owner.register_local_memory().expect("owner register");
    let mut reader_builder = StoreClientBuilder::new(metadata.clone(), "range-batch-reader")
        .state(ClientLifecycleState::Active)
        .label("storage", "false")
        .segment_name("range-batch-reader-seg")
        .transport(reader_transport.clone())
        .local_memory(storage_config_with_bytes(16 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("storage", "true"),
            1,
        );
    if let Some(shaping) = shaping {
        reader_builder = reader_builder.bandwidth_shaping(shaping);
    }
    let reader = reader_builder
        .build(test_future_expiry_ms())
        .expect("reader should build");
    reader.register_local_memory().expect("reader register");
    (owner, reader, reader_transport)
}

#[test]
fn get_into_ranges_batches_remote_fragments_into_single_transfer_batch() {
    let (owner, reader, transport) = build_remote_pair(None);
    let keys = (0..8).map(|i| format!("kv/remote-{i}")).collect::<Vec<_>>();
    let payloads = (0..8)
        .map(|i| {
            (0..64)
                .map(|b| (i as u8).wrapping_mul(29).wrapping_add(b as u8))
                .collect::<Vec<u8>>()
        })
        .collect::<Vec<_>>();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        owner.put(key, payload).expect("owner put should succeed");
    }

    // Two registered buffers, each reading 4 keys x 4 sub-ranges (16 bytes each) = 32 fragments.
    let mut buf0 = vec![0u8; 4 * 64];
    let mut buf1 = vec![0u8; 4 * 64];
    reader
        .register_buffer(buf0.as_mut_ptr().cast(), buf0.len())
        .expect("buf0 register");
    reader
        .register_buffer(buf1.as_mut_ptr().cast(), buf1.len())
        .expect("buf1 register");

    let keys0 = keys[0..4].iter().map(String::as_str).collect::<Vec<_>>();
    let keys1 = keys[4..8].iter().map(String::as_str).collect::<Vec<_>>();
    let dst_offsets_owned: Vec<[usize; 4]> = (0..4)
        .map(|j| [j * 64, j * 64 + 16, j * 64 + 32, j * 64 + 48])
        .collect();
    let dst_offsets_slices: Vec<&[usize]> =
        dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_offsets_one = [0usize, 16, 32, 48];
    let sizes_one = [16usize; 4];
    let src_offsets = vec![src_offsets_one.as_slice(); 4];
    let sizes = vec![sizes_one.as_slice(); 4];

    transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[buf0.as_mut_ptr(), buf1.as_mut_ptr()],
            &[buf0.len(), buf1.len()],
            &[keys0.as_slice(), keys1.as_slice()],
            &[dst_offsets_slices.as_slice(), dst_offsets_slices.as_slice()],
            &[src_offsets.as_slice(), src_offsets.as_slice()],
            &[sizes.as_slice(), sizes.as_slice()],
        )
    };
    reader
        .unregister_buffer(buf0.as_mut_ptr().cast(), buf0.len())
        .expect("buf0 unregister");
    reader
        .unregister_buffer(buf1.as_mut_ptr().cast(), buf1.len())
        .expect("buf1 unregister");

    assert_eq!(result, vec![vec![vec![16i64; 4]; 4]; 2]);
    for j in 0..4 {
        assert_eq!(&buf0[j * 64..(j + 1) * 64], payloads[j].as_slice());
        assert_eq!(&buf1[j * 64..(j + 1) * 64], payloads[4 + j].as_slice());
    }
    assert_eq!(
        transport.allocate_calls.load(Ordering::SeqCst),
        1,
        "all 32 remote fragments should share a single batch allocation"
    );
    assert_eq!(
        transport.submit_calls.load(Ordering::SeqCst),
        1,
        "all 32 remote fragments should submit in a single transfer batch"
    );
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 32);
}

#[test]
fn get_into_ranges_falls_back_per_fragment_on_partial_remote_batch_failure() {
    let (owner, reader, transport) = build_remote_pair(None);
    let keys = ["kv/p0", "kv/p1", "kv/p2", "kv/p3"];
    let payloads = (0..4)
        .map(|i| vec![0x30u8 + i as u8; 64])
        .collect::<Vec<_>>();
    let mut routes = Vec::new();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        routes.push(owner.put(key, payload).expect("owner put should succeed"));
    }

    // Fail any batch touching key 2's remote segment address range.
    let bad_replica = &routes[2].replicas[0];
    let bad_open_name = owner.local_transport_open_segment_name(&bad_replica.segment_name);
    let (_, bad_info) = owner
        .state
        .lock()
        .open_segment_with_info(transport.as_ref(), &bad_open_name)
        .expect("open owner segment");
    let bad_chunks = owner
        .replica_target_chunks(bad_replica)
        .expect("owner target chunks");
    let bad_start = StoreClient::replica_storage_target_offset(&bad_info, &bad_chunks, bad_replica)
        .expect("bad target offset");
    *transport.fail_if_remote_offset_in.lock() = Some((bad_start, bad_start + bad_replica.length));

    let mut dst = vec![0u8; 4 * 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    let dst_offsets_owned: Vec<[usize; 1]> = (0..4).map(|i| [i * 64]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_zero = [0usize];
    let size_one = [64usize];
    let src_offsets = vec![src_zero.as_slice(); 4];
    let sizes = vec![size_one.as_slice(); 4];

    transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(result, vec![vec![vec![64], vec![64], vec![-1], vec![64]]]);
    assert_eq!(&dst[0..64], payloads[0].as_slice());
    assert_eq!(&dst[64..128], payloads[1].as_slice());
    assert_eq!(&dst[128..192], &[0u8; 64]);
    assert_eq!(&dst[192..256], payloads[3].as_slice());
    // 1 initial batched attempt + 4 per-fragment fallback attempts.
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 5);
}

#[test]
fn get_into_ranges_handles_mixed_local_remote_and_unregistered_buffers() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let reader_base = TestTransport::new("range-mixed-reader-seg");
    let remote_transport = reader_base.peer("range-mixed-remote-seg");
    let reader_transport = Arc::new(CountingTransport::from_inner(reader_base));
    let reader = StoreClientBuilder::new(metadata.clone(), "range-mixed-reader")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .segment_name("range-mixed-reader-seg")
        .transport(reader_transport.clone())
        .local_memory(storage_config_with_bytes(32 * 1024))
        .build(test_future_expiry_ms())
        .expect("reader should build");
    reader.register_local_memory().expect("reader register");

    let local_payload = vec![0x41u8; 64];
    let local_route = reader
        .put("kv/local", &local_payload)
        .expect("local put should succeed");
    assert_eq!(local_route.replicas[0].owner, *reader.runtime_id());

    let remote_owner = StoreClientBuilder::new(metadata.clone(), "range-mixed-remote-owner")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("role", "remote")
        .segment_name("range-mixed-remote-seg")
        .transport(Arc::new(remote_transport))
        .local_memory(storage_config_with_bytes(32 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("role", "remote"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("remote owner should build");
    remote_owner
        .register_local_memory()
        .expect("remote owner register");
    let transport = reader_transport;

    let remote_payload_a = vec![0x52u8; 64];
    let remote_payload_b = vec![0x63u8; 64];
    let remote_route_a = remote_owner
        .put("kv/remote-a", &remote_payload_a)
        .expect("remote-a put should succeed");
    let remote_route_b = remote_owner
        .put("kv/remote-b", &remote_payload_b)
        .expect("remote-b put should succeed");
    assert_eq!(remote_route_a.replicas[0].owner, *remote_owner.runtime_id());
    assert_eq!(remote_route_b.replicas[0].owner, *remote_owner.runtime_id());

    let mut reg_buf = vec![0u8; 192];
    let mut unreg_buf = vec![0u8; 128];
    reader
        .register_buffer(reg_buf.as_mut_ptr().cast(), reg_buf.len())
        .expect("reg_buf register");

    // reg_buf reads: local (32B), remote-a (32B + 0B + overflow), remote-b (64B).
    // unreg_buf reads: local (32B -> ok), remote-a (32B -> -1 because buffer is unregistered).
    let keys_reg = ["kv/local", "kv/remote-a", "kv/remote-b"];
    let keys_unreg = ["kv/local", "kv/remote-a"];
    let dst_reg_0 = [0usize];
    let dst_reg_1 = [32usize, 64, 64];
    let dst_reg_2 = [96usize];
    let src_reg_0 = [16usize];
    let src_reg_1 = [0usize, 0, 48];
    let src_reg_2 = [0usize];
    let sz_reg_0 = [32usize];
    let sz_reg_1 = [32usize, 0, 32];
    let sz_reg_2 = [64usize];

    let dst_unreg_0 = [0usize];
    let dst_unreg_1 = [32usize];
    let src_unreg_0 = [0usize];
    let src_unreg_1 = [0usize];
    let sz_unreg_0 = [32usize];
    let sz_unreg_1 = [32usize];

    transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[reg_buf.as_mut_ptr(), unreg_buf.as_mut_ptr()],
            &[reg_buf.len(), unreg_buf.len()],
            &[&keys_reg, &keys_unreg],
            &[
                &[
                    dst_reg_0.as_slice(),
                    dst_reg_1.as_slice(),
                    dst_reg_2.as_slice(),
                ],
                &[dst_unreg_0.as_slice(), dst_unreg_1.as_slice()],
            ],
            &[
                &[
                    src_reg_0.as_slice(),
                    src_reg_1.as_slice(),
                    src_reg_2.as_slice(),
                ],
                &[src_unreg_0.as_slice(), src_unreg_1.as_slice()],
            ],
            &[
                &[
                    sz_reg_0.as_slice(),
                    sz_reg_1.as_slice(),
                    sz_reg_2.as_slice(),
                ],
                &[sz_unreg_0.as_slice(), sz_unreg_1.as_slice()],
            ],
        )
    };
    reader
        .unregister_buffer(reg_buf.as_mut_ptr().cast(), reg_buf.len())
        .expect("reg_buf unregister");

    assert_eq!(
        result,
        vec![
            vec![vec![32], vec![32, 0, -1], vec![64]],
            vec![vec![32], vec![-1]],
        ]
    );
    assert_eq!(&reg_buf[0..32], &local_payload[16..48]);
    assert_eq!(&reg_buf[32..64], &remote_payload_a[0..32]);
    assert_eq!(&reg_buf[96..160], remote_payload_b.as_slice());
    assert_eq!(&unreg_buf[0..32], &local_payload[0..32]);
    assert_eq!(&unreg_buf[32..64], &[0u8; 32]);
    // Only the 2 valid registered remote fragments submit, in 1 batch.
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 2);
}

#[test]
fn get_into_ranges_respects_bandwidth_shaping_remote_chunk_limit() {
    let (owner, reader, transport) = build_remote_pair(Some(
        BandwidthShaping::new().max_remote_batch_burst_items(4),
    ));
    let keys = (0..10)
        .map(|i| format!("kv/shaped-{i}"))
        .collect::<Vec<_>>();
    for (i, key) in keys.iter().enumerate() {
        owner
            .put(key, &vec![0x70u8 + i as u8; 32])
            .expect("owner put should succeed");
    }

    let mut dst = vec![0u8; 10 * 32];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    let key_refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
    let dst_offsets_owned: Vec<[usize; 1]> = (0..10).map(|i| [i * 32]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_zero = [0usize];
    let size_one = [32usize];
    let src_offsets = vec![src_zero.as_slice(); 10];
    let sizes = vec![size_one.as_slice(); 10];

    transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[key_refs.as_slice()],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(result, vec![vec![vec![32i64]; 10]]);
    for i in 0..10 {
        assert_eq!(
            &dst[i * 32..(i + 1) * 32],
            vec![0x70u8 + i as u8; 32].as_slice()
        );
    }
    // 10 fragments split by burst limit 4 -> 3 batches (4 + 4 + 2).
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 3);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 10);
}

#[test]
fn get_into_ranges_local_multi_fragment_copies_exact_slices_across_buffers() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(CountingTransport::new("range-local-seg"));
    let client = StoreClientBuilder::new(metadata, "range-local-client")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(transport.clone())
        .local_memory(storage_config_with_bytes(64 * 1024))
        .build(test_future_expiry_ms())
        .expect("client should build");

    let keys = (0..8).map(|i| format!("kv/local-{i}")).collect::<Vec<_>>();
    let payloads = (0..8)
        .map(|i| {
            (0..128)
                .map(|b| (i as u8).wrapping_mul(31).wrapping_add(b as u8))
                .collect::<Vec<u8>>()
        })
        .collect::<Vec<_>>();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        client.put(key, payload).expect("local put should succeed");
    }

    let key_refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
    let dst_offsets_owned: Vec<[usize; 4]> = (0..8)
        .map(|j| [j * 64, j * 64 + 16, j * 64 + 32, j * 64 + 48])
        .collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_one = [8usize, 40, 72, 104];
    let size_one = [16usize; 4];
    let src_offsets = vec![src_one.as_slice(); 8];
    let sizes = vec![size_one.as_slice(); 8];

    // Run twice to exercise both cold segment cache-miss path and warm single-lock path.
    for _ in 0..2 {
        let mut dst = vec![0u8; 8 * 64];
        transport.reset_counts();
        let result = unsafe {
            client.get_into_ranges(
                "default",
                &[dst.as_mut_ptr()],
                &[dst.len()],
                &[key_refs.as_slice()],
                &[dst_offsets.as_slice()],
                &[src_offsets.as_slice()],
                &[sizes.as_slice()],
            )
        };
        assert_eq!(result, vec![vec![vec![16i64; 4]; 8]]);
        for j in 0..8 {
            for (k, &src_off) in src_one.iter().enumerate() {
                let dst_off = j * 64 + k * 16;
                assert_eq!(
                    &dst[dst_off..dst_off + 16],
                    &payloads[j][src_off..src_off + 16]
                );
            }
        }
        assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn get_into_ranges_does_not_reread_chunk_when_free_batch_fails_after_wait() {
    let (owner, reader, transport) = build_remote_pair(None);
    let keys = ["kv/free-0", "kv/free-1", "kv/free-2", "kv/free-3"];
    let payloads = (0..4)
        .map(|i| vec![0x20u8 + i as u8; 64])
        .collect::<Vec<_>>();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        owner.put(key, payload).expect("owner put should succeed");
    }

    let mut dst = vec![0u8; 4 * 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    let dst_offsets_owned: Vec<[usize; 1]> = (0..4).map(|i| [i * 64]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_zero = [0usize];
    let size_one = [64usize];
    let src_offsets = vec![src_zero.as_slice(); 4];
    let sizes = vec![size_one.as_slice(); 4];

    transport.reset_counts();
    transport.fail_free_batch.store(true, Ordering::SeqCst);
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    transport.fail_free_batch.store(false, Ordering::SeqCst);
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(result, vec![vec![vec![64]; 4]]);
    for i in 0..4 {
        assert_eq!(&dst[i * 64..(i + 1) * 64], payloads[i].as_slice());
    }
    // Completed wait must not trigger per-fragment fallback re-reads when free_batch fails.
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 4);
}

#[test]
fn get_into_ranges_falls_back_per_fragment_on_wait_phase_failure() {
    let (owner, reader, transport) = build_remote_pair(None);
    let keys = ["kv/wait-0", "kv/wait-1", "kv/wait-2", "kv/wait-3"];
    let payloads = (0..4)
        .map(|i| vec![0x40u8 + i as u8; 64])
        .collect::<Vec<_>>();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        owner.put(key, payload).expect("owner put should succeed");
    }

    let mut dst = vec![0u8; 4 * 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    let dst_offsets_owned: Vec<[usize; 1]> = (0..4).map(|i| [i * 64]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_zero = [0usize];
    let size_one = [64usize];
    let src_offsets = vec![src_zero.as_slice(); 4];
    let sizes = vec![size_one.as_slice(); 4];

    transport.reset_counts();
    transport
        .skip_next_submit_copy
        .store(true, Ordering::SeqCst);
    transport
        .fail_next_overall_status
        .store(true, Ordering::SeqCst);
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(result, vec![vec![vec![64]; 4]]);
    for i in 0..4 {
        assert_eq!(&dst[i * 64..(i + 1) * 64], payloads[i].as_slice());
    }
    // 1 initial batch whose wait fails + 4 per-fragment fallback submits.
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 5);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 8);
}

#[test]
fn get_into_ranges_splits_fragment_exceeding_max_registration_bytes() {
    let (owner, reader, transport) = build_remote_pair(None);
    let keys = ["kv/split-0", "kv/split-1"];
    let payloads = (0..2)
        .map(|i| {
            (0..64)
                .map(|b| (i as u8).wrapping_mul(67).wrapping_add(b as u8))
                .collect::<Vec<u8>>()
        })
        .collect::<Vec<_>>();
    for (key, payload) in keys.iter().zip(payloads.iter()) {
        owner.put(key, payload).expect("owner put should succeed");
    }

    let mut dst = vec![0u8; 2 * 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    // Limit each transfer request to 16 bytes after buffer registration so each
    // 64-byte fragment splits into 4 TransferRequests inside one batch.
    transport.inner.set_max_registration_bytes(Some(16));

    let dst_offsets_owned: Vec<[usize; 1]> = (0..2).map(|i| [i * 64]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_zero = [0usize];
    let size_one = [64usize];
    let src_offsets = vec![src_zero.as_slice(); 2];
    let sizes = vec![size_one.as_slice(); 2];

    transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    transport.inner.set_max_registration_bytes(None);
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(result, vec![vec![vec![64], vec![64]]]);
    assert_eq!(&dst[0..64], payloads[0].as_slice());
    assert_eq!(&dst[64..128], payloads[1].as_slice());
    assert_eq!(transport.allocate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 8);
}

#[test]
fn get_into_ranges_isolates_remote_segment_open_failure() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let ok_transport = TestTransport::new("range-open-ok-seg");
    let bad_transport = ok_transport.peer("range-open-bad-seg");
    let reader_transport = Arc::new(CountingTransport::from_inner(
        ok_transport.peer("range-open-reader-seg"),
    ));

    let owner_ok = StoreClientBuilder::new(metadata.clone(), "range-open-owner-ok")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("role", "ok")
        .segment_name("range-open-ok-seg")
        .transport(Arc::new(ok_transport))
        .local_memory(storage_config_with_bytes(32 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("role", "ok"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("owner_ok should build");
    owner_ok.register_local_memory().expect("owner_ok register");

    let owner_bad = StoreClientBuilder::new(metadata.clone(), "range-open-owner-bad")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("role", "bad")
        .segment_name("range-open-bad-seg")
        .transport(Arc::new(bad_transport))
        .local_memory(storage_config_with_bytes(32 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata.clone()).require_label("role", "bad"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("owner_bad should build");
    owner_bad
        .register_local_memory()
        .expect("owner_bad register");

    let reader = StoreClientBuilder::new(metadata, "range-open-reader")
        .state(ClientLifecycleState::Active)
        .label("storage", "false")
        .segment_name("range-open-reader-seg")
        .transport(reader_transport.clone())
        .local_memory(storage_config_with_bytes(16 * 1024))
        .build(test_future_expiry_ms())
        .expect("reader should build");
    reader.register_local_memory().expect("reader register");

    let ok_payload_0 = vec![0x51u8; 64];
    let ok_payload_1 = vec![0x52u8; 64];
    let bad_payload_0 = vec![0x61u8; 64];
    let bad_payload_1 = vec![0x62u8; 64];
    let ok_route_0 = owner_ok.put("kv/ok-0", &ok_payload_0).expect("put ok-0");
    let ok_route_1 = owner_ok.put("kv/ok-1", &ok_payload_1).expect("put ok-1");
    let bad_route_0 = owner_bad
        .put("kv/bad-0", &bad_payload_0)
        .expect("put bad-0");
    let bad_route_1 = owner_bad
        .put("kv/bad-1", &bad_payload_1)
        .expect("put bad-1");
    assert_eq!(ok_route_0.replicas[0].owner, *owner_ok.runtime_id());
    assert_eq!(ok_route_1.replicas[0].owner, *owner_ok.runtime_id());
    assert_eq!(bad_route_0.replicas[0].owner, *owner_bad.runtime_id());
    assert_eq!(bad_route_1.replicas[0].owner, *owner_bad.runtime_id());

    let bad_open_name = reader
        .replica_transport_open_segment_name(&bad_route_0.replicas[0])
        .expect("bad open segment name");
    *reader_transport.fail_open_segment_name.lock() = Some(bad_open_name.clone());

    let keys = ["kv/ok-0", "kv/bad-0", "kv/ok-1", "kv/bad-1"];
    let mut dst = vec![0u8; 4 * 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");
    let dst_offsets_owned: Vec<[usize; 2]> = (0..4).map(|i| [i * 64, i * 64 + 32]).collect();
    let dst_offsets: Vec<&[usize]> = dst_offsets_owned.iter().map(|a| a.as_slice()).collect();
    let src_two = [0usize, 32];
    let size_two = [32usize, 32];
    let src_offsets = vec![src_two.as_slice(); 4];
    let sizes = vec![size_two.as_slice(); 4];

    reader_transport.reset_counts();
    let result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };

    assert_eq!(
        result,
        vec![vec![vec![32, 32], vec![-1, -1], vec![32, 32], vec![-1, -1],]]
    );
    assert_eq!(&dst[0..64], ok_payload_0.as_slice());
    assert_eq!(&dst[64..128], &[0u8; 64]);
    assert_eq!(&dst[128..192], ok_payload_1.as_slice());
    assert_eq!(&dst[192..256], &[0u8; 64]);
    assert_eq!(reader_transport.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        reader_transport.submitted_requests.load(Ordering::SeqCst),
        4
    );
    let bad_open_attempts = reader_transport
        .opened_segments
        .lock()
        .iter()
        .filter(|name| name.as_str() == bad_open_name)
        .count();
    assert_eq!(
        bad_open_attempts, 1,
        "failed segment open should be cached for the current call across all 4 fragments"
    );

    // Clearing the injected failure must allow the next call to open and read normally.
    *reader_transport.fail_open_segment_name.lock() = None;
    reader_transport.reset_counts();
    let retry_result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[dst_offsets.as_slice()],
            &[src_offsets.as_slice()],
            &[sizes.as_slice()],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(retry_result, vec![vec![vec![32, 32]; 4]]);
    assert_eq!(&dst[64..128], bad_payload_0.as_slice());
    assert_eq!(&dst[192..256], bad_payload_1.as_slice());
    assert_eq!(reader_transport.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        reader_transport.submitted_requests.load(Ordering::SeqCst),
        8
    );
}

#[test]
fn get_into_ranges_handles_concurrent_unregister_buffer() {
    let (owner, reader, transport) = build_remote_pair(None);
    let payload_unreg = vec![0x81u8; 64];
    let payload_keep = vec![0x92u8; 64];
    owner
        .put("kv/conc-unreg", &payload_unreg)
        .expect("put conc-unreg");
    owner
        .put("kv/conc-keep", &payload_keep)
        .expect("put conc-keep");

    let mut buf_unreg = vec![0u8; 64];
    let mut buf_keep = vec![0u8; 64];
    reader
        .register_buffer(buf_unreg.as_mut_ptr().cast(), buf_unreg.len())
        .expect("buf_unreg register");
    reader
        .register_buffer(buf_keep.as_mut_ptr().cast(), buf_keep.len())
        .expect("buf_keep register");

    transport
        .validate_registered_source
        .store(true, Ordering::SeqCst);
    let gate = Arc::new(AllocatePauseGate::new());
    *transport.pause_next_allocate.lock() = Some(gate.clone());
    transport.reset_counts();

    let keys_unreg = ["kv/conc-unreg"];
    let keys_keep = ["kv/conc-keep"];
    let zero_off = [0usize];
    let size_one = [64usize];
    let dst_one = [zero_off.as_slice()];
    let src_one = [zero_off.as_slice()];
    let sizes_one = [size_one.as_slice()];
    let unreg_addr = buf_unreg.as_mut_ptr() as usize;
    let unreg_len = buf_unreg.len();

    let result = std::thread::scope(|scope| {
        let unreg_gate = gate.clone();
        let reader_ref = &reader;
        let handle = scope.spawn(move || {
            unreg_gate.wait_until_paused();
            reader_ref
                .unregister_buffer(unreg_addr as *mut c_void, unreg_len)
                .expect("concurrent unregister_buffer should succeed");
            unreg_gate.release();
        });

        let read_result = unsafe {
            reader.get_into_ranges(
                "default",
                &[buf_unreg.as_mut_ptr(), buf_keep.as_mut_ptr()],
                &[buf_unreg.len(), buf_keep.len()],
                &[&keys_unreg, &keys_keep],
                &[&dst_one, &dst_one],
                &[&src_one, &src_one],
                &[&sizes_one, &sizes_one],
            )
        };
        handle.join().expect("unregister thread should not panic");
        read_result
    });

    reader
        .unregister_buffer(buf_keep.as_mut_ptr().cast(), buf_keep.len())
        .expect("buf_keep unregister");

    assert_eq!(result, vec![vec![vec![-1]], vec![vec![64]]]);
    assert_eq!(buf_unreg, vec![0u8; 64]);
    assert_eq!(buf_keep, payload_keep);
    // Initial batch fails transport registration check (2 requests), then per-fragment fallback
    // rejects buf_unreg via buffer_is_registered and submits only buf_keep (1 request).
    assert_eq!(transport.submit_calls.load(Ordering::SeqCst), 2);
    assert_eq!(transport.submitted_requests.load(Ordering::SeqCst), 3);
}

#[test]
fn get_into_ranges_preserves_write_order_for_overlapping_remote_then_local() {
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let reader_base = TestTransport::new("range-overlap-reader-seg");
    let remote_transport = reader_base.peer("range-overlap-remote-seg");
    let reader_transport = Arc::new(CountingTransport::from_inner(reader_base));
    let reader = StoreClientBuilder::new(metadata.clone(), "range-overlap-reader")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .segment_name("range-overlap-reader-seg")
        .transport(reader_transport.clone())
        .local_memory(storage_config_with_bytes(32 * 1024))
        .build(test_future_expiry_ms())
        .expect("reader should build");
    reader.register_local_memory().expect("reader register");

    let local_payload = vec![0xAAu8; 64];
    let local_route = reader
        .put("kv/overlap-local", &local_payload)
        .expect("local put should succeed");
    assert_eq!(local_route.replicas[0].owner, *reader.runtime_id());

    let remote_owner = StoreClientBuilder::new(metadata.clone(), "range-overlap-remote")
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .label("role", "remote")
        .segment_name("range-overlap-remote-seg")
        .transport(Arc::new(remote_transport))
        .local_memory(storage_config_with_bytes(32 * 1024))
        .routed_writes(
            PlacementPlanner::new(metadata).require_label("role", "remote"),
            1,
        )
        .build(test_future_expiry_ms())
        .expect("remote owner should build");
    remote_owner
        .register_local_memory()
        .expect("remote owner register");

    let remote_payload = vec![0xBBu8; 64];
    let remote_route = remote_owner
        .put("kv/overlap-remote", &remote_payload)
        .expect("remote put should succeed");
    assert_eq!(remote_route.replicas[0].owner, *remote_owner.runtime_id());

    let mut dst = vec![0u8; 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");

    let keys = ["kv/overlap-remote", "kv/overlap-local"];
    let zero_off = [0usize];
    let size_32 = [32usize];

    // Exact 32-byte overlap: remote requested first, local requested last -> local wins.
    let exact_result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[&[zero_off.as_slice(), zero_off.as_slice()]],
            &[&[zero_off.as_slice(), zero_off.as_slice()]],
            &[&[size_32.as_slice(), size_32.as_slice()]],
        )
    };
    assert_eq!(exact_result, vec![vec![vec![32], vec![32]]]);
    assert_eq!(&dst[0..32], &[0xAAu8; 32]);

    // Partial overlap: remote writes [0..32), local writes [16..48) -> [0..16) remote, [16..48) local.
    dst.fill(0);
    let off_16 = [16usize];
    let partial_result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys],
            &[&[zero_off.as_slice(), off_16.as_slice()]],
            &[&[zero_off.as_slice(), zero_off.as_slice()]],
            &[&[size_32.as_slice(), size_32.as_slice()]],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(partial_result, vec![vec![vec![32], vec![32]]]);
    assert_eq!(&dst[0..16], &[0xBBu8; 16]);
    assert_eq!(&dst[16..48], &[0xAAu8; 32]);
}

#[test]
fn get_into_ranges_handles_aliased_remote_overlap_and_out_of_order_non_overlap() {
    let (owner, reader, transport) = build_remote_pair(None);
    let payload_a = vec![0x11u8; 64];
    let payload_b = vec![0x22u8; 64];
    owner.put("kv/ord-a", &payload_a).expect("put ord-a");
    owner.put("kv/ord-b", &payload_b).expect("put ord-b");

    let mut dst = vec![0u8; 64];
    reader
        .register_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst register");

    let keys_a = ["kv/ord-a"];
    let keys_b = ["kv/ord-b"];
    let zero_off = [0usize];
    let off_32 = [32usize];
    let size_32 = [32usize];

    // Cross-buffer pointer alias: buf0=[0..32) and buf1=[16..48) overlap -> sequential fallback.
    transport.reset_counts();
    let aliased_result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr(), dst.as_mut_ptr().add(16)],
            &[64, 48],
            &[&keys_a, &keys_b],
            &[&[zero_off.as_slice()], &[zero_off.as_slice()]],
            &[&[zero_off.as_slice()], &[zero_off.as_slice()]],
            &[&[size_32.as_slice()], &[size_32.as_slice()]],
        )
    };
    assert_eq!(aliased_result, vec![vec![vec![32]], vec![vec![32]]]);
    assert_eq!(&dst[0..16], &[0x11u8; 16]);
    assert_eq!(&dst[16..48], &[0x22u8; 32]);
    assert_eq!(
        transport.submit_calls.load(Ordering::SeqCst),
        2,
        "overlapping remote fragments should execute sequentially to preserve write order"
    );

    // Out-of-order but non-overlapping offsets ([32..64) then [0..32)) should still batch.
    dst.fill(0);
    transport.reset_counts();
    let keys_both = ["kv/ord-a", "kv/ord-b"];
    let batched_result = unsafe {
        reader.get_into_ranges(
            "default",
            &[dst.as_mut_ptr()],
            &[dst.len()],
            &[&keys_both],
            &[&[off_32.as_slice(), zero_off.as_slice()]],
            &[&[zero_off.as_slice(), zero_off.as_slice()]],
            &[&[size_32.as_slice(), size_32.as_slice()]],
        )
    };
    reader
        .unregister_buffer(dst.as_mut_ptr().cast(), dst.len())
        .expect("dst unregister");

    assert_eq!(batched_result, vec![vec![vec![32], vec![32]]]);
    assert_eq!(&dst[0..32], &[0x22u8; 32]);
    assert_eq!(&dst[32..64], &[0x11u8; 32]);
    assert_eq!(
        transport.submit_calls.load(Ordering::SeqCst),
        1,
        "non-overlapping out-of-order ranges should keep using the batched remote path"
    );
}
