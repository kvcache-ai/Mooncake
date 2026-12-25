use std::time::SystemTime;

struct LiveKeys {
    client: StoreClient,
    keys: Vec<String>,
    delete_on_drop: bool,
}

impl Drop for LiveKeys {
    fn drop(&mut self) {
        if !self.delete_on_drop {
            return;
        }
        for key in &self.keys {
            let _ = self.client.remove(key, true);
        }
    }
}

fn live_expiry_ms() -> u64 {
    now_ms().saturating_add(30 * 60 * 1000)
}

fn live_stamp() -> u128 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("clock")
        .as_nanos()
}

fn live_client(
    metadata: Arc<InMemoryMetadataBackend>,
    name: &str,
    memory_bytes: usize,
) -> StoreClient {
    let client = StoreClientBuilder::new(metadata, name)
        .state(ClientLifecycleState::Active)
        .label("storage", "true")
        .transport(Arc::new(TestTransport::new(&format!("{name}-segment"))))
        .local_memory(storage_config_with_bytes(memory_bytes))
        .build(live_expiry_ms())
        .unwrap_or_else(|error| panic!("3FS store client {name} should build: {error}"));
    client
        .register_local_memory()
        .unwrap_or_else(|error| panic!("3FS store client {name} memory should register: {error}"));
    client
}

fn live_payload(index: u64, len: usize) -> Vec<u8> {
    let mut value = vec![(index as u8).wrapping_mul(17).wrapping_add(0x5a); len];
    let header = index.to_le_bytes();
    let copied = header.len().min(value.len());
    value[..copied].copy_from_slice(&header[..copied]);
    value
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be an integer")),
        _ => default,
    }
}

fn drain_live_offloads(client: &StoreClient) {
    let deadline = Instant::now() + Duration::from_secs(900);
    loop {
        let materialized = client
            .storage_owner
            .materialize_pending_offloads_bounded(256)
            .unwrap_or_else(|error| panic!("3FS offload should materialize: {error}"));
        let idle = client.storage_owner.pending_offloads.is_empty()
            && !client.storage_owner.pending_offloads.is_materializing();
        if idle && materialized == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "3FS offload did not finish, pending={}",
            client.storage_owner.pending_offloads.len()
        );
        sleep(Duration::from_millis(5));
    }
}

fn assert_provider_route(client: &StoreClient, key: &str) {
    let route = client
        .query_route(key)
        .unwrap_or_else(|error| panic!("route query for {key} should succeed: {error}"))
        .unwrap_or_else(|| panic!("route for {key} should exist after offload"));
    assert!(
        route.cold_backing.is_none(),
        "3FS provider route must not publish a Mooncake cold backing: {route:?}"
    );
}

fn read_exact(client: &StoreClient, key: &str, expected: &[u8]) -> Vec<u8> {
    let got = client
        .get(key)
        .unwrap_or_else(|error| panic!("cold read {key} should succeed: {error}"));
    assert_eq!(got, expected, "cold read payload mismatch for {key}");
    got
}

fn remove_until_missing(client: &StoreClient, key: &str) {
    client
        .remove(key, true)
        .unwrap_or_else(|error| panic!("remove {key} should succeed: {error}"));
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match client.get(key) {
            Err(StoreError::NotFound(_)) => return,
            Ok(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)),
            Ok(_) => panic!("key remained readable after remove: {key}"),
            Err(error) => panic!("get after remove {key} failed: {error}"),
        }
    }
}

fn mib_per_second(bytes: u64, elapsed: Duration) -> f64 {
    let seconds = elapsed.as_secs_f64().max(1e-9);
    bytes as f64 / seconds / (1024.0 * 1024.0)
}

struct NvmeReadSample {
    name: String,
    sectors: u64,
    read_ms: u64,
}

fn is_whole_nvme_namespace(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("nvme") else {
        return false;
    };
    let Some((controller, namespace)) = rest.split_once('n') else {
        return false;
    };
    !controller.is_empty()
        && controller.bytes().all(|byte| byte.is_ascii_digit())
        && !namespace.is_empty()
        && namespace.bytes().all(|byte| byte.is_ascii_digit())
}

fn nvme_read_samples() -> Vec<NvmeReadSample> {
    let text = std::fs::read_to_string("/proc/diskstats")
        .unwrap_or_else(|error| panic!("reading /proc/diskstats failed: {error}"));
    let mut samples = Vec::new();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let _major = fields.next();
        let _minor = fields.next();
        let Some(name) = fields.next() else {
            continue;
        };
        if !is_whole_nvme_namespace(name) {
            continue;
        }
        let columns = fields.collect::<Vec<_>>();
        assert!(
            columns.len() >= 4,
            "diskstats line for {name} is missing read counters"
        );
        let sectors = columns[2].parse::<u64>().unwrap_or_else(|_| {
            panic!("diskstats sectors for {name} are not an integer")
        });
        let read_ms = columns[3].parse::<u64>().unwrap_or_else(|_| {
            panic!("diskstats read time for {name} is not an integer")
        });
        samples.push(NvmeReadSample {
            name: name.to_string(),
            sectors,
            read_ms,
        });
    }
    assert!(
        !samples.is_empty(),
        "no whole-disk nvme namespace in /proc/diskstats"
    );
    samples
}

fn largest_nvme_read_delta(
    before: &[NvmeReadSample],
    after: &[NvmeReadSample],
) -> NvmeReadSample {
    let mut best = None;
    for end in after {
        let start = before.iter().find(|sample| sample.name == end.name);
        let delta = NvmeReadSample {
            name: end.name.clone(),
            sectors: end
                .sectors
                .saturating_sub(start.map(|sample| sample.sectors).unwrap_or(0)),
            read_ms: end
                .read_ms
                .saturating_sub(start.map(|sample| sample.read_ms).unwrap_or(0)),
        };
        let replace = best
            .as_ref()
            .is_none_or(|current: &NvmeReadSample| delta.sectors > current.sectors);
        if replace {
            best = Some(delta);
        }
    }
    best.expect("nvme read delta")
}

fn mib_per_busy_second(bytes: u64, busy_ms: u64) -> f64 {
    let seconds = (busy_ms as f64 / 1000.0).max(1e-9);
    bytes as f64 / seconds / (1024.0 * 1024.0)
}

fn drop_page_cache_for_cold_read() {
    let status = std::process::Command::new("sync")
        .status()
        .unwrap_or_else(|error| panic!("sync before cold read failed: {error}"));
    assert!(
        status.success(),
        "sync before cold read exited {status}"
    );
    std::fs::write("/proc/sys/vm/drop_caches", "3\n").unwrap_or_else(|error| {
        panic!(
            "dropping page cache failed: {error}; refusing a cold read that can hit cached pages"
        )
    });
}

fn assert_vnext_route_has_no_memory_replica(client: &StoreClient, key: &str) {
    let route = client
        .query_route(key)
        .unwrap_or_else(|error| panic!("route query for {key} should succeed: {error}"))
        .unwrap_or_else(|| panic!("route for {key} should exist before cold read"));
    assert!(
        route.replicas.is_empty(),
        "cold read route still has a memory replica: {route:?}"
    );
    assert!(
        route.cold_backing.is_none(),
        "3FS provider route must not publish a Mooncake cold backing: {route:?}"
    );
}

#[test]
#[ignore = "requires a reachable 3FS vnext table"]
fn hf3fs_store_client_a_roundtrip_reads_small_and_ec_objects() {
    let _cold_tier = enable_cold_tier_for_test();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let writer = live_client(metadata.clone(), "hf3fs-e2e-writer", 32 * 1024 * 1024);
    let reader = live_client(metadata, "hf3fs-e2e-reader", 32 * 1024 * 1024);
    let mut session = LiveKeys {
        client: writer,
        keys: Vec::new(),
        delete_on_drop: true,
    };
    let stamp = live_stamp();
    for (label, size) in [("small", 4096usize), ("ec", 65536usize)] {
        let key = format!("hf3fs-e2e-{label}-{stamp}");
        let payload = live_payload(size as u64, size);
        session
            .client
            .put(&key, &payload)
            .unwrap_or_else(|error| panic!("put {key} should succeed: {error}"));
        session.keys.push(key.clone());
        drain_live_offloads(&session.client);
        assert_provider_route(&session.client, &key);
        force_cold_only_route(&session.client, &key);
        read_exact(&reader, &key, &payload);
        let conflict = session
            .client
            .put(&key, &live_payload(size as u64 + 1, size))
            .expect_err("duplicate put must keep create-only semantics");
        assert!(matches!(conflict, StoreError::Conflict(_)));
        remove_until_missing(&session.client, &key);
        match reader.get(&key) {
            Err(StoreError::NotFound(_)) => {}
            other => panic!("reader still sees {key} after remove: {other:?}"),
        }
    }
    session.keys.clear();
    eprintln!("HF3FS_STORE_CLIENT_E2E ok small=4096 ec=65536");
}

#[test]
#[ignore = "requires a reachable 3FS vnext table"]
fn hf3fs_store_client_b_bench_single_key_offload_and_cold_read() {
    let _cold_tier = enable_cold_tier_for_test();
    let object_bytes = env_usize("MOONCAKE_HF3FS_BENCH_OBJECT_BYTES", 4 * 1024 * 1024);
    let mut total_bytes = env_usize("MOONCAKE_HF3FS_BENCH_TOTAL_BYTES", 1024 * 1024 * 1024);
    assert!(object_bytes > 0, "benchmark object size must be positive");
    if total_bytes < object_bytes {
        total_bytes = object_bytes;
    }
    let objects = total_bytes / object_bytes;
    let total_bytes = objects * object_bytes;
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let mut session = LiveKeys {
        client: live_client(
            metadata.clone(),
            "hf3fs-bench-writer",
            total_bytes.saturating_add(64 * 1024 * 1024),
        ),
        keys: Vec::with_capacity(objects),
        delete_on_drop: true,
    };
    let stamp = live_stamp();
    let started = Instant::now();
    for index in 0..objects {
        let key = format!("hf3fs-bench-{stamp}-{index}");
        let payload = live_payload(index as u64, object_bytes);
        session
            .client
            .put(&key, &payload)
            .unwrap_or_else(|error| panic!("benchmark put {index} should succeed: {error}"));
        session.keys.push(key);
    }
    let submitted = started.elapsed();
    let drain_started = Instant::now();
    drain_live_offloads(&session.client);
    let drained = drain_started.elapsed();
    let durable = started.elapsed();
    for key in &session.keys {
        assert_provider_route(&session.client, key);
        force_cold_only_route(&session.client, key);
        assert_vnext_route_has_no_memory_replica(&session.client, key);
    }
    let keys = session.keys.clone();
    // Keep the writer alive. Dropping it deletes the route. The route has no memory replica.
    let _writer = session;
    let mut session = LiveKeys {
        client: live_client(
            metadata,
            "hf3fs-bench-reader",
            object_bytes.saturating_mul(4).max(64 * 1024 * 1024),
        ),
        keys,
        delete_on_drop: true,
    };
    for key in &session.keys {
        assert_vnext_route_has_no_memory_replica(&session.client, key);
    }
    drop_page_cache_for_cold_read();
    let disk_before = nvme_read_samples();
    let read_started = Instant::now();
    for (index, key) in session.keys.iter().enumerate() {
        let expected = live_payload(index as u64, object_bytes);
        read_exact(&session.client, key, &expected);
    }
    let read = read_started.elapsed();
    let disk = largest_nvme_read_delta(&disk_before, &nvme_read_samples());
    let disk_bytes = disk.sectors.saturating_mul(512);
    assert!(
        disk_bytes.saturating_mul(10) >= (total_bytes as u64).saturating_mul(9),
        "device {} read {disk_bytes} bytes, below 90% of logical {total_bytes}; cold read did not come from vnext on disk",
        disk.name
    );
    let remove_started = Instant::now();
    for key in &session.keys {
        remove_until_missing(&session.client, key);
    }
    let removed = remove_started.elapsed();
    session.keys.clear();
    let line = format!(
        "HF3FS_STORE_CLIENT_BENCH api=single-key objects={objects} object_bytes={object_bytes} total_bytes={total_bytes} submit_s={:.3} drain_s={:.3} durable_s={:.3} durable_mib_s={:.2} cold_read_s={:.3} cold_read_mib_s={:.2} disk={} disk_sector_bytes=512 disk_read_bytes={disk_bytes} disk_busy_ms={} disk_busy_mib_s={:.2} remove_s={:.3} remove_mib_s={:.2}",
        submitted.as_secs_f64(),
        drained.as_secs_f64(),
        durable.as_secs_f64(),
        mib_per_second(total_bytes as u64, durable),
        read.as_secs_f64(),
        mib_per_second(total_bytes as u64, read),
        disk.name,
        disk.read_ms,
        mib_per_busy_second(disk_bytes, disk.read_ms),
        removed.as_secs_f64(),
        mib_per_second(total_bytes as u64, removed),
    );
    eprintln!("{line}");
    if let Ok(path) = std::env::var("MOONCAKE_HF3FS_BENCH_LOG") {
        if !path.trim().is_empty() {
            std::fs::write(&path, format!("{line}\n")).unwrap_or_else(|error| {
                panic!("failed to write benchmark log {path}: {error}")
            });
        }
    }
}
