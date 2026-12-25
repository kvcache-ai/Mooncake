//! Real-process regression for reader-local hot failure with an unchanged active lease.
use std::ffi::c_void;
use std::fs::{self, File};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mooncake_store_client::{
    http_transport_label, ColdTierKind, ColdTierRateLimitConfig, ColdTierTargetConfig,
    HttpStoreTransportFactory, HttpTransportServerHandle, LocalMemoryConfig,
    MooncakeCompatibilityFacade, ObjectRef, RouteControlMode, StoreClient, StoreClientBuilder,
    StoreTransport, StoreTransportFactory,
};
use mooncake_store_core::{
    ClientLease, ClientLifecycleState, ClientRuntimeId, ColdBackingState, MetadataBackend,
    ObjectRoute, ReplicaTier, Result, SegmentAnnouncement, SegmentLifecycleState, SegmentName,
    SegmentTargetChunk,
};
use mooncake_store_lifecycle::shared_suspect_runtime_cache;
use mooncake_store_rs_metadata::{RedisMetadataBackend, RedisMetadataConfig};
use mooncake_store_rs_transport::{
    SegmentInfo, TransferBatchHints, TransferProgress, TransferRequest,
};
use mooncake_store_test_utils::transport::{FaultConfig, FaultyTransport};
use mooncake_store_transport_core::MemoryRegistration;
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(15);
const KEY: &str = "mixed-reader-failure";
const DONOR: &str = "hot-donor";
const BYTES: usize = 4096;
const CAPACITY: usize = 1024 * 1024;

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Ready {
    pid: u32,
    lease: ClientLease,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn wait_for(description: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !ready() {
        assert!(Instant::now() < deadline, "timed out: {description}");
        sleep(Duration::from_millis(10));
    }
}

fn write_json(path: &Path, value: &impl Serialize) {
    let pending = path.with_extension("pending");
    fs::write(&pending, serde_json::to_vec(value).unwrap()).unwrap();
    fs::rename(pending, path).unwrap();
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> T {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn metadata(url: &str, tenant: &str) -> Arc<RedisMetadataBackend> {
    Arc::new(RedisMetadataBackend::new(RedisMetadataConfig::new(url).tenant(tenant)).unwrap())
}

// Publish only the real staging allocation adopted by the production cold tier.
struct StagingHttpTransport {
    inner: Arc<dyn StoreTransport>,
    server: Arc<HttpTransportServerHandle>,
    metadata: Arc<RedisMetadataBackend>,
    runtime: Arc<OnceLock<ClientRuntimeId>>,
}

impl StoreTransport for StagingHttpTransport {
    fn adopt_local_memory(&self, addr: *mut c_void, size: usize, location: &str) -> Result<()> {
        self.inner.adopt_local_memory(addr, size, location)?;
        if location == "staging_pool" {
            let owner = self
                .runtime
                .get()
                .expect("staging must initialize after client build");
            self.server
                .publish_segment("__staging_cold_restore__", addr, size);
            // This transport-only announcement describes the actual adopted allocation.
            // It is deliberately never mounted in the placement allocator.
            self.metadata.publish_segment(&SegmentAnnouncement {
                owner: owner.clone(),
                segment_name: SegmentName::new("__staging_cold_restore__"),
                transport_endpoint: None,
                transport_segment_descriptor: None,
                capacity_bytes: size as u64,
                used_bytes: 0,
                target_chunks: vec![SegmentTargetChunk {
                    logical_offset: 0,
                    target_offset: addr as usize as u64,
                    length_bytes: size as u64,
                }],
                state: SegmentLifecycleState::Active,
                alignment_bytes: 1,
                tags: vec!["staging_pool".to_string()],
            })?;
        }
        Ok(())
    }

    fn max_registration_bytes(&self) -> Option<usize> {
        self.inner.max_registration_bytes()
    }

    fn supports_parallel_startup_registration(&self) -> bool {
        self.inner.supports_parallel_startup_registration()
    }

    fn segment_name(&self) -> Result<String> {
        self.inner.segment_name()
    }

    fn rpc_server_address(&self) -> Result<(String, u16)> {
        self.inner.rpc_server_address()
    }

    fn open_segment(&self, segment_name: &str) -> Result<u64> {
        self.inner.open_segment(segment_name)
    }

    fn close_segment(&self, handle: u64) -> Result<()> {
        self.inner.close_segment(handle)
    }

    fn get_segment_info(&self, handle: u64) -> Result<SegmentInfo> {
        self.inner.get_segment_info(handle)
    }

    fn republish_local_metadata(&self) -> Result<()> {
        self.inner.republish_local_metadata()
    }

    fn local_segment_descriptor(&self) -> Result<Option<String>> {
        self.inner.local_segment_descriptor()
    }

    fn cache_remote_segment_descriptor(
        &self,
        segment_name: &str,
        descriptor_json: &str,
    ) -> Result<()> {
        self.inner
            .cache_remote_segment_descriptor(segment_name, descriptor_json)
    }

    fn allocate_memory(&self, size: usize, location: &str) -> Result<*mut c_void> {
        self.inner.allocate_memory(size, location)
    }

    fn free_memory(&self, addr: *mut c_void) -> Result<()> {
        self.inner.free_memory(addr)
    }

    fn register_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.register_memory(addr, size)
    }

    fn unregister_memory(&self, addr: *mut c_void, size: usize) -> Result<()> {
        self.inner.unregister_memory(addr, size)
    }

    fn register_memory_batch(&self, entries: &[MemoryRegistration]) -> Result<()> {
        self.inner.register_memory_batch(entries)
    }

    fn register_startup_memory_batch(&self, entries: &[MemoryRegistration]) -> Result<()> {
        self.inner.register_startup_memory_batch(entries)
    }

    fn unregister_memory_batch(&self, entries: &[MemoryRegistration]) -> Result<()> {
        self.inner.unregister_memory_batch(entries)
    }

    fn allocate_batch(&self, batch_size: usize) -> Result<u64> {
        self.inner.allocate_batch(batch_size)
    }

    fn free_batch(&self, batch_id: u64) -> Result<()> {
        self.inner.free_batch(batch_id)
    }

    fn submit(&self, batch_id: u64, requests: &[TransferRequest]) -> Result<()> {
        self.inner.submit(batch_id, requests)
    }

    fn submit_with_hints(
        &self,
        batch_id: u64,
        requests: &[TransferRequest],
        hints: &TransferBatchHints,
    ) -> Result<()> {
        self.inner.submit_with_hints(batch_id, requests, hints)
    }

    fn task_status(&self, batch_id: u64, task_id: usize) -> Result<TransferProgress> {
        self.inner.task_status(batch_id, task_id)
    }

    fn overall_status(&self, batch_id: u64) -> Result<TransferProgress> {
        self.inner.overall_status(batch_id)
    }
}

fn make_client(
    metadata: Arc<RedisMetadataBackend>,
    tenant: &str,
    role: &str,
    cold_root: Option<&Path>,
) -> (
    StoreClient,
    Arc<HttpTransportServerHandle>,
    Option<Arc<FaultConfig>>,
) {
    let server = Arc::new(HttpTransportServerHandle::start("127.0.0.1:0").unwrap());
    let segment = format!("{role}-segment");
    let factory = Arc::new(HttpStoreTransportFactory::new(
        metadata.clone(),
        server.address(),
    ));
    let runtime = Arc::new(OnceLock::new());
    let inner: Arc<dyn StoreTransport> = Arc::new(StagingHttpTransport {
        inner: factory.create(&segment).unwrap(),
        server: server.clone(),
        metadata: metadata.clone(),
        runtime: runtime.clone(),
    });
    let (transport, faults): (Arc<dyn StoreTransport>, _) = if role == "reader" {
        let (faulty, faults) = FaultyTransport::new(inner);
        (Arc::new(faulty), Some(faults))
    } else {
        (inner, None)
    };
    let mut builder = StoreClientBuilder::new(metadata, role)
        .tenant(tenant)
        .state(ClientLifecycleState::Active)
        .route_control(RouteControlMode::MetadataOnly)
        .segment_name(segment.clone())
        .label("storage", if role == "reader" { "false" } else { "true" })
        .label(http_transport_label(), server.address())
        .live_client_sync_interval(Duration::from_millis(10))
        .transfer_timeout(Duration::from_secs(2))
        .request_timeout(Duration::from_secs(5))
        .transport(transport)
        .transport_factory(factory)
        .local_memory(
            LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(CAPACITY)
                .scratch_bytes(CAPACITY)
                .eviction_poll_interval(Duration::ZERO),
        );
    if let Some(root) = cold_root {
        builder = builder
            .cold_tier_target(ColdTierTargetConfig::directory(
                "ssd",
                ColdTierKind::Ssd,
                root,
            ))
            .cold_tier_rate_limits(ColdTierRateLimitConfig {
                staging_pool_bytes: CAPACITY,
                offload_poll_interval_ms: 10,
                ..ColdTierRateLimitConfig::default()
            });
    }
    // No heartbeat is started: every role retains exactly this lease throughout the test.
    let client = builder.build(now_ms() + 3_600_000).unwrap();
    runtime.set(client.runtime_id().clone()).unwrap();
    client.register_local_memory().unwrap();
    server.publish_segment(&segment, client.local_memory_base_addr().unwrap(), CAPACITY);
    (client, server, faults)
}

fn start_owner(root: &Path, role: &str, url: &str, tenant: &str) -> Process {
    let log = File::create(root.join(format!("{role}.log"))).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ssd_reader_promotion_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("SSD_PROMOTION_ROLE", role)
        .env("SSD_PROMOTION_ROOT", root)
        .env("SSD_PROMOTION_REDIS", url)
        .env("SSD_PROMOTION_TENANT", tenant)
        .env("MC_STORE_RS_ENABLE_COLD_TIER", "1")
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    Process(child)
}

fn ready(root: &Path, role: &str, child: &mut Process) -> Ready {
    let path = root.join(format!("{role}.ready"));
    wait_for(
        &format!("{role} startup; logs in {}", root.display()),
        || {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "{role} exited; see {}",
                root.display()
            );
            path.exists()
        },
    );
    read_json(&path)
}

#[test]
fn ssd_reader_promotion_child() {
    let Ok(role) = std::env::var("SSD_PROMOTION_ROLE") else {
        return;
    };
    let root = PathBuf::from(std::env::var_os("SSD_PROMOTION_ROOT").unwrap());
    let url = std::env::var("SSD_PROMOTION_REDIS").unwrap();
    let tenant = std::env::var("SSD_PROMOTION_TENANT").unwrap();
    let metadata = metadata(&url, &tenant);
    let cold_root = root.join("ssd-data");
    let (client, _server, _) = make_client(
        metadata.clone(),
        &tenant,
        &role,
        (role == "cold").then_some(cold_root.as_path()),
    );
    let key = if role == "hot" { DONOR } else { KEY };
    let payload = vec![b'S'; BYTES];
    let route = client
        .put_with_policy(
            key,
            &payload,
            &mooncake_store_client::ReplicationPolicy::new().prefer_local(true),
        )
        .unwrap();
    assert_eq!(route.replicas[0].owner, *client.runtime_id());
    if role == "cold" {
        wait_for("SSD backing materialization", || {
            client
                .query_route(KEY)
                .unwrap()
                .unwrap()
                .cold_backing
                .as_ref()
                .is_some_and(|backing| backing.state == ColdBackingState::Materialized)
        });
        client.debug_evict_all().unwrap();
        assert!(client
            .query_route(KEY)
            .unwrap()
            .unwrap()
            .replicas
            .is_empty());
    }
    write_json(
        &root.join(format!("{role}.ready")),
        &Ready {
            pid: std::process::id(),
            lease: metadata
                .get_client_lease(client.runtime_id())
                .unwrap()
                .unwrap(),
        },
    );
    let deadline = Instant::now() + Duration::from_secs(90);
    while !root.join("stop").exists() {
        assert!(Instant::now() < deadline, "parent did not stop child");
        if role == "cold" {
            for gate in ["before", "after"] {
                let response = root.join(format!("{gate}.lease"));
                if root.join(format!("{gate}.inspect")).exists() && !response.exists() {
                    let hot: Ready = read_json(&root.join("hot.ready"));
                    let lease = metadata
                        .get_client_lease(&hot.lease.runtime)
                        .unwrap()
                        .unwrap();
                    assert_eq!(lease.state, ClientLifecycleState::Active);
                    assert_eq!(
                        lease, hot.lease,
                        "cold owner must still see the original hot lease"
                    );
                    assert!(
                        !shared_suspect_runtime_cache(&metadata.route_namespace())
                            .contains(&hot.lease.runtime),
                        "the cold owner must not inherit reader suspicion"
                    );
                    write_json(&response, &lease);
                }
            }
            if root.join("hide-ssd").exists() && !root.join("ssd-hidden").exists() {
                // LocalDir opens its payload pathname for every read. Renaming the entire
                // root makes further SSD reads impossible while leaving DRAM and leases live.
                fs::rename(&cold_root, root.join("ssd-data-hidden")).unwrap();
                fs::write(root.join("ssd-hidden"), b"ready").unwrap();
            }
        }
        sleep(Duration::from_millis(10));
    }
}

fn inspect_cold_lease(root: &Path, gate: &str) -> ClientLease {
    fs::write(root.join(format!("{gate}.inspect")), b"inspect").unwrap();
    let response = root.join(format!("{gate}.lease"));
    wait_for("cold owner lease observation", || response.exists());
    read_json(&response)
}

fn read_payload(reader: &StoreClient, batch: bool) -> Vec<u8> {
    if batch {
        reader.batch_get(&[ObjectRef::new(KEY)]).unwrap().remove(0)
    } else {
        reader.get(KEY).unwrap()
    }
}

fn run_case(batch: bool) {
    // This dedicated integration binary owns its process environment. Both
    // ignored cases enable the same value; subprocesses receive it explicitly.
    std::env::set_var("MC_STORE_RS_ENABLE_COLD_TIER", "1");
    let tenant = format!(
        "reader-promotion-{}-{}-{batch}",
        std::process::id(),
        now_ms()
    );
    let root = std::env::current_dir()
        .unwrap()
        .join("target/ssd-reader-promotion")
        .join(&tenant);
    fs::create_dir_all(&root).unwrap();
    eprintln!("cross-process artifacts: {}", root.display());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let redis_log = File::create(root.join("redis.log")).unwrap();
    let mut redis = Process(
        Command::new("redis-server")
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &address.port().to_string(),
                "--save",
                "",
                "--appendonly",
                "no",
                "--daemonize",
                "no",
            ])
            .arg("--dir")
            .arg(&root)
            .stdout(Stdio::from(redis_log.try_clone().unwrap()))
            .stderr(Stdio::from(redis_log))
            .spawn()
            .expect("this ignored test requires redis-server on PATH"),
    );
    wait_for("private Redis startup", || {
        assert!(
            redis.0.try_wait().unwrap().is_none(),
            "Redis exited; see {}",
            root.display()
        );
        TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok()
    });
    let url = format!("redis://{address}/");
    let metadata = metadata(&url, &tenant);
    let mut hot_process = start_owner(&root, "hot", &url, &tenant);
    let hot = ready(&root, "hot", &mut hot_process);
    let mut cold_process = start_owner(&root, "cold", &url, &tenant);
    let cold = ready(&root, "cold", &mut cold_process);
    assert_ne!(hot.pid, cold.pid);
    assert_ne!(hot.pid, std::process::id());
    assert_ne!(cold.pid, std::process::id());
    let (reader, _server, faults) = make_client(metadata.clone(), &tenant, "reader", None);
    let faults = faults.unwrap();
    let cold_route = reader.query_route(KEY).unwrap().unwrap();
    let donor = reader.query_route(DONOR).unwrap().unwrap();
    assert_eq!(donor.replicas[0].owner, hot.lease.runtime);
    assert_eq!(
        cold_route.cold_backing.as_ref().unwrap().owner,
        cold.lease.runtime
    );
    assert_eq!(reader.get(DONOR).unwrap(), vec![b'S'; BYTES]);
    let mut mixed = cold_route.clone();
    mixed.version = mixed.version.next();
    mixed.replicas = donor.replicas.clone();
    assert!(
        reader
            .cas_route(KEY, Some(cold_route.version), Some(&mixed))
            .unwrap()
            .applied
    );
    assert_eq!(inspect_cold_lease(&root, "before"), hot.lease);
    assert_eq!(reader.query_route(KEY).unwrap().unwrap(), mixed);
    let calls = faults.submit_call_count.load(Ordering::SeqCst);
    // Fail both the cached hot transfer and the subsequent reopen probe. Only
    // the reader observes this disconnect; the hot owner's lease stays active.
    let mut failed_read = vec![0u8; BYTES];
    let failed_read_ptr = failed_read.as_mut_ptr().cast();
    reader.register_buffer(failed_read_ptr, BYTES).unwrap();
    faults.disconnect();
    let trigger = reader.get_into(KEY, &mut failed_read);
    faults.reconnect();
    reader.unregister_buffer(failed_read_ptr, BYTES).unwrap();
    eprintln!("first injected hot transfer result: {trigger:?}");
    assert!(trigger.is_err(), "the injected hot transfer must fail");
    assert!(faults.submit_call_count.load(Ordering::SeqCst) > calls);
    assert!(shared_suspect_runtime_cache(&metadata.route_namespace()).contains(&hot.lease.runtime),
        "a public failed transfer and failed reopen must mark only the reader's hot runtime suspect");
    assert_eq!(reader.query_route(KEY).unwrap().unwrap(), mixed);
    assert_eq!(inspect_cold_lease(&root, "after"), hot.lease);
    assert_eq!(
        metadata
            .get_client_lease(&hot.lease.runtime)
            .unwrap()
            .unwrap(),
        hot.lease
    );
    assert_eq!(
        metadata
            .get_client_lease(&cold.lease.runtime)
            .unwrap()
            .unwrap(),
        cold.lease
    );
    assert_eq!(read_payload(&reader, batch), vec![b'S'; BYTES]);
    eprintln!("SSD fallback returned {BYTES} expected bytes; waiting for async promotion");

    let mut promoted: Option<ObjectRoute> = None;
    wait_for(
        "reader-local hot failure must asynchronously append owner DRAM",
        || {
            let route = reader.query_route(KEY).unwrap().unwrap();
            if route.replicas.len() > mixed.replicas.len() {
                promoted = Some(route);
                true
            } else {
                // The missing promotion must not be hidden by an epoch, lease, or route rewrite.
                assert_eq!(route, mixed);
                false
            }
        },
    );
    let promoted = promoted.unwrap();
    assert_eq!(promoted.replicas.len(), mixed.replicas.len() + 1);
    assert_eq!(promoted.version, mixed.version.next());
    for old in &mixed.replicas {
        assert!(
            promoted.replicas.contains(old),
            "old hot record must survive"
        );
    }
    let added = promoted
        .replicas
        .iter()
        .find(|r| !mixed.replicas.contains(r))
        .unwrap();
    assert_eq!(added.owner, cold.lease.runtime);
    assert_eq!(added.tier, ReplicaTier::Dram);
    let mut preserved = promoted.clone();
    preserved.version = mixed.version;
    preserved.replicas = mixed.replicas.clone();
    assert_eq!(
        preserved, mixed,
        "promotion must preserve backing and object identity"
    );
    fs::write(root.join("hide-ssd"), b"hide").unwrap();
    wait_for("SSD root hidden before second read", || {
        root.join("ssd-hidden").exists()
    });
    hot_process.0.kill().unwrap();
    hot_process.0.wait().unwrap();
    assert_eq!(read_payload(&reader, batch), vec![b'S'; BYTES]);
    let route_after_read = reader.query_route(KEY).unwrap().unwrap();
    let mut retained = route_after_read
        .replicas
        .iter()
        .find(|replica| {
            replica.owner == added.owner && replica.allocation_id == added.allocation_id
        })
        .expect("the promoted allocation must survive the subsequent hot read")
        .clone();
    // Ordinary read pruning can remove the failed primary and renumber priorities.
    retained.priority = added.priority;
    assert_eq!(&retained, added);
    assert_eq!(
        metadata
            .get_client_lease(&hot.lease.runtime)
            .unwrap()
            .unwrap(),
        hot.lease
    );
    fs::write(root.join("stop"), b"stop").unwrap();
}

#[test]
#[ignore = "requires redis-server; run explicitly"]
fn get_reader_local_hot_failure_promotes_with_unchanged_active_lease() {
    run_case(false);
}

#[test]
#[ignore = "requires redis-server; run explicitly"]
fn batch_get_reader_local_hot_failure_promotes_with_unchanged_active_lease() {
    run_case(true);
}
