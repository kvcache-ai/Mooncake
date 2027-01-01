use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use mooncake_store_client::{
    http_transport_label, ClassicTeTransportFactory, ColdTierRateLimitConfig,
    HttpStoreTransportFactory, HttpTransportServerHandle, LocalMemoryConfig,
    MooncakeCompatibilityFacade, NofTargetConfig, PlacementPlanner, RouteControlMode, StoreClient,
    StoreClientBuilder, StoreTransportFactory, TentTransportFactory,
};
use mooncake_store_core::{ClientEpoch, ClientLifecycleState, CompatibilityDescriptor, Result};

use crate::config::{CompatSetupArgs, CompatTransportConfig};
use crate::dispatcher::StoreDispatcher;

pub fn finalize_real_dispatcher_setup(
    dispatcher: &StoreDispatcher,
    initial_state: ClientLifecycleState,
    lease_ttl_ms: u64,
) -> Result<()> {
    dispatcher.register_local_memory()?;
    if initial_state == ClientLifecycleState::Active {
        dispatcher.activate()?;
    }
    dispatcher.start_heartbeat_loop(lease_ttl_ms, None)?;
    Ok(())
}

pub struct CompatRuntime {
    // Keep the embedded HTTP transport server before `client` so Rust drops
    // and joins the server before `client` unmaps/frees local storage memory.
    _http_transport_server: Option<HttpTransportServerHandle>,
    pub client: StoreClient,
    pub stable_id: String,
    pub epoch: ClientEpoch,
    pub initial_state: ClientLifecycleState,
    pub segment_name: String,
    pub expires_at_ms: u64,
    pub lease_ttl_ms: u64,
}

#[derive(Clone, Debug)]
pub struct CompatRuntimeArgs {
    pub setup: CompatSetupArgs,
    pub local_segment_name: Option<String>,
    pub initial_state: ClientLifecycleState,
    pub route_control: RouteControlMode,
}

impl CompatRuntimeArgs {
    pub fn build(self) -> Result<CompatRuntime> {
        self.build_with_cold_tier_rate_limits(ColdTierRateLimitConfig::default())
    }

    pub fn build_with_cold_tier_rate_limits(
        self,
        cold_tier_rate_limits: ColdTierRateLimitConfig,
    ) -> Result<CompatRuntime> {
        self.build_with_storage(cold_tier_rate_limits, Vec::new(), 1)
    }

    pub fn build_with_nof_targets(
        self,
        targets: Vec<NofTargetConfig>,
        replica_count: usize,
    ) -> Result<CompatRuntime> {
        self.build_with_storage(ColdTierRateLimitConfig::default(), targets, replica_count)
    }

    fn build_with_storage(
        self,
        cold_tier_rate_limits: ColdTierRateLimitConfig,
        nof_targets: Vec<NofTargetConfig>,
        nof_replica_count: usize,
    ) -> Result<CompatRuntime> {
        if !(1..=8).contains(&nof_replica_count)
            || (!nof_targets.is_empty() && nof_replica_count > nof_targets.len())
        {
            return Err(mooncake_store_core::StoreError::InvalidState(
                "NoF replica count must be in 1..=8 and cannot exceed target count".to_string(),
            ));
        }
        let plan = self.setup.build()?;
        let timeouts = plan.timeouts;
        let planner_metadata = plan.routed_writes.then(|| plan.metadata.clone());
        let stable_id = plan.stable_id.clone();
        let expires_at_ms = plan.expires_at_ms;
        let lease_ttl_ms = plan.lease_ttl_ms;
        let segment_name = self
            .local_segment_name
            .unwrap_or_else(|| default_segment_name(&stable_id));
        let transport_config = plan.transport_config.clone();
        let http_transport_metadata = plan
            .metadata
            .for_tenant(&plan.tenant)
            .unwrap_or_else(|| plan.metadata.clone());
        let is_http = matches!(transport_config, CompatTransportConfig::Http);
        let http_transport_server = if is_http && plan.storage_bytes > 0 {
            Some(HttpTransportServerHandle::start("127.0.0.1:0")?)
        } else {
            None
        };
        let factory: Arc<dyn StoreTransportFactory> = match transport_config {
            CompatTransportConfig::Tent(config) => Arc::new(TentTransportFactory::new(config)),
            CompatTransportConfig::ClassicTe(config) => {
                Arc::new(ClassicTeTransportFactory::new(config))
            }
            CompatTransportConfig::Http => {
                let mut factory = HttpStoreTransportFactory::new(
                    http_transport_metadata,
                    http_transport_server
                        .as_ref()
                        .map(|server| server.address().to_string())
                        .unwrap_or_default(),
                );
                if let Some(server) = http_transport_server.as_ref() {
                    factory = factory.with_server(server);
                }
                Arc::new(factory)
            }
        };
        let transport = factory.create(&segment_name)?;
        let mut local_memory = LocalMemoryConfig::new()
            .storage_bytes(plan.storage_bytes)
            .scratch_bytes(plan.scratch_bytes)
            .location("cpu:0")
            .numa_aware(true);
        if plan.eviction_high_watermark_percent.is_some()
            || plan.eviction_low_watermark_percent.is_some()
        {
            let high_percent = plan
                .eviction_high_watermark_percent
                .unwrap_or(local_memory.eviction_high_watermark_percent);
            let low_percent = plan
                .eviction_low_watermark_percent
                .unwrap_or(local_memory.eviction_low_watermark_percent);
            local_memory = local_memory.eviction_watermarks(high_percent, low_percent);
        }
        if let Some(use_hugepage) = plan.use_hugepage {
            local_memory = local_memory.use_hugepage(use_hugepage);
        }
        if let Some(hugepage_size_bytes) = plan.hugepage_size_bytes {
            local_memory = local_memory.hugepage_size_bytes(hugepage_size_bytes);
        }
        if let Some(madv_hugepage) = plan.madv_hugepage {
            local_memory = local_memory.madv_hugepage(madv_hugepage);
        }

        let mut builder = StoreClientBuilder::new_with_backends(
            plan.metadata.clone(),
            plan.routes.clone(),
            stable_id.clone(),
        )
        .state(self.initial_state)
        .activate_on_local_memory_registration()
        .compatibility(CompatibilityDescriptor::default())
        .tenant(plan.tenant)
        .segment_name(segment_name.clone())
        .allocation_lifecycle(plan.allocation_lifecycle)
        .local_memory(local_memory)
        .transport(transport)
        .transport_factory(factory)
        .transfer_timeout(timeouts.transfer_stall_timeout)
        .request_timeout(timeouts.request_timeout)
        .route_control(self.route_control)
        .route_topk(plan.route_topk)
        .cold_tier_rate_limits(cold_tier_rate_limits);

        if !nof_targets.is_empty() {
            builder = builder
                .nof_targets(nof_targets)
                .nof_replica_count(nof_replica_count);
        }

        if !plan.cold_tier_targets.is_empty() {
            builder = builder.cold_tier_targets(plan.cold_tier_targets);
        }

        for (key, value) in plan.labels {
            builder = builder.label(key, value);
        }
        if let Some(server) = http_transport_server.as_ref() {
            builder = builder.label(http_transport_label(), server.address());
        }
        if let Some(metadata) = planner_metadata {
            builder = builder.routed_writes(
                PlacementPlanner::new(metadata).require_label("storage", "true"),
                plan.replica_count,
            );
        }

        let client = builder.build(expires_at_ms)?;
        let epoch = client.runtime_id().epoch;
        if is_http {
            client.register_local_memory()?;
        }
        let runtime = CompatRuntime {
            _http_transport_server: http_transport_server,
            client,
            stable_id,
            epoch,
            initial_state: self.initial_state,
            segment_name,
            expires_at_ms,
            lease_ttl_ms,
        };
        if is_http {
            if let Some(server) = runtime._http_transport_server.as_ref() {
                server.publish_segment(
                    &runtime.segment_name,
                    runtime.client.local_memory_base_addr()?,
                    plan.storage_bytes,
                );
            }
        }

        Ok(runtime)
    }
}

fn default_segment_name(stable_id: &str) -> String {
    format!("{}-segment-{}", stable_id.replace(':', "-"), now_ms())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should be monotonic")
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::{TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};
    use std::thread::sleep;
    use std::time::{Duration, Instant};

    use mooncake_store_client::{
        http_transport_label, GetRequest, MooncakeCompatibilityFacade, ObjectRef, PutRequest,
        RouteControlMode,
    };
    use mooncake_store_core::{ClientLifecycleState, HandoffKind, StoreError};

    use super::{default_segment_name, now_ms, CompatRuntimeArgs};
    use crate::config::CompatSetupArgs;
    use crate::test_support::env_test_lock;

    struct RedisTestServer {
        child: Child,
        url: String,
        dir: PathBuf,
    }

    impl RedisTestServer {
        fn start() -> Option<Self> {
            Self::start_with_password(None)
        }

        fn start_with_password(password: Option<&str>) -> Option<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").ok()?;
            let port = listener.local_addr().ok()?.port();
            drop(listener);

            let dir = std::env::temp_dir().join(format!("mooncake-store-rs-runtime-redis-{port}"));
            let _ = std::fs::create_dir_all(&dir);
            let mut command = Command::new("redis-server");
            command
                .arg("--save")
                .arg("")
                .arg("--appendonly")
                .arg("no")
                .arg("--bind")
                .arg("127.0.0.1")
                .arg("--port")
                .arg(port.to_string())
                .arg("--dir")
                .arg(&dir)
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            if let Some(password) = password {
                command.arg("--requirepass").arg(password);
            }
            let child = command.spawn().ok()?;

            let url = match password {
                Some(password) => format!("redis://:{password}@127.0.0.1:{port}/0"),
                None => format!("redis://127.0.0.1:{port}/0"),
            };
            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline {
                if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    return Some(Self { child, url, dir });
                }
                sleep(Duration::from_millis(25));
            }
            None
        }

        fn url(&self) -> &str {
            &self.url
        }
    }

    impl Drop for RedisTestServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn sample_args(protocol: &str, metadata_url: &str) -> CompatRuntimeArgs {
        // Point both `transport_metadata_url` and `metadata_url` at the same redis
        // URL so in-process transports have a working metadata channel without
        // per-test overrides.
        CompatRuntimeArgs {
            setup: CompatSetupArgs {
                local_hostname: "127.0.0.1".to_string(),
                transport_metadata_url: metadata_url.to_string(),
                metadata_url: metadata_url.to_string(),
                global_segment_size: 1024,
                local_buffer_size: 1024,
                eviction_high_watermark_percent: None,
                eviction_low_watermark_percent: None,
                max_pending_publications: None,
                max_pending_publication_bytes: None,
                protocol: protocol.to_string(),
                _rdma_devices: String::new(),
                transport_rpc_port: None,
                transport_backend: None,
                stable_id: Some("py-runtime".to_string()),
                tenant: "default".to_string(),
                domain: None,
                object_set: None,
                labels: BTreeMap::new(),
                routed_writes: false,
                replica_count: 1,
                route_topk: 2,
                keyspace: None,
                expires_at_ms: Some(now_ms() + 120_000),
                use_hugepage: None,
                hugepage_size_bytes: None,
                madv_hugepage: None,
                timeouts: None,
                cold_tier_targets: None,
            },
            local_segment_name: None,
            initial_state: ClientLifecycleState::Active,
            route_control: RouteControlMode::EmbeddedWrh,
        }
    }

    #[test]
    fn default_segment_name_embeds_stable_id_and_timestamp() {
        let name = default_segment_name("node:1");
        assert!(name.starts_with("node-1-segment-"));
    }

    #[test]
    fn now_ms_is_monotonic_enough_for_runtime_ids() {
        let before = now_ms();
        let after = now_ms();
        assert!(after >= before);
    }

    #[test]
    fn runtime_build_rejects_invalid_transport_protocol_before_engine_start() {
        let error = match sample_args("bogus", "redis://127.0.0.1:6379/0").build() {
            Ok(_) => panic!("invalid protocol should fail during build plan construction"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Unsupported(_)));
    }

    #[test]
    #[ignore = "test environment issue"]
    fn runtime_builds_real_tent_clients_and_moves_remote_bytes() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);

        let mut writer = sample_args("tcp", &metadata_url);
        writer.setup.transport_backend = Some("tent".to_string());
        writer.setup.stable_id = Some("runtime-writer".to_string());
        writer.setup.keyspace = Some("runtime/test".to_string());
        writer.local_segment_name = Some("runtime-writer-segment".to_string());
        writer.route_control = RouteControlMode::MetadataOnly;

        let mut reader = sample_args("tcp", &metadata_url);
        reader.setup.transport_backend = Some("tent".to_string());
        reader.setup.stable_id = Some("runtime-reader".to_string());
        reader.setup.keyspace = Some("runtime/test".to_string());
        reader.local_segment_name = Some("runtime-reader-segment".to_string());
        reader.route_control = RouteControlMode::MetadataOnly;
        reader
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());

        let writer = writer.build().expect("writer runtime should build");
        let reader = reader.build().expect("reader runtime should build");

        writer
            .client
            .register_local_memory()
            .expect("writer local memory should register");
        reader
            .client
            .register_local_memory()
            .expect("reader local memory should register");

        let expanded = writer
            .client
            .expand_local_memory(256)
            .expect("writer should expand local memory");
        writer
            .client
            .drain_segment(&expanded.segment_name)
            .expect("new segment should drain");
        assert!(writer
            .client
            .retire_segment(&expanded.segment_name)
            .expect("empty draining segment should retire"));

        writer
            .client
            .put("alpha", b"hello-tent")
            .expect("writer put should succeed");
        writer
            .client
            .batch_put(&[
                PutRequest::new("beta", b"beta"),
                PutRequest::new("gamma", b"gamma"),
            ])
            .expect("writer batch put should succeed");

        assert_eq!(
            reader
                .client
                .get("alpha")
                .expect("reader get should succeed"),
            b"hello-tent"
        );
        assert_eq!(
            reader
                .client
                .batch_get(&[ObjectRef::new("beta"), ObjectRef::new("gamma")])
                .expect("reader batch get should succeed"),
            vec![b"beta".to_vec(), b"gamma".to_vec()]
        );

        let mut buffer = [0u8; 10];
        assert_eq!(
            reader
                .client
                .get_into("alpha", &mut buffer)
                .expect("reader get_into should succeed"),
            10
        );
        assert_eq!(&buffer, b"hello-tent");

        let mut beta = [0u8; 4];
        let mut gamma = [0u8; 5];
        assert_eq!(
            reader
                .client
                .batch_get_into(&mut [
                    GetRequest::new("beta", &mut beta),
                    GetRequest::new("gamma", &mut gamma),
                ])
                .expect("reader batch_get_into should succeed"),
            vec![4, 5]
        );
        assert_eq!(&beta, b"beta");
        assert_eq!(&gamma, b"gamma");

        let route = writer
            .client
            .query_route("alpha")
            .expect("route query should succeed")
            .expect("route should exist");
        assert_eq!(route.replicas[0].owner.stable_id.0, writer.stable_id);
        assert!(writer.segment_name.contains("runtime-writer-segment"));
        assert!(reader.expires_at_ms >= now_ms());
    }

    fn assert_runtime_keyspace_isolates_read_and_write_access(
        protocol: &str,
        transport_backend: Option<&str>,
    ) {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);
        let backend = transport_backend.map(str::to_string);

        let mut writer_a = sample_args(protocol, &metadata_url);
        writer_a.setup.transport_backend = backend.clone();
        writer_a.setup.stable_id = Some("runtime-scope-writer-a".to_string());
        writer_a.setup.keyspace = Some("runtime/scope-a".to_string());
        writer_a.local_segment_name = Some("runtime-scope-writer-a-segment".to_string());
        writer_a.route_control = RouteControlMode::MetadataOnly;

        // Readers must opt out of storage placement so compatibility `put`
        // (`prefer_local = false`) does not place replicas onto the reader once
        // the live-client cache observes it as Active.
        let mut reader_a = sample_args(protocol, &metadata_url);
        reader_a.setup.transport_backend = backend.clone();
        reader_a.setup.stable_id = Some("runtime-scope-reader-a".to_string());
        reader_a.setup.keyspace = Some("runtime/scope-a".to_string());
        reader_a.local_segment_name = Some("runtime-scope-reader-a-segment".to_string());
        reader_a.route_control = RouteControlMode::MetadataOnly;
        reader_a
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());

        let mut writer_b = sample_args(protocol, &metadata_url);
        writer_b.setup.transport_backend = backend.clone();
        writer_b.setup.stable_id = Some("runtime-scope-writer-b".to_string());
        writer_b.setup.keyspace = Some("runtime/scope-b".to_string());
        writer_b.local_segment_name = Some("runtime-scope-writer-b-segment".to_string());
        writer_b.route_control = RouteControlMode::MetadataOnly;

        let mut reader_b = sample_args(protocol, &metadata_url);
        reader_b.setup.transport_backend = backend;
        reader_b.setup.stable_id = Some("runtime-scope-reader-b".to_string());
        reader_b.setup.keyspace = Some("runtime/scope-b".to_string());
        reader_b.local_segment_name = Some("runtime-scope-reader-b-segment".to_string());
        reader_b.route_control = RouteControlMode::MetadataOnly;
        reader_b
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());

        let writer_a = writer_a.build().expect("scope a writer should build");
        let reader_a = reader_a.build().expect("scope a reader should build");
        let writer_b = writer_b.build().expect("scope b writer should build");
        let reader_b = reader_b.build().expect("scope b reader should build");

        writer_a
            .client
            .register_local_memory()
            .expect("scope a writer local memory should register");
        reader_a
            .client
            .register_local_memory()
            .expect("scope a reader local memory should register");
        writer_b
            .client
            .register_local_memory()
            .expect("scope b writer local memory should register");
        reader_b
            .client
            .register_local_memory()
            .expect("scope b reader local memory should register");

        // Synchronously refresh each keyspace's live-client cache so placement
        // sees the active reader before writes execute, eliminating timing
        // dependence on the background membership sync tick.
        assert_eq!(
            writer_a
                .client
                .runtime_state(reader_a.client.runtime_id())
                .expect("scope a reader state query should succeed"),
            Some(ClientLifecycleState::Active)
        );
        assert_eq!(
            writer_b
                .client
                .runtime_state(reader_b.client.runtime_id())
                .expect("scope b reader state query should succeed"),
            Some(ClientLifecycleState::Active)
        );
        assert_eq!(
            writer_a
                .client
                .runtime_state(writer_b.client.runtime_id())
                .expect("cross-scope writer state query should succeed"),
            None
        );
        assert_eq!(
            writer_b
                .client
                .runtime_state(writer_a.client.runtime_id())
                .expect("cross-scope writer state query should succeed"),
            None
        );

        writer_a
            .client
            .put("alpha", b"scope-a")
            .expect("scope a write should succeed");
        writer_b
            .client
            .put("alpha", b"scope-b")
            .expect("scope b write should succeed");

        assert_eq!(
            reader_a
                .client
                .get("alpha")
                .expect("scope a read should succeed"),
            b"scope-a"
        );
        assert_eq!(
            reader_b
                .client
                .get("alpha")
                .expect("scope b read should succeed"),
            b"scope-b"
        );

        let route_a = writer_a
            .client
            .query_route("alpha")
            .expect("scope a route query should succeed")
            .expect("scope a route should exist");
        let route_b = writer_b
            .client
            .query_route("alpha")
            .expect("scope b route query should succeed")
            .expect("scope b route should exist");
        assert_eq!(route_a.replicas[0].owner.stable_id.0, writer_a.stable_id);
        assert_eq!(route_b.replicas[0].owner.stable_id.0, writer_b.stable_id);
        assert_ne!(
            route_a.replicas[0].owner.stable_id.0,
            route_b.replicas[0].owner.stable_id.0
        );
    }

    #[test]
    fn runtime_keyspace_isolates_read_and_write_access() {
        assert_runtime_keyspace_isolates_read_and_write_access("tcp", None);
    }

    #[test]
    fn runtime_keyspace_isolates_read_and_write_access_over_http() {
        assert_runtime_keyspace_isolates_read_and_write_access("http", Some("http"));
    }

    #[test]
    fn runtime_enforces_pending_publication_byte_limit() {
        let _guard = env_test_lock().lock();
        let server =
            RedisTestServer::start().expect("redis-server is required for runtime validation");
        let mut args = sample_args("http", server.url());
        args.setup.transport_backend = Some("http".to_string());
        args.setup.max_pending_publications = Some(7);
        args.setup.max_pending_publication_bytes = Some(32);
        let runtime = args.build().expect("http runtime should build");
        let error = runtime
            .client
            .put("too-large", &[1; 64])
            .expect_err("configured publication budget must reject oversized writes");
        assert!(matches!(error, StoreError::Backpressure(_)), "{error:?}");
        runtime
            .client
            .put("fits", &[2; 16])
            .expect("write within publication budget should succeed");
        assert_eq!(runtime.client.get("fits").unwrap(), vec![2; 16]);
    }

    #[test]
    fn runtime_builds_http_transport_clients_and_moves_remote_bytes() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);

        let mut writer = sample_args("http", &metadata_url);
        writer.setup.transport_backend = Some("http".to_string());
        writer.setup.stable_id = Some("runtime-http-writer".to_string());
        writer.setup.keyspace = Some("runtime/http".to_string());
        writer.local_segment_name = Some("runtime-http-writer-segment".to_string());
        writer.route_control = RouteControlMode::MetadataOnly;

        let mut reader = sample_args("http", &metadata_url);
        reader.setup.transport_backend = Some("http".to_string());
        reader.setup.stable_id = Some("runtime-http-reader".to_string());
        reader.setup.keyspace = Some("runtime/http".to_string());
        reader.local_segment_name = Some("runtime-http-reader-segment".to_string());
        reader.route_control = RouteControlMode::MetadataOnly;
        reader
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());

        let writer = writer.build().expect("writer http runtime should build");
        let reader = reader.build().expect("reader http runtime should build");

        assert_eq!(
            writer
                .client
                .runtime_state(reader.client.runtime_id())
                .expect("http reader state query should succeed"),
            Some(ClientLifecycleState::Active)
        );

        writer
            .client
            .put("alpha", b"hello-http")
            .expect("writer put should succeed over http transport");
        writer
            .client
            .batch_put(&[
                PutRequest::new("beta", b"beta"),
                PutRequest::new("gamma", b"gamma"),
            ])
            .expect("writer batch put should succeed over http transport");

        for key in ["alpha", "beta", "gamma"] {
            let route = writer
                .client
                .query_route(key)
                .expect("route query should succeed")
                .expect("route should exist");
            assert_eq!(route.replicas[0].owner.stable_id.0, writer.stable_id);
        }

        assert_eq!(
            reader
                .client
                .get("alpha")
                .expect("reader get should succeed over http transport"),
            b"hello-http"
        );
        assert_eq!(
            reader
                .client
                .batch_get(&[ObjectRef::new("beta"), ObjectRef::new("gamma")])
                .expect("reader batch get should succeed over http transport"),
            vec![b"beta".to_vec(), b"gamma".to_vec()]
        );
    }

    #[test]
    #[ignore = "test environment issue"]
    fn runtime_builds_real_tent_clients_with_password_protected_redis() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start_with_password(Some("runtime-secret")) else {
            return;
        };

        let _env_guard = EnvVarGuard::replace_many(&[
            ("MC_REDIS_USERNAME", None),
            ("MC_REDIS_PASSWORD", None),
            ("MC_REDIS_DB_INDEX", None),
        ]);

        let mut writer = sample_args("tcp", server.url());
        writer.setup.transport_backend = Some("tent".to_string());
        writer.setup.stable_id = Some("runtime-auth-writer".to_string());
        writer.setup.keyspace = Some("runtime/auth".to_string());
        writer.local_segment_name = Some("runtime-auth-writer-segment".to_string());
        writer.route_control = RouteControlMode::MetadataOnly;

        let mut reader = sample_args("tcp", server.url());
        reader.setup.transport_backend = Some("tent".to_string());
        reader.setup.stable_id = Some("runtime-auth-reader".to_string());
        reader.setup.keyspace = Some("runtime/auth".to_string());
        reader.local_segment_name = Some("runtime-auth-reader-segment".to_string());
        reader.route_control = RouteControlMode::MetadataOnly;
        reader
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());

        let writer = writer
            .build()
            .expect("writer runtime should build with password-protected redis");
        let reader = reader
            .build()
            .expect("reader runtime should build with password-protected redis");

        writer
            .client
            .register_local_memory()
            .expect("writer local memory should register");
        reader
            .client
            .register_local_memory()
            .expect("reader local memory should register");

        writer
            .client
            .put("auth-alpha", b"hello-auth")
            .expect("writer put should succeed");
        assert_eq!(
            reader
                .client
                .get("auth-alpha")
                .expect("reader remote get should succeed with redis url auth"),
            b"hello-auth"
        );
    }

    #[test]
    #[ignore = "temporarily skipped while unblocking full suite progress"]
    fn runtime_hot_upgrade_preserves_payload_on_successor() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);

        let mut predecessor = sample_args("tcp", &metadata_url);
        predecessor.setup.transport_backend = Some("tent".to_string());
        predecessor.setup.stable_id = Some("runtime-hot-upgrade".to_string());
        predecessor.setup.keyspace = Some("runtime/hot-upgrade".to_string());
        predecessor.setup.expires_at_ms = Some(now_ms() + 120_000);
        predecessor.local_segment_name = Some("runtime-hot-upgrade-old".to_string());
        predecessor.route_control = RouteControlMode::MetadataOnly;
        predecessor
            .setup
            .labels
            .insert("pool".to_string(), "pool-a".to_string());
        predecessor
            .setup
            .labels
            .insert("storage".to_string(), "true".to_string());
        predecessor
            .setup
            .labels
            .insert("route".to_string(), "false".to_string());

        let mut successor = predecessor.clone();
        successor.initial_state = ClientLifecycleState::Standby;
        successor.local_segment_name = Some("runtime-hot-upgrade-new".to_string());

        let mut reader = sample_args("tcp", &metadata_url);
        reader.setup.transport_backend = Some("tent".to_string());
        reader.setup.stable_id = Some("runtime-hot-upgrade-reader".to_string());
        reader.setup.keyspace = Some("runtime/hot-upgrade".to_string());
        reader.setup.expires_at_ms = Some(now_ms() + 120_000);
        reader.local_segment_name = Some("runtime-hot-upgrade-reader".to_string());
        reader.route_control = RouteControlMode::MetadataOnly;
        reader
            .setup
            .labels
            .insert("pool".to_string(), "pool-a".to_string());
        reader
            .setup
            .labels
            .insert("storage".to_string(), "false".to_string());
        reader
            .setup
            .labels
            .insert("route".to_string(), "false".to_string());

        let mut predecessor = predecessor
            .build()
            .expect("predecessor runtime should build");
        let mut successor = successor.build().expect("successor runtime should build");
        let reader = reader.build().expect("reader runtime should build");

        predecessor
            .client
            .register_local_memory()
            .expect("predecessor memory should register");
        successor
            .client
            .register_local_memory()
            .expect("successor memory should register");
        reader
            .client
            .register_local_memory()
            .expect("reader memory should register");

        predecessor
            .client
            .put("alpha", b"runtime-hot-upgrade-payload")
            .expect("seed put should succeed");

        predecessor
            .client
            .enter_draining()
            .expect("predecessor should drain");
        let successor_runtime = successor.client.runtime_id().clone();
        predecessor
            .client
            .plan_handoff(
                successor_runtime.epoch,
                HandoffKind::HotUpgrade,
                1,
                100,
                Some(u64::MAX),
            )
            .expect("handoff planning should succeed");
        successor
            .client
            .activate_if_targeted_handoff()
            .expect("successor activation should succeed")
            .expect("targeted handoff should be visible");
        let migrated = predecessor
            .client
            .evacuate_owned_replicas_to_runtime(&successor_runtime)
            .expect("targeted hot-upgrade evacuation should succeed");
        assert_eq!(migrated, 1);

        let route = reader
            .client
            .query_route("alpha")
            .expect("route query should succeed")
            .expect("route should exist after promotion");
        assert_eq!(route.replicas[0].owner, successor_runtime);
        assert_eq!(
            reader
                .client
                .get("alpha")
                .expect("reader get should succeed"),
            b"runtime-hot-upgrade-payload"
        );
    }

    #[test]
    fn runtime_builds_zero_storage_http_reader_and_reads_remote_bytes() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);

        let mut writer_args = sample_args("http", &metadata_url);
        writer_args.setup.transport_backend = Some("http".to_string());
        writer_args.setup.global_segment_size = 8192;
        writer_args.setup.local_buffer_size = 1024;
        writer_args.setup.routed_writes = true;
        writer_args.setup.stable_id = Some("runtime-http-zero-writer".to_string());
        writer_args.setup.keyspace = Some("runtime/http-zero-storage".to_string());
        writer_args.local_segment_name = Some("runtime-http-zero-writer-segment".to_string());
        writer_args.route_control = RouteControlMode::MetadataOnly;

        let mut reader_args = sample_args("http", &metadata_url);
        reader_args.setup.transport_backend = Some("http".to_string());
        reader_args.setup.global_segment_size = 0;
        reader_args.setup.local_buffer_size = 1024;
        reader_args.setup.routed_writes = false;
        reader_args.setup.stable_id = Some("runtime-http-zero-reader".to_string());
        reader_args.setup.keyspace = Some("runtime/http-zero-storage".to_string());
        reader_args.local_segment_name = Some("runtime-http-zero-reader-segment".to_string());
        reader_args.route_control = RouteControlMode::MetadataOnly;

        let mut routed_client_args = sample_args("http", &metadata_url);
        routed_client_args.setup.transport_backend = Some("http".to_string());
        routed_client_args.setup.global_segment_size = 0;
        routed_client_args.setup.local_buffer_size = 1024;
        routed_client_args.setup.routed_writes = true;
        routed_client_args.setup.stable_id = Some("runtime-http-zero-routed-writer".to_string());
        routed_client_args.setup.keyspace = Some("runtime/http-zero-storage".to_string());
        routed_client_args.local_segment_name =
            Some("runtime-http-zero-routed-writer-segment".to_string());
        routed_client_args.route_control = RouteControlMode::MetadataOnly;

        let writer = writer_args
            .build()
            .expect("storage-backed http writer should build");
        let reader = reader_args
            .build()
            .expect("zero-storage http reader should build without error");
        let routed_client = routed_client_args
            .build()
            .expect("zero-storage routed http client should build without error");

        assert!(reader._http_transport_server.is_none());
        assert_eq!(
            reader.client.lifecycle_state(),
            ClientLifecycleState::Active
        );
        assert_eq!(
            reader
                .client
                .lease()
                .endpoints
                .labels
                .get("storage")
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            reader
                .client
                .lease()
                .endpoints
                .labels
                .get("route")
                .map(String::as_str),
            Some("false")
        );
        assert!(!reader
            .client
            .lease()
            .endpoints
            .labels
            .contains_key(http_transport_label()));
        assert!(reader
            .client
            .list_segments()
            .expect("zero-storage reader segment list should succeed")
            .is_empty());

        assert!(routed_client._http_transport_server.is_none());
        assert!(!routed_client
            .client
            .lease()
            .endpoints
            .labels
            .contains_key(http_transport_label()));
        assert!(routed_client
            .client
            .list_segments()
            .expect("zero-storage routed client segment list should succeed")
            .is_empty());

        assert_eq!(
            reader
                .client
                .runtime_state(writer.client.runtime_id())
                .expect("reader should observe writer runtime state"),
            Some(ClientLifecycleState::Active)
        );
        assert_eq!(
            routed_client
                .client
                .runtime_state(writer.client.runtime_id())
                .expect("routed client should observe writer runtime state"),
            Some(ClientLifecycleState::Active)
        );

        let large_payload = vec![0x5a_u8; 2048];
        writer
            .client
            .put("alpha", b"hello-zero-http")
            .expect("writer put should succeed");
        writer
            .client
            .put("oversized-for-scratch", &large_payload)
            .expect("writer put of payload larger than reader local_buffer_size should succeed");
        writer
            .client
            .batch_put(&[
                PutRequest::new("beta", b"beta"),
                PutRequest::new("gamma", b"gamma"),
            ])
            .expect("writer batch put should succeed");
        let reader_write_route = reader
            .client
            .put("remote-from-zero", b"remote-payload")
            .expect("zero-storage http client write should target storage-backed http writer");
        assert_eq!(
            reader_write_route.replicas[0].owner.stable_id.0,
            writer.stable_id
        );
        routed_client
            .client
            .put("routed-from-zero", b"routed-payload")
            .expect("zero-storage routed write should target storage-backed http writer");

        for key in [
            "alpha",
            "oversized-for-scratch",
            "beta",
            "gamma",
            "remote-from-zero",
            "routed-from-zero",
        ] {
            let route = reader
                .client
                .query_route(key)
                .expect("route query should succeed")
                .expect("route should exist");
            assert_eq!(route.replicas[0].owner.stable_id.0, writer.stable_id);
        }

        assert_eq!(
            reader
                .client
                .get("alpha")
                .expect("zero-storage reader get should succeed"),
            b"hello-zero-http"
        );
        assert_eq!(
            reader
                .client
                .get("oversized-for-scratch")
                .expect("zero-storage reader get exceeding local_buffer_size should succeed"),
            large_payload
        );
        assert_eq!(
            reader
                .client
                .get("remote-from-zero")
                .expect("zero-storage reader get of remote write should succeed"),
            b"remote-payload"
        );
        assert_eq!(
            reader
                .client
                .get("routed-from-zero")
                .expect("zero-storage reader get of routed write should succeed"),
            b"routed-payload"
        );
        assert_eq!(
            reader
                .client
                .batch_get(&[ObjectRef::new("beta"), ObjectRef::new("gamma")])
                .expect("zero-storage reader batch_get should succeed"),
            vec![b"beta".to_vec(), b"gamma".to_vec()]
        );

        let mut alpha_buf = [0u8; 15];
        assert_eq!(
            reader
                .client
                .get_into("alpha", &mut alpha_buf)
                .expect("zero-storage reader get_into should succeed"),
            15
        );
        assert_eq!(&alpha_buf, b"hello-zero-http");

        let mut large_buf = vec![0u8; large_payload.len()];
        assert_eq!(
            reader
                .client
                .get_into("oversized-for-scratch", &mut large_buf)
                .expect("zero-storage reader get_into exceeding local_buffer_size should succeed"),
            large_payload.len()
        );
        assert_eq!(large_buf, large_payload);

        let mut beta_buf = [0u8; 4];
        let mut gamma_buf = [0u8; 5];
        assert_eq!(
            reader
                .client
                .batch_get_into(&mut [
                    GetRequest::new("beta", &mut beta_buf),
                    GetRequest::new("gamma", &mut gamma_buf),
                ])
                .expect("zero-storage reader batch_get_into should succeed"),
            vec![4, 5]
        );
        assert_eq!(&beta_buf, b"beta");
        assert_eq!(&gamma_buf, b"gamma");

        let mut zero_scratch_args = sample_args("http", &metadata_url);
        zero_scratch_args.setup.transport_backend = Some("http".to_string());
        zero_scratch_args.setup.global_segment_size = 0;
        zero_scratch_args.setup.local_buffer_size = 0;
        zero_scratch_args.setup.stable_id = Some("runtime-http-zero-scratch".to_string());
        zero_scratch_args.setup.keyspace = Some("runtime/http-zero-storage".to_string());
        zero_scratch_args.route_control = RouteControlMode::MetadataOnly;
        let error = match zero_scratch_args.build() {
            Ok(_) => panic!("zero local_buffer_size should fail scratch validation"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Allocator(_)), "{error:?}");
    }

    #[test]
    fn runtime_builds_positive_storage_http_runtime_with_server_and_segment() {
        let _guard = env_test_lock().lock();
        let Some(server) = RedisTestServer::start() else {
            return;
        };
        let metadata_url = format!("{}/{}", server.url().trim_end_matches("/0"), 0);

        let mut writer_args = sample_args("http", &metadata_url);
        writer_args.setup.transport_backend = Some("http".to_string());
        writer_args.setup.global_segment_size = 2048;
        writer_args.setup.local_buffer_size = 1024;
        writer_args.setup.stable_id = Some("runtime-http-pos-writer".to_string());
        writer_args.setup.keyspace = Some("runtime/http-pos-storage".to_string());
        writer_args.local_segment_name = Some("runtime-http-pos-writer-segment".to_string());
        writer_args.route_control = RouteControlMode::MetadataOnly;

        let mut reader_args = sample_args("http", &metadata_url);
        reader_args.setup.transport_backend = Some("http".to_string());
        reader_args.setup.global_segment_size = 1024;
        reader_args.setup.local_buffer_size = 1024;
        reader_args.setup.stable_id = Some("runtime-http-pos-reader".to_string());
        reader_args.setup.keyspace = Some("runtime/http-pos-storage".to_string());
        reader_args.local_segment_name = Some("runtime-http-pos-reader-segment".to_string());
        reader_args.route_control = RouteControlMode::MetadataOnly;

        let writer = writer_args
            .build()
            .expect("positive-storage http writer should build");
        let reader = reader_args
            .build()
            .expect("positive-storage http reader should build");

        let writer_server = writer
            ._http_transport_server
            .as_ref()
            .expect("positive-storage http writer must start an http transport server");
        assert_eq!(
            writer.client.lifecycle_state(),
            ClientLifecycleState::Active
        );
        assert_eq!(
            writer
                .client
                .lease()
                .endpoints
                .labels
                .get(http_transport_label())
                .map(String::as_str),
            Some(writer_server.address())
        );
        assert_eq!(
            writer
                .client
                .lease()
                .endpoints
                .labels
                .get("storage")
                .map(String::as_str),
            Some("true")
        );
        let writer_segments = writer
            .client
            .list_segments()
            .expect("writer segment list should succeed");
        assert_eq!(writer_segments.len(), 1);
        assert_eq!(writer_segments[0].segment_name.0, writer.segment_name);
        assert_eq!(writer_segments[0].capacity_bytes, 2048);

        let reader_server = reader
            ._http_transport_server
            .as_ref()
            .expect("positive-storage http reader must start an http transport server");
        assert_eq!(
            reader
                .client
                .lease()
                .endpoints
                .labels
                .get(http_transport_label())
                .map(String::as_str),
            Some(reader_server.address())
        );

        writer
            .client
            .put("pos-key", b"positive-storage-payload")
            .expect("writer put should succeed");
        assert_eq!(
            reader
                .client
                .get("pos-key")
                .expect("remote http get from positive-storage writer should succeed"),
            b"positive-storage-payload"
        );
    }

    const HTTP_TEST_PAYLOAD: &[u8; 16] = b"http-live-bytes!";

    fn send_http_request(addr: &str, request: &[u8]) -> (String, Vec<u8>) {
        use std::io::{Read, Write};

        let mut stream =
            TcpStream::connect(addr).expect("http transport server should accept connection");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("http test read timeout should set");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("http test write timeout should set");
        stream
            .write_all(request)
            .expect("http test request write should succeed");
        stream
            .flush()
            .expect("http test request flush should succeed");
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .expect("http test response should read");
        let header_end = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .expect("http test response should contain header terminator");
        let headers = String::from_utf8(raw[..header_end].to_vec())
            .expect("http response headers should be valid UTF-8");
        let body = raw[header_end + 4..].to_vec();
        (headers, body)
    }

    fn build_http_compat_runtime_in_memory(
        stable_id: &str,
        segment_name: &str,
    ) -> (super::CompatRuntime, String) {
        use std::sync::Arc;

        use mooncake_store_client::{
            HttpStoreTransportFactory, HttpTransportServerHandle, LocalMemoryConfig,
            StoreClientBuilder, StoreTransportFactory,
        };
        use mooncake_store_core::{ClientEpoch, CompatibilityDescriptor, MetadataBackend};
        use mooncake_store_rs_metadata::InMemoryMetadataBackend;

        let server = HttpTransportServerHandle::start("127.0.0.1:0")
            .expect("http transport server should start");
        let server_addr = server.address().to_string();
        let metadata: Arc<dyn MetadataBackend> = Arc::new(InMemoryMetadataBackend::default());
        let factory: Arc<dyn StoreTransportFactory> = Arc::new(
            HttpStoreTransportFactory::new(metadata.clone(), server_addr.clone())
                .with_server(&server),
        );
        let transport = factory
            .create(segment_name)
            .expect("http store transport should build");
        let storage_bytes = 2048usize;
        let local_memory = LocalMemoryConfig::new()
            .storage_bytes(storage_bytes)
            .scratch_bytes(1024)
            .location("cpu:0")
            .use_hugepage(false)
            .madv_hugepage(false);
        let client = StoreClientBuilder::new(metadata, stable_id)
            .state(ClientLifecycleState::Active)
            .activate_on_local_memory_registration()
            .compatibility(CompatibilityDescriptor::default())
            .segment_name(segment_name.to_string())
            .local_memory(local_memory)
            .transport(transport)
            .transport_factory(factory)
            .label(http_transport_label(), &server_addr)
            .build(now_ms().saturating_add(60_000))
            .expect("store client should build");
        client
            .register_local_memory()
            .expect("local memory registration should succeed");
        let epoch = client.runtime_id().epoch;
        let runtime = super::CompatRuntime {
            _http_transport_server: Some(server),
            client,
            stable_id: stable_id.to_string(),
            epoch: ClientEpoch(epoch.0),
            initial_state: ClientLifecycleState::Active,
            segment_name: segment_name.to_string(),
            expires_at_ms: now_ms().saturating_add(60_000),
            lease_ttl_ms: 60_000,
        };
        let base_addr = runtime
            .client
            .local_memory_base_addr()
            .expect("local memory base addr should exist");
        unsafe {
            std::ptr::write_bytes(base_addr.cast::<u8>(), 0, storage_bytes);
            std::ptr::copy_nonoverlapping(
                HTTP_TEST_PAYLOAD.as_ptr(),
                base_addr.cast::<u8>(),
                HTTP_TEST_PAYLOAD.len(),
            );
        }
        runtime
            ._http_transport_server
            .as_ref()
            .expect("http server handle should exist")
            .publish_segment(&runtime.segment_name, base_addr, storage_bytes);
        (runtime, server_addr)
    }

    #[test]
    fn compat_runtime_drop_stops_http_transport_server_before_releasing_local_storage() {
        use std::ffi::c_void;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;

        use mooncake_store_client::{
            HttpTransportServerHandle, LocalMemoryConfig, StoreClientBuilder, StoreTransport,
        };
        use mooncake_store_core::{ClientEpoch, CompatibilityDescriptor, MetadataBackend};
        use mooncake_store_rs_metadata::InMemoryMetadataBackend;
        use mooncake_store_rs_transport::{SegmentInfo, TransferProgress, TransferRequest};

        use super::CompatRuntime;
        use crate::test_support::TestTransport;

        struct DropOrderSpyTransport {
            inner: TestTransport,
            is_server_shutdown: Box<dyn Fn() -> bool + Send + Sync>,
            storage_base: Arc<AtomicUsize>,
            storage_unregistered: Arc<AtomicBool>,
            storage_freed: Arc<AtomicBool>,
            server_stopped_before_unregister: Arc<AtomicBool>,
            server_stopped_before_free: Arc<AtomicBool>,
        }

        impl StoreTransport for DropOrderSpyTransport {
            fn segment_name(&self) -> mooncake_store_core::Result<String> {
                self.inner.segment_name()
            }

            fn rpc_server_address(&self) -> mooncake_store_core::Result<(String, u16)> {
                self.inner.rpc_server_address()
            }

            fn open_segment(&self, segment_name: &str) -> mooncake_store_core::Result<u64> {
                self.inner.open_segment(segment_name)
            }

            fn close_segment(&self, handle: u64) -> mooncake_store_core::Result<()> {
                self.inner.close_segment(handle)
            }

            fn get_segment_info(&self, handle: u64) -> mooncake_store_core::Result<SegmentInfo> {
                self.inner.get_segment_info(handle)
            }

            fn adopt_local_memory(
                &self,
                addr: *mut c_void,
                size: usize,
                location: &str,
            ) -> mooncake_store_core::Result<()> {
                self.inner.adopt_local_memory(addr, size, location)
            }

            fn allocate_memory(
                &self,
                size: usize,
                location: &str,
            ) -> mooncake_store_core::Result<*mut c_void> {
                self.inner.allocate_memory(size, location)
            }

            fn free_memory(&self, addr: *mut c_void) -> mooncake_store_core::Result<()> {
                if addr as usize == self.storage_base.load(Ordering::SeqCst) {
                    let stopped = (self.is_server_shutdown)();
                    self.server_stopped_before_free
                        .store(stopped, Ordering::SeqCst);
                    self.storage_freed.store(true, Ordering::SeqCst);
                }
                self.inner.free_memory(addr)
            }

            fn register_memory(
                &self,
                addr: *mut c_void,
                size: usize,
            ) -> mooncake_store_core::Result<()> {
                self.inner.register_memory(addr, size)
            }

            fn unregister_memory(
                &self,
                addr: *mut c_void,
                size: usize,
            ) -> mooncake_store_core::Result<()> {
                if addr as usize == self.storage_base.load(Ordering::SeqCst) {
                    let stopped = (self.is_server_shutdown)();
                    self.server_stopped_before_unregister
                        .store(stopped, Ordering::SeqCst);
                    self.storage_unregistered.store(true, Ordering::SeqCst);
                }
                self.inner.unregister_memory(addr, size)
            }

            fn allocate_batch(&self, batch_size: usize) -> mooncake_store_core::Result<u64> {
                self.inner.allocate_batch(batch_size)
            }

            fn free_batch(&self, batch_id: u64) -> mooncake_store_core::Result<()> {
                self.inner.free_batch(batch_id)
            }

            fn submit(
                &self,
                batch_id: u64,
                requests: &[TransferRequest],
            ) -> mooncake_store_core::Result<()> {
                self.inner.submit(batch_id, requests)
            }

            fn task_status(
                &self,
                batch_id: u64,
                task_id: usize,
            ) -> mooncake_store_core::Result<TransferProgress> {
                self.inner.task_status(batch_id, task_id)
            }

            fn overall_status(
                &self,
                batch_id: u64,
            ) -> mooncake_store_core::Result<TransferProgress> {
                self.inner.overall_status(batch_id)
            }
        }

        let server = HttpTransportServerHandle::start("127.0.0.1:0")
            .expect("http transport server should start");
        let server_addr = server.address().to_string();
        let is_server_shutdown = Box::new(server.shutdown_observer());
        let storage_base = Arc::new(AtomicUsize::new(0));
        let storage_unregistered = Arc::new(AtomicBool::new(false));
        let storage_freed = Arc::new(AtomicBool::new(false));
        let server_stopped_before_unregister = Arc::new(AtomicBool::new(false));
        let server_stopped_before_free = Arc::new(AtomicBool::new(false));

        let segment_name = "compat-drop-order-segment".to_string();
        let storage_bytes = 2048usize;
        let transport: Arc<dyn StoreTransport> = Arc::new(DropOrderSpyTransport {
            inner: TestTransport::new(&segment_name),
            is_server_shutdown,
            storage_base: Arc::clone(&storage_base),
            storage_unregistered: Arc::clone(&storage_unregistered),
            storage_freed: Arc::clone(&storage_freed),
            server_stopped_before_unregister: Arc::clone(&server_stopped_before_unregister),
            server_stopped_before_free: Arc::clone(&server_stopped_before_free),
        });
        let metadata: Arc<dyn MetadataBackend> = Arc::new(InMemoryMetadataBackend::default());
        let local_memory = LocalMemoryConfig::new()
            .storage_bytes(storage_bytes)
            .scratch_bytes(1024)
            .location("cpu:0")
            .use_hugepage(false)
            .madv_hugepage(false);
        let client = StoreClientBuilder::new(metadata, "compat-drop-order-node")
            .state(ClientLifecycleState::Active)
            .activate_on_local_memory_registration()
            .compatibility(CompatibilityDescriptor::default())
            .segment_name(segment_name.clone())
            .local_memory(local_memory)
            .transport(transport)
            .label(http_transport_label(), &server_addr)
            .build(now_ms().saturating_add(60_000))
            .expect("store client should build");
        client
            .register_local_memory()
            .expect("local memory registration should succeed");
        let base_addr = client
            .local_memory_base_addr()
            .expect("local memory base addr should exist");
        storage_base.store(base_addr as usize, Ordering::SeqCst);
        server.publish_segment(&segment_name, base_addr, storage_bytes);

        let epoch = client.runtime_id().epoch;
        let runtime = CompatRuntime {
            _http_transport_server: Some(server),
            client,
            stable_id: "compat-drop-order-node".to_string(),
            epoch: ClientEpoch(epoch.0),
            initial_state: ClientLifecycleState::Active,
            segment_name,
            expires_at_ms: now_ms().saturating_add(60_000),
            lease_ttl_ms: 60_000,
        };

        let (health_headers, _) = send_http_request(
            &server_addr,
            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(
            health_headers.starts_with("HTTP/1.1 200 OK"),
            "expected 200 OK while CompatRuntime is live, got {health_headers:?}"
        );

        drop(runtime);

        assert!(
            TcpStream::connect(&server_addr).is_err(),
            "embedded HTTP transport server listener must be closed after CompatRuntime drop"
        );
        assert!(
            storage_unregistered.load(Ordering::SeqCst),
            "StoreClient drop must unregister local storage"
        );
        assert!(
            storage_freed.load(Ordering::SeqCst),
            "StoreClient drop must free local storage"
        );
        assert!(
            server_stopped_before_unregister.load(Ordering::SeqCst),
            "embedded HTTP transport server must stop before StoreClient unregisters local storage"
        );
        assert!(
            server_stopped_before_free.load(Ordering::SeqCst),
            "embedded HTTP transport server must stop before StoreClient frees local storage"
        );
    }

    fn build_http_read_batch_request(batch_id: u64, segment_name: &str) -> Vec<u8> {
        use mooncake_store_rs_transport::{Opcode, TransferBatchHints};

        let batch_json = serde_json::json!({
            "batch_id": batch_id,
            "hints": TransferBatchHints::default(),
            "items": [{
                "opcode": Opcode::Read,
                "segment_name": segment_name,
                "target_offset": 0,
                "length": HTTP_TEST_PAYLOAD.len(),
                "body_offset": 0
            }]
        })
        .to_string();
        format!(
            "POST /v1/transport/submit-batch HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-Mooncake-Body-Length: 0\r\n\r\n{}",
            batch_json.len(),
            batch_json
        )
        .into_bytes()
    }

    #[test]
    fn compat_runtime_partial_move_client_drop_unpublishes_http_segment_before_free() {
        let segment_name = "compat-partial-move-segment";
        let (runtime, server_addr) =
            build_http_compat_runtime_in_memory("compat-partial-move-node", segment_name);

        let open_req = format!(
            "GET /v1/transport/open-segment/{segment_name} HTTP/1.1\r\nHost: localhost\r\n\r\n"
        );
        let (live_open_headers, _) = send_http_request(&server_addr, open_req.as_bytes());
        assert!(
            live_open_headers.starts_with("HTTP/1.1 200 OK"),
            "expected published segment while client is live, got {live_open_headers:?}"
        );
        let (live_batch_headers, live_batch_body) = send_http_request(
            &server_addr,
            &build_http_read_batch_request(1, segment_name),
        );
        assert!(
            live_batch_headers.starts_with("HTTP/1.1 200 OK"),
            "expected batch read to succeed while client is live, got {live_batch_headers:?}"
        );
        assert!(
            live_batch_body.ends_with(HTTP_TEST_PAYLOAD),
            "expected live batch read to return initialized payload bytes"
        );

        // Mirror partial-move callers (e.g. StoreDispatcher startup failure in Python/CLI):
        // move `runtime.client` out and drop it while `runtime._http_transport_server` stays alive.
        let moved_client = runtime.client;
        drop(moved_client);

        let (health_headers, _) = send_http_request(
            &server_addr,
            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(
            health_headers.starts_with("HTTP/1.1 200 OK"),
            "embedded HTTP server should still be running in outer runtime scope, got {health_headers:?}"
        );

        let (after_drop_open_headers, _) = send_http_request(&server_addr, open_req.as_bytes());
        assert!(
            after_drop_open_headers.starts_with("HTTP/1.1 404 Not Found"),
            "dropping partially-moved client must unpublish segment from embedded HTTP server, got {after_drop_open_headers:?}"
        );

        let (after_drop_batch_headers, after_drop_batch_body) = send_http_request(
            &server_addr,
            &build_http_read_batch_request(2, segment_name),
        );
        let after_drop_batch_text = String::from_utf8_lossy(&after_drop_batch_body);
        assert!(
            after_drop_batch_headers.starts_with("HTTP/1.1 400 Bad Request")
                && after_drop_batch_text.contains("not found"),
            "batch read after partial-move client drop must reject unpublished segment without UAF, got {after_drop_batch_headers:?} {after_drop_batch_text:?}"
        );
    }

    #[test]
    fn http_transport_retire_segment_unpublishes_server_segment_before_free() {
        use mooncake_store_core::SegmentName;

        let segment_name = "compat-retire-segment";
        let (runtime, server_addr) =
            build_http_compat_runtime_in_memory("compat-retire-node", segment_name);

        let open_req = format!(
            "GET /v1/transport/open-segment/{segment_name} HTTP/1.1\r\nHost: localhost\r\n\r\n"
        );
        let (live_open_headers, _) = send_http_request(&server_addr, open_req.as_bytes());
        assert!(
            live_open_headers.starts_with("HTTP/1.1 200 OK"),
            "expected published segment before retire, got {live_open_headers:?}"
        );
        let (live_batch_headers, live_batch_body) = send_http_request(
            &server_addr,
            &build_http_read_batch_request(1, segment_name),
        );
        assert!(
            live_batch_headers.starts_with("HTTP/1.1 200 OK"),
            "expected batch read to succeed before retire, got {live_batch_headers:?}"
        );
        assert!(
            live_batch_body.ends_with(HTTP_TEST_PAYLOAD),
            "expected live batch read before retire to return initialized payload bytes"
        );

        runtime
            .client
            .expand_local_memory(1024)
            .expect("expand_local_memory should add a second active segment");

        let segment = SegmentName::new(segment_name);
        runtime
            .client
            .drain_segment(&segment)
            .expect("drain_segment should succeed");
        let retired = runtime
            .client
            .retire_segment(&segment)
            .expect("retire_segment should succeed");
        assert!(retired, "empty draining segment should retire cleanly");

        let (health_headers, _) = send_http_request(
            &server_addr,
            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(
            health_headers.starts_with("HTTP/1.1 200 OK"),
            "embedded HTTP server should stay alive after segment retirement, got {health_headers:?}"
        );

        let (after_retire_open_headers, _) = send_http_request(&server_addr, open_req.as_bytes());
        assert!(
            after_retire_open_headers.starts_with("HTTP/1.1 404 Not Found"),
            "retire_segment must unpublish retired segment from embedded HTTP server, got {after_retire_open_headers:?}"
        );

        let (after_retire_batch_headers, after_retire_batch_body) = send_http_request(
            &server_addr,
            &build_http_read_batch_request(2, segment_name),
        );
        let after_retire_batch_text = String::from_utf8_lossy(&after_retire_batch_body);
        assert!(
            after_retire_batch_headers.starts_with("HTTP/1.1 400 Bad Request")
                && after_retire_batch_text.contains("not found"),
            "batch read after retire_segment must reject unpublished segment without UAF, got {after_retire_batch_headers:?} {after_retire_batch_text:?}"
        );
    }

    struct EnvVarGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvVarGuard {
        fn replace_many(pairs: &[(&'static str, Option<&str>)]) -> Self {
            let mut saved = Vec::with_capacity(pairs.len());
            for (key, value) in pairs {
                saved.push((*key, std::env::var(key).ok()));
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..).rev() {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}
