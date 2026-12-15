use std::collections::BTreeMap;
use std::ffi::c_void;
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mooncake_store_client::{
    record_heartbeat_health, register_debug_evict_all, stable_phase_spread_ms, DebugEvictAllResult,
    GetRequest, HealthChannel, HealthUpdate, MooncakeCompatibilityFacade, MultiBufferGetRequest,
    MultiBufferPutRequest, ObjectRef, OperationTracker, PutRequest, ReadQueryResultCache,
    ReplicationPolicy, ScratchReservation, StoreClient,
};
use mooncake_store_core::{
    ClientEpoch, ClientLease, ClientLifecycleState, ClientRuntimeId, HandoffKind, HandoffPlan,
    NamespaceScope, ObjectKey, StoreError, DEFAULT_DOMAIN, DEFAULT_OBJECT_SET,
};
use parking_lot::Mutex;
use tokio::runtime::Runtime;
use tracing::{info, warn};

use crate::config::CompatTimeoutConfig;
use crate::dummy_service::pb;
use crate::hot_cache::{HotCacheHandle, HotCacheKey, LocalHotCache};
use crate::shm::{DummyClientId, OwnedMappedRegion};

type RegionKey = (u64, u64, u64);
type RegionMap = BTreeMap<RegionKey, OwnedMappedRegion>;
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 30_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompatNamespaceScope {
    pub(crate) tenant: String,
    pub(crate) domain: String,
    pub(crate) object_set: String,
}

impl CompatNamespaceScope {
    fn rpc_scope(&self, tenant: &str) -> CompatObjectScope {
        CompatObjectScope::from_defaults(self, (!tenant.is_empty()).then(|| tenant.to_owned()))
    }

    pub fn new(
        tenant: impl Into<String>,
        domain: Option<impl Into<String>>,
        object_set: Option<impl Into<String>>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            domain: domain
                .map(Into::into)
                .unwrap_or_else(|| DEFAULT_DOMAIN.to_string()),
            object_set: object_set
                .map(Into::into)
                .unwrap_or_else(|| DEFAULT_OBJECT_SET.to_string()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompatObjectScope {
    tenant: String,
    domain: String,
    object_set: String,
}

impl CompatObjectScope {
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn domain(&self) -> &str {
        &self.domain
    }

    pub fn object_set(&self) -> &str {
        &self.object_set
    }
}

impl CompatObjectScope {
    fn from_defaults(default_scope: &CompatNamespaceScope, tenant: Option<String>) -> Self {
        Self {
            tenant: tenant.unwrap_or_else(|| default_scope.tenant.clone()),
            domain: default_scope.domain.clone(),
            object_set: default_scope.object_set.clone(),
        }
    }

    fn namespace(&self) -> NamespaceScope {
        NamespaceScope::new(&self.tenant, &self.domain, &self.object_set)
    }

    pub(crate) fn cache_namespace(&self) -> String {
        ObjectKey::from_scope(&self.namespace(), "").0
    }
}

fn apply_scope_to_object_ref<'a>(
    mut object: ObjectRef<'a>,
    scope: &'a CompatObjectScope,
) -> ObjectRef<'a> {
    object = object.tenant(scope.tenant.as_str());
    if scope.domain != DEFAULT_DOMAIN {
        object = object.domain(scope.domain.as_str());
    }
    if scope.object_set != DEFAULT_OBJECT_SET {
        object = object.object_set(scope.object_set.as_str());
    }
    object
}

fn apply_scope_to_get_request<'a>(
    mut request: GetRequest<'a>,
    scope: &'a CompatObjectScope,
) -> GetRequest<'a> {
    request = request.tenant(scope.tenant.as_str());
    if scope.domain != DEFAULT_DOMAIN {
        request = request.domain(scope.domain.as_str());
    }
    if scope.object_set != DEFAULT_OBJECT_SET {
        request = request.object_set(scope.object_set.as_str());
    }
    request
}

fn apply_scope_to_multi_buffer_get_request<'a>(
    mut request: MultiBufferGetRequest<'a>,
    scope: &'a CompatObjectScope,
) -> MultiBufferGetRequest<'a> {
    request = request.tenant(scope.tenant.as_str());
    if scope.domain != DEFAULT_DOMAIN {
        request = request.domain(scope.domain.as_str());
    }
    if scope.object_set != DEFAULT_OBJECT_SET {
        request = request.object_set(scope.object_set.as_str());
    }
    request
}

#[derive(Clone, Copy, Debug, Default)]
struct HeartbeatHealthState {
    consecutive_failures: u64,
    last_success_ms: u64,
}

struct HeartbeatLoopHandle {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

#[derive(Clone)]
struct HealthPublisher {
    client: Arc<StoreClient>,
    health: Arc<HealthChannel>,
    closed: Arc<AtomicBool>,
    health_inflight: Arc<AtomicBool>,
    health_timeout: Duration,
    runtime: String,
    executor: Arc<Runtime>,
    heartbeat_health: Arc<Mutex<HeartbeatHealthState>>,
}

// Workers share a StoreClient, but each has its own SHM region. Fan out
// invalidations without keeping a stopped worker's mapping alive.
#[derive(Default)]
struct HotCacheGroup {
    members: Mutex<Vec<Weak<LocalHotCache>>>,
}

impl HotCacheGroup {
    fn register(&self, cache: &Arc<LocalHotCache>) {
        let mut members = self.members.lock();
        members.retain(|member| member.strong_count() != 0);
        members.push(Arc::downgrade(cache));
    }

    fn live(&self) -> Vec<Arc<LocalHotCache>> {
        let mut caches = Vec::new();
        self.members.lock().retain(|member| {
            if let Some(cache) = member.upgrade() {
                caches.push(cache);
                true
            } else {
                false
            }
        });
        caches
    }

    fn invalidate_keys(
        &self,
        defaults: &CompatNamespaceScope,
        tenant: Option<String>,
        keys: impl ExactSizeIterator<Item = String>,
    ) {
        if keys.len() == 0 {
            return;
        }
        let caches = self.live();
        if caches.is_empty() {
            return;
        }
        let namespace = CompatObjectScope::from_defaults(defaults, tenant).cache_namespace();
        for key in keys {
            let key = HotCacheKey::new(namespace.clone(), key);
            for cache in &caches {
                cache.invalidate(&key);
            }
        }
    }

    fn invalidate(&self, scope: &CompatObjectScope, key: &str) {
        let caches = self.live();
        if caches.is_empty() {
            return;
        }
        let key = HotCacheKey::new(scope.cache_namespace(), key);
        for cache in caches {
            cache.invalidate(&key);
        }
    }

    fn evict_all(&self, client: &StoreClient) -> Result<DebugEvictAllResult, StoreError> {
        let result = client.debug_evict_all()?;
        // Even a partial eviction can remove replicas from any tenant.
        for cache in self.live() {
            cache.clear();
        }
        Ok(result)
    }
}

pub struct StoreDispatcher {
    client: Arc<StoreClient>,
    health: Arc<HealthChannel>,
    regions: Arc<Mutex<RegionMap>>,
    closed: Arc<AtomicBool>,
    health_inflight: Arc<AtomicBool>,
    heartbeat_loop: Arc<Mutex<Option<HeartbeatLoopHandle>>>,
    request_timeout: Duration,
    registration_timeout_override: Option<Duration>,
    startup_timeout: Duration,
    health_timeout: Duration,
    runtime: String,
    executor: Arc<Runtime>,
    heartbeat_health: Arc<Mutex<HeartbeatHealthState>>,
    hot_cache: Option<Arc<LocalHotCache>>,
    cache_group: Arc<HotCacheGroup>,
    #[cfg_attr(not(test), allow(dead_code))]
    compat_scope: String,
    default_scope: CompatNamespaceScope,
}

impl StoreDispatcher {
    pub fn spawn(client: StoreClient, _thread_name: impl Into<String>) -> Result<Self, StoreError> {
        Self::spawn_with_timeout_config(client, _thread_name, CompatTimeoutConfig::from_env())
    }

    pub fn spawn_with_heartbeat_timeout(
        client: StoreClient,
        _thread_name: impl Into<String>,
        heartbeat_timeout: Duration,
    ) -> Result<Self, StoreError> {
        let timeouts = CompatTimeoutConfig::from_env().with_heartbeat_timeout(heartbeat_timeout);
        Self::spawn_with_timeout_config(client, _thread_name, timeouts)
    }

    pub fn spawn_with_timeouts(
        client: StoreClient,
        _thread_name: impl Into<String>,
        request_timeout: Duration,
        heartbeat_timeout: Duration,
    ) -> Result<Self, StoreError> {
        let timeouts = CompatTimeoutConfig::from_env()
            .with_request_timeout(request_timeout)
            .with_heartbeat_timeout(heartbeat_timeout);
        Self::spawn_with_timeout_config(client, _thread_name, timeouts)
    }

    pub fn spawn_with_timeout_config(
        client: StoreClient,
        _thread_name: impl Into<String>,
        timeouts: CompatTimeoutConfig,
    ) -> Result<Self, StoreError> {
        Self::spawn_with_timeout_config_and_scope(client, _thread_name, timeouts, "default")
    }

    pub fn spawn_with_timeout_config_and_scope(
        client: StoreClient,
        _thread_name: impl Into<String>,
        timeouts: CompatTimeoutConfig,
        compat_scope: impl Into<String>,
    ) -> Result<Self, StoreError> {
        let tenant = client.default_tenant().to_string();
        Self::spawn_with_timeout_config_and_namespace_scope(
            client,
            _thread_name,
            timeouts,
            compat_scope,
            CompatNamespaceScope::new(tenant, None::<String>, None::<String>),
        )
    }

    pub fn spawn_with_timeout_config_and_namespace_scope(
        client: StoreClient,
        _thread_name: impl Into<String>,
        timeouts: CompatTimeoutConfig,
        compat_scope: impl Into<String>,
        default_scope: CompatNamespaceScope,
    ) -> Result<Self, StoreError> {
        Self::new_with_shared_client(
            Arc::new(client),
            Arc::default(),
            timeouts,
            compat_scope.into(),
            default_scope,
        )
    }

    pub(crate) fn fork_with_scope(
        &self,
        compat_scope: impl Into<String>,
    ) -> Result<Self, StoreError> {
        Self::new_with_shared_client(
            self.client.clone(),
            self.cache_group.clone(),
            CompatTimeoutConfig {
                request_timeout: self.request_timeout,
                startup_timeout_override: self.registration_timeout_override,
                heartbeat_timeout: self.health_timeout,
                transfer_stall_timeout: CompatTimeoutConfig::from_env().transfer_stall_timeout,
                dummy_rpc_timeout: self.request_timeout,
            },
            compat_scope.into(),
            self.default_scope.clone(),
        )
    }

    fn new_with_shared_client(
        client: Arc<StoreClient>,
        cache_group: Arc<HotCacheGroup>,
        timeouts: CompatTimeoutConfig,
        compat_scope: String,
        default_scope: CompatNamespaceScope,
    ) -> Result<Self, StoreError> {
        let startup_timeout =
            timeouts.registration_timeout_for_bytes(client.local_memory_registration_bytes());
        let runtime = client.runtime_id().to_string();
        let health = Arc::new(client.health_channel());
        let hot_cache = LocalHotCache::from_env()?.map(Arc::new);
        if let Some(cache) = &hot_cache {
            cache_group.register(cache);
        }
        let evict_client = client.clone();
        let evict_caches = cache_group.clone();
        register_debug_evict_all(Arc::new(move || evict_caches.evict_all(&evict_client)));
        let executor = Arc::new(Runtime::new().map_err(|error| {
            StoreError::Transport(format!("dispatcher runtime should initialize: {error}"))
        })?);
        record_heartbeat_health(&runtime, 0, 0);
        Ok(Self {
            client,
            health,
            regions: Arc::new(Mutex::new(BTreeMap::new())),
            closed: Arc::new(AtomicBool::new(false)),
            health_inflight: Arc::new(AtomicBool::new(false)),
            heartbeat_loop: Arc::new(Mutex::new(None)),
            request_timeout: timeouts.request_timeout.max(Duration::from_millis(1)),
            registration_timeout_override: timeouts.startup_timeout_override,
            startup_timeout: startup_timeout.max(Duration::from_millis(1)),
            health_timeout: timeouts.heartbeat_timeout.max(Duration::from_millis(1)),
            runtime,
            executor,
            heartbeat_health: Arc::new(Mutex::new(HeartbeatHealthState::default())),
            hot_cache,
            cache_group,
            compat_scope,
            default_scope,
        })
    }

    pub fn start_heartbeat_loop(
        &self,
        lease_ttl_ms: u64,
        requested_interval_ms: Option<u64>,
    ) -> Result<(), StoreError> {
        let mut loop_guard = self.heartbeat_loop.lock();
        if loop_guard.is_some() {
            return Ok(());
        }

        let lease_ttl_ms = lease_ttl_ms.max(1);
        let interval_ms = effective_heartbeat_interval(
            requested_interval_ms.unwrap_or(DEFAULT_HEARTBEAT_INTERVAL_MS),
            lease_ttl_ms,
        );
        let initial_delay_ms = initial_heartbeat_delay_ms(&self.runtime, interval_ms);
        let stop = Arc::new(AtomicBool::new(false));
        let publisher = self.health_publisher();
        let thread_stop = stop.clone();
        let thread_name = format!("{}-heartbeat", self.runtime.replace(':', "-"));
        let thread = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                run_heartbeat_loop(
                    publisher,
                    thread_stop,
                    lease_ttl_ms,
                    interval_ms,
                    initial_delay_ms,
                );
            })
            .map_err(|error| {
                StoreError::Transport(format!("store dispatcher heartbeat thread failed: {error}"))
            })?;

        *loop_guard = Some(HeartbeatLoopHandle { stop, thread });
        Ok(())
    }

    pub fn stop_heartbeat_loop(&self) {
        let Some(handle) = self.heartbeat_loop.lock().take() else {
            return;
        };
        handle.stop.store(true, Ordering::SeqCst);
        let _ = handle.thread.join();
    }

    pub fn register_local_memory(&self) -> Result<(), StoreError> {
        let result =
            self.run_with_timeout("startup registration", self.startup_timeout, |client| {
                client.register_local_memory()
            });
        if result.is_ok() {
            let state = self.run(|client| Ok::<_, StoreError>(client.lifecycle_state()))?;
            self.health.sync_state(state);
        }
        result
    }

    pub fn heartbeat(&self, expires_at_ms: u64) -> Result<(), StoreError> {
        let _ = self.client.flush_due_reclaims();
        self.health_publisher().heartbeat(expires_at_ms)
    }

    pub fn activate(&self) -> Result<(), StoreError> {
        let update = self.prepare_state_update(ClientLifecycleState::Active, "activate");
        self.run_health_update("state update publish", update)
    }

    pub fn enter_standby(&self) -> Result<(), StoreError> {
        let update = self.prepare_state_update(ClientLifecycleState::Standby, "enter_standby");
        self.run_health_update("state update publish", update)
    }

    pub fn enter_draining(&self) -> Result<(), StoreError> {
        let update = self.prepare_state_update(ClientLifecycleState::Draining, "enter_draining");
        self.run_health_update("state update publish", update)
    }

    pub fn enter_offline(&self) -> Result<(), StoreError> {
        let update = self.prepare_state_update(ClientLifecycleState::Offline, "enter_offline");
        self.run_health_update("state update publish", update)
    }

    pub fn plan_handoff(
        &self,
        successor_epoch: ClientEpoch,
        kind: HandoffKind,
        barrier_version: u64,
        created_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<HandoffPlan, StoreError> {
        self.run(move |client| {
            client.plan_handoff(
                successor_epoch,
                kind,
                barrier_version,
                created_at_ms,
                deadline_ms,
            )
        })
    }

    pub fn activate_if_targeted_handoff(&self) -> Result<Option<HandoffPlan>, StoreError> {
        let current_state = self.health.snapshot_lease().state;
        let Some(plan) =
            self.run(move |client| client.targeted_handoff_plan_for_state(current_state))?
        else {
            return Ok(None);
        };
        self.activate()?;
        Ok(Some(plan))
    }

    pub fn find_hot_upgrade_successor(&self) -> Result<Option<ClientLease>, StoreError> {
        self.run(|client| client.find_hot_upgrade_successor())
    }

    pub fn runtime_state(
        &self,
        runtime: ClientRuntimeId,
    ) -> Result<Option<ClientLifecycleState>, StoreError> {
        self.run(move |client| client.runtime_state(&runtime))
    }

    pub fn flush_pending_cold_tier_offloads(&self) {
        let _ = self.run(|client| {
            client.flush_pending_cold_tier_offloads();
            Ok(())
        });
    }

    pub fn evacuate_owned_replicas(&self) -> Result<usize, StoreError> {
        if self.health.snapshot_lease().state != ClientLifecycleState::Draining {
            self.enter_draining()?;
        }
        self.run(|client| client.evacuate_owned_replicas_when_draining())
    }

    pub fn evacuate_owned_replicas_to_runtime(
        &self,
        runtime: ClientRuntimeId,
    ) -> Result<usize, StoreError> {
        if self.health.snapshot_lease().state != ClientLifecycleState::Draining {
            self.enter_draining()?;
        }
        self.run(move |client| client.evacuate_owned_replicas_to_runtime_when_draining(&runtime))
    }

    pub fn register_buffer(&self, base_ptr: usize, len: usize) -> Result<(), StoreError> {
        let timeout = self.registration_timeout_for_bytes(len);
        self.run_with_timeout("buffer registration", timeout, move |client| {
            client.register_buffer(base_ptr as *mut c_void, len)
        })
    }

    pub fn unregister_buffer(&self, base_ptr: usize, len: Option<usize>) -> Result<(), StoreError> {
        let len = match len {
            Some(len) => len,
            None => {
                self.run(move |client| client.registered_buffer_size(base_ptr as *mut c_void))?
            }
        };
        let timeout = self.registration_timeout_for_bytes(len);
        self.run_with_timeout("buffer unregistration", timeout, move |client| {
            client.unregister_buffer(base_ptr as *mut c_void, len)
        })
    }

    pub async fn unregister_buffer_async(
        &self,
        base_ptr: usize,
        len: usize,
    ) -> Result<(), StoreError> {
        let timeout = self.registration_timeout_for_bytes(len);
        self.run_async_with_timeout("buffer unregistration", timeout, move |client| {
            client.unregister_buffer(base_ptr as *mut c_void, len)
        })
        .await
    }

    pub fn local_scratch_capacity_bytes(&self) -> Result<usize, StoreError> {
        self.run(|client| Ok(client.local_scratch_capacity_bytes()))
    }

    pub fn plan_local_scratch(&self, len: usize) -> Result<ScratchReservation, StoreError> {
        self.run(move |client| client.plan_local_scratch(len))
    }

    pub(crate) fn registration_timeout_for_bytes(&self, registration_bytes: usize) -> Duration {
        self.registration_timeout_override.unwrap_or_else(|| {
            CompatTimeoutConfig::default_registration_timeout_for_bytes(registration_bytes as u64)
        })
    }

    pub fn run<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&StoreClient) -> Result<T, StoreError> + Send + 'static,
    {
        self.executor.block_on(self.run_async(f))
    }

    pub(crate) fn run_with_timeout<T, F>(
        &self,
        context: &'static str,
        timeout: Duration,
        f: F,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&StoreClient) -> Result<T, StoreError> + Send + 'static,
    {
        self.executor
            .block_on(self.run_async_with_timeout(context, timeout, f))
    }

    pub(crate) async fn run_async<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&StoreClient) -> Result<T, StoreError> + Send + 'static,
    {
        self.run_async_with_timeout("request execution", self.request_timeout, f)
            .await
    }

    pub(crate) async fn run_async_with_timeout<T, F>(
        &self,
        context: &'static str,
        timeout: Duration,
        f: F,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&StoreClient) -> Result<T, StoreError> + Send + 'static,
    {
        self.ensure_open()?;
        let closed = self.closed.clone();
        let client = self.client.clone();
        self.await_blocking_with_timeout(context, timeout, move || {
            if closed.load(Ordering::SeqCst) {
                return Err(dispatcher_stopped());
            }
            f(client.as_ref())
        })
        .await
    }

    pub(crate) fn install_region(
        &self,
        client_id: DummyClientId,
        region_id: u64,
        mapped: OwnedMappedRegion,
    ) -> Option<OwnedMappedRegion> {
        self.regions
            .lock()
            .insert(region_key(client_id, region_id), mapped)
    }

    pub(crate) fn take_region(
        &self,
        client_id: DummyClientId,
        region_id: u64,
    ) -> Option<OwnedMappedRegion> {
        self.regions
            .lock()
            .remove(&region_key(client_id, region_id))
    }

    pub(crate) fn hot_cache_fd(&self) -> Result<Option<(OwnedFd, usize)>, StoreError> {
        match self.hot_cache.as_ref() {
            Some(cache) => cache.duplicate_shm_fd(),
            None => Ok(None),
        }
    }

    pub(crate) fn acquire_hot_cache(
        &self,
        request: pb::HotCacheAcquireRequest,
    ) -> pb::HotCacheAcquireReply {
        acquire_hot_cache_reply(self.hot_cache.as_ref(), &self.default_scope, request)
    }

    pub(crate) fn batch_acquire_hot_cache(
        &self,
        request: pb::BatchHotCacheAcquireRequest,
    ) -> pb::BatchHotCacheAcquireReply {
        let items = request
            .objects
            .into_iter()
            .map(|object| {
                self.acquire_hot_cache(pb::HotCacheAcquireRequest {
                    key: object.key,
                    tenant: object.tenant,
                })
            })
            .collect();
        pb::BatchHotCacheAcquireReply { items }
    }

    pub(crate) fn release_hot_cache(&self, request: pb::HotCacheReleaseRequest) -> i32 {
        let Some(cache) = self.hot_cache.as_ref() else {
            return -1;
        };
        cache.release(HotCacheHandle {
            block_id: request.block_id,
            generation: request.generation,
            offset: 0,
            len: 0,
        });
        0
    }

    pub(crate) fn batch_release_hot_cache(&self, request: pb::BatchHotCacheReleaseRequest) -> i32 {
        let Some(cache) = self.hot_cache.as_ref() else {
            return -1;
        };
        for handle in request.handles {
            cache.release(HotCacheHandle {
                block_id: handle.block_id,
                generation: handle.generation,
                offset: 0,
                len: 0,
            });
        }
        0
    }

    pub fn get_value(&self, key: String, tenant: Option<String>) -> Result<Vec<u8>, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.object_scope(tenant);
        self.run(move |client| execute_get_value(client, hot_cache.as_ref(), scope, key))
    }

    pub fn batch_get_values(
        &self,
        keys: Vec<String>,
        tenant: Option<String>,
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.object_scope(tenant);
        self.run(move |client| execute_batch_get_values(client, hot_cache.as_ref(), scope, keys))
    }

    pub fn get_into_buffer(
        &self,
        key: String,
        tenant: Option<String>,
        buffer_ptr: usize,
        size: usize,
    ) -> Result<usize, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.object_scope(tenant);
        self.run(move |client| {
            execute_get_into_value(client, hot_cache.as_ref(), scope, key, buffer_ptr, size)
        })
    }

    pub fn batch_get_into_buffers(
        &self,
        items: Vec<(String, usize, usize)>,
        tenant: Option<String>,
    ) -> Result<Vec<i64>, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.object_scope(tenant);
        self.run(move |client| {
            execute_batch_get_values_into(client, hot_cache.as_ref(), scope, items)
        })
    }

    pub fn batch_get_into_multi_buffers_raw(
        &self,
        keys: Vec<String>,
        all_buffer_ptrs: Vec<Vec<usize>>,
        all_sizes: Vec<Vec<usize>>,
        tenant: Option<String>,
    ) -> Result<Vec<i64>, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.object_scope(tenant);
        self.run(move |client| {
            execute_batch_get_values_into_multi(
                client,
                hot_cache.as_ref(),
                scope,
                keys,
                all_buffer_ptrs,
                all_sizes,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_into_ranges(
        &self,
        buffer_ptrs: Vec<usize>,
        buffer_sizes: Vec<usize>,
        all_keys: Vec<Vec<String>>,
        all_dst_offsets: Vec<Vec<Vec<usize>>>,
        all_src_offsets: Vec<Vec<Vec<usize>>>,
        all_sizes: Vec<Vec<Vec<usize>>>,
        tenant: Option<String>,
    ) -> Result<Vec<Vec<Vec<i64>>>, StoreError> {
        self.get_into_ranges_with_query_cache(
            buffer_ptrs,
            buffer_sizes,
            all_keys,
            all_dst_offsets,
            all_src_offsets,
            all_sizes,
            tenant,
            None,
        )
    }

    pub fn batch_query_read_cache(
        &self,
        keys: Vec<String>,
        tenant: Option<String>,
    ) -> Result<ReadQueryResultCache, StoreError> {
        let scope = self.object_scope(tenant);
        self.run(move |client| {
            let key_refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
            client.batch_query_read_cache_in_scope(&scope.namespace(), &key_refs)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_into_ranges_with_query_cache(
        &self,
        buffer_ptrs: Vec<usize>,
        buffer_sizes: Vec<usize>,
        all_keys: Vec<Vec<String>>,
        all_dst_offsets: Vec<Vec<Vec<usize>>>,
        all_src_offsets: Vec<Vec<Vec<usize>>>,
        all_sizes: Vec<Vec<Vec<usize>>>,
        tenant: Option<String>,
        query_cache: Option<ReadQueryResultCache>,
    ) -> Result<Vec<Vec<Vec<i64>>>, StoreError> {
        let scope = self.object_scope(tenant);
        self.run(move |client| {
            Ok(execute_get_into_ranges(
                client,
                scope,
                &buffer_ptrs,
                &buffer_sizes,
                &all_keys,
                &all_dst_offsets,
                &all_src_offsets,
                &all_sizes,
                query_cache.as_ref(),
            ))
        })
    }

    pub fn invalidate_key(&self, key: String, tenant: Option<String>) {
        self.cache_group
            .invalidate_keys(&self.default_scope, tenant, std::iter::once(key));
    }

    pub fn invalidate_keys(&self, keys: Vec<String>, tenant: Option<String>) {
        self.cache_group
            .invalidate_keys(&self.default_scope, tenant, keys.into_iter());
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn hot_cache_contains_for_test(&self, tenant: &str, key: &str) -> bool {
        let scope = self.object_scope(Some(tenant.to_string()));
        self.hot_cache
            .as_ref()
            .is_some_and(|cache| cache.contains(&HotCacheKey::new(scope.cache_namespace(), key)))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn hot_cache_contains_in_scope_for_test(
        &self,
        scope: &str,
        tenant: &str,
        key: &str,
    ) -> bool {
        scope == self.compat_scope && self.hot_cache_contains_for_test(tenant, key)
    }

    pub async fn put(&self, request: pb::PutRequest) -> Result<i32, StoreError> {
        let cache_group = self.cache_group.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| Ok(execute_put(client, &cache_group, scope, request)))
            .await
    }

    pub async fn get(&self, request: pb::GetRequest) -> Result<pb::GetReply, StoreError> {
        let hot_cache = self.hot_cache.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| Ok(execute_get(client, hot_cache.as_ref(), scope, request)))
            .await
    }

    pub async fn batch_is_exist(
        &self,
        request: pb::BatchIsExistRequest,
    ) -> Result<Vec<i32>, StoreError> {
        let defaults = self.default_scope.clone();
        self.run_async(move |client| Ok(execute_batch_is_exist(client, &defaults, request)))
            .await
    }

    pub async fn batch_put_from(
        &self,
        request: pb::BatchPutFromRequest,
    ) -> Result<Vec<i32>, StoreError> {
        let regions = self.regions.clone();
        let cache_group = self.cache_group.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_batch_put_from(
                client,
                &cache_group,
                scope,
                &regions,
                request,
            ))
        })
        .await
    }

    pub async fn batch_put_from_multi_buffers(
        &self,
        request: pb::BatchPutFromMultiBuffersRequest,
    ) -> Result<Vec<i32>, StoreError> {
        let regions = self.regions.clone();
        let cache_group = self.cache_group.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_batch_put_from_multi_buffers(
                client,
                &cache_group,
                scope,
                &regions,
                request,
            ))
        })
        .await
    }

    pub async fn batch_get_into(
        &self,
        request: pb::BatchGetIntoRequest,
    ) -> Result<Vec<i64>, StoreError> {
        let regions = self.regions.clone();
        let hot_cache = self.hot_cache.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_batch_get_into(
                client,
                hot_cache.as_ref(),
                scope,
                &regions,
                request,
            ))
        })
        .await
    }

    pub async fn batch_get_into_multi_buffers(
        &self,
        request: pb::BatchGetIntoMultiBuffersRequest,
    ) -> Result<Vec<i64>, StoreError> {
        let regions = self.regions.clone();
        let hot_cache = self.hot_cache.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_batch_get_into_multi_buffers(
                client,
                hot_cache.as_ref(),
                scope,
                &regions,
                request,
            ))
        })
        .await
    }

    pub async fn get_into_ranges_rpc(
        &self,
        request: pb::GetIntoRangesRequest,
    ) -> Result<pb::GetIntoRangesReply, StoreError> {
        let regions = self.regions.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_get_into_ranges_rpc(
                client, scope, &regions, request,
            ))
        })
        .await
    }

    pub async fn remove(&self, request: pb::RemoveRequest) -> Result<i32, StoreError> {
        let cache_group = self.cache_group.clone();
        let scope = self.default_scope.rpc_scope(&request.tenant);
        self.run_async(move |client| {
            Ok(execute_remove(
                client,
                &cache_group,
                &scope,
                &request.key,
                request.force,
            ))
        })
        .await
    }

    pub async fn batch_remove(
        &self,
        request: pb::BatchRemoveRequest,
    ) -> Result<Vec<i32>, StoreError> {
        let cache_group = self.cache_group.clone();
        let defaults = self.default_scope.clone();
        self.run_async(move |client| {
            Ok(execute_batch_remove(
                client,
                &cache_group,
                &defaults,
                request,
            ))
        })
        .await
    }

    pub async fn remove_all(&self, force: bool) -> Result<(i32, i64), StoreError> {
        let cache_group = self.cache_group.clone();
        self.run_async(move |client| execute_remove_all(client, &cache_group, force))
            .await
    }

    pub fn remove_all_blocking(&self, _force: bool) -> Result<(i32, i64), StoreError> {
        let result = self.debug_evict_all()?;
        Ok(remove_all_result_status(result.completed, result.evicted))
    }

    pub fn debug_evict_all(&self) -> Result<DebugEvictAllResult, StoreError> {
        let cache_group = self.cache_group.clone();
        self.run(move |client| cache_group.evict_all(client))
    }

    pub fn shutdown(&self) {
        self.stop_heartbeat_loop();
        self.closed.store(true, Ordering::SeqCst);
    }

    pub fn startup_timeout(&self) -> Duration {
        self.startup_timeout
    }

    async fn await_blocking_with_timeout<T, F>(
        &self,
        context: &'static str,
        timeout: Duration,
        f: F,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, StoreError> + Send + 'static,
    {
        /*
         * Async callers already run inside a Tokio runtime. Schedule blocking work on
         * that current runtime instead of bouncing through the dispatcher's private
         * runtime first.
         */
        let tracker = OperationTracker::new("compat_dispatcher_bridge")
            .scope(dispatcher_metric_scope(context));
        let result = match tokio::time::timeout(timeout, tokio::task::spawn_blocking(f)).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(StoreError::Transport(
                "store dispatcher worker failed".to_string(),
            )),
            Err(_) => Err(dispatcher_timeout(context, timeout)),
        };
        tracker.finish(&result, 0);
        result
    }

    fn ensure_open(&self) -> Result<(), StoreError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(dispatcher_stopped());
        }
        Ok(())
    }

    pub fn object_scope(&self, tenant: Option<String>) -> CompatObjectScope {
        CompatObjectScope::from_defaults(&self.default_scope, tenant)
    }

    fn prepare_state_update(
        &self,
        next_state: ClientLifecycleState,
        operation: &'static str,
    ) -> HealthUpdate {
        self.client.sync_lifecycle_state(next_state);
        self.health.prepare_state_update(next_state, operation)
    }

    fn run_health_update(
        &self,
        context: &'static str,
        update: HealthUpdate,
    ) -> Result<(), StoreError> {
        run_health_update(
            self.closed.as_ref(),
            self.health_inflight.clone(),
            self.health_timeout,
            context,
            update,
            self.executor.clone(),
        )
    }

    fn health_publisher(&self) -> HealthPublisher {
        HealthPublisher {
            client: self.client.clone(),
            health: self.health.clone(),
            closed: self.closed.clone(),
            health_inflight: self.health_inflight.clone(),
            health_timeout: self.health_timeout,
            runtime: self.runtime.clone(),
            executor: self.executor.clone(),
            heartbeat_health: self.heartbeat_health.clone(),
        }
    }
}

fn expect_exactly_one<T>(mut items: Vec<T>, operation: &str) -> Result<T, StoreError> {
    match items.len() {
        1 => Ok(items
            .pop()
            .expect("single-item vector should contain one element")),
        0 => Err(StoreError::InvalidState(format!(
            "expected exactly one {operation} result, got 0"
        ))),
        len => Err(StoreError::InvalidState(format!(
            "expected exactly one {operation} result, got {len}"
        ))),
    }
}

impl HealthPublisher {
    fn heartbeat(&self, expires_at_ms: u64) -> Result<(), StoreError> {
        let heartbeat = self.health.prepare_heartbeat(expires_at_ms);
        let recovered_from_failures = {
            let heartbeat = self.heartbeat_health.lock();
            heartbeat.consecutive_failures > 0
        };
        let result = run_health_update(
            self.closed.as_ref(),
            self.health_inflight.clone(),
            self.health_timeout,
            "heartbeat publish",
            heartbeat,
            self.executor.clone(),
        );
        match result {
            Ok(()) => {
                if recovered_from_failures {
                    if let Err(error) = self.client.repair_local_metadata_after_heartbeat_recovery()
                    {
                        self.record_heartbeat_failure();
                        return Err(error);
                    }
                }
                self.record_heartbeat_success();
                Ok(())
            }
            Err(error) => {
                self.record_heartbeat_failure();
                Err(error)
            }
        }
    }

    fn record_heartbeat_success(&self) {
        let now_ms = current_time_ms();
        let mut heartbeat = self.heartbeat_health.lock();
        heartbeat.consecutive_failures = 0;
        heartbeat.last_success_ms = now_ms;
        record_heartbeat_health(&self.runtime, 0, now_ms);
    }

    fn record_heartbeat_failure(&self) {
        let mut heartbeat = self.heartbeat_health.lock();
        heartbeat.consecutive_failures = heartbeat.consecutive_failures.saturating_add(1);
        record_heartbeat_health(
            &self.runtime,
            heartbeat.consecutive_failures,
            heartbeat.last_success_ms,
        );
    }
}

fn run_health_update(
    closed: &AtomicBool,
    inflight: Arc<AtomicBool>,
    timeout: Duration,
    context: &'static str,
    update: HealthUpdate,
    executor: Arc<Runtime>,
) -> Result<(), StoreError> {
    if closed.load(Ordering::SeqCst) {
        return Err(dispatcher_stopped());
    }
    if inflight.swap(true, Ordering::SeqCst) {
        return Err(StoreError::Transport(format!(
            "store dispatcher {context} is still in flight"
        )));
    }
    let executor_for_task = executor.clone();
    executor.block_on(async move {
        match tokio::time::timeout(
            timeout,
            executor_for_task.spawn_blocking(move || {
                let _guard = InflightGuard(inflight);
                update.publish()
            }),
        )
        .await
        {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(StoreError::Transport(format!(
                "store dispatcher worker failed: {error}"
            ))),
            Err(_) => Err(dispatcher_timeout(context, timeout)),
        }
    })
}

struct InflightGuard(Arc<AtomicBool>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl Drop for StoreDispatcher {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn scoped_put(
    client: &StoreClient,
    scope: &CompatObjectScope,
    key: &str,
    value: &[u8],
    policy: Option<ReplicationPolicy>,
) -> Result<(), StoreError> {
    let mut request = PutRequest::new(key, value).tenant(scope.tenant());
    if scope.domain != DEFAULT_DOMAIN {
        request = request.domain(scope.domain());
    }
    if scope.object_set != DEFAULT_OBJECT_SET {
        request = request.object_set(scope.object_set());
    }
    request.policy = policy;
    client.put_request(&request).map(|_| ())
}

fn execute_put(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    scope: CompatObjectScope,
    request: pb::PutRequest,
) -> i32 {
    if scoped_put(
        client,
        &scope,
        &request.key,
        &request.value,
        proto_policy(&request.replication),
    )
    .is_ok()
    {
        cache_group.invalidate(&scope, &request.key);
        0
    } else {
        -1
    }
}

fn execute_get(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    request: pb::GetRequest,
) -> pb::GetReply {
    match execute_get_value(client, hot_cache, scope, request.key) {
        Ok(value) => pb::GetReply { status: 0, value },
        Err(_) => pb::GetReply {
            status: -1,
            value: Vec::new(),
        },
    }
}

fn execute_get_value(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    key: String,
) -> Result<Vec<u8>, StoreError> {
    let cache_key = HotCacheKey::new(scope.cache_namespace(), key.clone());
    if let Some(cache) = hot_cache {
        if let Some(value) = cache.get(&cache_key) {
            return Ok(value);
        }
    }
    let object = apply_scope_to_object_ref(ObjectRef::new(key.as_str()), &scope);
    let value = expect_exactly_one(client.batch_get(&[object])?, "batch_get")?;
    insert_hot_cache(hot_cache, cache_key, &value);
    Ok(value)
}

fn execute_batch_get_values(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    keys: Vec<String>,
) -> Result<Vec<Vec<u8>>, StoreError> {
    let cache_tenant = scope.cache_namespace();
    let mut results = vec![Vec::new(); keys.len()];
    let mut misses = Vec::new();
    let mut objects = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let cache_key = HotCacheKey::new(cache_tenant.clone(), key.clone());
        if let Some(cache) = hot_cache {
            if let Some(value) = cache.get(&cache_key) {
                results[index] = value;
                continue;
            }
        }
        objects.push(apply_scope_to_object_ref(
            ObjectRef::new(key.as_str()),
            &scope,
        ));
        misses.push((index, key.clone()));
    }
    if !objects.is_empty() {
        for ((index, key), value) in misses.into_iter().zip(client.batch_get(&objects)?) {
            insert_hot_cache(
                hot_cache,
                HotCacheKey::new(cache_tenant.clone(), key.clone()),
                &value,
            );
            results[index] = value;
        }
    }
    Ok(results)
}

fn execute_get_into_value(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    key: String,
    buffer_ptr: usize,
    size: usize,
) -> Result<usize, StoreError> {
    let target = unsafe { std::slice::from_raw_parts_mut(buffer_ptr as *mut u8, size) };
    get_into_slice(client, hot_cache, &scope, &key, target)
}

fn get_into_slice(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: &CompatObjectScope,
    key: &str,
    target: &mut [u8],
) -> Result<usize, StoreError> {
    let cache_key = HotCacheKey::new(scope.cache_namespace(), key);
    if let Some(cache) = hot_cache {
        if let Some(hit) = cache.copy_into(&cache_key, target)? {
            return Ok(hit);
        }
    }
    let request = apply_scope_to_get_request(GetRequest::new(key, target), scope);
    let copied = client.get_into_request(request)?;
    insert_hot_cache(hot_cache, cache_key, &target[..copied]);
    Ok(copied)
}

fn execute_get_into_multi_value(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: &CompatObjectScope,
    key: String,
    buffer_ptrs: Vec<usize>,
    sizes: Vec<usize>,
) -> Result<usize, StoreError> {
    let mut buffers = buffer_ptrs
        .iter()
        .zip(sizes.iter())
        .map(|(buffer_ptr, size)| unsafe {
            std::slice::from_raw_parts_mut(*buffer_ptr as *mut u8, *size)
        })
        .collect::<Vec<_>>();
    get_into_slices(client, hot_cache, scope, &key, &mut buffers)
}

fn get_into_slices<'a>(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: &'a CompatObjectScope,
    key: &'a str,
    buffers: &'a mut [&'a mut [u8]],
) -> Result<usize, StoreError> {
    let cache_key = HotCacheKey::new(scope.cache_namespace(), key);
    if let Some(cache) = hot_cache {
        if let Some(hit) = cache.copy_into_multi(&cache_key, buffers)? {
            return Ok(hit);
        }
    }
    let source_ptrs = buffers
        .iter()
        .map(|buffer| (buffer.as_ptr() as usize, buffer.len()))
        .collect::<Vec<_>>();
    let copied = {
        let mut request = apply_scope_to_multi_buffer_get_request(
            MultiBufferGetRequest::new(key, buffers),
            scope,
        );
        client
            .batch_get_into_multi_buffers(std::slice::from_mut(&mut request))?
            .into_iter()
            .next()
            .unwrap_or_default()
    };
    let sources = source_ptrs
        .iter()
        .map(|(ptr, len)| unsafe { std::slice::from_raw_parts(*ptr as *const u8, *len) })
        .collect::<Vec<_>>();
    insert_hot_cache_from_slices(hot_cache, cache_key, &sources, copied);
    Ok(copied)
}

fn execute_batch_is_exist(
    client: &StoreClient,
    defaults: &CompatNamespaceScope,
    request: pb::BatchIsExistRequest,
) -> Vec<i32> {
    let scopes = request
        .objects
        .iter()
        .map(|object| defaults.rpc_scope(&object.tenant))
        .collect::<Vec<_>>();
    let refs = request
        .objects
        .iter()
        .zip(scopes.iter())
        .map(|(object, scope)| apply_scope_to_object_ref(ObjectRef::new(&object.key), scope))
        .collect::<Vec<_>>();
    client
        .batch_is_exist(&refs)
        .map(|items| items.into_iter().map(i32::from).collect())
        .unwrap_or_else(|_| vec![-1; refs.len()])
}

fn execute_batch_put_from(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    scope: CompatObjectScope,
    regions: &Arc<Mutex<RegionMap>>,
    request: pb::BatchPutFromRequest,
) -> Vec<i32> {
    let client_id = request_client_id(request.client_id_hi, request.client_id_lo);
    let policy = proto_policy(&request.replication);
    let mut statuses = Vec::with_capacity(request.items.len());
    for item in &request.items {
        let status = match item.buffer.as_ref() {
            Some(buffer) => {
                let regions = regions.lock();
                match resolve_shared_slice(&regions, client_id, buffer) {
                    Ok(payload) => {
                        let started = Instant::now();
                        let result = scoped_put(client, &scope, &item.key, payload, policy.clone());
                        if result.is_ok() {
                            0
                        } else {
                            if let Err(error) = result {
                                eprintln!(
                                    "[mooncake-store] dummy batch_put_from per-key failed runtime={} key={} bytes={} elapsed_ms={} error={}",
                                    client.runtime_id(),
                                    item.key,
                                    payload.len(),
                                    started.elapsed().as_millis(),
                                    error
                                );
                            }
                            -1
                        }
                    }
                    Err(_) => -1,
                }
            }
            None => -1,
        };
        if status == 0 {
            cache_group.invalidate(&scope, &item.key);
        }
        statuses.push(status);
    }
    statuses
}

fn execute_batch_put_from_multi_buffers(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    scope: CompatObjectScope,
    regions: &Arc<Mutex<RegionMap>>,
    request: pb::BatchPutFromMultiBuffersRequest,
) -> Vec<i32> {
    let client_id = request_client_id(request.client_id_hi, request.client_id_lo);
    let policy = proto_policy(&request.replication);
    let mut statuses = Vec::with_capacity(request.items.len());
    for item in &request.items {
        let status = match item.buffers.as_ref() {
            Some(group) => {
                let regions = regions.lock();
                let mut buffers = Vec::with_capacity(group.buffers.len());
                let mut invalid = false;
                for buffer in &group.buffers {
                    match resolve_shared_slice(&regions, client_id, buffer) {
                        Ok(slice) => buffers.push(slice),
                        Err(_) => {
                            invalid = true;
                            break;
                        }
                    }
                }
                if invalid {
                    -1
                } else {
                    let mut request =
                        MultiBufferPutRequest::new(item.key.as_str(), buffers.as_slice());
                    request = request.tenant(scope.tenant());
                    if scope.domain != DEFAULT_DOMAIN {
                        request = request.domain(scope.domain());
                    }
                    if scope.object_set != DEFAULT_OBJECT_SET {
                        request = request.object_set(scope.object_set());
                    }
                    if let Some(policy) = policy.clone() {
                        request = request.replication(policy);
                    }
                    let bytes = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
                    let started = Instant::now();
                    match client.batch_put_from_multi_buffers(std::slice::from_ref(&request)) {
                        Ok(_) => 0,
                        Err(error) => {
                            eprintln!(
                                "[mooncake-store] dummy batch_put_from_multi_buffers per-key failed runtime={} key={} bytes={} elapsed_ms={} error={}",
                                client.runtime_id(),
                                item.key,
                                bytes,
                                started.elapsed().as_millis(),
                                error
                            );
                            -1
                        }
                    }
                }
            }
            None => -1,
        };
        if status == 0 {
            cache_group.invalidate(&scope, &item.key);
        }
        statuses.push(status);
    }
    statuses
}

fn execute_batch_get_into(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    regions: &Arc<Mutex<RegionMap>>,
    request: pb::BatchGetIntoRequest,
) -> Vec<i64> {
    let client_id = request_client_id(request.client_id_hi, request.client_id_lo);
    let mut lengths = Vec::with_capacity(request.items.len());
    for item in &request.items {
        let length = match item.buffer.as_ref() {
            Some(buffer) => {
                let regions = regions.lock();
                match resolve_shared_slice_mut(&regions, client_id, buffer) {
                    Ok(target) => get_into_slice(client, hot_cache, &scope, &item.key, target)
                        .map_or(-1, |size| size as i64),
                    Err(_) => -1,
                }
            }
            None => -1,
        };
        lengths.push(length);
    }
    lengths
}

fn execute_batch_get_into_multi_buffers(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    regions: &Arc<Mutex<RegionMap>>,
    request: pb::BatchGetIntoMultiBuffersRequest,
) -> Vec<i64> {
    let client_id = request_client_id(request.client_id_hi, request.client_id_lo);
    let mut lengths = Vec::with_capacity(request.items.len());
    for item in &request.items {
        let length = match item.buffers.as_ref() {
            Some(group) => {
                let regions = regions.lock();
                let mut buffers = Vec::with_capacity(group.buffers.len());
                let mut invalid = false;
                for buffer in &group.buffers {
                    match resolve_shared_slice_mut(&regions, client_id, buffer) {
                        Ok(slice) => buffers.push(slice),
                        Err(_) => {
                            invalid = true;
                            break;
                        }
                    }
                }
                if invalid {
                    -1
                } else {
                    get_into_slices(client, hot_cache, &scope, &item.key, &mut buffers)
                        .map_or(-1, |size| size as i64)
                }
            }
            None => -1,
        };
        lengths.push(length);
    }
    lengths
}

fn execute_batch_get_values_into(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    items: Vec<(String, usize, usize)>,
) -> Result<Vec<i64>, StoreError> {
    let cache_tenant = scope.cache_namespace();
    let mut lengths = vec![-1; items.len()];
    let mut misses = Vec::new();
    for (index, (key, buffer_ptr, size)) in items.iter().enumerate() {
        let target = unsafe { std::slice::from_raw_parts_mut(*buffer_ptr as *mut u8, *size) };
        let cache_key = HotCacheKey::new(cache_tenant.clone(), key.clone());
        if let Some(cache) = hot_cache {
            if let Some(hit) = cache.copy_into(&cache_key, target)? {
                lengths[index] = hit as i64;
                continue;
            }
        }
        misses.push((index, key.clone(), *buffer_ptr, *size));
    }
    if misses.is_empty() {
        return Ok(lengths);
    }
    let mut buffers = misses
        .iter()
        .map(|(_, _, buffer_ptr, size)| unsafe {
            std::slice::from_raw_parts_mut(*buffer_ptr as *mut u8, *size)
        })
        .collect::<Vec<_>>();
    let mut requests = misses
        .iter()
        .zip(buffers.iter_mut())
        .map(|((_, key, _, _), buffer)| {
            apply_scope_to_get_request(GetRequest::new(key.as_str(), buffer), &scope)
        })
        .collect::<Vec<_>>();
    match client.batch_get_into(requests.as_mut_slice()) {
        Ok(sizes) => {
            for (((index, key, _, _), buffer), copied) in
                misses.into_iter().zip(buffers.iter()).zip(sizes)
            {
                if copied == 0 {
                    continue;
                }
                insert_hot_cache(
                    hot_cache,
                    HotCacheKey::new(cache_tenant.clone(), key),
                    &buffer[..copied],
                );
                lengths[index] = copied as i64;
            }
        }
        Err(batch_error) => {
            warn!(
                runtime = %client.runtime_id(),
                items = misses.len(),
                error = %batch_error,
                "batch_get_into failed; falling back to per-key soft misses"
            );
            for ((index, key, _, _), target) in misses.into_iter().zip(buffers) {
                let mut request =
                    apply_scope_to_get_request(GetRequest::new(key.as_str(), target), &scope);
                let result = client
                    .batch_get_into(std::slice::from_mut(&mut request))
                    .and_then(|sizes| expect_exactly_one(sizes, "batch_get_into"));
                match result {
                    Ok(copied) => {
                        insert_hot_cache(
                            hot_cache,
                            HotCacheKey::new(cache_tenant.clone(), key),
                            &target[..copied],
                        );
                        lengths[index] = copied as i64;
                    }
                    Err(error) => {
                        lengths[index] = soft_get_status(&error);
                    }
                }
            }
        }
    }
    Ok(lengths)
}

fn execute_batch_get_values_into_multi(
    client: &StoreClient,
    hot_cache: Option<&Arc<LocalHotCache>>,
    scope: CompatObjectScope,
    keys: Vec<String>,
    all_buffer_ptrs: Vec<Vec<usize>>,
    all_sizes: Vec<Vec<usize>>,
) -> Result<Vec<i64>, StoreError> {
    // Without a hot cache the whole batch can go through one data-plane call:
    // store-client then issues a single transfer batch for every key instead
    // of one submit/wait round trip per key. This is what makes multi-buffer
    // reads bandwidth-bound instead of latency-bound.
    if hot_cache.is_none() && keys.len() > 1 {
        let mut buffer_groups: Vec<Vec<&mut [u8]>> = Vec::with_capacity(keys.len());
        for (buffer_ptrs, sizes) in all_buffer_ptrs.iter().zip(all_sizes.iter()) {
            let mut buffers = Vec::with_capacity(buffer_ptrs.len());
            for (buffer_ptr, size) in buffer_ptrs.iter().zip(sizes.iter()) {
                // Safety: the Python caller owns these buffers for the duration
                // of the call; the pointer/size pairs are validated by the
                // native facade entry point.
                buffers
                    .push(unsafe { std::slice::from_raw_parts_mut(*buffer_ptr as *mut u8, *size) });
            }
            buffer_groups.push(buffers);
        }
        let mut requests = keys
            .iter()
            .zip(buffer_groups.iter_mut())
            .map(|(key, buffers)| {
                apply_scope_to_multi_buffer_get_request(
                    MultiBufferGetRequest::new(key.as_str(), buffers.as_mut_slice()),
                    &scope,
                )
            })
            .collect::<Vec<_>>();
        match client.batch_get_into_multi_buffers(requests.as_mut_slice()) {
            Ok(sizes) => return Ok(sizes.into_iter().map(|size| size as i64).collect()),
            Err(error) => {
                warn!(
                    error = %error,
                    items = requests.len(),
                    "batched multi-buffer read failed, falling back to per-key reads"
                );
            }
        }
    }
    let mut lengths = Vec::with_capacity(keys.len());
    for ((key, buffer_ptrs), sizes) in keys.into_iter().zip(all_buffer_ptrs).zip(all_sizes) {
        let copied =
            execute_get_into_multi_value(client, hot_cache, &scope, key, buffer_ptrs, sizes)
                .map(|copied| copied as i64)
                .unwrap_or_else(|error| soft_get_status(&error));
        lengths.push(copied);
    }
    Ok(lengths)
}

fn soft_get_status(error: &StoreError) -> i64 {
    match error {
        StoreError::NotFound(_) => -1,
        StoreError::InvalidState(_) => -2,
        StoreError::Metadata(_) => -3,
        StoreError::Transport(_) | StoreError::RouteCasUnknown(_) => -4,
        StoreError::Conflict(_) | StoreError::QuotaExceeded { .. } => -5,
        StoreError::StaleEpoch(_) => -6,
        StoreError::Unsupported(_) => -7,
        StoreError::Allocator(_) => -8,
        StoreError::Backpressure(_) => -9,
    }
}

fn execute_remove(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    scope: &CompatObjectScope,
    key: &str,
    force: bool,
) -> i32 {
    if client
        .remove_in_scope(&scope.namespace(), key, force)
        .is_ok()
    {
        cache_group.invalidate(scope, key);
        0
    } else {
        -1
    }
}

fn execute_batch_remove(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    defaults: &CompatNamespaceScope,
    request: pb::BatchRemoveRequest,
) -> Vec<i32> {
    request
        .objects
        .into_iter()
        .map(|obj| {
            execute_remove(
                client,
                cache_group,
                &defaults.rpc_scope(&obj.tenant),
                &obj.key,
                request.force,
            )
        })
        .collect()
}

fn execute_remove_all(
    client: &StoreClient,
    cache_group: &HotCacheGroup,
    force: bool,
) -> Result<(i32, i64), StoreError> {
    // Keep the public `force` argument for Mooncake compatibility. Store-RS
    // evict-all has one owner-local behavior and does not vary with `force`.
    let _ = force;
    let result = cache_group.evict_all(client)?;
    Ok(remove_all_result_status(result.completed, result.evicted))
}

fn remove_all_result_status(completed: bool, evicted: usize) -> (i32, i64) {
    let evicted = i64::try_from(evicted).unwrap_or(i64::MAX);
    (if completed { 0 } else { -1 }, evicted)
}

fn acquire_hot_cache_reply(
    hot_cache: Option<&Arc<LocalHotCache>>,
    defaults: &CompatNamespaceScope,
    request: pb::HotCacheAcquireRequest,
) -> pb::HotCacheAcquireReply {
    let Some(cache) = hot_cache else {
        return hot_cache_miss_reply();
    };
    let scope = defaults.rpc_scope(&request.tenant);
    let key = HotCacheKey::new(scope.cache_namespace(), request.key);
    match cache.acquire(&key) {
        Some(handle) => pb::HotCacheAcquireReply {
            status: 0,
            offset: handle.offset as u64,
            length: handle.len as u64,
            block_id: handle.block_id,
            generation: handle.generation,
        },
        None => hot_cache_miss_reply(),
    }
}

fn hot_cache_miss_reply() -> pb::HotCacheAcquireReply {
    pb::HotCacheAcquireReply {
        status: -1,
        ..Default::default()
    }
}

fn insert_hot_cache(hot_cache: Option<&Arc<LocalHotCache>>, key: HotCacheKey, value: &[u8]) {
    if let Some(cache) = hot_cache {
        let _ = cache.insert(key, value);
    }
}

fn insert_hot_cache_from_slices(
    hot_cache: Option<&Arc<LocalHotCache>>,
    key: HotCacheKey,
    sources: &[&[u8]],
    len: usize,
) {
    if let Some(cache) = hot_cache {
        let _ = cache.insert_from_slices(key, sources, len);
    }
}

fn resolve_shared_slice<'a>(
    regions: &'a RegionMap,
    client_id: DummyClientId,
    buffer: &pb::SharedBufferRef,
) -> Result<&'a [u8], StoreError> {
    let offset = usize::try_from(buffer.offset)
        .map_err(|_| StoreError::Allocator("shared buffer offset overflow".to_string()))?;
    let len = usize::try_from(buffer.length)
        .map_err(|_| StoreError::Allocator("shared buffer length overflow".to_string()))?;
    let region = regions
        .get(&region_key(client_id, buffer.region_id))
        .ok_or_else(|| StoreError::NotFound("shared region not found".to_string()))?;
    region.slice(offset, len)
}

fn resolve_shared_slice_mut<'a>(
    regions: &'a RegionMap,
    client_id: DummyClientId,
    buffer: &pb::SharedBufferRef,
) -> Result<&'a mut [u8], StoreError> {
    let offset = usize::try_from(buffer.offset)
        .map_err(|_| StoreError::Allocator("shared buffer offset overflow".to_string()))?;
    let len = usize::try_from(buffer.length)
        .map_err(|_| StoreError::Allocator("shared buffer length overflow".to_string()))?;
    let region = regions
        .get(&region_key(client_id, buffer.region_id))
        .ok_or_else(|| StoreError::NotFound("shared region not found".to_string()))?;
    region.slice_mut(offset, len)
}

fn request_client_id(high: u64, low: u64) -> DummyClientId {
    DummyClientId { high, low }
}

fn region_key(client_id: DummyClientId, region_id: u64) -> RegionKey {
    (client_id.high, client_id.low, region_id)
}

fn dispatcher_stopped() -> StoreError {
    StoreError::Transport("store dispatcher stopped".to_string())
}

fn dispatcher_timeout(context: &'static str, timeout: Duration) -> StoreError {
    StoreError::Transport(format!(
        "store dispatcher {context} timed out after {}ms",
        timeout.as_millis(),
    ))
}

fn dispatcher_metric_scope(context: &'static str) -> &'static str {
    match context {
        "request execution" => "request",
        "startup registration" => "startup",
        _ => "other",
    }
}

fn effective_heartbeat_interval(requested_ms: u64, lease_ttl_ms: u64) -> u64 {
    let interval_ms = if requested_ms == 0 || requested_ms >= lease_ttl_ms {
        (lease_ttl_ms / 3).max(1_000)
    } else {
        requested_ms
    };
    interval_ms.min(lease_ttl_ms.saturating_sub(1).max(1))
}

fn initial_heartbeat_delay_ms(runtime: &str, heartbeat_interval_ms: u64) -> u64 {
    stable_phase_spread_ms(runtime, heartbeat_interval_ms, "heartbeat")
}

fn heartbeat_retry_delay_ms(heartbeat_interval_ms: u64) -> u64 {
    heartbeat_interval_ms.clamp(500, 1_000)
}

fn run_heartbeat_loop(
    publisher: HealthPublisher,
    stop: Arc<AtomicBool>,
    lease_ttl_ms: u64,
    heartbeat_interval_ms: u64,
    initial_delay_ms: u64,
) {
    let runtime = publisher.runtime.clone();
    let mut next_heartbeat = current_time_ms().saturating_add(initial_delay_ms);
    let mut consecutive_failures: u64 = 0;
    let mut last_success_ms = current_time_ms();
    while !stop.load(Ordering::SeqCst) && !publisher.closed.load(Ordering::SeqCst) {
        let now_ms = current_time_ms();
        if now_ms >= next_heartbeat {
            match publisher.heartbeat(now_ms.saturating_add(lease_ttl_ms)) {
                Ok(()) => {
                    if consecutive_failures > 0 {
                        eprintln!(
                            "[mooncake-store] [{runtime}] heartbeat recovered after {consecutive_failures} consecutive failures"
                        );
                    }
                    consecutive_failures = 0;
                    last_success_ms = now_ms;
                    next_heartbeat = now_ms.saturating_add(heartbeat_interval_ms);
                }
                Err(error) => {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    let retry_after_ms = heartbeat_retry_delay_ms(heartbeat_interval_ms);
                    warn!(
                        runtime,
                        retry_after_ms,
                        error = %error,
                        "store dispatcher heartbeat failed"
                    );
                    let since_last_success_ms = now_ms.saturating_sub(last_success_ms);
                    if since_last_success_ms >= lease_ttl_ms {
                        eprintln!(
                            "[mooncake-store] [{runtime}] CRITICAL: heartbeat failing for {since_last_success_ms}ms \
                             (>= lease TTL {lease_ttl_ms}ms), lease may have expired. \
                             failures={consecutive_failures}, last error: {error}"
                        );
                    } else if consecutive_failures == 3
                        || (consecutive_failures > 3
                            && matches!(consecutive_failures.checked_rem(10), Some(0)))
                    {
                        eprintln!(
                            "[mooncake-store] [{runtime}] WARNING: heartbeat failed {consecutive_failures} times \
                             ({since_last_success_ms}ms since last success), error: {error}"
                        );
                    }
                    next_heartbeat = now_ms.saturating_add(retry_after_ms);
                }
            }
            continue;
        }
        let sleep_ms = next_heartbeat.saturating_sub(now_ms).clamp(1, 100);
        thread::sleep(Duration::from_millis(sleep_ms));
    }
    info!(runtime, "store dispatcher heartbeat loop stopped");
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after unix epoch")
        .as_millis() as u64
}

fn proto_policy(policy: &Option<pb::ReplicationPolicy>) -> Option<ReplicationPolicy> {
    let policy = policy.as_ref()?;
    let mut resolved = ReplicationPolicy::new()
        .prefer_local(policy.prefer_local)
        .prefer_alloc_in_same_node(policy.prefer_alloc_in_same_node)
        .with_soft_pin(policy.with_soft_pin)
        .storage_policy(mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: policy.with_hard_pin,
            group_ids: policy.group_ids.clone(),
            data_type: policy.data_type.clone(),
        })
        .replica_count(policy.replica_count.max(1) as usize);
    if !policy.preferred_segments.is_empty() {
        resolved = resolved.preferred_segments(policy.preferred_segments.clone());
    }
    if !policy.preferred_storage_owners.is_empty() {
        resolved = resolved.preferred_storage_owners(policy.preferred_storage_owners.clone());
    }
    Some(resolved)
}

const RANGE_READ_ERROR: i64 = -1;

#[allow(clippy::too_many_arguments)]
fn execute_get_into_ranges(
    client: &StoreClient,
    scope: CompatObjectScope,
    buffer_ptrs: &[usize],
    buffer_sizes: &[usize],
    all_keys: &[Vec<String>],
    all_dst_offsets: &[Vec<Vec<usize>>],
    all_src_offsets: &[Vec<Vec<usize>>],
    all_sizes: &[Vec<Vec<usize>>],
    query_cache: Option<&ReadQueryResultCache>,
) -> Vec<Vec<Vec<i64>>> {
    let buffer_count = buffer_ptrs.len();
    if buffer_count != buffer_sizes.len()
        || buffer_count != all_keys.len()
        || buffer_count != all_dst_offsets.len()
        || buffer_count != all_src_offsets.len()
        || buffer_count != all_sizes.len()
    {
        return build_range_read_error_results(buffer_count, all_keys, all_dst_offsets);
    }

    let ptrs: Vec<*mut u8> = buffer_ptrs.iter().map(|&p| p as *mut u8).collect();

    let keys_as_str: Vec<Vec<&str>> = all_keys
        .iter()
        .map(|keys| keys.iter().map(|s| s.as_str()).collect())
        .collect();
    let keys_slices: Vec<&[&str]> = keys_as_str.iter().map(|v| v.as_slice()).collect();

    let dst_slices: Vec<Vec<&[usize]>> = all_dst_offsets
        .iter()
        .map(|keys| keys.iter().map(|v| v.as_slice()).collect())
        .collect();
    let dst_refs: Vec<&[&[usize]]> = dst_slices.iter().map(|v| v.as_slice()).collect();

    let src_slices: Vec<Vec<&[usize]>> = all_src_offsets
        .iter()
        .map(|keys| keys.iter().map(|v| v.as_slice()).collect())
        .collect();
    let src_refs: Vec<&[&[usize]]> = src_slices.iter().map(|v| v.as_slice()).collect();

    let size_slices: Vec<Vec<&[usize]>> = all_sizes
        .iter()
        .map(|keys| keys.iter().map(|v| v.as_slice()).collect())
        .collect();
    let size_refs: Vec<&[&[usize]]> = size_slices.iter().map(|v| v.as_slice()).collect();

    unsafe {
        client.get_into_ranges_in_scope_with_query_cache(
            &scope.namespace(),
            &ptrs,
            buffer_sizes,
            &keys_slices,
            &dst_refs,
            &src_refs,
            &size_refs,
            query_cache,
        )
    }
}

fn execute_get_into_ranges_rpc(
    client: &StoreClient,
    scope: CompatObjectScope,
    regions: &Arc<Mutex<RegionMap>>,
    request: pb::GetIntoRangesRequest,
) -> pb::GetIntoRangesReply {
    let client_id = request_client_id(request.client_id_hi, request.client_id_lo);
    let regions = regions.lock();

    let mut buffer_ptrs = Vec::with_capacity(request.buffers.len());
    let mut buffer_sizes = Vec::with_capacity(request.buffers.len());
    let mut all_keys = Vec::with_capacity(request.buffers.len());
    let mut all_dst_offsets = Vec::with_capacity(request.buffers.len());
    let mut all_src_offsets = Vec::with_capacity(request.buffers.len());
    let mut all_sizes = Vec::with_capacity(request.buffers.len());

    for buf_group in &request.buffers {
        let (buffer_ptr, buffer_size) =
            match buf_group.buffer.as_ref().and_then(|buffer_ref| {
                resolve_shared_slice_mut(&regions, client_id, buffer_ref).ok()
            }) {
                Some(buffer_slice) => (buffer_slice.as_mut_ptr() as usize, buffer_slice.len()),
                None => (0, 0),
            };
        buffer_ptrs.push(buffer_ptr);
        buffer_sizes.push(buffer_size);
        all_keys.push(
            buf_group
                .keys
                .iter()
                .map(|key_group| key_group.key.clone())
                .collect::<Vec<_>>(),
        );
        all_dst_offsets.push(
            buf_group
                .keys
                .iter()
                .map(|key_group| {
                    key_group
                        .fragments
                        .iter()
                        .map(|fragment| fragment.dst_offset as usize)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        );
        all_src_offsets.push(
            buf_group
                .keys
                .iter()
                .map(|key_group| {
                    key_group
                        .fragments
                        .iter()
                        .map(|fragment| fragment.src_offset as usize)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        );
        all_sizes.push(
            buf_group
                .keys
                .iter()
                .map(|key_group| {
                    key_group
                        .fragments
                        .iter()
                        .map(|fragment| fragment.size as usize)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        );
    }
    let results = execute_get_into_ranges(
        client,
        scope,
        &buffer_ptrs,
        &buffer_sizes,
        &all_keys,
        &all_dst_offsets,
        &all_src_offsets,
        &all_sizes,
        None,
    );
    let buffer_results = results
        .into_iter()
        .map(|key_results| pb::BufferKeyResults {
            key_results: key_results
                .into_iter()
                .map(|fragment_results| pb::KeyFragmentResults { fragment_results })
                .collect(),
        })
        .collect();
    pb::GetIntoRangesReply { buffer_results }
}

fn build_range_read_error_results(
    buffer_count: usize,
    all_keys: &[Vec<String>],
    all_dst_offsets: &[Vec<Vec<usize>>],
) -> Vec<Vec<Vec<i64>>> {
    let mut results = Vec::with_capacity(buffer_count);
    for i in 0..buffer_count {
        let key_count = all_keys.get(i).map_or(1, |v| v.len().max(1));
        let mut key_results = Vec::with_capacity(key_count);
        for j in 0..key_count {
            let frag_count = all_dst_offsets
                .get(i)
                .and_then(|v| v.get(j))
                .map_or(1, |v| v.len().max(1));
            key_results.push(vec![RANGE_READ_ERROR; frag_count]);
        }
        results.push(key_results);
    }
    results
}

#[cfg(test)]
mod tests {
    use mooncake_store_client::StoreClient;

    use super::{remove_all_result_status, StoreDispatcher};

    #[test]
    fn dispatcher_handle_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<StoreDispatcher>();
    }

    #[test]
    fn store_client_is_send() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<StoreClient>();
    }

    #[test]
    fn hot_cache_only_rpc_treats_an_empty_tenant_as_omitted() {
        let defaults = super::CompatNamespaceScope::new("tenant", Some("domain"), Some("set"));
        assert_eq!(
            super::CompatObjectScope::from_defaults(&defaults, Some(String::new())).tenant(),
            ""
        );
        assert_eq!(defaults.rpc_scope("").tenant(), "tenant");
    }

    #[test]
    fn hot_cache_parent_batch_invalidation_keeps_worker_pin_releasable() {
        use crate::test_support::{build_client, env_test_lock, EnvVarGuard};
        use mooncake_store_client::MooncakeCompatibilityFacade;

        if !crate::test_support::in_hot_cache_test_process() {
            return;
        }
        let _guard = env_test_lock().lock();
        let _cache_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_SIZE", "8");
        let _block_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "8");
        let _use_shm = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_USE_SHM", "1");
        let parent = StoreDispatcher::spawn(build_client("worker-pin"), "worker-pin").unwrap();
        parent.register_local_memory().unwrap();
        let worker = parent.fork_with_scope("worker").unwrap();
        assert!(worker.hot_cache_fd().unwrap().is_some());
        parent
            .run(|client| {
                client.put("old", b"old")?;
                client.put("new", b"new")
            })
            .unwrap();
        let acquire = |key: &str| {
            worker.acquire_hot_cache(super::pb::HotCacheAcquireRequest {
                key: key.into(),
                tenant: String::new(),
            })
        };
        assert_eq!(worker.get_value("old".into(), None).unwrap(), b"old");
        let pin = acquire("old");
        assert_eq!(pin.status, 0);
        parent.invalidate_keys(vec!["old".into()], None);
        assert_ne!(acquire("old").status, 0);
        assert_eq!(
            worker.release_hot_cache(super::pb::HotCacheReleaseRequest {
                block_id: pin.block_id,
                generation: pin.generation,
            }),
            0
        );
        assert_eq!(worker.get_value("new".into(), None).unwrap(), b"new");
        let hit = acquire("new");
        assert_eq!(hit.status, 0);
        worker.release_hot_cache(super::pb::HotCacheReleaseRequest {
            block_id: hit.block_id,
            generation: hit.generation,
        });
    }

    #[test]
    fn hot_cache_prunes_stopped_workers_on_invalidation() {
        use crate::test_support::{bind_addr, with_shm_hot_cache};

        with_shm_hot_cache(|parent, _, _| {
            let worker =
                crate::start_dummy_store_server(parent.clone(), &bind_addr(), "second").unwrap();
            assert_eq!(parent.cache_group.live().len(), 3);
            worker.shutdown().unwrap();
            parent.invalidate_key("key".into(), None);
            assert_eq!(parent.cache_group.members.lock().len(), 2);
        });
    }

    #[test]
    fn hot_cache_remove_all_keeps_pinned_bytes_until_release() {
        use crate::hot_cache::HotCacheKey;
        use crate::test_support::{build_client, env_test_lock, EnvVarGuard};

        let _guard = env_test_lock().lock();
        let _cache_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_SIZE", "8");
        let _block_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "8");
        let _use_shm = EnvVarGuard::unset("MC_STORE_LOCAL_HOT_CACHE_USE_SHM");
        let dispatcher = StoreDispatcher::spawn(build_client("clear"), "clear").unwrap();
        let cache = dispatcher.hot_cache.as_ref().unwrap();
        let key = HotCacheKey::new(dispatcher.object_scope(None).cache_namespace(), "key");
        assert!(cache.insert(key.clone(), b"old"));
        let handle = cache.acquire(&key).unwrap();

        assert_eq!(dispatcher.remove_all_blocking(false).unwrap(), (0, 0));
        assert!(!cache.contains(&key));
        assert!(!cache.insert(key.clone(), b"new"));
        assert_eq!(cache.copy_handle_to_vec(handle).unwrap(), b"old");
        cache.release(handle);
        assert!(cache.insert(key.clone(), b"new"));
        assert_eq!(cache.get(&key).unwrap(), b"new");
    }

    #[test]
    fn remove_all_preserves_partial_eviction_count_and_reports_failure() {
        assert_eq!(remove_all_result_status(true, 7), (0, 7));
        assert_eq!(remove_all_result_status(false, 3), (-1, 3));
    }
}
