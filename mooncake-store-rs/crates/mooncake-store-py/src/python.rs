use crate::buffer_pool;

#[path = "tensor.rs"]
mod tensor;

use std::collections::{BTreeMap, HashSet};
use std::ffi::c_void;
use std::ops::Range;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use mooncake_store_client::{
    init_tracing as init_store_tracing, metrics_http_server_addr, render_prometheus_metrics,
    start_metrics_http_server, stop_metrics_http_server, MooncakeCompatibilityFacade,
    MultiBufferPutRequest, ObjectRef, OperationTracker, PutFromRequest, PutRequest,
    ReadQueryResultCache, ReplicationPolicy, RouteControlMode,
};
use mooncake_store_core::hugepage::PageMode;
use mooncake_store_core::{
    ClientLifecycleState, NamespaceScope, ObjectKey, ObjectRoute, SegmentAnnouncement, SegmentName,
    StoreError,
};
use mooncake_store_rs_runtime::{
    allocate_shared_region_with_mode, finalize_real_dispatcher_setup, free_shared_region,
    CompatNamespaceScope, CompatObjectScope, CompatRuntimeArgs, CompatSetupArgs,
    CompatTimeoutConfig, DummySession, StoreDispatcher, DEFAULT_COMPAT_WORKER_SCOPE,
};
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

enum StoreBackend {
    Real(StoreDispatcher),
    Dummy(DummySession),
}

const BATCH_PUT_FROM_FANOUT_ENV: &str = "MC_STORE_RS_PY_BATCH_PUT_FROM_FANOUT";
const DEFAULT_BATCH_PUT_FROM_FANOUT_WIDTH: usize = 1;

fn resolve_real_worker_scope(keyspace: Option<&str>, worker_scope: Option<&str>) -> String {
    if let Some(scope) = worker_scope
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
    {
        return scope.to_string();
    }
    if let Some(keyspace) = keyspace
        .map(str::trim)
        .filter(|keyspace| !keyspace.is_empty())
    {
        return keyspace.to_string();
    }
    static NEXT_WORKER_SCOPE_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_WORKER_SCOPE_ID.fetch_add(1, Ordering::Relaxed);
    if id == 1 {
        return DEFAULT_COMPAT_WORKER_SCOPE.to_string();
    }
    format!("worker-{id}")
}

fn resolve_dummy_worker_scope(keyspace: Option<&str>, worker_scope: Option<&str>) -> String {
    if let Some(scope) = worker_scope
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
    {
        return scope.to_string();
    }
    if let Some(keyspace) = keyspace
        .map(str::trim)
        .filter(|keyspace| !keyspace.is_empty())
    {
        return keyspace.to_string();
    }
    DEFAULT_COMPAT_WORKER_SCOPE.to_string()
}

impl StoreBackend {
    fn close(&self) {
        match self {
            Self::Real(dispatcher) => {
                dispatcher.stop_heartbeat_loop();
                let _ = dispatcher.enter_offline();
                dispatcher.shutdown();
            }
            Self::Dummy(dummy) => dummy.close(),
        }
    }
}

#[pyclass(name = "MooncakeDistributedStore")]
struct PyMooncakeDistributedStore {
    backend: Option<StoreBackend>,
}

#[pyclass(name = "MooncakeHostMemAllocator")]
struct PyMooncakeHostMemAllocator {
    use_hugepage: Option<bool>,
    hugepage_size: Option<usize>,
    madv_hugepage: Option<bool>,
}

#[pymethods]
impl PyMooncakeDistributedStore {
    #[new]
    fn new() -> Self {
        Self { backend: None }
    }

    /// Starts the real Store-RS runtime behind the Python compatibility facade.
    ///
    /// Positional layout:
    ///   `setup(local_hostname, transport_metadata_url, global_segment_size,
    ///          local_buffer_size, protocol, rdma_devices, metadata_url)`
    ///
    /// - `transport_metadata_url` is forwarded to the Transfer Engine only. Accepts
    ///   `redis://...` or `P2PHANDSHAKE`.
    /// - `metadata_url` is the Store-RS metadata URL. Accepts `redis://...` or
    ///   `etcd://...` and is required.
    ///
    /// Tenant-scoped routing and resource policy should be authored through
    /// `mooncake-store-rs-admin policy ...` and durable metadata. `route_topk` is
    /// accepted here as a compatibility/bootstrap fallback (tenant policy overrides it).
    /// `route_control` is a cluster-level deployment setting (not per-tenant).
    #[pyo3(signature = (
        local_hostname,
        transport_metadata_url,
        global_segment_size,
        local_buffer_size,
        protocol = "tcp",
        rdma_devices = "",
        metadata_url = "",
        *,
        stable_id = None,
        initial_state = "active",
        tenant = "default",
        domain = None,
        object_set = None,
        labels = None,
        routed_writes = false,
        replica_count = 1,
        route_topk = 2,
        keyspace = None,
        worker_scope = None,
        transport_rpc_port = None,
        transport_backend = None,
        local_segment_name = None,
        expires_at_ms = None,
        use_hugepage = None,
        hugepage_size = None,
        madv_hugepage = None,
        eviction_high_watermark_percent = None,
        eviction_low_watermark_percent = None,
        max_pending_publications = None,
        max_pending_publication_bytes = None,
        route_control = "embedded_wrh"
    ), text_signature = "(local_hostname, transport_metadata_url, global_segment_size, local_buffer_size, protocol='tcp', rdma_devices='', metadata_url='', *, stable_id=None, initial_state='active', tenant='default', domain=None, object_set=None, labels=None, routed_writes=False, replica_count=1, route_topk=2, keyspace=None, worker_scope=None, transport_rpc_port=None, transport_backend=None, local_segment_name=None, expires_at_ms=None, use_hugepage=None, hugepage_size=None, madv_hugepage=None, eviction_high_watermark_percent=None, eviction_low_watermark_percent=None, max_pending_publications=None, max_pending_publication_bytes=None, route_control='embedded_wrh')")]
    #[allow(clippy::too_many_arguments)]
    fn setup(
        &mut self,
        local_hostname: &str,
        transport_metadata_url: &str,
        global_segment_size: usize,
        local_buffer_size: usize,
        protocol: &str,
        rdma_devices: &str,
        metadata_url: &str,
        stable_id: Option<String>,
        initial_state: &str,
        tenant: &str,
        domain: Option<String>,
        object_set: Option<String>,
        labels: Option<BTreeMap<String, String>>,
        routed_writes: bool,
        replica_count: usize,
        route_topk: usize,
        keyspace: Option<String>,
        worker_scope: Option<String>,
        transport_rpc_port: Option<u16>,
        transport_backend: Option<String>,
        local_segment_name: Option<String>,
        expires_at_ms: Option<u64>,
        use_hugepage: Option<bool>,
        hugepage_size: Option<usize>,
        madv_hugepage: Option<bool>,
        eviction_high_watermark_percent: Option<u8>,
        eviction_low_watermark_percent: Option<u8>,
        max_pending_publications: Option<usize>,
        max_pending_publication_bytes: Option<u64>,
        route_control: &str,
    ) -> PyResult<i32> {
        let initial_state = parse_initial_state_arg(initial_state)?;
        let route_control = parse_route_control_arg(route_control)?;
        let worker_scope = resolve_real_worker_scope(keyspace.as_deref(), worker_scope.as_deref());
        let compat_scope = keyspace.clone().unwrap_or_else(|| "default".to_string());
        let (nof_targets, nof_replica_count) =
            run_without_gil(crate::nof::targets_from_env).map_err(store_error_to_py)?;
        let has_nof_targets = !nof_targets.is_empty();
        let runtime = CompatRuntimeArgs {
            setup: CompatSetupArgs {
                local_hostname: local_hostname.to_string(),
                transport_metadata_url: transport_metadata_url.to_string(),
                metadata_url: metadata_url.to_string(),
                global_segment_size,
                local_buffer_size,
                eviction_high_watermark_percent,
                eviction_low_watermark_percent,
                max_pending_publications,
                max_pending_publication_bytes,
                protocol: protocol.to_string(),
                _rdma_devices: rdma_devices.to_string(),
                transport_rpc_port,
                transport_backend,
                stable_id,
                tenant: tenant.to_string(),
                domain: domain.clone(),
                object_set: object_set.clone(),
                labels: labels.unwrap_or_default(),
                routed_writes,
                replica_count,
                route_topk,
                keyspace,
                expires_at_ms,
                use_hugepage,
                hugepage_size_bytes: hugepage_size,
                madv_hugepage,
                timeouts: None,
                cold_tier_targets: None,
            },
            local_segment_name,
            initial_state,
            route_control,
        }
        .build_with_nof_targets(nof_targets, nof_replica_count)
        .map_err(store_error_to_py)?;
        let stable_id = runtime.stable_id.clone();
        let lease_ttl_ms = runtime.lease_ttl_ms;
        let default_scope = CompatNamespaceScope::new(tenant.to_string(), domain, object_set);
        let dispatcher = StoreDispatcher::spawn_with_timeout_config_and_namespace_scope(
            runtime.client,
            format!("mooncake-py-dispatcher-{stable_id}-{worker_scope}"),
            CompatTimeoutConfig::from_env(),
            compat_scope,
            default_scope,
        )
        .map_err(store_error_to_py)?;
        finalize_real_dispatcher_setup(&dispatcher, initial_state, lease_ttl_ms)
            .map_err(store_error_to_py)?;
        if has_nof_targets && initial_state == ClientLifecycleState::Active {
            let timeout = dispatcher.startup_timeout();
            let result = run_without_gil(|| {
                dispatcher.run(move |client| client.wait_for_nof_targets_ready(timeout))
            });
            if let Err(error) = result {
                allow_threads_ungil(move || StoreBackend::Real(dispatcher).close());
                return Err(store_error_to_py(error));
            }
        }
        self.replace_backend(StoreBackend::Real(dispatcher));
        Ok(0)
    }

    #[pyo3(signature = (mem_pool_size, local_buffer_size, server_address, *, keyspace = None, worker_scope = None))]
    fn setup_dummy(
        &mut self,
        mem_pool_size: usize,
        local_buffer_size: usize,
        server_address: &str,
        keyspace: Option<String>,
        worker_scope: Option<String>,
    ) -> PyResult<i32> {
        let _ = (mem_pool_size, local_buffer_size);
        let worker_scope = resolve_dummy_worker_scope(keyspace.as_deref(), worker_scope.as_deref());
        let session =
            DummySession::connect(server_address, worker_scope).map_err(store_error_to_py)?;
        self.replace_backend(StoreBackend::Dummy(session));
        Ok(0)
    }

    fn close(&mut self) {
        if let Some(backend) = self.backend.take() {
            allow_threads_ungil(move || backend.close());
        }
    }

    #[pyo3(signature = (key, value, *, tenant=None, replica_count=None, preferred_segment=None, preferred_segments=None, preferred_storage_owner=None, preferred_storage_owners=None, prefer_local=true, prefer_alloc_in_same_node=false, with_soft_pin=false, group_ids=None, data_type="weight"))]
    #[allow(clippy::too_many_arguments)]
    fn _snapshot_put(
        &self,
        key: &str,
        value: Vec<u8>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
        group_ids: Option<Vec<String>>,
        data_type: &str,
    ) -> PyResult<i32> {
        let storage_policy = mooncake_store_core::ObjectStoragePolicy {
            with_hard_pin: true,
            group_ids: group_ids.unwrap_or_default(),
            data_type: data_type.to_string(),
        };
        let policy = Some(
            replication_policy(
                replica_count,
                preferred_segment,
                preferred_segments,
                preferred_storage_owner,
                preferred_storage_owners,
                prefer_local,
                prefer_alloc_in_same_node,
                with_soft_pin,
            )
            .unwrap_or_default()
            .storage_policy(storage_policy),
        );
        self.put_with_policy(key, value, tenant, policy)
    }

    #[pyo3(signature = (items, *, tenant=None, replica_count=None, preferred_segment=None, preferred_segments=None, preferred_storage_owner=None, preferred_storage_owners=None, prefer_local=true, prefer_alloc_in_same_node=false, with_soft_pin=false, group_ids=None, data_type="weight"))]
    #[allow(clippy::too_many_arguments)]
    fn _snapshot_batch_put_from(
        &self,
        py: Python<'_>,
        items: Vec<(String, usize, usize)>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
        group_ids: Option<Vec<String>>,
        data_type: &str,
    ) -> PyResult<Py<PyAny>> {
        let group_ids = group_ids.unwrap_or_default();
        if group_ids.len() != items.len() || group_ids.iter().any(String::is_empty) {
            return Err(PyValueError::new_err(
                "snapshot groups must match the write items",
            ));
        }
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        )
        .unwrap_or_default();
        let count = items.len();
        let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (index, (item, group)) in items.into_iter().zip(group_ids).enumerate() {
            groups.entry(group).or_default().push((index, item));
        }
        let mut statuses = vec![-1; count];
        for (group, members) in groups {
            let storage_policy = mooncake_store_core::ObjectStoragePolicy {
                with_hard_pin: true,
                group_ids: vec![group],
                data_type: data_type.to_string(),
            };
            let indices = members.iter().map(|(index, _)| *index).collect::<Vec<_>>();
            let items = members.into_iter().map(|(_, item)| item).collect();
            let result = self.batch_put_from_with_policy(
                py,
                items,
                tenant,
                Some(policy.clone().storage_policy(storage_policy)),
            )?;
            let results: Vec<i32> = result.bind(py).extract()?;
            if results.len() != indices.len() {
                return Err(PyRuntimeError::new_err(
                    "snapshot write status count differs",
                ));
            }
            for (index, status) in indices.into_iter().zip(results) {
                statuses[index] = status;
            }
        }
        Ok(PyList::new(py, statuses)?.into_any().unbind())
    }

    #[pyo3(signature = (
        key,
        value,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn put(
        &self,
        key: &str,
        value: Vec<u8>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<i32> {
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        self.put_with_policy(key, value, tenant, policy)
    }

    #[pyo3(signature = (key, *, tenant = None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        key: &str,
        tenant: Option<&str>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let value = match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let (status, value) =
                    run_without_gil(move || dummy.get(key, tenant)).map_err(store_error_to_py)?;
                if status != 0 {
                    return Err(PyKeyError::new_err(format!(
                        "dummy store get failed for key={key}"
                    )));
                }
                value
            }
            StoreBackend::Real(dispatcher) => run_without_gil(move || {
                dispatcher.get_value(key.to_string(), tenant.map(str::to_string))
            })
            .map_err(store_error_to_py)?,
        };
        Ok(PyBytes::new(py, &value))
    }

    #[pyo3(signature = (key, *, tenant = None))]
    fn is_exist(&self, key: &str, tenant: Option<&str>) -> PyResult<i32> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let key = key.to_string();
                let results = run_without_gil(move || dummy.batch_is_exist(&[key], tenant))
                    .map_err(store_error_to_py)?;
                match results.as_slice() {
                    [status] if *status <= 1 => Ok(*status),
                    [status] => Err(PyRuntimeError::new_err(format!(
                        "dummy batch_is_exist returned invalid status {status}"
                    ))),
                    _ => Err(PyRuntimeError::new_err(format!(
                        "dummy batch_is_exist returned {} statuses for single key",
                        results.len()
                    ))),
                }
            }
            StoreBackend::Real(dispatcher) => {
                let key = key.to_string();
                let tenant = tenant.map(str::to_string);
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let mut object = ObjectRef::new(key.as_str()).tenant(scope.tenant());
                        if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                            object = object.domain(scope.domain());
                        }
                        if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                            object = object.object_set(scope.object_set());
                        }
                        let items = client.batch_is_exist(&[object])?;
                        match items.as_slice() {
                            [exists] => Ok(i32::from(*exists)),
                            _ => Err(StoreError::InvalidState(format!(
                                "batch_is_exist returned {} statuses for single key",
                                items.len()
                            ))),
                        }
                    })
                })
                .or_else(|error| {
                    if should_soft_miss_error(&error) {
                        Ok(soft_miss_status(&error) as i32)
                    } else {
                        Err(store_error_to_py(error))
                    }
                })
            }
        }
    }

    #[pyo3(signature = (keys, *, tenant = None))]
    fn batch_is_exist(&self, keys: Vec<String>, tenant: Option<&str>) -> PyResult<Vec<i32>> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.batch_is_exist(&keys, tenant))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let item_count = keys.len();
                let tenant = tenant.map(str::to_string);
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let objects = keys
                            .iter()
                            .map(|key| {
                                let mut object =
                                    ObjectRef::new(key.as_str()).tenant(scope.tenant());
                                if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                                    object = object.domain(scope.domain());
                                }
                                if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                                    object = object.object_set(scope.object_set());
                                }
                                object
                            })
                            .collect::<Vec<_>>();
                        let items = client.batch_is_exist(&objects)?;
                        if items.len() != objects.len() {
                            return Err(StoreError::InvalidState(format!(
                                "batch_is_exist returned {} statuses for {} keys",
                                items.len(),
                                objects.len()
                            )));
                        }
                        Ok(items.into_iter().map(i32::from).collect())
                    })
                })
                .or_else(|error| {
                    if should_soft_miss_error(&error) {
                        Ok(soft_miss_exists_result(item_count, &error))
                    } else {
                        Err(store_error_to_py(error))
                    }
                })
            }
        }
    }

    fn get_hostname(&self) -> PyResult<String> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => Ok(dummy.server_addr().to_string()),
            StoreBackend::Real(dispatcher) => {
                run_without_gil(move || dispatcher.run(|client| client.get_hostname()))
                    .map_err(store_error_to_py)
            }
        }
    }

    #[pyo3(signature = (key, *, tenant = None))]
    fn get_size(&self, key: &str, tenant: Option<&str>) -> PyResult<usize> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let (status, value) =
                    run_without_gil(move || dummy.get(key, tenant)).map_err(store_error_to_py)?;
                if status != 0 {
                    return Ok(0);
                }
                Ok(value.len())
            }
            StoreBackend::Real(dispatcher) => {
                let key = key.to_string();
                let tenant = tenant.map(str::to_string);
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let mut object = ObjectRef::new(key.as_str()).tenant(scope.tenant());
                        if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                            object = object.domain(scope.domain());
                        }
                        if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                            object = object.object_set(scope.object_set());
                        }
                        client
                            .batch_get(&[object])
                            .map(|values| values.first().map(Vec::len).unwrap_or_default())
                    })
                })
                .or_else(|error| {
                    if should_soft_miss_error(&error) {
                        Ok(0)
                    } else {
                        Err(store_error_to_py(error))
                    }
                })
            }
        }
    }

    fn register_buffer(&self, buffer_ptr: usize, size: usize) -> PyResult<i32> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.register_buffer(buffer_ptr, size))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let _ = pointer_from_usize(buffer_ptr)?;
                run_without_gil(move || dispatcher.register_buffer(buffer_ptr, size))
                    .map_err(store_error_to_py)?;
                Ok(0)
            }
        }
    }

    #[pyo3(signature = (buffer_ptr, size = None))]
    fn unregister_buffer(&self, buffer_ptr: usize, size: Option<usize>) -> PyResult<i32> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.unregister_buffer(buffer_ptr, size))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let _ = pointer_from_usize(buffer_ptr)?;
                run_without_gil(move || dispatcher.unregister_buffer(buffer_ptr, size))
                    .map_err(store_error_to_py)?;
                Ok(0)
            }
        }
    }

    fn local_buffer_pool_capacity(&self) -> PyResult<usize> {
        match self.backend_ref()? {
            StoreBackend::Dummy(_) => Ok(0),
            StoreBackend::Real(dispatcher) => {
                run_without_gil(move || dispatcher.local_scratch_capacity_bytes())
                    .map_err(store_error_to_py)
            }
        }
    }

    fn local_buffer_pool_try_acquire(
        &self,
        size: usize,
    ) -> PyResult<Option<buffer_pool::LocalBufferLease>> {
        match self.backend_ref()? {
            StoreBackend::Dummy(_) => Err(PyRuntimeError::new_err(
                "BufferPool requires a real store configured with a local buffer",
            )),
            StoreBackend::Real(dispatcher) => {
                let reservation = match run_without_gil(move || dispatcher.plan_local_scratch(size))
                {
                    Ok(reservation) => reservation,
                    Err(StoreError::Allocator(message)) if message.contains("exhausted") => {
                        return Ok(None);
                    }
                    Err(error) => return Err(store_error_to_py(error)),
                };
                buffer_pool::LocalBufferLease::new(reservation, size).map(Some)
            }
        }
    }

    #[pyo3(signature = (
        key,
        buffer_ptr,
        size,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn put_from(
        &self,
        key: &str,
        buffer_ptr: usize,
        size: usize,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<i32> {
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => run_without_gil(move || {
                dummy.put_from(key, buffer_ptr, size, tenant, policy.as_ref())
            })
            .map_err(store_error_to_py),
            StoreBackend::Real(dispatcher) => {
                let _ = pointer_from_usize(buffer_ptr)?;
                let key = key.to_string();
                let tenant = tenant.map(str::to_string);
                let cache_key = key.clone();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let buffer = buffer_ptr as *const c_void;
                        let mut request =
                            PutFromRequest::new(&key, buffer, size).tenant(scope.tenant());
                        if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                            request = request.domain(scope.domain());
                        }
                        if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                            request = request.object_set(scope.object_set());
                        }
                        if let Some(policy) = policy {
                            request = request.replication(policy);
                        }
                        client.batch_put_from(&[request]).map(|_| ())
                    })
                })
                .map_err(store_error_to_py)?;
                dispatcher.invalidate_key(cache_key, cache_tenant);
                Ok(0)
            }
        }
    }

    #[pyo3(signature = (key, buffer_ptr, size, *, tenant = None))]
    fn get_into(
        &self,
        key: &str,
        buffer_ptr: usize,
        size: usize,
        tenant: Option<&str>,
    ) -> PyResult<usize> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let size = run_without_gil(move || dummy.get_into(key, buffer_ptr, size, tenant))
                    .map_err(store_error_to_py)?;
                if size < 0 {
                    return Err(PyKeyError::new_err(format!(
                        "dummy store get_into failed for key={key}"
                    )));
                }
                Ok(size as usize)
            }
            StoreBackend::Real(dispatcher) => {
                let _ = pointer_from_usize(buffer_ptr)?;
                run_without_gil(move || {
                    dispatcher.get_into_buffer(
                        key.to_string(),
                        tenant.map(str::to_string),
                        buffer_ptr,
                        size,
                    )
                })
                .map_err(store_error_to_py)
            }
        }
    }

    #[pyo3(signature = (
        buffer_ptrs,
        all_keys,
        all_dst_offsets,
        all_src_offsets,
        all_sizes,
        *,
        buffer_sizes = None,
        tenant = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn get_into_ranges(
        &self,
        buffer_ptrs: Vec<usize>,
        all_keys: Vec<Vec<String>>,
        all_dst_offsets: Vec<Vec<Vec<usize>>>,
        all_src_offsets: Vec<Vec<Vec<usize>>>,
        all_sizes: Vec<Vec<Vec<usize>>>,
        buffer_sizes: Option<Vec<usize>>,
        tenant: Option<&str>,
    ) -> PyResult<Vec<Vec<Vec<i64>>>> {
        self.get_into_ranges_internal(
            buffer_ptrs,
            all_keys,
            all_dst_offsets,
            all_src_offsets,
            all_sizes,
            buffer_sizes,
            tenant,
            None,
        )
    }

    #[pyo3(signature = (
        items,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn batch_put(
        &self,
        items: Vec<(String, Vec<u8>)>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<Vec<i32>> {
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => run_without_gil(move || {
                Ok(dummy_batch_statuses(&items, |key, value| {
                    dummy.put(key, value, tenant, policy.as_ref())
                }))
            })
            .map_err(store_error_to_py),
            StoreBackend::Real(dispatcher) => {
                let tenant = tenant.map(str::to_string);
                let cache_keys = items.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                let statuses = run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let requests = items
                            .iter()
                            .map(|(key, value)| {
                                let mut request =
                                    PutRequest::new(key, value).tenant(scope.tenant());
                                if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                                    request = request.domain(scope.domain());
                                }
                                if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                                    request = request.object_set(scope.object_set());
                                }
                                if let Some(policy) = policy.clone() {
                                    request = request.replication(policy);
                                }
                                request
                            })
                            .collect::<Vec<_>>();
                        Ok(client
                            .batch_put_statuses(&requests)
                            .into_iter()
                            .map(|status| if status.is_ok() { 0 } else { -1 })
                            .collect::<Vec<_>>())
                    })
                })
                .map_err(store_error_to_py)?;
                let successful_keys = cache_keys
                    .into_iter()
                    .zip(statuses.iter().copied())
                    .filter_map(|(key, status)| (status == 0).then_some(key))
                    .collect::<Vec<_>>();
                dispatcher.invalidate_keys(successful_keys, cache_tenant);
                Ok(statuses)
            }
        }
    }

    #[pyo3(signature = (
        items,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn batch_put_from(
        &self,
        py: Python<'_>,
        items: Vec<(String, usize, usize)>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<Py<PyAny>> {
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        self.batch_put_from_with_policy(py, items, tenant, policy)
    }

    #[pyo3(signature = (
        keys,
        buffer_ptrs,
        sizes,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn batch_put_from_raw(
        &self,
        py: Python<'_>,
        keys: Vec<String>,
        buffer_ptrs: Vec<usize>,
        sizes: Vec<usize>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<Py<PyAny>> {
        if keys.len() != buffer_ptrs.len() || keys.len() != sizes.len() {
            return Err(PyValueError::new_err(
                "keys, buffer_ptrs, and sizes must have the same length",
            ));
        }
        let items = keys
            .into_iter()
            .zip(buffer_ptrs)
            .zip(sizes)
            .map(|((key, buffer_ptr), size)| (key, buffer_ptr, size))
            .collect::<Vec<_>>();
        self.batch_put_from(
            py,
            items,
            tenant,
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        )
    }

    #[pyo3(signature = (
        items,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn batch_put_from_multi_buffers(
        &self,
        items: Vec<(String, Vec<Vec<u8>>)>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<Vec<i32>> {
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => run_without_gil(move || {
                Ok(dummy_batch_statuses(&items, |key, buffers| {
                    dummy.put(key, &buffers.concat(), tenant, policy.as_ref())
                }))
            })
            .map_err(store_error_to_py),
            StoreBackend::Real(dispatcher) => {
                let tenant = tenant.map(str::to_string);
                let cache_keys = items.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                let statuses = run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let borrowed = items
                            .iter()
                            .map(|(_, buffers)| {
                                buffers
                                    .iter()
                                    .map(|buffer| buffer.as_slice())
                                    .collect::<Vec<_>>()
                            })
                            .collect::<Vec<_>>();
                        let requests = items
                            .iter()
                            .zip(borrowed.iter())
                            .map(|((key, _), buffers)| {
                                scoped_multi_put(key, buffers, &scope, policy.clone())
                            })
                            .collect::<Vec<_>>();
                        Ok(client.batch_put_from_multi_buffers_statuses(&requests))
                    })
                })
                .map_err(store_error_to_py)?;
                Ok(finish_multi_put(
                    dispatcher,
                    cache_keys,
                    cache_tenant,
                    statuses,
                ))
            }
        }
    }

    #[pyo3(signature = (
        keys,
        all_buffer_ptrs,
        all_sizes,
        *,
        tenant = None,
        replica_count = None,
        preferred_segment = None,
        preferred_segments = None,
        preferred_storage_owner = None,
        preferred_storage_owners = None,
        prefer_local = true,
        prefer_alloc_in_same_node = false,
        with_soft_pin = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn batch_put_from_multi_buffers_raw(
        &self,
        keys: Vec<String>,
        all_buffer_ptrs: Vec<Vec<usize>>,
        all_sizes: Vec<Vec<usize>>,
        tenant: Option<&str>,
        replica_count: Option<usize>,
        preferred_segment: Option<String>,
        preferred_segments: Option<Vec<String>>,
        preferred_storage_owner: Option<String>,
        preferred_storage_owners: Option<Vec<String>>,
        prefer_local: bool,
        prefer_alloc_in_same_node: bool,
        with_soft_pin: bool,
    ) -> PyResult<Vec<i32>> {
        if keys.len() != all_buffer_ptrs.len() || keys.len() != all_sizes.len() {
            return Err(PyValueError::new_err(
                "keys, all_buffer_ptrs, and all_sizes must have the same length",
            ));
        }
        let policy = replication_policy(
            replica_count,
            preferred_segment,
            preferred_segments,
            preferred_storage_owner,
            preferred_storage_owners,
            prefer_local,
            prefer_alloc_in_same_node,
            with_soft_pin,
        );
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let items = keys
                    .iter()
                    .zip(all_buffer_ptrs.iter())
                    .zip(all_sizes.iter())
                    .map(|((key, buffer_ptrs), sizes)| {
                        if buffer_ptrs.len() != sizes.len() {
                            return Err(PyValueError::new_err(
                                "each multi-buffer pointer group must match its sizes group",
                            ));
                        }
                        Ok((
                            key.clone(),
                            buffer_ptrs
                                .iter()
                                .copied()
                                .zip(sizes.iter().copied())
                                .collect::<Vec<_>>(),
                        ))
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                run_without_gil(move || {
                    dummy.batch_put_from_multi_buffers(&items, tenant, policy.as_ref())
                })
                .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                for (buffer_ptrs, sizes) in all_buffer_ptrs.iter().zip(all_sizes.iter()) {
                    if buffer_ptrs.len() != sizes.len() {
                        return Err(PyValueError::new_err(
                            "each multi-buffer pointer group must match its sizes group",
                        ));
                    }
                    for buffer_ptr in buffer_ptrs {
                        let _ = pointer_from_usize(*buffer_ptr)?;
                    }
                }
                let tenant = tenant.map(str::to_string);
                let cache_keys = keys.clone();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                let statuses = run_without_gil(move || {
                    dispatcher.run_borrowed(move |client| {
                        let borrowed = all_buffer_ptrs
                            .iter()
                            .zip(all_sizes.iter())
                            .map(|(buffer_ptrs, sizes)| {
                                buffer_ptrs
                                    .iter()
                                    .zip(sizes.iter())
                                    .map(|(buffer_ptr, size)| unsafe {
                                        slice::from_raw_parts(*buffer_ptr as *const u8, *size)
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .collect::<Vec<_>>();
                        let requests = keys
                            .iter()
                            .zip(borrowed.iter())
                            .map(|(key, buffers)| {
                                scoped_multi_put(key, buffers, &scope, policy.clone())
                            })
                            .collect::<Vec<_>>();
                        Ok(client.batch_put_from_multi_buffers_statuses(&requests))
                    })
                })
                .map_err(store_error_to_py)?;
                Ok(finish_multi_put(
                    dispatcher,
                    cache_keys,
                    cache_tenant,
                    statuses,
                ))
            }
        }
    }

    #[pyo3(signature = (key, force = false, *, tenant = None))]
    fn remove(&self, key: &str, force: bool, tenant: Option<&str>) -> PyResult<i32> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.remove(key, tenant, force)).map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let key = key.to_string();
                let tenant = tenant.map(str::to_string);
                let cache_key = key.clone();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let mut object = ObjectRef::new(key.as_str()).tenant(scope.tenant());
                        if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                            object = object.domain(scope.domain());
                        }
                        if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                            object = object.object_set(scope.object_set());
                        }
                        client.batch_remove(&[object], force).map(|_| ())
                    })
                })
                .map_err(store_error_to_py)?;
                dispatcher.invalidate_key(cache_key, cache_tenant);
                Ok(0)
            }
        }
    }

    #[pyo3(signature = (keys, force = false, *, tenant = None))]
    fn batch_remove(
        &self,
        keys: Vec<String>,
        force: bool,
        tenant: Option<&str>,
    ) -> PyResult<Vec<i32>> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.batch_remove(&keys, tenant, force))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let key_count = keys.len();
                let tenant = tenant.map(str::to_string);
                let cache_keys = keys.clone();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                let result = run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let objects = keys
                            .iter()
                            .map(|key| {
                                let mut object =
                                    ObjectRef::new(key.as_str()).tenant(scope.tenant());
                                if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                                    object = object.domain(scope.domain());
                                }
                                if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                                    object = object.object_set(scope.object_set());
                                }
                                object
                            })
                            .collect::<Vec<_>>();
                        client.batch_remove(&objects, force).map(|_| ())
                    })
                });
                // The client removes keys in order and can fail after deleting a prefix.
                dispatcher.invalidate_keys(cache_keys, cache_tenant);
                result.map_err(store_error_to_py)?;
                Ok(vec![0; key_count])
            }
        }
    }

    #[pyo3(signature = (keys, *, tenant = None))]
    fn batch_get(
        &self,
        py: Python<'_>,
        keys: Vec<String>,
        tenant: Option<&str>,
    ) -> PyResult<Vec<Py<PyBytes>>> {
        let values = match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => run_without_gil(move || {
                let mut values = Vec::with_capacity(keys.len());
                let mut any_hit = false;
                for key in keys {
                    let (status, value) = dummy.get(&key, tenant)?;
                    match status {
                        0 => {
                            any_hit = true;
                            values.push(value);
                        }
                        // Dummy Get reserves -1 for NotFound. Other errors fail the RPC.
                        -1 => values.push(Vec::new()),
                        _ => {
                            return Err(StoreError::InvalidState(format!(
                                "unexpected dummy get status {status}"
                            )));
                        }
                    }
                }
                if !any_hit && !values.is_empty() {
                    return Err(StoreError::NotFound(
                        "no resolvable objects in batch".into(),
                    ));
                }
                Ok(values)
            })
            .map_err(store_error_to_py)?,
            StoreBackend::Real(dispatcher) => run_without_gil(move || {
                dispatcher.batch_get_values(keys, tenant.map(str::to_string))
            })
            .map_err(store_error_to_py)?,
        };
        Ok(values
            .into_iter()
            .map(|value| PyBytes::new(py, &value).unbind())
            .collect())
    }

    #[pyo3(signature = (keys, *, tenant = None))]
    fn batch_get_buffer(
        &self,
        py: Python<'_>,
        keys: Vec<String>,
        tenant: Option<&str>,
    ) -> PyResult<Vec<Py<PyBytes>>> {
        self.batch_get(py, keys, tenant)
    }

    #[pyo3(signature = (items, *, tenant = None))]
    fn batch_get_into(
        &self,
        items: Vec<(String, usize, usize)>,
        tenant: Option<&str>,
    ) -> PyResult<Vec<i64>> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.batch_get_into(&items, tenant))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                for (_, buffer_ptr, _) in &items {
                    let _ = pointer_from_usize(*buffer_ptr)?;
                }
                let item_count = items.len();
                run_without_gil(move || {
                    dispatcher.batch_get_into_buffers(items, tenant.map(str::to_string))
                })
                .or_else(|error| {
                    if should_soft_miss_error(&error) {
                        Ok(soft_miss_length_result(item_count, &error))
                    } else {
                        Err(store_error_to_py(error))
                    }
                })
            }
        }
    }

    #[pyo3(signature = (keys, buffer_ptrs, sizes, *, tenant = None))]
    fn batch_get_into_raw(
        &self,
        keys: Vec<String>,
        buffer_ptrs: Vec<usize>,
        sizes: Vec<usize>,
        tenant: Option<&str>,
    ) -> PyResult<Vec<i64>> {
        if keys.len() != buffer_ptrs.len() || keys.len() != sizes.len() {
            return Err(PyValueError::new_err(
                "keys, buffer_ptrs, and sizes must have the same length",
            ));
        }
        let items = keys
            .into_iter()
            .zip(buffer_ptrs)
            .zip(sizes)
            .map(|((key, buffer_ptr), size)| (key, buffer_ptr, size))
            .collect::<Vec<_>>();
        self.batch_get_into(items, tenant)
    }

    #[pyo3(signature = (keys, all_buffer_ptrs, all_sizes, prefer_alloc_in_same_node = false, *, tenant = None))]
    fn batch_get_into_multi_buffers(
        &self,
        keys: Vec<String>,
        all_buffer_ptrs: Vec<Vec<usize>>,
        all_sizes: Vec<Vec<usize>>,
        prefer_alloc_in_same_node: bool,
        tenant: Option<&str>,
    ) -> PyResult<Vec<i64>> {
        let _ = prefer_alloc_in_same_node;
        if keys.len() != all_buffer_ptrs.len() || keys.len() != all_sizes.len() {
            return Err(PyValueError::new_err(
                "keys, all_buffer_ptrs, and all_sizes must have the same length",
            ));
        }
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let items = keys
                    .iter()
                    .zip(all_buffer_ptrs.iter())
                    .zip(all_sizes.iter())
                    .map(|((key, buffer_ptrs), sizes)| {
                        if buffer_ptrs.len() != sizes.len() {
                            return Err(PyValueError::new_err(
                                "each multi-buffer pointer group must match its sizes group",
                            ));
                        }
                        Ok((
                            key.clone(),
                            buffer_ptrs
                                .iter()
                                .copied()
                                .zip(sizes.iter().copied())
                                .collect::<Vec<_>>(),
                        ))
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                run_without_gil(move || dummy.batch_get_into_multi_buffers(&items, tenant))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                for (buffer_ptrs, sizes) in all_buffer_ptrs.iter().zip(all_sizes.iter()) {
                    if buffer_ptrs.len() != sizes.len() {
                        return Err(PyValueError::new_err(
                            "each multi-buffer pointer group must match its sizes group",
                        ));
                    }
                    for buffer_ptr in buffer_ptrs {
                        let _ = pointer_from_usize(*buffer_ptr)?;
                    }
                }
                let item_count = keys.len();
                run_without_gil(move || {
                    dispatcher.batch_get_into_multi_buffers_raw(
                        keys,
                        all_buffer_ptrs,
                        all_sizes,
                        tenant.map(str::to_string),
                    )
                })
                .or_else(|error| {
                    if should_soft_miss_error(&error) {
                        Ok(soft_miss_length_result(item_count, &error))
                    } else {
                        Err(store_error_to_py(error))
                    }
                })
            }
        }
    }

    #[pyo3(signature = (storage_bytes))]
    fn expand_local_memory(&self, py: Python<'_>, storage_bytes: usize) -> PyResult<Py<PyAny>> {
        let dispatcher = self.real_dispatcher()?;
        let announcement = run_without_gil(move || {
            dispatcher.run(move |client| client.expand_local_memory(storage_bytes))
        })
        .map_err(store_error_to_py)?;
        segment_to_py(py, &announcement)
    }

    fn drain_segment(&self, segment_name: &str) -> PyResult<i32> {
        let segment_name = SegmentName::new(segment_name);
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.run(move |client| client.drain_segment(&segment_name)))
            .map_err(store_error_to_py)?;
        Ok(0)
    }

    fn retire_segment(&self, segment_name: &str) -> PyResult<bool> {
        let segment_name = SegmentName::new(segment_name);
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.run(move |client| client.retire_segment(&segment_name)))
            .map_err(store_error_to_py)
    }

    fn evacuate_owned_replicas(&mut self) -> PyResult<usize> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.evacuate_owned_replicas()).map_err(store_error_to_py)
    }

    fn list_segments(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.run(|client| client.list_segments()))
            .map_err(store_error_to_py)?
            .iter()
            .map(|segment| segment_to_py(py, segment))
            .collect()
    }

    /// Evict this runtime's hot replicas using the existing diagnostic drain.
    /// Callers must check completion and dropped_without_cold before treating
    /// this as a successful cold-tier handoff.
    fn debug_evict_all(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dispatcher = self.real_dispatcher()?;
        let result =
            run_without_gil(move || dispatcher.debug_evict_all()).map_err(store_error_to_py)?;
        let dict = PyDict::new(py);
        dict.set_item("completed", result.completed)?;
        dict.set_item("remaining_hot_replicas", result.remaining_hot_replicas)?;
        dict.set_item("dropped_without_cold", result.dropped_without_cold)?;
        dict.set_item("timed_out", result.timed_out)?;
        dict.set_item("stopped_reason", result.stopped_reason)?;
        dict.set_item("evicted", result.evicted)?;
        dict.set_item("last_error", result.last_error)?;
        Ok(dict.into_any().unbind())
    }

    #[pyo3(signature = (key, *, tenant = None))]
    fn query_route(
        &self,
        py: Python<'_>,
        key: &str,
        tenant: Option<&str>,
    ) -> PyResult<Option<Py<PyAny>>> {
        let key = key.to_string();
        let tenant = tenant.map(str::to_string);
        let dispatcher = self.real_dispatcher()?;
        let scope = dispatcher.object_scope(tenant);
        let route = run_without_gil(move || {
            dispatcher.run(move |client| {
                let scope = NamespaceScope::with_defaults(
                    Some(scope.tenant()),
                    Some(scope.domain()),
                    Some(scope.object_set()),
                );
                client.query_route_in_scope(&scope, &key)
            })
        })
        .map_err(store_error_to_py)?;
        route.map(|route| route_to_py(py, &route)).transpose()
    }

    fn heartbeat(&mut self, expires_at_ms: u64) -> PyResult<i32> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.heartbeat(expires_at_ms)).map_err(store_error_to_py)?;
        Ok(0)
    }

    fn activate(&mut self) -> PyResult<i32> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.activate()).map_err(store_error_to_py)?;
        Ok(0)
    }

    fn enter_standby(&mut self) -> PyResult<i32> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.enter_standby()).map_err(store_error_to_py)?;
        Ok(0)
    }

    fn enter_draining(&mut self) -> PyResult<i32> {
        let dispatcher = self.real_dispatcher()?;
        run_without_gil(move || dispatcher.enter_draining()).map_err(store_error_to_py)?;
        Ok(0)
    }

    #[pyo3(signature = (force = false))]
    fn remove_all(&self, force: bool) -> PyResult<i64> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let (status, removed) =
                    run_without_gil(move || dummy.remove_all(force)).map_err(store_error_to_py)?;
                if status != 0 {
                    return Err(PyRuntimeError::new_err("dummy remove_all failed"));
                }
                Ok(removed)
            }
            StoreBackend::Real(dispatcher) => {
                let (status, evicted) =
                    run_without_gil(move || dispatcher.remove_all_blocking(force))
                        .map_err(store_error_to_py)?;
                if status != 0 {
                    return Err(PyRuntimeError::new_err(format!(
                        "real remove_all did not complete (evicted={evicted})"
                    )));
                }
                Ok(evicted)
            }
        }
    }

    fn health_check(&self) -> PyResult<i32> {
        match self.backend.as_ref() {
            Some(StoreBackend::Dummy(dummy)) => Ok(allow_threads_ungil(|| dummy.health_check())),
            Some(StoreBackend::Real(_)) => Ok(0),
            None => Ok(1),
        }
    }

    fn metrics_text(&self) -> String {
        render_prometheus_metrics()
    }

    #[pyo3(signature = (bind_addr = "127.0.0.1:0"))]
    fn start_metrics_server(&self, bind_addr: &str) -> PyResult<String> {
        let bind_addr = bind_addr.to_string();
        run_without_gil(move || start_metrics_http_server(&bind_addr)).map_err(store_error_to_py)
    }

    fn stop_metrics_server(&self) -> PyResult<()> {
        run_without_gil(stop_metrics_http_server).map_err(store_error_to_py)
    }

    fn metrics_server_address(&self) -> Option<String> {
        metrics_http_server_addr()
    }
}

#[pyfunction]
#[pyo3(signature = (filter = None))]
fn init_tracing(filter: Option<&str>) -> PyResult<()> {
    init_store_tracing(filter).map_err(store_error_to_py)
}

#[pyfunction]
fn metrics_text() -> String {
    render_prometheus_metrics()
}

#[pyfunction]
#[pyo3(signature = (bind_addr = "127.0.0.1:0"))]
fn start_metrics_server(bind_addr: &str) -> PyResult<String> {
    let bind_addr = bind_addr.to_string();
    run_without_gil(move || start_metrics_http_server(&bind_addr)).map_err(store_error_to_py)
}

#[pyfunction]
fn stop_metrics_server() -> PyResult<()> {
    run_without_gil(stop_metrics_http_server).map_err(store_error_to_py)
}

#[pyfunction]
fn metrics_server_address() -> Option<String> {
    metrics_http_server_addr()
}

#[pymodule]
fn _store_rs(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("NOF_ENABLED", cfg!(feature = "nof-spdk"))?;
    module.add_class::<PyMooncakeDistributedStore>()?;
    module.add_class::<PyMooncakeHostMemAllocator>()?;
    module.add_class::<tensor::TensorReadResult>()?;
    buffer_pool::register_module(module)?;
    module.add_function(wrap_pyfunction!(init_tracing, module)?)?;
    module.add_function(wrap_pyfunction!(metrics_text, module)?)?;
    module.add_function(wrap_pyfunction!(start_metrics_server, module)?)?;
    module.add_function(wrap_pyfunction!(stop_metrics_server, module)?)?;
    module.add_function(wrap_pyfunction!(metrics_server_address, module)?)?;
    Ok(())
}

impl PyMooncakeDistributedStore {
    fn put_with_policy(
        &self,
        key: &str,
        value: Vec<u8>,
        tenant: Option<&str>,
        policy: Option<ReplicationPolicy>,
    ) -> PyResult<i32> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                run_without_gil(move || dummy.put(key, &value, tenant, policy.as_ref()))
                    .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let key = key.to_string();
                let tenant = tenant.map(str::to_string);
                let cache_key = key.clone();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                run_without_gil(move || {
                    dispatcher.run(move |client| {
                        let mut request = PutRequest::new(&key, &value).tenant(scope.tenant());
                        if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                            request = request.domain(scope.domain());
                        }
                        if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                            request = request.object_set(scope.object_set());
                        }
                        if let Some(policy) = policy {
                            request = request.replication(policy);
                        }
                        client.put_request(&request).map(|_| ())
                    })
                })
                .map_err(store_error_to_py)?;
                dispatcher.invalidate_key(cache_key, cache_tenant);
                Ok(0)
            }
        }
    }

    fn batch_put_from_with_policy(
        &self,
        py: Python<'_>,
        items: Vec<(String, usize, usize)>,
        tenant: Option<&str>,
        policy: Option<ReplicationPolicy>,
    ) -> PyResult<Py<PyAny>> {
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                let statuses =
                    run_without_gil(move || dummy.batch_put_from(&items, tenant, policy.as_ref()))
                        .map_err(store_error_to_py)?;
                Ok(PyList::new(py, statuses)?.into_any().unbind())
            }
            StoreBackend::Real(dispatcher) => {
                for (_, buffer_ptr, _) in &items {
                    let _ = pointer_from_usize(*buffer_ptr)?;
                }
                let tenant = tenant.map(str::to_string);
                let cache_keys = items
                    .iter()
                    .map(|(key, _, _)| key.clone())
                    .collect::<Vec<_>>();
                let cache_tenant = tenant.clone();
                let scope = dispatcher.object_scope(tenant);
                let statuses = run_without_gil(move || {
                    execute_real_batch_put_from(dispatcher, items, scope, policy)
                })
                .map_err(store_error_to_py)?;
                let successful_keys = cache_keys
                    .into_iter()
                    .zip(statuses.iter())
                    .filter_map(|(key, status)| (*status == 0).then_some(key))
                    .collect::<Vec<_>>();
                if !successful_keys.is_empty() {
                    dispatcher.invalidate_keys(successful_keys, cache_tenant);
                }
                Ok(PyList::new(py, statuses)?.into_any().unbind())
            }
        }
    }

    fn replace_backend(&mut self, backend: StoreBackend) {
        if let Some(previous) = self.backend.replace(backend) {
            allow_threads_ungil(move || previous.close());
        }
    }

    fn backend_ref(&self) -> PyResult<&StoreBackend> {
        self.backend
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("store is not set up"))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn get_into_ranges_internal(
        &self,
        buffer_ptrs: Vec<usize>,
        all_keys: Vec<Vec<String>>,
        all_dst_offsets: Vec<Vec<Vec<usize>>>,
        all_src_offsets: Vec<Vec<Vec<usize>>>,
        all_sizes: Vec<Vec<Vec<usize>>>,
        buffer_sizes: Option<Vec<usize>>,
        tenant: Option<&str>,
        query_cache: Option<ReadQueryResultCache>,
    ) -> PyResult<Vec<Vec<Vec<i64>>>> {
        let resolved_buffer_sizes =
            buffer_sizes.unwrap_or_else(|| vec![usize::MAX; buffer_ptrs.len()]);
        if resolved_buffer_sizes.len() != buffer_ptrs.len() {
            return Err(PyValueError::new_err(format!(
                "buffer_sizes length {} does not match buffer_ptrs length {}",
                resolved_buffer_sizes.len(),
                buffer_ptrs.len()
            )));
        }
        match self.backend_ref()? {
            StoreBackend::Dummy(dummy) => {
                for &ptr in &buffer_ptrs {
                    pointer_from_usize(ptr)?;
                }
                run_without_gil(move || {
                    dummy.get_into_ranges(
                        &buffer_ptrs,
                        &resolved_buffer_sizes,
                        &all_keys,
                        &all_dst_offsets,
                        &all_src_offsets,
                        &all_sizes,
                        tenant,
                    )
                })
                .map_err(store_error_to_py)
            }
            StoreBackend::Real(dispatcher) => {
                let validated: Vec<(usize, usize)> = buffer_ptrs
                    .iter()
                    .zip(resolved_buffer_sizes.iter())
                    .map(|(&ptr, &size)| {
                        pointer_from_usize(ptr)?;
                        Ok((ptr, size))
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                let ptrs = validated.iter().map(|(p, _)| *p).collect();
                let sizes = validated.iter().map(|(_, s)| *s).collect();
                run_without_gil(move || {
                    dispatcher.get_into_ranges_with_query_cache(
                        ptrs,
                        sizes,
                        all_keys,
                        all_dst_offsets,
                        all_src_offsets,
                        all_sizes,
                        tenant.map(str::to_string),
                        query_cache,
                    )
                })
                .map_err(store_error_to_py)
            }
        }
    }

    fn real_dispatcher(&self) -> PyResult<&StoreDispatcher> {
        match self.backend_ref()? {
            StoreBackend::Real(dispatcher) => Ok(dispatcher),
            StoreBackend::Dummy(_) => Err(PyRuntimeError::new_err(
                "operation is not available in dummy mode",
            )),
        }
    }
}

#[pymethods]
impl PyMooncakeHostMemAllocator {
    #[new]
    #[pyo3(signature = (use_hugepage = None, hugepage_size = None, *, madv_hugepage = None))]
    fn new(
        use_hugepage: Option<bool>,
        hugepage_size: Option<usize>,
        madv_hugepage: Option<bool>,
    ) -> Self {
        Self {
            use_hugepage,
            hugepage_size,
            madv_hugepage,
        }
    }

    fn alloc(&self, size: usize) -> PyResult<usize> {
        PageMode::resolve(self.use_hugepage, self.hugepage_size, self.madv_hugepage)
            .and_then(|page_mode| allocate_shared_region_with_mode(size, page_mode))
            .map_err(store_error_to_py)
    }

    fn free(&self, ptr: usize) -> PyResult<i32> {
        free_shared_region(ptr).map_err(store_error_to_py)?;
        Ok(0)
    }
}

fn segment_to_py(py: Python<'_>, segment: &SegmentAnnouncement) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("owner", segment.owner.storage_key())?;
    dict.set_item("segment_name", segment.segment_name.0.clone())?;
    dict.set_item("transport_endpoint", segment.transport_endpoint.clone())?;
    dict.set_item("capacity_bytes", segment.capacity_bytes)?;
    dict.set_item("used_bytes", segment.used_bytes)?;
    dict.set_item("state", format!("{:?}", segment.state))?;
    dict.set_item("alignment_bytes", segment.alignment_bytes)?;
    dict.set_item("tags", segment.tags.clone())?;
    Ok(dict.into_any().unbind())
}

fn route_to_py(py: Python<'_>, route: &ObjectRoute) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("key", route.key.0.clone())?;
    dict.set_item("version", route.version.0)?;
    dict.set_item("state", format!("{:?}", route.state))?;
    let replicas = PyList::empty(py);
    for replica in &route.replicas {
        let entry = PyDict::new(py);
        entry.set_item("owner", replica.owner.storage_key())?;
        entry.set_item("segment_name", replica.segment_name.0.clone())?;
        entry.set_item("offset", replica.offset)?;
        entry.set_item("segment_offset", replica.segment_offset)?;
        entry.set_item("length", replica.length)?;
        entry.set_item("priority", replica.priority)?;
        entry.set_item("tier", format!("{:?}", replica.tier))?;
        replicas.append(entry)?;
    }
    dict.set_item("replicas", replicas)?;
    if let Some(backing) = route.nof_backing.as_ref() {
        let nof = PyDict::new(py);
        nof.set_item("state", format!("{:?}", backing.state))?;
        nof.set_item("replica_count", backing.all_targets().count())?;
        dict.set_item("nof_backing", nof)?;
    } else {
        dict.set_item("nof_backing", py.None())?;
    }
    Ok(dict.into_any().unbind())
}

#[allow(clippy::too_many_arguments)]
fn replication_policy(
    replica_count: Option<usize>,
    preferred_segment: Option<String>,
    preferred_segments: Option<Vec<String>>,
    preferred_storage_owner: Option<String>,
    preferred_storage_owners: Option<Vec<String>>,
    prefer_local: bool,
    prefer_alloc_in_same_node: bool,
    with_soft_pin: bool,
) -> Option<ReplicationPolicy> {
    let mut policy = ReplicationPolicy::new()
        .prefer_local(prefer_local)
        .prefer_alloc_in_same_node(prefer_alloc_in_same_node)
        .with_soft_pin(with_soft_pin);
    let mut has_policy = prefer_alloc_in_same_node || with_soft_pin || !prefer_local;
    if let Some(replica_count) = replica_count {
        policy = policy.replica_count(replica_count);
        has_policy = true;
    }
    let mut combined_segments = Vec::new();
    if let Some(segment) = preferred_segment.filter(|segment| !segment.is_empty()) {
        combined_segments.push(segment);
    }
    if let Some(mut segments) = preferred_segments.filter(|segments| !segments.is_empty()) {
        combined_segments.append(&mut segments);
    }
    if !combined_segments.is_empty() {
        policy = policy.preferred_segments(combined_segments);
        has_policy = true;
    }
    let mut combined_owners = Vec::new();
    if let Some(owner) = preferred_storage_owner.filter(|owner| !owner.is_empty()) {
        combined_owners.push(owner);
    }
    if let Some(mut owners) = preferred_storage_owners.filter(|owners| !owners.is_empty()) {
        combined_owners.append(&mut owners);
    }
    if !combined_owners.is_empty() {
        policy = policy.preferred_storage_owners(combined_owners);
        has_policy = true;
    }
    has_policy.then_some(policy)
}

#[inline]
pub(crate) fn pointer_from_usize(pointer: usize) -> PyResult<*mut c_void> {
    if pointer == 0 {
        return Err(PyValueError::new_err("buffer pointer must not be null"));
    }
    Ok(pointer as *mut c_void)
}

fn scoped_multi_put<'a>(
    key: &'a str,
    buffers: &'a [&'a [u8]],
    scope: &'a CompatObjectScope,
    policy: Option<ReplicationPolicy>,
) -> MultiBufferPutRequest<'a> {
    let mut request = MultiBufferPutRequest::new(key, buffers).tenant(scope.tenant());
    if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
        request = request.domain(scope.domain());
    }
    if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
        request = request.object_set(scope.object_set());
    }
    if let Some(policy) = policy {
        request = request.replication(policy);
    }
    request
}

fn finish_multi_put(
    dispatcher: &StoreDispatcher,
    keys: Vec<String>,
    tenant: Option<String>,
    results: Vec<Result<ObjectRoute, StoreError>>,
) -> Vec<i32> {
    let mut statuses = Vec::with_capacity(keys.len());
    let mut successful_keys = Vec::with_capacity(keys.len());
    for (key, result) in keys.into_iter().zip(results) {
        if result.is_ok() {
            successful_keys.push(key);
            statuses.push(0);
        } else {
            statuses.push(-1);
        }
    }
    dispatcher.invalidate_keys(successful_keys, tenant);
    statuses
}

fn batch_put_from_fanout_width(item_count: usize) -> usize {
    if item_count <= 1 {
        return 1;
    }
    let fanout = std::env::var(BATCH_PUT_FROM_FANOUT_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_BATCH_PUT_FROM_FANOUT_WIDTH);
    item_count.min(fanout)
}

fn batch_put_from_fanout_ranges(item_count: usize, width: usize) -> Vec<Range<usize>> {
    if item_count == 0 {
        return Vec::new();
    }
    let width = width.max(1).min(item_count);
    let chunk_size = item_count.div_ceil(width);
    (0..item_count)
        .step_by(chunk_size)
        .map(|start| start..(start + chunk_size).min(item_count))
        .collect()
}

fn dummy_batch_statuses<T>(
    items: &[(String, T)],
    mut write: impl FnMut(&str, &T) -> Result<i32, StoreError>,
) -> Vec<i32> {
    let mut seen = HashSet::with_capacity(items.len());
    items
        .iter()
        .map(|(key, value)| {
            if !seen.insert(key) {
                return -1;
            }
            write(key, value).unwrap_or(-1)
        })
        .collect()
}

// Every item in a Python call shares this namespace. Filter before
// fanout so duplicate keys cannot race on different workers.
fn unique_batch_indices(
    items: &[(String, usize, usize)],
    namespace: &NamespaceScope,
) -> (Vec<usize>, Vec<ObjectKey>) {
    let mut seen = HashSet::with_capacity(items.len());
    let mut indices = Vec::with_capacity(items.len());
    let mut protected = Vec::with_capacity(items.len());
    for (index, (key, _, _)) in items.iter().enumerate() {
        if seen.insert(key) {
            indices.push(index);
            protected.push(ObjectKey::from_scope(namespace, key));
        }
    }
    (indices, protected)
}

fn execute_real_batch_put_from_shard(
    dispatcher: &StoreDispatcher,
    items: Vec<(String, usize, usize)>,
    scope: CompatObjectScope,
    policy: Option<ReplicationPolicy>,
    protected_keys: Option<std::sync::Arc<[ObjectKey]>>,
) -> Result<Vec<i32>, StoreError> {
    let item_count = items.len();
    dispatcher.run(move |client| {
        let total_bytes = items.iter().map(|(_, _, size)| *size).sum::<usize>();
        let requests = items
            .iter()
            .map(|(key, buffer_ptr, size)| {
                let mut request = PutFromRequest::new(
                    key,
                    (*buffer_ptr as *mut c_void).cast_const(),
                    *size,
                )
                .tenant(scope.tenant());
                if scope.domain() != mooncake_store_core::DEFAULT_DOMAIN {
                    request = request.domain(scope.domain());
                }
                if scope.object_set() != mooncake_store_core::DEFAULT_OBJECT_SET {
                    request = request.object_set(scope.object_set());
                }
                if let Some(policy) = policy.clone() {
                    request = request.replication(policy);
                }
                request
            })
            .collect::<Vec<_>>();
        let batch_started = Instant::now();
        let results = client.batch_put_from_statuses_with_protection(
            &requests, protected_keys.as_deref().unwrap_or_default(),
        );
        let elapsed_ms = batch_started.elapsed().as_millis();
        let mut failed = 0usize;
        let statuses = items
            .iter()
            .zip(results)
            .map(|((key, _, size), result)| match result {
                Ok(_) => 0,
                Err(error) => {
                    failed += 1;
                    eprintln!(
                        "[mooncake-store] batch_put_from per-key failed runtime={} key={} bytes={} batch_items={} batch_bytes={} elapsed_ms={} error={}",
                        client.runtime_id(),
                        key,
                        size,
                        item_count,
                        total_bytes,
                        elapsed_ms,
                        error
                    );
                    tracing::debug!(
                        key = %key,
                        error = %error,
                        "batch_put_from per-key write failed"
                    );
                    -1
                }
            })
            .collect::<Vec<_>>();
        if failed > 0 {
            tracing::debug!(
                failed,
                items = item_count,
                bytes = total_bytes,
                elapsed_ms,
                "batch_put_from completed with per-key failures"
            );
        }
        Ok(statuses)
    })
}

fn execute_real_batch_put_from(
    dispatcher: &StoreDispatcher,
    items: Vec<(String, usize, usize)>,
    scope: CompatObjectScope,
    policy: Option<ReplicationPolicy>,
) -> Result<Vec<i32>, StoreError> {
    let item_count = items.len();
    let total_bytes = items.iter().map(|(_, _, size)| *size as u64).sum::<u64>();
    let fanout_width = batch_put_from_fanout_width(item_count);
    let tracker = OperationTracker::new("py_batch_put_from_fanout")
        .scope("python_bridge")
        .input_bytes(total_bytes)
        .attribute_u64("mooncake.item_count", item_count as u64)
        .attribute_u64("mooncake.fanout_width", fanout_width as u64);
    if fanout_width <= 1 {
        let result = execute_real_batch_put_from_shard(dispatcher, items, scope, policy, None);
        tracker.finish(
            &result,
            result.as_ref().map(|items| items.len()).unwrap_or(0) as u64,
        );
        return result;
    }
    let namespace = NamespaceScope::new(scope.tenant(), scope.domain(), scope.object_set());
    let (indices, keys) = unique_batch_indices(&items, &namespace);
    let protected: std::sync::Arc<[ObjectKey]> = keys.into();
    let mut statuses = vec![-1; item_count];
    thread::scope(|threads| {
        let mut handles = Vec::new();
        for range in batch_put_from_fanout_ranges(indices.len(), fanout_width) {
            let positions = &indices[range];
            let shard = positions.iter().map(|&i| items[i].clone()).collect();
            let scope = scope.clone();
            let policy = policy.clone();
            let protected = protected.clone();
            let handle = threads.spawn(move || {
                execute_real_batch_put_from_shard(dispatcher, shard, scope, policy, Some(protected))
            });
            handles.push((positions, handle));
        }
        for (positions, handle) in handles {
            match handle.join() {
                Ok(Ok(results)) => {
                    for (&index, status) in positions.iter().zip(results) {
                        statuses[index] = status;
                    }
                }
                Ok(Err(error)) => tracing::warn!(%error, "batch_put_from shard failed"),
                Err(_) => tracing::warn!("batch_put_from fanout worker panicked"),
            }
        }
    });
    let result = Ok(statuses);
    tracker.finish(&result, item_count as u64);
    result
}

#[inline]
pub(crate) fn run_without_gil<T, F>(f: F) -> Result<T, StoreError>
where
    T: pyo3::marker::Ungil + Send,
    F: pyo3::marker::Ungil + FnOnce() -> Result<T, StoreError>,
{
    allow_threads_ungil(f)
}

#[inline]
fn allow_threads_ungil<T, F>(f: F) -> T
where
    T: pyo3::marker::Ungil,
    F: pyo3::marker::Ungil + FnOnce() -> T,
{
    Python::with_gil(|py| py.allow_threads(f))
}

#[inline]
pub(crate) fn store_error_to_py(error: StoreError) -> PyErr {
    match error {
        error @ StoreError::RouteCasUnknown(_) => PyRuntimeError::new_err(error.to_string()),
        StoreError::NotFound(message) => PyKeyError::new_err(message),
        StoreError::Conflict(message)
        | StoreError::QuotaExceeded { message, .. }
        | StoreError::InvalidState(message)
        | StoreError::StaleEpoch(message)
        | StoreError::Unsupported(message)
        | StoreError::Allocator(message)
        | StoreError::Backpressure(message)
        | StoreError::Metadata(message)
        | StoreError::Transport(message) => PyRuntimeError::new_err(message),
    }
}

fn should_soft_miss_error(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::NotFound(_)
            | StoreError::InvalidState(_)
            | StoreError::Metadata(_)
            | StoreError::Transport(_)
            | StoreError::Backpressure(_)
    )
}

fn soft_miss_status(error: &StoreError) -> i64 {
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

fn soft_miss_length_result(items: usize, error: &StoreError) -> Vec<i64> {
    vec![soft_miss_status(error); items]
}

fn soft_miss_exists_result(items: usize, error: &StoreError) -> Vec<i32> {
    vec![soft_miss_status(error) as i32; items]
}

fn parse_route_control_arg(value: &str) -> PyResult<RouteControlMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "embedded_wrh" | "embedded-wrh" | "wrh" => Ok(RouteControlMode::EmbeddedWrh),
        "metadata_only" | "metadata-only" | "metadata" => Ok(RouteControlMode::MetadataOnly),
        _ => Err(PyValueError::new_err(format!(
            "unsupported route_control {value:?}; expected embedded_wrh or metadata_only"
        ))),
    }
}

fn parse_initial_state_arg(value: &str) -> PyResult<ClientLifecycleState> {
    match value.trim().to_ascii_lowercase().as_str() {
        "standby" => Ok(ClientLifecycleState::Standby),
        "active" => Ok(ClientLifecycleState::Active),
        "draining" => Ok(ClientLifecycleState::Draining),
        "sealed" => Ok(ClientLifecycleState::Sealed),
        "offline" => Ok(ClientLifecycleState::Offline),
        _ => Err(PyValueError::new_err(format!(
            "unsupported initial_state {value:?}; expected standby, active, draining, sealed, or offline"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::DEFAULT_COMPAT_WORKER_SCOPE;
    use std::slice;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread::sleep;
    use std::time::Duration;

    use mooncake_store_client::MooncakeCompatibilityFacade;
    use mooncake_store_core::RouteStore;
    use mooncake_store_core::{
        ClientEpoch, ClientLifecycleState, ClientRuntimeId, CompatibilityDescriptor,
        NamespaceScope, ObjectKey, ObjectRoute, ReplicaRoute, ReplicaTier, RouteState,
        RouteVersion, SegmentAnnouncement, SegmentLifecycleState, SegmentName, StoreError,
    };
    use mooncake_store_rs_metadata::InMemoryMetadataBackend;
    use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
    use pyo3::types::{PyAnyMethods, PyBytesMethods, PyModule};
    use pyo3::{prepare_freethreaded_python, Python};

    use super::{
        _store_rs, batch_put_from_fanout_ranges, batch_put_from_fanout_width, dummy_batch_statuses,
        init_tracing, metrics_server_address, metrics_text, parse_initial_state_arg,
        pointer_from_usize, replication_policy, route_to_py, segment_to_py, start_metrics_server,
        stop_metrics_server, store_error_to_py, unique_batch_indices, PyMooncakeDistributedStore,
        PyMooncakeHostMemAllocator, StoreBackend, BATCH_PUT_FROM_FANOUT_ENV,
    };
    use mooncake_store_rs_runtime::test_support::{
        bind_addr, build_client, build_client_with_metadata,
        build_client_with_metadata_and_transport, env_test_lock, BlockingHealthMetadata,
        EnvVarGuard, TestTransport,
    };
    use mooncake_store_rs_runtime::{
        start_dummy_store_server, CompatNamespaceScope, CompatTimeoutConfig,
        DummyStoreServerHandle, StoreDispatcher,
    };

    fn build_real_store(name: &str) -> PyMooncakeDistributedStore {
        build_real_store_with_dispatcher_scope_and_metadata(
            name,
            "default",
            Arc::new(InMemoryMetadataBackend::new()),
        )
    }

    #[test]
    fn snapshot_batch_preserves_per_key_groups_and_status_order() {
        prepare_freethreaded_python();
        let store = build_real_store("py-snapshot-groups");
        let source_a = b"a";
        let source_b = b"bb";
        store
            .register_buffer(source_a.as_ptr() as usize, source_a.len())
            .unwrap();
        store
            .register_buffer(source_b.as_ptr() as usize, source_b.len())
            .unwrap();
        Python::with_gil(|py| {
            let result = store
                ._snapshot_batch_put_from(
                    py,
                    vec![
                        (
                            "snapshot-a".to_string(),
                            source_a.as_ptr() as usize,
                            source_a.len(),
                        ),
                        (
                            "snapshot-b".to_string(),
                            source_b.as_ptr() as usize,
                            source_b.len(),
                        ),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                    Some(vec!["group-z".to_string(), "group-a".to_string()]),
                    "weight",
                )
                .unwrap();
            assert_eq!(result.bind(py).extract::<Vec<i32>>().unwrap(), vec![0, 0]);
        });
        let dispatcher = store.real_dispatcher().unwrap();
        for (key, group) in [("snapshot-a", "group-z"), ("snapshot-b", "group-a")] {
            let scope = dispatcher.object_scope(None);
            let scope = mooncake_store_core::NamespaceScope::with_defaults(
                Some(scope.tenant()),
                Some(scope.domain()),
                Some(scope.object_set()),
            );
            let key = key.to_string();
            let route = dispatcher
                .run(move |client| client.query_route_in_scope(&scope, &key))
                .unwrap()
                .unwrap();
            let policy = route.storage_policy.unwrap();
            assert!(policy.with_hard_pin);
            assert_eq!(policy.group_ids, vec![group.to_string()]);
            assert_eq!(policy.data_type, "weight");
        }
    }

    fn build_real_store_with_dispatcher_scope_and_metadata(
        name: &str,
        compat_scope: &str,
        metadata: Arc<impl mooncake_store_core::MetadataBackend + RouteStore + 'static>,
    ) -> PyMooncakeDistributedStore {
        build_real_store_with_default_scope(name, compat_scope, metadata, None, None)
    }

    fn build_real_store_with_default_scope(
        name: &str,
        compat_scope: &str,
        metadata: Arc<impl mooncake_store_core::MetadataBackend + RouteStore + 'static>,
        domain: Option<&str>,
        object_set: Option<&str>,
    ) -> PyMooncakeDistributedStore {
        let client = build_client_with_metadata(name, metadata);
        let default_scope = CompatNamespaceScope::new(
            client.default_tenant().to_string(),
            domain.map(str::to_string),
            object_set.map(str::to_string),
        );
        let dispatcher = StoreDispatcher::spawn_with_timeout_config_and_namespace_scope(
            client,
            format!("dispatcher-{name}"),
            CompatTimeoutConfig::from_env(),
            compat_scope,
            default_scope,
        )
        .expect("dispatcher should spawn");
        dispatcher
            .register_local_memory()
            .expect("local memory should register");
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(dispatcher));
        store
    }

    fn wildcard_bind_addr(address: &str) -> String {
        let port = address
            .rsplit_once(':')
            .expect("address should contain port")
            .1;
        format!("0.0.0.0:{port}")
    }

    fn build_dummy_store(name: &str) -> (PyMooncakeDistributedStore, DummyStoreServerHandle) {
        build_dummy_store_with_metadata(name, Arc::new(InMemoryMetadataBackend::new()))
    }

    fn build_dummy_store_with_metadata(
        name: &str,
        metadata: Arc<dyn MetadataBackend>,
    ) -> (PyMooncakeDistributedStore, DummyStoreServerHandle) {
        let dispatcher = Arc::new(
            StoreDispatcher::spawn(
                build_client_with_metadata(name, metadata),
                format!("dummy-dispatcher-{name}"),
            )
            .expect("dummy dispatcher should spawn"),
        );
        dispatcher
            .register_local_memory()
            .expect("dummy local memory should register");
        let worker_scope = format!("dummy-worker-{name}");
        let server = start_dummy_store_server(dispatcher, &bind_addr(), &worker_scope)
            .expect("dummy server should start");
        let mut store = PyMooncakeDistributedStore::new();
        store
            .setup_dummy(0, 0, server.address(), None, Some(worker_scope))
            .expect("dummy store should connect");
        for _ in 0..40 {
            if store.health_check().expect("health check should succeed") == 0 {
                break;
            }
            sleep(Duration::from_millis(25));
        }
        (store, server)
    }

    #[test]
    fn setup_dummy_without_worker_scope_connects_to_default_scope_server() {
        let _guard = env_test_lock().lock();
        prepare_freethreaded_python();
        let dispatcher = Arc::new(
            StoreDispatcher::spawn(
                build_client("dummy-default-worker-scope"),
                "dummy-default-worker-scope",
            )
            .expect("dummy dispatcher should spawn"),
        );
        dispatcher
            .register_local_memory()
            .expect("dummy local memory should register");
        let server =
            start_dummy_store_server(dispatcher, &bind_addr(), DEFAULT_COMPAT_WORKER_SCOPE)
                .expect("dummy server should start");
        let mut store = PyMooncakeDistributedStore::new();
        store
            .setup_dummy(0, 0, server.address(), None, None)
            .expect("dummy store should connect without explicit worker scope");
        for _ in 0..40 {
            if store.health_check().expect("health check should succeed") == 0 {
                break;
            }
            sleep(Duration::from_millis(25));
        }
        store.close();
        server.shutdown().expect("dummy server should stop");
    }

    #[test]
    fn setup_dummy_without_worker_scope_can_use_buffer_api_against_scoped_server() {
        let _guard = env_test_lock().lock();
        prepare_freethreaded_python();
        let dispatcher = Arc::new(
            StoreDispatcher::spawn(
                build_client("dummy-buffer-legacy-scope"),
                "dummy-buffer-legacy-scope",
            )
            .expect("dummy dispatcher should spawn"),
        );
        dispatcher
            .register_local_memory()
            .expect("dummy local memory should register");
        let server = start_dummy_store_server(
            dispatcher,
            &bind_addr(),
            "tenant-a/dummy-buffer-legacy-scope",
        )
        .expect("dummy server should start");
        let mut store = PyMooncakeDistributedStore::new();
        store
            .setup_dummy(0, 0, server.address(), None, None)
            .expect("dummy store should connect without explicit worker scope");
        for _ in 0..40 {
            if store.health_check().expect("health check should succeed") == 0 {
                break;
            }
            sleep(Duration::from_millis(25));
        }

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let write_ptr = allocator
            .alloc(64)
            .expect("first legacy write buffer should allocate");
        let write_ptr_two = allocator
            .alloc(64)
            .expect("second legacy write buffer should allocate");
        let read_ptr = allocator
            .alloc(64)
            .expect("first legacy read buffer should allocate");
        let read_ptr_two = allocator
            .alloc(64)
            .expect("second legacy read buffer should allocate");
        unsafe {
            slice::from_raw_parts_mut(write_ptr as *mut u8, 64)[..5].copy_from_slice(b"hello");
            slice::from_raw_parts_mut(write_ptr_two as *mut u8, 64)[..5].copy_from_slice(b"world");
        }

        assert_eq!(
            store
                .register_buffer(write_ptr, 64)
                .expect("first legacy write buffer should register"),
            0
        );
        assert_eq!(
            store
                .register_buffer(write_ptr_two, 64)
                .expect("second legacy write buffer should register"),
            0
        );
        assert_eq!(
            store
                .register_buffer(read_ptr, 64)
                .expect("first legacy read buffer should register"),
            0
        );
        assert_eq!(
            store
                .register_buffer(read_ptr_two, 64)
                .expect("second legacy read buffer should register"),
            0
        );

        Python::with_gil(|py| {
            let statuses = store
                .batch_put_from(
                    py,
                    vec![
                        ("legacy-a".to_string(), write_ptr, 5),
                        ("legacy-b".to_string(), write_ptr_two, 5),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("legacy dummy batch_put_from should succeed");
            assert_eq!(
                statuses
                    .bind(py)
                    .extract::<Vec<i32>>()
                    .expect("legacy dummy batch_put_from should return status list"),
                vec![0, 0]
            );
        });

        let lengths = store
            .batch_get_into(
                vec![
                    ("legacy-a".to_string(), read_ptr, 64),
                    ("legacy-b".to_string(), read_ptr_two, 64),
                ],
                None,
            )
            .expect("legacy dummy batch_get_into should succeed");
        assert_eq!(lengths, vec![5, 5]);
        unsafe {
            assert_eq!(slice::from_raw_parts(read_ptr as *const u8, 5), b"hello");
            assert_eq!(
                slice::from_raw_parts(read_ptr_two as *const u8, 5),
                b"world"
            );
        }

        assert_eq!(
            store
                .unregister_buffer(write_ptr, Some(64))
                .expect("first legacy write buffer should unregister"),
            0
        );
        assert_eq!(
            store
                .unregister_buffer(write_ptr_two, Some(64))
                .expect("second legacy write buffer should unregister"),
            0
        );
        assert_eq!(
            store
                .unregister_buffer(read_ptr, Some(64))
                .expect("first legacy read buffer should unregister"),
            0
        );
        assert_eq!(
            store
                .unregister_buffer(read_ptr_two, Some(64))
                .expect("second legacy read buffer should unregister"),
            0
        );

        store.close();
        allocator
            .free(write_ptr)
            .expect("first legacy write buffer should free");
        allocator
            .free(write_ptr_two)
            .expect("second legacy write buffer should free");
        allocator
            .free(read_ptr)
            .expect("first legacy read buffer should free");
        allocator
            .free(read_ptr_two)
            .expect("second legacy read buffer should free");
        server.shutdown().expect("dummy server should stop");
    }

    #[test]
    fn setup_dummy_buffer_api_accepts_wildcard_bind_with_concrete_client_address() {
        let _guard = env_test_lock().lock();
        prepare_freethreaded_python();
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let transport = Arc::new(TestTransport::new_with_rpc_address(
            "dummy-buffer-wildcard-bind-segment",
            "127.0.0.1",
            17300,
        ));
        let dispatcher = Arc::new(
            StoreDispatcher::spawn(
                build_client_with_metadata_and_transport(
                    "dummy-buffer-wildcard-bind",
                    metadata,
                    transport,
                    ClientLifecycleState::Active,
                ),
                "dummy-buffer-wildcard-bind",
            )
            .expect("dummy dispatcher should spawn"),
        );
        dispatcher
            .register_local_memory()
            .expect("dummy local memory should register");
        let client_addr = bind_addr();
        let server = start_dummy_store_server(
            dispatcher,
            &wildcard_bind_addr(&client_addr),
            DEFAULT_COMPAT_WORKER_SCOPE,
        )
        .expect("dummy server should start");
        let mut store = PyMooncakeDistributedStore::new();
        store
            .setup_dummy(0, 0, &client_addr, None, None)
            .expect("dummy store should connect through concrete client address");
        for _ in 0..40 {
            if store.health_check().expect("health check should succeed") == 0 {
                break;
            }
            sleep(Duration::from_millis(25));
        }

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let write_ptr = allocator
            .alloc(64)
            .expect("dummy write buffer should allocate");
        let read_ptr = allocator
            .alloc(64)
            .expect("dummy read buffer should allocate");
        unsafe {
            slice::from_raw_parts_mut(write_ptr as *mut u8, 64)[..5].copy_from_slice(b"hello");
        }

        assert_eq!(
            store
                .register_buffer(write_ptr, 64)
                .expect("dummy write buffer should register"),
            0
        );
        assert_eq!(
            store
                .register_buffer(read_ptr, 64)
                .expect("dummy read buffer should register"),
            0
        );

        Python::with_gil(|py| {
            let statuses = store
                .batch_put_from(
                    py,
                    vec![("wildcard".to_string(), write_ptr, 5)],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("wildcard dummy batch_put_from should succeed");
            assert_eq!(
                statuses
                    .bind(py)
                    .extract::<Vec<i32>>()
                    .expect("wildcard dummy batch_put_from should return status list"),
                vec![0]
            );
        });

        let lengths = store
            .batch_get_into(vec![("wildcard".to_string(), read_ptr, 64)], None)
            .expect("wildcard dummy batch_get_into should succeed");
        assert_eq!(lengths, vec![5]);
        unsafe {
            assert_eq!(slice::from_raw_parts(read_ptr as *const u8, 5), b"hello");
        }

        assert_eq!(
            store
                .unregister_buffer(write_ptr, Some(64))
                .expect("dummy write buffer should unregister"),
            0
        );
        assert_eq!(
            store
                .unregister_buffer(read_ptr, Some(64))
                .expect("dummy read buffer should unregister"),
            0
        );

        store.close();
        server.shutdown().expect("dummy server should stop");
    }

    #[test]
    fn batch_put_from_default_fanout_keeps_single_rust_batch() {
        let _guard = env_test_lock().lock();
        let _env = EnvVarGuard::unset(BATCH_PUT_FROM_FANOUT_ENV);
        assert_eq!(batch_put_from_fanout_width(32), 1);
        assert_eq!(batch_put_from_fanout_ranges(32, 1), vec![0..32]);
    }

    #[test]
    fn batch_put_from_fanout_env_can_explicitly_shard_large_batches() {
        let _guard = env_test_lock().lock();
        let _env = EnvVarGuard::set(BATCH_PUT_FROM_FANOUT_ENV, "4");
        assert_eq!(batch_put_from_fanout_width(32), 4);
        assert_eq!(
            batch_put_from_fanout_ranges(32, 4),
            vec![0..8, 8..16, 16..24, 24..32]
        );
    }

    #[test]
    fn batch_put_from_fanout_deduplicates_scoped_keys_and_keeps_first_index() {
        let items = vec![
            ("same".to_string(), 10, 1),
            ("same".to_string(), 20, 1),
            ("other".to_string(), 30, 3),
            ("same".to_string(), 40, 1),
        ];
        let scope = NamespaceScope::new("tenant-a", "domain-a", "set-a");
        let (indices, protected) = unique_batch_indices(&items, &scope);
        assert_eq!(indices, [0, 2]);
        assert_eq!(
            protected,
            [
                ObjectKey::from_scope(&scope, "same"),
                ObjectKey::from_scope(&scope, "other"),
            ]
        );
    }

    #[test]
    fn dummy_batch_statuses_continue_after_rpc_error_and_duplicate() {
        let items = vec![
            ("first".to_string(), 1u8),
            ("error".to_string(), 2u8),
            ("error".to_string(), 3u8),
            ("last".to_string(), 4u8),
        ];
        let mut calls = Vec::new();
        let statuses = dummy_batch_statuses(&items, |key, value| {
            calls.push(*value);
            if key == "error" {
                return Err(StoreError::Transport("injected RPC error".to_string()));
            }
            Ok(0)
        });
        assert_eq!(statuses, [0, -1, -1, 0]);
        assert_eq!(calls, [1, 2, 4]);
    }

    fn sample_segment() -> SegmentAnnouncement {
        SegmentAnnouncement {
            owner: ClientRuntimeId::new("owner", ClientEpoch(2)),
            segment_name: SegmentName::new("segment-z"),
            transport_endpoint: Some("10.0.0.8:12001".to_string()),
            transport_segment_descriptor: None,
            capacity_bytes: 256,
            used_bytes: 32,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 8,
            tags: vec!["dram".to_string()],
        }
    }

    fn sample_route() -> ObjectRoute {
        ObjectRoute {
            key: ObjectKey::new("key-z"),
            storage_policy: None,
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(4),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: vec![ReplicaRoute {
                allocation_id: None,
                owner: ClientRuntimeId::new("owner", ClientEpoch(2)),
                segment_name: SegmentName::new("segment-z"),
                offset: Some(64),
                segment_offset: 64,
                length: 5,
                checksum: Some(3),
                tier: ReplicaTier::Dram,
                priority: 1,
            }],
            cold_backing: None,
            nof_backing: None,
        }
    }

    fn init_python() {
        prepare_freethreaded_python();
    }

    #[test]
    fn helper_functions_and_module_registration_work() {
        init_python();
        let store = PyMooncakeDistributedStore::new();
        assert_eq!(
            store
                .health_check()
                .expect("default health check should succeed"),
            1
        );
        assert!(pointer_from_usize(0).is_err());
        assert!(replication_policy(None, None, None, None, None, true, false, false).is_none());

        let policy = replication_policy(
            Some(2),
            Some("segment-a".to_string()),
            Some(vec!["segment-b".to_string()]),
            Some("writer-a".to_string()),
            Some(vec!["writer-b".to_string()]),
            false,
            true,
            true,
        )
        .expect("non-default replication hints should create a policy");
        assert_eq!(policy.replica_count, Some(2));
        assert_eq!(policy.preferred_segments.len(), 2);
        assert_eq!(policy.preferred_storage_owners.len(), 2);
        assert!(!policy.prefer_local);
        assert!(policy.prefer_alloc_in_same_node);
        assert!(policy.with_soft_pin);

        Python::with_gil(|py| {
            let not_found = store_error_to_py(StoreError::NotFound("missing".to_string()));
            assert!(not_found.is_instance_of::<PyKeyError>(py));
            let runtime = store_error_to_py(StoreError::Metadata("oops".to_string()));
            assert!(runtime.is_instance_of::<PyRuntimeError>(py));
        });
    }

    #[test]
    fn python_setup_parsers_accept_hot_upgrade_identity_flags() {
        assert_eq!(
            parse_initial_state_arg("standby").expect("state parser should accept standby"),
            ClientLifecycleState::Standby
        );
        assert_eq!(
            parse_initial_state_arg(" Draining ").expect("state parser should trim input"),
            ClientLifecycleState::Draining
        );
    }

    #[test]
    fn python_setup_parsers_reject_invalid_hot_upgrade_identity_flags() {
        init_python();
        Python::with_gil(|py| {
            assert!(parse_initial_state_arg("promoting")
                .expect_err("unknown lifecycle state must be rejected")
                .is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn helpers_convert_python_dicts_and_top_level_module_exports() {
        init_python();
        Python::with_gil(|py| {
            let segment = sample_segment();
            let route = sample_route();
            let segment_dict = segment_to_py(py, &segment).expect("segment should convert");
            let route_dict = route_to_py(py, &route).expect("route should convert");
            let segment_any = segment_dict.bind(py);
            let route_any = route_dict.bind(py);
            assert_eq!(
                segment_any
                    .get_item("segment_name")
                    .expect("segment field should exist")
                    .extract::<String>()
                    .expect("segment name should extract"),
                "segment-z"
            );
            assert_eq!(
                segment_any
                    .get_item("transport_endpoint")
                    .expect("segment field should exist")
                    .extract::<String>()
                    .expect("transport endpoint should extract"),
                "10.0.0.8:12001"
            );
            assert_eq!(
                route_any
                    .get_item("key")
                    .expect("route field should exist")
                    .extract::<String>()
                    .expect("route key should extract"),
                "key-z"
            );

            let module = PyModule::new(py, "_store_rs").expect("module should create");
            _store_rs(&module).expect("module init should succeed");
            assert!(module.getattr("MooncakeDistributedStore").is_ok());
            assert!(module.getattr("MooncakeHostMemAllocator").is_ok());
            assert!(module.getattr("metrics_text").is_ok());
        });

        stop_metrics_server().expect("metrics server cleanup should succeed");
        init_tracing(Some("info")).expect("tracing init should be idempotent");
        let address = start_metrics_server("127.0.0.1:0").expect("metrics server should start");
        assert!(address.contains(':'));
        assert!(metrics_server_address().is_some());
        assert!(!metrics_text().is_empty());
        stop_metrics_server().expect("metrics server should stop");
        assert!(metrics_server_address().is_none());

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let ptr = allocator
            .alloc(128)
            .expect("allocator should return shared memory");
        allocator
            .free(ptr)
            .expect("allocator should free shared memory");
    }

    #[test]
    fn real_store_default_namespace_scope_isolates_python_compat_api() {
        init_python();
        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let object_set = "CHECKPOINT=oss://example-bucket/example-path/checkpoint-500/";
        let store_a = build_real_store_with_default_scope(
            "py-default-scope-a",
            "default",
            metadata.clone(),
            Some("sglang-chat"),
            Some(object_set),
        );
        let store_b = build_real_store_with_default_scope(
            "py-default-scope-b",
            "default",
            metadata,
            Some("sglang-chat"),
            Some("checkpoint-501"),
        );

        store_a
            .put(
                "same-key",
                b"version-a".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put under object_set A should succeed");
        store_b
            .put(
                "same-key",
                b"version-b".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put under object_set B should succeed");

        Python::with_gil(|py| {
            assert_eq!(
                store_a
                    .get(py, "same-key", None)
                    .expect("get from object_set A should succeed")
                    .as_bytes(),
                b"version-a"
            );
            assert_eq!(
                store_b
                    .get(py, "same-key", None)
                    .expect("get from object_set B should succeed")
                    .as_bytes(),
                b"version-b"
            );
            let route = store_a
                .query_route(py, "same-key", None)
                .expect("query_route should succeed")
                .expect("route should exist");
            assert_eq!(
                route
                    .bind(py)
                    .get_item("key")
                    .expect("route key should exist")
                    .extract::<String>()
                    .expect("route key should extract"),
                "default::ns/sglang-chat/CHECKPOINT%3Doss%3A%2F%2Fexample-bucket%2Fexample-path%2Fcheckpoint-500%2F/same-key"
            );
        });

        assert_eq!(
            store_a
                .is_exist("same-key", None)
                .expect("is_exist should use default object_set"),
            1
        );
        assert_eq!(
            store_a
                .is_exist("missing-key", None)
                .expect("is_exist should report missing key as 0"),
            0
        );
        assert_eq!(
            store_a
                .batch_is_exist(vec!["same-key".to_string()], None)
                .expect("batch_is_exist should use default object_set"),
            vec![1]
        );
        assert_eq!(
            store_a
                .get_size("same-key", None)
                .expect("get_size should use default object_set"),
            b"version-a".len()
        );

        store_a
            .remove("same-key", false, None)
            .expect("remove should use default object_set");
        assert!(
            store_a
                .get_size("same-key", None)
                .expect("removed object should be absent")
                == 0
        );
        Python::with_gil(|py| {
            assert_eq!(
                store_b
                    .get(py, "same-key", None)
                    .expect("other object_set should remain readable")
                    .as_bytes(),
                b"version-b"
            );
        });
    }

    #[test]
    fn real_store_supports_core_python_compat_api() {
        init_python();
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(
            StoreDispatcher::spawn(build_client("py-real"), "dispatcher-py-real")
                .expect("dispatcher should spawn"),
        ));
        store
            .real_dispatcher()
            .expect("real dispatcher should be installed")
            .register_local_memory()
            .expect("local memory should register");
        assert_eq!(
            store
                .health_check()
                .expect("real health check should succeed"),
            0
        );
        assert_eq!(
            store.get_hostname().expect("hostname should resolve"),
            "127.0.0.1"
        );

        store
            .put(
                "alpha",
                b"one".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put should succeed");
        assert_eq!(
            store
                .batch_put(
                    vec![
                        ("beta".to_string(), b"two".to_vec()),
                        ("gamma".to_string(), b"three".to_vec()),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("batch_put should succeed"),
            vec![0, 0]
        );

        assert_eq!(
            store
                .batch_put(
                    vec![
                        ("batch-duplicate".to_string(), b"first".to_vec()),
                        ("batch-duplicate".to_string(), b"second".to_vec()),
                        ("batch-independent".to_string(), b"third".to_vec()),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("duplicate batch_put should return per-key statuses"),
            vec![0, -1, 0]
        );

        Python::with_gil(|py| {
            assert_eq!(
                store
                    .get(py, "alpha", None)
                    .expect("get should succeed")
                    .as_bytes(),
                b"one"
            );
            let batch = store
                .batch_get(py, vec!["alpha".to_string(), "beta".to_string()], None)
                .expect("batch_get should succeed");
            assert_eq!(batch[0].bind(py).as_bytes(), b"one");
            assert_eq!(batch[1].bind(py).as_bytes(), b"two");
            let mirrored = store
                .batch_get_buffer(py, vec!["gamma".to_string()], None)
                .expect("batch_get_buffer should delegate to batch_get");
            assert_eq!(mirrored[0].bind(py).as_bytes(), b"three");
            assert_eq!(
                store
                    .get(py, "batch-duplicate", None)
                    .expect("first duplicate payload should remain")
                    .as_bytes(),
                b"first"
            );
        });

        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("is_exist should succeed"),
            1
        );
        assert_eq!(
            store
                .is_exist("missing", None)
                .expect("is_exist should return 0 for missing key"),
            0
        );
        assert_eq!(
            store
                .batch_is_exist(vec!["alpha".to_string(), "missing".to_string()], None)
                .expect("batch_is_exist should succeed"),
            vec![1, 0]
        );
        assert_eq!(
            store.get_size("alpha", None).expect("size should resolve"),
            3
        );

        let mut registered = vec![0u8; 32];
        store
            .register_buffer(registered.as_mut_ptr() as usize, registered.len())
            .expect("register_buffer should succeed");
        store
            .unregister_buffer(registered.as_mut_ptr() as usize, Some(registered.len()))
            .expect("unregister_buffer should succeed");

        let source = b"from-buffer".to_vec();
        store
            .register_buffer(source.as_ptr() as usize, source.len())
            .expect("source buffer registration should succeed");
        store
            .put_from(
                "delta",
                source.as_ptr() as usize,
                source.len(),
                None,
                Some(1),
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put_from should succeed");
        let mut read_buffer = vec![0u8; 32];
        let copied = store
            .get_into(
                "delta",
                read_buffer.as_mut_ptr() as usize,
                read_buffer.len(),
                None,
            )
            .expect("get_into should succeed");
        assert_eq!(copied, source.len());
        assert_eq!(&read_buffer[..copied], source.as_slice());

        Python::with_gil(|py| {
            let statuses = store
                .batch_put_from(
                    py,
                    vec![
                        (
                            "epsilon".to_string(),
                            source.as_ptr() as usize,
                            source.len(),
                        ),
                        ("zeta".to_string(), source.as_ptr() as usize, source.len()),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("batch_put_from should succeed");
            assert_eq!(
                statuses
                    .bind(py)
                    .extract::<Vec<i32>>()
                    .expect("batch_put_from should return status list"),
                vec![0, 0]
            );
        });
        store
            .unregister_buffer(source.as_ptr() as usize, Some(source.len()))
            .expect("source buffer unregister should succeed");

        let mut target_a = vec![0u8; 16];
        let mut target_b = vec![0u8; 16];
        let lengths = store
            .batch_get_into(
                vec![
                    (
                        "epsilon".to_string(),
                        target_a.as_mut_ptr() as usize,
                        target_a.len(),
                    ),
                    (
                        "zeta".to_string(),
                        target_b.as_mut_ptr() as usize,
                        target_b.len(),
                    ),
                ],
                None,
            )
            .expect("batch_get_into should succeed");
        assert_eq!(lengths, vec![source.len() as i64, source.len() as i64]);
        assert_eq!(&target_a[..source.len()], source.as_slice());
        assert_eq!(&target_b[..source.len()], source.as_slice());

        let raw_lengths = store
            .batch_get_into_raw(
                vec!["alpha".to_string()],
                vec![read_buffer.as_mut_ptr() as usize],
                vec![read_buffer.len()],
                None,
            )
            .expect("batch_get_into_raw should succeed");
        assert_eq!(raw_lengths, vec![3]);
        assert_eq!(
            store
                .batch_get_into(
                    vec![(
                        "missing".to_string(),
                        read_buffer.as_mut_ptr() as usize,
                        read_buffer.len(),
                    )],
                    None,
                )
                .expect("missing batch_get_into should degrade to soft miss"),
            vec![-1]
        );
        let mut missing_target = vec![0u8; 16];
        let mut live_target = vec![0u8; 16];
        let mixed_lengths = store
            .batch_get_into(
                vec![
                    (
                        "missing".to_string(),
                        missing_target.as_mut_ptr() as usize,
                        missing_target.len(),
                    ),
                    (
                        "epsilon".to_string(),
                        live_target.as_mut_ptr() as usize,
                        live_target.len(),
                    ),
                ],
                None,
            )
            .expect("mixed batch_get_into should isolate soft misses");
        assert_eq!(mixed_lengths, vec![-1, source.len() as i64]);
        assert_eq!(&live_target[..source.len()], source.as_slice());
        assert!(store
            .batch_get_into_raw(vec!["alpha".to_string()], vec![], vec![], None)
            .is_err());

        store
            .batch_put_from_multi_buffers(
                vec![(
                    "multi".to_string(),
                    vec![b"ab".to_vec(), b"cd".to_vec(), b"ef".to_vec()],
                )],
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("multi-buffer put should succeed");
        let mut part1 = vec![0u8; 2];
        let mut part2 = vec![0u8; 4];
        let multi_lengths = store
            .batch_get_into_multi_buffers(
                vec!["multi".to_string()],
                vec![vec![
                    part1.as_mut_ptr() as usize,
                    part2.as_mut_ptr() as usize,
                ]],
                vec![vec![part1.len(), part2.len()]],
                false,
                None,
            )
            .expect("multi-buffer get should succeed");
        assert_eq!(multi_lengths, vec![6]);
        assert_eq!(&part1, b"ab");
        assert_eq!(&part2, b"cdef");
        assert_eq!(
            store
                .batch_get_into_multi_buffers(
                    vec!["missing-multi".to_string()],
                    vec![vec![
                        part1.as_mut_ptr() as usize,
                        part2.as_mut_ptr() as usize,
                    ]],
                    vec![vec![part1.len(), part2.len()]],
                    false,
                    None,
                )
                .expect("missing multi-buffer get should degrade to soft miss"),
            vec![-1]
        );

        Python::with_gil(|py| {
            assert!(store
                .batch_put_from_raw(
                    py,
                    vec!["oops".to_string()],
                    vec![],
                    vec![],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .is_err());
        });

        Python::with_gil(|py| {
            let route = store
                .query_route(py, "alpha", None)
                .expect("query_route should succeed")
                .expect("route should exist");
            assert_eq!(
                route
                    .bind(py)
                    .get_item("key")
                    .expect("route key should exist")
                    .extract::<String>()
                    .expect("route key should extract"),
                "default::alpha"
            );
            let segments = store
                .list_segments(py)
                .expect("list_segments should succeed");
            assert!(!segments.is_empty());
            let segment_name = segments[0]
                .bind(py)
                .get_item("segment_name")
                .expect("segment_name should exist")
                .extract::<String>()
                .expect("segment_name should extract");
            assert!(store.drain_segment(&segment_name).is_err());
            match store.retire_segment(&segment_name) {
                Ok(retired) => assert!(!retired),
                Err(_) => {}
            }
        });

        store.heartbeat(90_000).expect("heartbeat should succeed");
        store.enter_standby().expect("standby should succeed");
        store.activate().expect("activate should succeed");

        let dispatcher = store
            .real_dispatcher()
            .expect("real dispatcher should remain available");
        dispatcher
            .run(|client| client.put("native-evict-all", b"native-payload"))
            .expect("native write should succeed");

        store
            .remove("alpha", false, None)
            .expect("remove should succeed");
        assert_eq!(
            store
                .batch_remove(vec!["beta".to_string(), "gamma".to_string()], false, None)
                .expect("batch_remove should succeed"),
            vec![0, 0]
        );
        let evicted = store
            .remove_all(false)
            .expect("real remove_all should use native evict-all");
        assert!(
            evicted > 0,
            "native evict-all should evict the direct write"
        );
        let native_read = dispatcher.run(|client| client.get("native-evict-all"));
        assert!(
            matches!(native_read, Err(StoreError::NotFound(_))),
            "native evict-all should remove the direct write from DRAM: {native_read:?}"
        );
        assert!(!store.metrics_text().is_empty());

        store.enter_draining().expect("draining should succeed");
        let _ = store.evacuate_owned_replicas();
        match store.evacuate_owned_replicas() {
            Ok(_) => {}
            Err(error) => {
                assert!(
                    error
                        .to_string()
                        .contains("not enough writable placement targets"),
                    "unexpected shrink result: {error:?}"
                );
            }
        }

        store.close();
        assert!(store.get_hostname().is_err());
    }

    #[test]
    fn real_batch_put_from_releases_gil_while_dispatcher_waits() {
        init_python();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let release = Arc::new(AtomicBool::new(false));
        let metadata = Arc::new(BlockingHealthMetadata::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
            release.clone(),
            entered_tx,
        ));
        let dispatcher = StoreDispatcher::spawn(
            build_client_with_metadata("py-batch-put-from-gil", metadata),
            "dispatcher-py-batch-put-from-gil",
        )
        .expect("dispatcher should spawn");
        dispatcher
            .register_local_memory()
            .expect("local memory should register");
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(dispatcher));

        let source = b"gil-safe-batch-put-from".to_vec();
        store
            .register_buffer(source.as_ptr() as usize, source.len())
            .expect("source buffer registration should succeed");

        let put_thread = std::thread::spawn(move || {
            Python::with_gil(|py| {
                let statuses = store
                    .batch_put_from(
                        py,
                        vec![(
                            "gil-batch-put-from".to_string(),
                            source.as_ptr() as usize,
                            source.len(),
                        )],
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        true,
                        false,
                        false,
                    )
                    .expect("batch_put_from should succeed");
                assert_eq!(
                    statuses
                        .bind(py)
                        .extract::<Vec<i32>>()
                        .expect("batch_put_from should return status list"),
                    vec![0]
                );
            });
        });

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("batch_put_from should block in metadata CAS");

        let release_gate = release.clone();
        let release_thread = std::thread::spawn(move || {
            sleep(Duration::from_millis(300));
            release_gate.store(true, Ordering::SeqCst);
        });

        let (elapsed_tx, elapsed_rx) = std::sync::mpsc::channel();
        let probe_thread = std::thread::spawn(move || {
            let start = std::time::Instant::now();
            Python::with_gil(|_| {});
            elapsed_tx
                .send(start.elapsed())
                .expect("probe elapsed should send");
        });

        let elapsed = elapsed_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("probe thread should observe GIL acquisition");
        assert!(
            elapsed < Duration::from_millis(150),
            "batch_put_from should release the GIL while waiting, observed {:?}",
            elapsed
        );

        probe_thread
            .join()
            .expect("probe thread should complete cleanly");
        release_thread
            .join()
            .expect("release thread should complete cleanly");
        put_thread
            .join()
            .expect("batch_put_from thread should complete cleanly");
    }

    #[test]
    fn real_batch_put_from_reports_existing_cache_key_conflict() {
        init_python();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let release = Arc::new(AtomicBool::new(false));
        let metadata = Arc::new(BlockingHealthMetadata::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
            release.clone(),
            entered_tx,
        ));

        let store_a = build_real_store_with_dispatcher_scope_and_metadata(
            "py-cache-race-a",
            "default",
            metadata.clone(),
        );
        let store_b = build_real_store_with_dispatcher_scope_and_metadata(
            "py-cache-race-b",
            "default",
            metadata,
        );

        let payload_a = b"shared-cache-page".to_vec();
        let payload_b = b"shared-cache-page".to_vec();
        store_a
            .register_buffer(payload_a.as_ptr() as usize, payload_a.len())
            .expect("store-a source buffer registration should succeed");
        store_b
            .register_buffer(payload_b.as_ptr() as usize, payload_b.len())
            .expect("store-b source buffer registration should succeed");

        let barrier = Arc::new(Barrier::new(3));
        let thread_a = {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                Python::with_gil(|py| {
                    store_a
                        .batch_put_from(
                            py,
                            vec![(
                                "shared-cache-key".to_string(),
                                payload_a.as_ptr() as usize,
                                payload_a.len(),
                            )],
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            true,
                            false,
                            false,
                        )
                        .expect("store-a batch_put_from should succeed")
                        .bind(py)
                        .extract::<Vec<i32>>()
                        .expect("store-a statuses should decode")
                })
            })
        };
        let thread_b = {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                Python::with_gil(|py| {
                    store_b
                        .batch_put_from(
                            py,
                            vec![(
                                "shared-cache-key".to_string(),
                                payload_b.as_ptr() as usize,
                                payload_b.len(),
                            )],
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            true,
                            false,
                            false,
                        )
                        .expect("store-b batch_put_from should succeed")
                        .bind(py)
                        .extract::<Vec<i32>>()
                        .expect("store-b statuses should decode")
                })
            })
        };

        barrier.wait();
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("one writer should block in metadata CAS");
        sleep(Duration::from_millis(100));
        release.store(true, Ordering::SeqCst);

        let statuses_a = thread_a.join().expect("store-a thread should join");
        let statuses_b = thread_b.join().expect("store-b thread should join");
        let successes = statuses_a
            .iter()
            .chain(statuses_b.iter())
            .filter(|status| **status == 0)
            .count();
        assert_eq!(successes, 1);
        assert!(statuses_a[0] == -1 || statuses_b[0] == -1);
    }

    #[test]
    fn real_batch_put_from_multi_buffers_releases_gil_while_dispatcher_waits() {
        init_python();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let release = Arc::new(AtomicBool::new(false));
        let metadata = Arc::new(BlockingHealthMetadata::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
            release.clone(),
            entered_tx,
        ));
        let dispatcher = StoreDispatcher::spawn(
            build_client_with_metadata("py-batch-put-from-multi-gil", metadata),
            "dispatcher-py-batch-put-from-multi-gil",
        )
        .expect("dispatcher should spawn");
        dispatcher
            .register_local_memory()
            .expect("local memory should register");
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(dispatcher));

        let put_thread = std::thread::spawn(move || {
            Python::with_gil(|_| {
                assert_eq!(
                    store
                        .batch_put_from_multi_buffers(
                            vec![(
                                "gil-batch-put-from-multi".to_string(),
                                vec![b"gil".to_vec(), b"-safe".to_vec()],
                            )],
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            true,
                            false,
                            false,
                        )
                        .expect("batch_put_from_multi_buffers should succeed"),
                    vec![0]
                );
            });
        });

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("batch_put_from_multi_buffers should block in metadata CAS");

        let release_gate = release.clone();
        let release_thread = std::thread::spawn(move || {
            sleep(Duration::from_millis(300));
            release_gate.store(true, Ordering::SeqCst);
        });

        let (elapsed_tx, elapsed_rx) = std::sync::mpsc::channel();
        let probe_thread = std::thread::spawn(move || {
            let start = std::time::Instant::now();
            Python::with_gil(|_| {});
            elapsed_tx
                .send(start.elapsed())
                .expect("probe elapsed should send");
        });

        let elapsed = elapsed_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("probe thread should observe GIL acquisition");
        assert!(
            elapsed < Duration::from_millis(150),
            "batch_put_from_multi_buffers should release the GIL while waiting, observed {:?}",
            elapsed
        );

        probe_thread
            .join()
            .expect("probe thread should complete cleanly");
        release_thread
            .join()
            .expect("release thread should complete cleanly");
        put_thread
            .join()
            .expect("batch_put_from_multi_buffers thread should complete cleanly");
    }

    #[test]
    fn real_batch_get_into_releases_gil_while_dispatcher_waits() {
        init_python();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let release = Arc::new(AtomicBool::new(false));
        let block_route_lookup = Arc::new(AtomicBool::new(true));
        let metadata = Arc::new(BlockingHealthMetadata::new_with_route_lookup(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            block_route_lookup,
            Arc::new(AtomicBool::new(false)),
            release.clone(),
            entered_tx,
        ));
        let dispatcher = StoreDispatcher::spawn(
            build_client_with_metadata("py-batch-get-into-gil", metadata),
            "dispatcher-py-batch-get-into-gil",
        )
        .expect("dispatcher should spawn");
        dispatcher
            .register_local_memory()
            .expect("local memory should register");
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(dispatcher));

        let get_thread = std::thread::spawn(move || {
            let mut target = vec![0u8; 32];
            Python::with_gil(|_| {
                assert_eq!(
                    store
                        .batch_get_into(
                            vec![(
                                "gil-batch-get-into-missing".to_string(),
                                target.as_mut_ptr() as usize,
                                target.len(),
                            )],
                            None,
                        )
                        .expect("batch_get_into should return a soft miss"),
                    vec![-1]
                );
            });
        });

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("batch_get_into should block in route lookup");

        let release_gate = release.clone();
        let release_thread = std::thread::spawn(move || {
            sleep(Duration::from_millis(300));
            release_gate.store(true, Ordering::SeqCst);
        });

        let (elapsed_tx, elapsed_rx) = std::sync::mpsc::channel();
        let probe_thread = std::thread::spawn(move || {
            let start = std::time::Instant::now();
            Python::with_gil(|_| {});
            elapsed_tx
                .send(start.elapsed())
                .expect("probe elapsed should send");
        });

        let elapsed = elapsed_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("probe thread should observe GIL acquisition");
        assert!(
            elapsed < Duration::from_millis(150),
            "batch_get_into should release the GIL while waiting, observed {:?}",
            elapsed
        );

        probe_thread
            .join()
            .expect("probe thread should complete cleanly");
        release_thread
            .join()
            .expect("release thread should complete cleanly");
        get_thread
            .join()
            .expect("batch_get_into thread should complete cleanly");
    }

    #[test]
    fn dummy_store_exercises_dummy_rpc_and_shared_memory_paths() {
        init_python();
        let (mut store, server) = build_dummy_store("py-dummy");
        assert_eq!(
            store.health_check().expect("health check should succeed"),
            0
        );
        assert_eq!(
            store.get_hostname().expect("dummy hostname should resolve"),
            server.address()
        );

        for (key, value) in [
            ("alpha", b"one".to_vec()),
            ("delta", b"four".to_vec()),
            ("epsilon", b"five".to_vec()),
        ] {
            store
                .put(
                    key, value, None, None, None, None, None, None, true, false, false,
                )
                .expect("dummy put should succeed");
        }
        assert_eq!(
            store
                .batch_put(
                    vec![
                        ("beta".to_string(), b"two".to_vec()),
                        ("gamma".to_string(), b"three".to_vec()),
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("dummy batch_put should succeed"),
            vec![0, 0]
        );

        Python::with_gil(|py| {
            assert_eq!(
                store
                    .get(py, "alpha", None)
                    .expect("dummy get should succeed")
                    .as_bytes(),
                b"one"
            );
            let batch = store
                .batch_get(
                    py,
                    vec!["alpha".to_string(), "beta".to_string(), "delta".to_string()],
                    None,
                )
                .expect("dummy batch_get should succeed");
            assert_eq!(batch[0].bind(py).as_bytes(), b"one");
            assert_eq!(batch[1].bind(py).as_bytes(), b"two");
            assert_eq!(batch[2].bind(py).as_bytes(), b"four");
            assert!(store.query_route(py, "alpha", None).is_err());
        });
        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("dummy is_exist should succeed"),
            1
        );
        assert_eq!(
            store
                .is_exist("missing", None)
                .expect("dummy is_exist should return 0 for missing key"),
            0
        );
        assert_eq!(
            store
                .batch_is_exist(vec!["alpha".to_string(), "missing".to_string()], None)
                .expect("dummy batch_is_exist should succeed"),
            vec![1, 0]
        );
        assert_eq!(
            store
                .get_size("gamma", None)
                .expect("dummy size should resolve"),
            5
        );

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let write_ptr = allocator
            .alloc(64)
            .expect("dummy write buffer should allocate");
        let read_ptr = allocator
            .alloc(64)
            .expect("dummy read buffer should allocate");
        unsafe {
            slice::from_raw_parts_mut(write_ptr as *mut u8, 64)[..5].copy_from_slice(b"hello");
        }

        store
            .register_buffer(write_ptr, 64)
            .expect("dummy register_buffer should succeed");
        store
            .register_buffer(read_ptr, 64)
            .expect("dummy register_buffer should succeed");
        store
            .put_from(
                "buffered", write_ptr, 5, None, None, None, None, None, None, true, false, false,
            )
            .expect("dummy put_from should succeed");
        let copied = store
            .get_into("buffered", read_ptr, 64, None)
            .expect("dummy get_into should succeed");
        assert_eq!(copied, 5);
        unsafe {
            assert_eq!(slice::from_raw_parts(read_ptr as *const u8, 5), b"hello");
        }

        Python::with_gil(|py| {
            let statuses = store
                .batch_put_from(
                    py,
                    vec![("from-batch".to_string(), write_ptr, 5)],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    true,
                    false,
                    false,
                )
                .expect("dummy batch_put_from should succeed");
            assert_eq!(
                statuses
                    .bind(py)
                    .extract::<Vec<i32>>()
                    .expect("dummy batch_put_from should return status list"),
                vec![0]
            );
        });

        let raw_statuses = store
            .batch_put_from_multi_buffers_raw(
                vec!["raw-multi".to_string()],
                vec![vec![write_ptr, write_ptr + 2]],
                vec![vec![2, 3]],
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy raw multi-buffer put should succeed");
        assert_eq!(raw_statuses, vec![0]);
        let raw_mixed_statuses = store
            .batch_put_from_multi_buffers_raw(
                vec![
                    "raw-new-a".to_string(),
                    "raw-multi".to_string(),
                    "raw-new-b".to_string(),
                ],
                vec![
                    vec![write_ptr, write_ptr + 2],
                    vec![write_ptr, write_ptr + 2],
                    vec![write_ptr, write_ptr + 2],
                ],
                vec![vec![2, 3], vec![2, 3], vec![2, 3]],
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy mixed raw multi-buffer put should return statuses");
        assert_eq!(raw_mixed_statuses, vec![0, -1, 0]);
        let raw_preserved = store
            .get_into("raw-multi", read_ptr, 64, None)
            .expect("dummy raw multi-buffer conflict should preserve the value");
        assert_eq!(raw_preserved, 5);
        unsafe {
            assert_eq!(&slice::from_raw_parts(read_ptr as *const u8, 5), b"hello");
        }

        let statuses = store
            .batch_put_from_multi_buffers(
                vec![(
                    "vec-multi".to_string(),
                    vec![b"ab".to_vec(), b"cd".to_vec(), b"ef".to_vec()],
                )],
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy vec multi-buffer put should succeed");
        assert_eq!(statuses, vec![0]);
        let mixed_statuses = store
            .batch_put_from_multi_buffers(
                vec![
                    ("vec-new-a".to_string(), vec![b"new".to_vec()]),
                    ("vec-multi".to_string(), vec![b"replacement".to_vec()]),
                    ("vec-new-b".to_string(), vec![b"new".to_vec()]),
                ],
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy mixed multi-buffer put should return statuses");
        assert_eq!(mixed_statuses, vec![0, -1, 0]);
        let preserved = store
            .get_into("vec-multi", read_ptr, 64, None)
            .expect("dummy mixed multi-buffer conflict should preserve the value");
        assert_eq!(preserved, 6);
        unsafe {
            assert_eq!(&slice::from_raw_parts(read_ptr as *const u8, 6), b"abcdef");
        }

        let lengths = store
            .batch_get_into(vec![("from-batch".to_string(), read_ptr, 64)], None)
            .expect("dummy batch_get_into should succeed");
        assert_eq!(lengths, vec![5]);
        let multi_lengths = store
            .batch_get_into_multi_buffers(
                vec!["vec-multi".to_string()],
                vec![vec![read_ptr, read_ptr + 2]],
                vec![vec![2, 4]],
                false,
                None,
            )
            .expect("dummy batch_get_into_multi_buffers should succeed");
        assert_eq!(multi_lengths, vec![6]);

        assert!(store
            .batch_get_into_raw(vec!["alpha".to_string()], vec![], vec![], None)
            .is_err());

        store
            .unregister_buffer(read_ptr, Some(64))
            .expect("dummy unregister_buffer should succeed");
        assert!(store.get_into("buffered", read_ptr, 64, None).is_err());

        let removed = store
            .remove_all(false)
            .expect("dummy remove_all should succeed");
        assert!(removed >= 1);
        // After remove_all, the key is gone. force=false returns -1 status.
        let status = store
            .remove("alpha", false, None)
            .expect("dummy remove should succeed");
        assert_eq!(status, -1);
        Python::with_gil(|py| {
            assert!(store.list_segments(py).is_err());
        });

        store.close();
        allocator
            .free(write_ptr)
            .expect("dummy write buffer should free");
        allocator
            .free(read_ptr)
            .expect("dummy read buffer should free");
        server.shutdown().expect("dummy server should stop");
    }

    #[test]
    fn dummy_batch_get_distinguishes_all_missing_from_empty_input() {
        init_python();
        let (mut store, server) = build_dummy_store("py-dummy-batch-get-missing");
        Python::with_gil(|py| {
            assert!(store.batch_get(py, vec![], None).unwrap().is_empty());
            let err = store
                .batch_get(py, vec!["a".into(), "b".into()], None)
                .expect_err("all keys missing must fail");
            assert!(err.is_instance_of::<PyKeyError>(py));
            assert!(err.to_string().contains("no resolvable objects in batch"));
        });
        store.close();
        server.shutdown().unwrap();
    }

    #[test]
    fn dummy_batch_get_propagates_route_lookup_failure() {
        init_python();
        let (tx, _rx) = std::sync::mpsc::channel();
        let metadata = BlockingHealthMetadata::new(
            Arc::default(),
            Arc::default(),
            Arc::default(),
            Arc::default(),
            tx,
        )
        .with_fail_route_lookup(Arc::new(AtomicBool::new(true)));
        let (mut store, server) =
            build_dummy_store_with_metadata("py-dummy-batch-get-error", Arc::new(metadata));
        Python::with_gil(|py| {
            let err = store
                .batch_get(py, vec!["a".into()], None)
                .expect_err("route lookup failures must propagate");
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            assert!(err.to_string().contains("injected route lookup failure"));
        });
        store.close();
        server.shutdown().unwrap();
    }

    #[test]
    fn dummy_batch_get_returns_empty_bytes_for_missing_keys() {
        init_python();
        let (mut store, server) = build_dummy_store("py-dummy-batch-get-partial");
        store
            .put(
                "alpha",
                b"one".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy put should succeed");

        Python::with_gil(|py| {
            let batch = store
                .batch_get(py, vec!["alpha".to_string(), "missing".to_string()], None)
                .expect("dummy batch_get should succeed with a partial miss");
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0].bind(py).as_bytes(), b"one");
            assert_eq!(batch[1].bind(py).as_bytes(), b"");
        });

        store.close();
        server.shutdown().expect("dummy server should stop");
    }

    #[test]
    fn real_hot_cache_invalidates_on_partial_batch_remove_and_debug_eviction() {
        let _guard = env_test_lock().lock();
        let _cache_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_SIZE", "4096");
        let _block_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "1024");
        let _use_shm = EnvVarGuard::unset("MC_STORE_LOCAL_HOT_CACHE_USE_SHM");
        init_python();
        let mut store = build_real_store("py-cache-invalidation");
        let dispatcher = store.real_dispatcher().unwrap();
        for key in ["first", "second"] {
            dispatcher
                .run(move |client| client.put(key, b"old"))
                .unwrap();
            assert_eq!(dispatcher.get_value(key.into(), None).unwrap(), b"old");
            assert!(dispatcher.hot_cache_contains_for_test("default", key));
        }
        assert!(store
            .batch_remove(vec!["first".into(), "missing".into()], false, None)
            .is_err());
        assert!(!dispatcher.hot_cache_contains_for_test("default", "first"));
        assert!(dispatcher.get_value("first".into(), None).is_err());
        assert!(dispatcher.hot_cache_contains_for_test("default", "second"));
        Python::with_gil(|py| store.debug_evict_all(py)).unwrap();
        assert!(!dispatcher.hot_cache_contains_for_test("default", "second"));
        store.close();
    }

    #[test]
    fn real_get_reuses_local_hot_cache_after_remote_delete() {
        let _guard = env_test_lock().lock();
        let _cache_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_SIZE", "4096");
        let _block_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "1024");
        let _use_shm = EnvVarGuard::unset("MC_STORE_LOCAL_HOT_CACHE_USE_SHM");
        init_python();
        let mut store = build_real_store("py-real-hot-cache");
        store
            .put(
                "alpha",
                b"one".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put should succeed");

        Python::with_gil(|py| {
            assert_eq!(
                store
                    .get(py, "alpha", None)
                    .expect("first get should succeed")
                    .as_bytes(),
                b"one"
            );
        });
        assert!(store
            .real_dispatcher()
            .expect("real dispatcher should exist")
            .hot_cache_contains_for_test("default", "alpha"));
        store
            .real_dispatcher()
            .expect("real dispatcher should exist")
            .run(|client| client.remove("alpha", true))
            .expect("raw remove should succeed");
        Python::with_gil(|py| {
            assert_eq!(
                store
                    .get(py, "alpha", None)
                    .expect("cache-backed get should succeed")
                    .as_bytes(),
                b"one"
            );
        });
        store.close();
    }

    #[test]
    fn dummy_get_into_ranges_basic() {
        init_python();
        let (store, _server) = build_dummy_store("py-ranges");

        let data1 = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let data2 = b"abcdefghijklmnopqrstuvwxyz0123456789";
        store
            .put(
                "key1",
                data1.to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put key1 should succeed");
        store
            .put(
                "key2",
                data2.to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put key2 should succeed");

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let buf0 = allocator.alloc(32).expect("alloc buf0");
        let buf1 = allocator.alloc(32).expect("alloc buf1");
        store.register_buffer(buf0, 32).expect("register buf0");
        store.register_buffer(buf1, 32).expect("register buf1");

        unsafe {
            std::ptr::write_bytes(buf0 as *mut u8, b'_', 32);
            std::ptr::write_bytes(buf1 as *mut u8, b'_', 32);
        }

        let results = store
            .get_into_ranges(
                vec![buf0, buf1],
                vec![
                    vec!["key1".to_string(), "key2".to_string()],
                    vec!["key2".to_string(), "key1".to_string()],
                ],
                vec![vec![vec![0, 20], vec![8]], vec![vec![4], vec![16]]],
                vec![vec![vec![2, 30], vec![10]], vec![vec![0], vec![12]]],
                vec![vec![vec![4, 3], vec![6]], vec![vec![6], vec![4]]],
                Some(vec![32, 32]),
                None,
            )
            .expect("get_into_ranges should succeed");

        assert_eq!(
            results,
            vec![vec![vec![4, 3], vec![6]], vec![vec![6], vec![4]]]
        );

        unsafe {
            assert_eq!(slice::from_raw_parts(buf0 as *const u8, 4), &data1[2..6]);
            assert_eq!(
                slice::from_raw_parts((buf0 + 8) as *const u8, 6),
                &data2[10..16]
            );
            assert_eq!(
                slice::from_raw_parts((buf0 + 20) as *const u8, 3),
                &data1[30..33]
            );
            assert_eq!(
                slice::from_raw_parts((buf1 + 4) as *const u8, 6),
                &data2[0..6]
            );
            assert_eq!(
                slice::from_raw_parts((buf1 + 16) as *const u8, 4),
                &data1[12..16]
            );
        }

        store
            .unregister_buffer(buf0, Some(32))
            .expect("unregister buf0");
        store
            .unregister_buffer(buf1, Some(32))
            .expect("unregister buf1");
    }

    #[test]
    fn dummy_get_into_ranges_shape_mismatch() {
        init_python();
        let (store, _server) = build_dummy_store("py-ranges-mismatch");

        store
            .put(
                "key1",
                b"hello world".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put should succeed");

        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let buf0 = allocator.alloc(32).expect("alloc buf0");
        store.register_buffer(buf0, 32).expect("register buf0");

        // Fragment count mismatch: dst_offsets has 1 but src_offsets has 2
        let results = store
            .get_into_ranges(
                vec![buf0],
                vec![vec!["key1".to_string()]],
                vec![vec![vec![0]]],
                vec![vec![vec![0, 1]]],
                vec![vec![vec![4, 4]]],
                Some(vec![32]),
                None,
            )
            .expect("get_into_ranges should succeed with partial errors");
        assert!(results[0][0][0] < 0);

        // Source overflow: src_offset + size > object_length
        let results = store
            .get_into_ranges(
                vec![buf0],
                vec![vec!["key1".to_string()]],
                vec![vec![vec![0]]],
                vec![vec![vec![10]]],
                vec![vec![vec![4]]],
                Some(vec![32]),
                None,
            )
            .expect("get_into_ranges should return error for source overflow");
        assert!(results[0][0][0] < 0);

        // Destination overflow: dst_offset + size > buffer_size
        let results = store
            .get_into_ranges(
                vec![buf0],
                vec![vec!["key1".to_string()]],
                vec![vec![vec![30]]],
                vec![vec![vec![0]]],
                vec![vec![vec![4]]],
                Some(vec![32]),
                None,
            )
            .expect("get_into_ranges should return error for dest overflow");
        assert!(results[0][0][0] < 0);

        // Missing key partial failure
        let results = store
            .get_into_ranges(
                vec![buf0],
                vec![vec!["missing-key".to_string(), "key1".to_string()]],
                vec![vec![vec![0], vec![8]]],
                vec![vec![vec![0], vec![0]]],
                vec![vec![vec![4], vec![4]]],
                Some(vec![32]),
                None,
            )
            .expect("missing key should return partial failure");
        assert!(results[0][0][0] < 0);
        assert_eq!(results[0][1][0], 4);

        // Zero-size read should succeed with 0 bytes
        let results = store
            .get_into_ranges(
                vec![buf0],
                vec![vec!["key1".to_string()]],
                vec![vec![vec![0]]],
                vec![vec![vec![0]]],
                vec![vec![vec![0]]],
                Some(vec![32]),
                None,
            )
            .expect("zero-size read should succeed");
        assert_eq!(results[0][0][0], 0);

        store
            .unregister_buffer(buf0, Some(32))
            .expect("unregister buf0");
    }

    /// TP 4→8 split: Trainer produces 4 shards (256 bytes each), Rollouter has 8 ranks
    /// each reading 128 bytes from one Trainer shard with src_offset = (rank % 2) * 128.
    #[test]
    fn dummy_get_into_ranges_tp_split() {
        init_python();
        let (store, _server) = build_dummy_store("py-ranges-tp-split");

        const SHARD_SIZE: usize = 256;
        const TRAINER_TP: usize = 4;
        const ROLLOUTER_TP: usize = 8;
        const RANK_SIZE: usize = SHARD_SIZE * TRAINER_TP / ROLLOUTER_TP; // 128

        // Trainer writes 4 shards with recognizable patterns
        for shard_id in 0..TRAINER_TP {
            let data: Vec<u8> = (0..SHARD_SIZE)
                .map(|i| ((shard_id + i) & 0xFF) as u8)
                .collect();
            let key = format!("layer.0.weight.tp{}", shard_id);
            store
                .put(
                    &key, data, None, None, None, None, None, None, true, false, false,
                )
                .expect("put trainer shard");
        }

        // Allocate and register one buffer per Rollouter rank
        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let mut buffer_ptrs: Vec<usize> = Vec::new();
        for _ in 0..ROLLOUTER_TP {
            let buf = allocator.alloc(RANK_SIZE).expect("alloc buffer");
            store
                .register_buffer(buf, RANK_SIZE)
                .expect("register buffer");
            unsafe {
                std::ptr::write_bytes(buf as *mut u8, 0xFF, RANK_SIZE);
            }
            buffer_ptrs.push(buf);
        }

        // Build get_into_ranges parameters
        // Each Rollouter rank reads from exactly 1 Trainer shard
        let mut all_keys: Vec<Vec<String>> = Vec::new();
        let mut all_dst_offsets: Vec<Vec<Vec<usize>>> = Vec::new();
        let mut all_src_offsets: Vec<Vec<Vec<usize>>> = Vec::new();
        let mut all_sizes: Vec<Vec<Vec<usize>>> = Vec::new();

        for rank in 0..ROLLOUTER_TP {
            let trainer_shard = rank / 2;
            let src_offset = (rank % 2) * RANK_SIZE;
            let key = format!("layer.0.weight.tp{}", trainer_shard);

            all_keys.push(vec![key]);
            all_dst_offsets.push(vec![vec![0]]);
            all_src_offsets.push(vec![vec![src_offset]]);
            all_sizes.push(vec![vec![RANK_SIZE]]);
        }

        let buffer_sizes: Vec<usize> = vec![RANK_SIZE; ROLLOUTER_TP];

        let results = store
            .get_into_ranges(
                buffer_ptrs.clone(),
                all_keys,
                all_dst_offsets,
                all_src_offsets,
                all_sizes,
                Some(buffer_sizes),
                None,
            )
            .expect("get_into_ranges should succeed");

        // Verify: all results should be positive (success = bytes read)
        for (rank, buf_results) in results.iter().enumerate() {
            for (key_idx, key_results) in buf_results.iter().enumerate() {
                for (frag_idx, &val) in key_results.iter().enumerate() {
                    assert!(
                        val > 0,
                        "rank {} key {} frag {} failed with {}",
                        rank,
                        key_idx,
                        frag_idx,
                        val
                    );
                }
            }
        }

        // Verify buffer contents match expected data
        for rank in 0..ROLLOUTER_TP {
            let trainer_shard = rank / 2;
            let src_offset = (rank % 2) * RANK_SIZE;
            let expected: Vec<u8> = (0..RANK_SIZE)
                .map(|i| ((trainer_shard + src_offset + i) & 0xFF) as u8)
                .collect();
            let actual =
                unsafe { slice::from_raw_parts(buffer_ptrs[rank] as *const u8, RANK_SIZE) };
            assert_eq!(
                actual,
                expected.as_slice(),
                "rank {} buffer content mismatch",
                rank
            );
        }

        for &buf in &buffer_ptrs {
            store
                .unregister_buffer(buf, Some(RANK_SIZE))
                .expect("unregister buffer");
        }
    }

    /// TP 8→4 merge: Trainer produces 8 shards (128 bytes each), Rollouter has 4 ranks
    /// each reading 2 full Trainer shards concatenated into one 256-byte buffer.
    #[test]
    fn dummy_get_into_ranges_tp_merge() {
        init_python();
        let (store, _server) = build_dummy_store("py-ranges-tp-merge");

        const SHARD_SIZE: usize = 128;
        const TRAINER_TP: usize = 8;
        const ROLLOUTER_TP: usize = 4;
        const RANK_SIZE: usize = SHARD_SIZE * TRAINER_TP / ROLLOUTER_TP; // 256

        // Trainer writes 8 shards with recognizable patterns
        for shard_id in 0..TRAINER_TP {
            let data: Vec<u8> = (0..SHARD_SIZE)
                .map(|i| ((shard_id + i) & 0xFF) as u8)
                .collect();
            let key = format!("layer.0.weight.tp{}", shard_id);
            store
                .put(
                    &key, data, None, None, None, None, None, None, true, false, false,
                )
                .expect("put trainer shard");
        }

        // Allocate and register one buffer per Rollouter rank
        let allocator = PyMooncakeHostMemAllocator::new(None, None, None);
        let mut buffer_ptrs: Vec<usize> = Vec::new();
        for _ in 0..ROLLOUTER_TP {
            let buf = allocator.alloc(RANK_SIZE).expect("alloc buffer");
            store
                .register_buffer(buf, RANK_SIZE)
                .expect("register buffer");
            unsafe {
                std::ptr::write_bytes(buf as *mut u8, 0xFF, RANK_SIZE);
            }
            buffer_ptrs.push(buf);
        }

        // Build get_into_ranges parameters
        // Each Rollouter rank reads from 2 Trainer shards, concatenating them
        let mut all_keys: Vec<Vec<String>> = Vec::new();
        let mut all_dst_offsets: Vec<Vec<Vec<usize>>> = Vec::new();
        let mut all_src_offsets: Vec<Vec<Vec<usize>>> = Vec::new();
        let mut all_sizes: Vec<Vec<Vec<usize>>> = Vec::new();

        for rank in 0..ROLLOUTER_TP {
            let shard_a = 2 * rank;
            let shard_b = 2 * rank + 1;
            let key_a = format!("layer.0.weight.tp{}", shard_a);
            let key_b = format!("layer.0.weight.tp{}", shard_b);

            all_keys.push(vec![key_a, key_b]);
            all_dst_offsets.push(vec![vec![0], vec![SHARD_SIZE]]);
            all_src_offsets.push(vec![vec![0], vec![0]]);
            all_sizes.push(vec![vec![SHARD_SIZE], vec![SHARD_SIZE]]);
        }

        let buffer_sizes: Vec<usize> = vec![RANK_SIZE; ROLLOUTER_TP];

        let results = store
            .get_into_ranges(
                buffer_ptrs.clone(),
                all_keys,
                all_dst_offsets,
                all_src_offsets,
                all_sizes,
                Some(buffer_sizes),
                None,
            )
            .expect("get_into_ranges should succeed");

        // Verify: all results positive
        for (rank, buf_results) in results.iter().enumerate() {
            for (key_idx, key_results) in buf_results.iter().enumerate() {
                for (frag_idx, &val) in key_results.iter().enumerate() {
                    assert!(
                        val > 0,
                        "rank {} key {} frag {} failed with {}",
                        rank,
                        key_idx,
                        frag_idx,
                        val
                    );
                }
            }
        }

        // Verify buffer contents: rank buffer = [shard_a data | shard_b data]
        for rank in 0..ROLLOUTER_TP {
            let shard_a = 2 * rank;
            let shard_b = 2 * rank + 1;

            let expected_a: Vec<u8> = (0..SHARD_SIZE)
                .map(|i| ((shard_a + i) & 0xFF) as u8)
                .collect();
            let expected_b: Vec<u8> = (0..SHARD_SIZE)
                .map(|i| ((shard_b + i) & 0xFF) as u8)
                .collect();

            let actual =
                unsafe { slice::from_raw_parts(buffer_ptrs[rank] as *const u8, RANK_SIZE) };
            assert_eq!(
                &actual[..SHARD_SIZE],
                expected_a.as_slice(),
                "rank {} first half mismatch",
                rank
            );
            assert_eq!(
                &actual[SHARD_SIZE..],
                expected_b.as_slice(),
                "rank {} second half mismatch",
                rank
            );
        }

        for &buf in &buffer_ptrs {
            store
                .unregister_buffer(buf, Some(RANK_SIZE))
                .expect("unregister buffer");
        }
    }

    #[test]
    fn real_hot_cache_isolated_by_compat_scope() {
        let _guard = env_test_lock().lock();
        let _cache_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_CACHE_SIZE", "4096");
        let _block_size = EnvVarGuard::set("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "1024");
        let _use_shm = EnvVarGuard::unset("MC_STORE_LOCAL_HOT_CACHE_USE_SHM");
        init_python();

        let metadata = Arc::new(InMemoryMetadataBackend::new());
        let mut store_a = build_real_store_with_dispatcher_scope_and_metadata(
            "py-real-hot-cache-scope-a",
            "scope/a",
            metadata.clone(),
        );
        let mut store_b = build_real_store_with_dispatcher_scope_and_metadata(
            "py-real-hot-cache-scope-b",
            "scope/b",
            metadata,
        );

        store_a
            .put(
                "alpha",
                b"one".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("scoped put should succeed");

        Python::with_gil(|py| {
            assert_eq!(
                store_a
                    .get(py, "alpha", None)
                    .expect("scope a get should succeed")
                    .as_bytes(),
                b"one"
            );
        });

        let dispatcher_a = store_a
            .real_dispatcher()
            .expect("scope a dispatcher should exist");
        let dispatcher_b = store_b
            .real_dispatcher()
            .expect("scope b dispatcher should exist");
        assert!(dispatcher_a.hot_cache_contains_in_scope_for_test("scope/a", "default", "alpha"));
        assert!(!dispatcher_a.hot_cache_contains_in_scope_for_test("scope/b", "default", "alpha"));
        assert!(!dispatcher_b.hot_cache_contains_in_scope_for_test("scope/b", "default", "alpha"));
        assert!(!dispatcher_b.hot_cache_contains_in_scope_for_test("scope/a", "default", "alpha"));

        store_a.close();
        store_b.close();
    }

    struct ReleaseGuard(Arc<AtomicBool>);

    impl Drop for ReleaseGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn real_is_exist_distinguishes_present_missing_and_timeout_failure() {
        init_python();
        let uninitialized = PyMooncakeDistributedStore::new();
        assert!(uninitialized.is_exist("alpha", None).is_err());

        let block_route_lookup = Arc::new(AtomicBool::new(false));
        let fail_route_lookup = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let metadata = Arc::new(
            BlockingHealthMetadata::new_with_route_lookup(
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
                block_route_lookup.clone(),
                Arc::new(AtomicBool::new(false)),
                release.clone(),
                entered_tx,
            )
            .with_fail_route_lookup(fail_route_lookup.clone()),
        );
        let client = build_client_with_metadata("py-real-is-exist-contract", metadata);
        let dispatcher = StoreDispatcher::spawn_with_timeouts(
            client,
            "dispatcher-py-real-is-exist-contract",
            Duration::from_millis(50),
            Duration::from_secs(5),
        )
        .expect("dispatcher should spawn");
        dispatcher
            .register_local_memory()
            .expect("local memory should register");
        let mut store = PyMooncakeDistributedStore::new();
        store.replace_backend(StoreBackend::Real(dispatcher));

        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("missing key should return 0"),
            0
        );
        store
            .put(
                "alpha",
                b"payload".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("put should succeed");
        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("present key should return 1"),
            1
        );

        // Immediate metadata failure returns negative status (-3) rather than missing (0).
        fail_route_lookup.store(true, Ordering::SeqCst);
        let metadata_err_status = store
            .is_exist("alpha", None)
            .expect("soft-fail metadata error should return negative status");
        assert_eq!(metadata_err_status, -3);
        assert_eq!(
            store
                .batch_is_exist(vec!["alpha".to_string()], None)
                .expect("batch_is_exist metadata error should return negative status"),
            vec![-3]
        );
        fail_route_lookup.store(false, Ordering::SeqCst);

        // Dispatcher timeout returns negative status (-4) rather than missing (0).
        // Declare guard after `store` so it drops before the Tokio runtime shuts down.
        let _release_guard = ReleaseGuard(release.clone());
        block_route_lookup.store(true, Ordering::SeqCst);
        let timeout_status = store
            .is_exist("alpha", None)
            .expect("soft-fail timeout should return negative status");
        assert_eq!(timeout_status, -4);
        assert_eq!(
            store
                .batch_is_exist(vec!["alpha".to_string()], None)
                .expect("batch_is_exist timeout should return negative status"),
            vec![-4]
        );
        let _ = entered_rx.recv_timeout(Duration::from_secs(1));
        release.store(true, Ordering::SeqCst);
        block_route_lookup.store(false, Ordering::SeqCst);

        assert_eq!(
            store
                .remove("alpha", true, None)
                .expect("remove should succeed"),
            0
        );
        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("deleted key should return 0"),
            0
        );

        store.close();
        assert!(store.is_exist("alpha", None).is_err());
    }

    #[test]
    fn dummy_is_exist_preserves_daemon_error_and_rpc_failure() {
        let _guard = env_test_lock().lock();
        init_python();
        let block_route_lookup = Arc::new(AtomicBool::new(false));
        let fail_route_lookup = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let metadata = Arc::new(
            BlockingHealthMetadata::new_with_route_lookup(
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
                block_route_lookup.clone(),
                Arc::new(AtomicBool::new(false)),
                release.clone(),
                entered_tx,
            )
            .with_fail_route_lookup(fail_route_lookup.clone()),
        );
        let client = build_client_with_metadata("py-dummy-is-exist-contract", metadata);
        let dispatcher = Arc::new(
            StoreDispatcher::spawn_with_timeouts(
                client,
                "dispatcher-py-dummy-is-exist-contract",
                Duration::from_millis(50),
                Duration::from_secs(5),
            )
            .expect("dummy dispatcher should spawn"),
        );
        dispatcher
            .register_local_memory()
            .expect("dummy local memory should register");
        let worker_scope = "dummy-worker-is-exist-contract".to_string();
        let server = start_dummy_store_server(dispatcher, &bind_addr(), &worker_scope)
            .expect("dummy server should start");
        let mut store = PyMooncakeDistributedStore::new();
        store
            .setup_dummy(0, 0, server.address(), None, Some(worker_scope))
            .expect("dummy store should connect");
        for _ in 0..40 {
            if store.health_check().expect("health check should succeed") == 0 {
                break;
            }
            sleep(Duration::from_millis(25));
        }

        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("missing dummy key should return 0"),
            0
        );
        store
            .put(
                "alpha",
                b"payload".to_vec(),
                None,
                None,
                None,
                None,
                None,
                None,
                true,
                false,
                false,
            )
            .expect("dummy put should succeed");
        assert_eq!(
            store
                .is_exist("alpha", None)
                .expect("present dummy key should return 1"),
            1
        );

        // Immediate metadata error inside execute_batch_is_exist causes the daemon
        // to return [-1]; dummy is_exist must preserve -1 instead of folding it to 0.
        fail_route_lookup.store(true, Ordering::SeqCst);
        let daemon_error_status = store
            .is_exist("alpha", None)
            .expect("daemon backend failure should return negative status");
        assert_eq!(daemon_error_status, -1);
        assert_eq!(
            store
                .batch_is_exist(vec!["alpha".to_string()], None)
                .expect("dummy batch_is_exist should preserve daemon -1"),
            vec![-1]
        );
        fail_route_lookup.store(false, Ordering::SeqCst);

        // Dispatcher timeout surfaces as a gRPC DeadlineExceeded -> Err on native dummy.
        // Declare guard after `server` and `store` so it unblocks the worker before teardown.
        let _release_guard = ReleaseGuard(release.clone());
        block_route_lookup.store(true, Ordering::SeqCst);
        assert!(store.is_exist("alpha", None).is_err());
        assert!(store
            .batch_is_exist(vec!["alpha".to_string()], None)
            .is_err());
        let _ = entered_rx.recv_timeout(Duration::from_secs(1));
        release.store(true, Ordering::SeqCst);
        block_route_lookup.store(false, Ordering::SeqCst);

        server.shutdown().expect("dummy server should stop");
        assert!(store.is_exist("alpha", None).is_err());
        store.close();
    }
}
