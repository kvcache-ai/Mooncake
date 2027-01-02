use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use mooncake_store_client::ReplicationPolicy;
use mooncake_store_core::{Result, StoreError};
use parking_lot::RwLock;
use tokio::runtime::Runtime;
use tonic::transport::{Channel, Endpoint};

use crate::config::CompatTimeoutConfig;
use crate::dummy_service::pb;
use crate::shm::{
    dummy_ipc_socket_path, hot_cache_ipc_socket_path, request_hot_cache_region,
    resolve_shared_regions_batch, send_shm_register_request, shared_region_for_registration,
    DummyClientId, OwnedMappedRegion, ResolvedSharedRegion, ShmRegisterRequest,
};

#[derive(Clone, Copy)]
enum RegisteredRegionEntry {
    Pending,
    Registered(RegisteredRegion),
    Unregistering,
}

struct PendingRegistrationGuard<'a> {
    regions: &'a RwLock<BTreeMap<usize, RegisteredRegionEntry>>,
    buffer_ptr: usize,
    armed: bool,
}

impl Drop for PendingRegistrationGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut regions = self.regions.write();
            if matches!(
                regions.get(&self.buffer_ptr),
                Some(RegisteredRegionEntry::Pending)
            ) {
                regions.remove(&self.buffer_ptr);
            }
        }
    }
}

pub struct DummySession {
    runtime: Arc<Runtime>,
    channel: Channel,
    server_addr: String,
    socket_path: PathBuf,
    hot_cache_socket_path: PathBuf,
    client_id: DummyClientId,
    rpc_timeout: Duration,
    registered_regions: RwLock<BTreeMap<usize, RegisteredRegionEntry>>,
    hot_cache_region: RwLock<Option<Arc<OwnedMappedRegion>>>,
}

// A batch pins every hit before the first destination is validated. Keep
// the full reply alive for cleanup, including hits we never reach.
struct HotCachePins<F: FnOnce() -> Result<()>>(Option<F>);

impl<F: FnOnce() -> Result<()>> HotCachePins<F> {
    fn new(release: F) -> Self {
        Self(Some(release))
    }

    fn release(mut self) {
        self.release_once();
    }

    fn release_once(&mut self) {
        if let Some(release) = self.0.take() {
            if let Err(error) = release() {
                tracing::warn!(%error, "failed to release dummy hot cache pins");
            }
        }
    }
}

impl<F: FnOnce() -> Result<()>> Drop for HotCachePins<F> {
    fn drop(&mut self) {
        self.release_once();
    }
}

#[derive(Clone, Copy)]
struct RegisteredRegion {
    region_id: u64,
    requested_len: usize,
}

impl DummySession {
    pub fn connect(server_addr: &str, worker_scope: impl Into<String>) -> Result<Self> {
        let timeouts = CompatTimeoutConfig::from_env();
        Self::connect_with_rpc_timeout(server_addr, worker_scope, timeouts.dummy_rpc_timeout)
    }

    pub fn connect_with_rpc_timeout(
        server_addr: &str,
        worker_scope: impl Into<String>,
        rpc_timeout: Duration,
    ) -> Result<Self> {
        let worker_scope = worker_scope.into();
        let endpoint_uri = format!("http://{server_addr}");
        static NEXT_DUMMY_RUNTIME_ID: AtomicU64 = AtomicU64::new(1);
        let runtime_id = NEXT_DUMMY_RUNTIME_ID.fetch_add(1, Ordering::Relaxed);
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name(format!("dummy-session-{runtime_id}"))
                .enable_all()
                .build()
                .map_err(|error| {
                    StoreError::Transport(format!("dummy runtime should initialize: {error}"))
                })?,
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        let channel = 'connect: loop {
            let endpoint = Endpoint::from_shared(endpoint_uri.clone()).map_err(|error| {
                StoreError::Transport(format!("invalid dummy server endpoint: {error}"))
            })?;
            match runtime.block_on(endpoint.connect()) {
                Ok(channel) => break 'connect channel,
                Err(_) if Instant::now() < deadline => {
                    sleep(Duration::from_millis(25));
                }
                Err(error) => {
                    return Err(StoreError::Transport(format!(
                        "failed to connect to dummy server {server_addr}: {error}",
                    )));
                }
            }
        };
        let session = Self {
            runtime,
            channel,
            server_addr: server_addr.to_string(),
            socket_path: dummy_ipc_socket_path(server_addr, &worker_scope),
            hot_cache_socket_path: hot_cache_ipc_socket_path(server_addr, &worker_scope),
            client_id: DummyClientId::new(),
            rpc_timeout,
            registered_regions: RwLock::new(BTreeMap::new()),
            hot_cache_region: RwLock::new(None),
        };
        session.try_map_hot_cache();
        Ok(session)
    }

    pub fn server_addr(&self) -> &str {
        &self.server_addr
    }

    pub fn close(&self) {
        let pointers = self
            .registered_regions
            .read()
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for pointer in pointers {
            let _ = self.unregister_buffer(pointer, None);
        }
        let _ = self.hot_cache_region.write().take();
    }

    pub fn health_check(&self) -> i32 {
        let request = pb::HealthRequest {};
        match self.rpc(|mut client| async move { client.health(request).await }) {
            Ok(reply) => reply.into_inner().status,
            Err(_) => 2,
        }
    }

    pub fn put(
        &self,
        key: &str,
        value: &[u8],
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<i32> {
        let request = pb::PutRequest {
            key: key.to_string(),
            tenant: tenant.unwrap_or_default().to_string(),
            value: value.to_vec(),
            replication: policy.map(replication_to_proto),
        };
        Ok(self
            .rpc(|mut client| async move { client.put(request).await })?
            .into_inner()
            .status)
    }

    pub fn get(&self, key: &str, tenant: Option<&str>) -> Result<(i32, Vec<u8>)> {
        if let Some(value) = self.try_get_hot_cache_bytes(key, tenant)? {
            return Ok((0, value));
        }
        let request = pb::GetRequest {
            key: key.to_string(),
            tenant: tenant.unwrap_or_default().to_string(),
        };
        let reply = self
            .rpc(|mut client| async move { client.get(request).await })?
            .into_inner();
        Ok((reply.status, reply.value))
    }

    pub fn remove(&self, key: &str, tenant: Option<&str>, force: bool) -> Result<i32> {
        let request = pb::RemoveRequest {
            key: key.to_string(),
            tenant: tenant.unwrap_or_default().to_string(),
            force,
        };
        Ok(self
            .rpc(|mut client| async move { client.remove(request).await })?
            .into_inner()
            .status)
    }

    pub fn batch_remove(
        &self,
        keys: &[String],
        tenant: Option<&str>,
        force: bool,
    ) -> Result<Vec<i32>> {
        let tenant_str = tenant.unwrap_or_default().to_string();
        let request = pb::BatchRemoveRequest {
            objects: keys
                .iter()
                .map(|key| pb::ObjectRef {
                    key: key.clone(),
                    tenant: tenant_str.clone(),
                })
                .collect(),
            force,
        };
        Ok(self
            .rpc(|mut client| async move { client.batch_remove(request).await })?
            .into_inner()
            .statuses)
    }

    pub fn batch_is_exist(&self, keys: &[String], tenant: Option<&str>) -> Result<Vec<i32>> {
        let request = pb::BatchIsExistRequest {
            objects: keys
                .iter()
                .map(|key| pb::ObjectRef {
                    key: key.clone(),
                    tenant: tenant.unwrap_or_default().to_string(),
                })
                .collect(),
        };
        let statuses = self
            .rpc(|mut client| async move { client.batch_is_exist(request).await })?
            .into_inner()
            .statuses;
        if statuses.len() != keys.len() {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_is_exist returned {} statuses for {} keys",
                statuses.len(),
                keys.len()
            )));
        }
        if let Some(&status) = statuses.iter().find(|&&status| status > 1) {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_is_exist returned invalid status {status}"
            )));
        }
        Ok(statuses)
    }

    pub fn register_buffer(&self, buffer_ptr: usize, size: usize) -> Result<i32> {
        {
            let mut regions = self.registered_regions.write();
            use std::collections::btree_map::Entry;
            match regions.entry(buffer_ptr) {
                Entry::Occupied(_) => {
                    return Err(StoreError::Allocator(format!(
                        "buffer {buffer_ptr:#x} is already registered"
                    )));
                }
                Entry::Vacant(vacant) => {
                    vacant.insert(RegisteredRegionEntry::Pending);
                }
            }
        }
        let mut guard = PendingRegistrationGuard {
            regions: &self.registered_regions,
            buffer_ptr,
            armed: true,
        };

        let registration = shared_region_for_registration(buffer_ptr, size)?;
        let request = ShmRegisterRequest::new(
            self.client_id,
            registration.region_id,
            registration.registered_len,
        )
        .with_transparent_hugepage(registration.transparent_hugepage);
        send_shm_register_request(&self.socket_path, &request, &registration.fd)?;

        let mut regions = self.registered_regions.write();
        regions.insert(
            buffer_ptr,
            RegisteredRegionEntry::Registered(RegisteredRegion {
                region_id: registration.region_id,
                requested_len: registration.requested_len,
            }),
        );
        guard.armed = false;
        Ok(0)
    }

    pub fn unregister_buffer(&self, buffer_ptr: usize, size: Option<usize>) -> Result<i32> {
        let region = {
            let mut regions = self.registered_regions.write();
            match regions.get(&buffer_ptr).copied() {
                None => {
                    return Err(StoreError::NotFound(format!(
                        "buffer {buffer_ptr:#x} is not registered"
                    )));
                }
                Some(RegisteredRegionEntry::Pending) => {
                    return Err(StoreError::InvalidState(format!(
                        "buffer {buffer_ptr:#x} registration is still in progress"
                    )));
                }
                Some(RegisteredRegionEntry::Unregistering) => {
                    return Err(StoreError::InvalidState(format!(
                        "buffer {buffer_ptr:#x} unregistration is still in progress"
                    )));
                }
                Some(RegisteredRegionEntry::Registered(region)) => {
                    if let Some(size) = size {
                        if size != region.requested_len {
                            return Err(StoreError::Allocator(format!(
                                "registered buffer size mismatch: requested={size} actual={}",
                                region.requested_len
                            )));
                        }
                    }
                    regions.insert(buffer_ptr, RegisteredRegionEntry::Unregistering);
                    region
                }
            }
        };

        let request = pb::UnregisterRegionRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            region_id: region.region_id,
        };
        match self.rpc(|mut client| async move { client.unregister_region(request).await }) {
            Ok(response) => {
                let mut regions = self.registered_regions.write();
                if matches!(
                    regions.get(&buffer_ptr),
                    Some(RegisteredRegionEntry::Unregistering)
                ) {
                    regions.remove(&buffer_ptr);
                }
                Ok(response.into_inner().status)
            }
            Err(error) => {
                let mut regions = self.registered_regions.write();
                if matches!(
                    regions.get(&buffer_ptr),
                    Some(RegisteredRegionEntry::Unregistering)
                ) {
                    regions.insert(buffer_ptr, RegisteredRegionEntry::Registered(region));
                }
                Err(error)
            }
        }
    }

    pub fn batch_put_from(
        &self,
        items: &[(String, usize, usize)],
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<Vec<i32>> {
        let resolved =
            self.resolve_registered_batch(items.iter().map(|(_, ptr, size)| (*ptr, *size)))?;
        let request = pb::BatchPutFromRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            tenant: tenant.unwrap_or_default().to_string(),
            replication: policy.map(replication_to_proto),
            items: items
                .iter()
                .zip(resolved)
                .map(|((key, _, _), region)| pb::SharedPutItem {
                    key: key.clone(),
                    buffer: Some(shared_buffer_ref_from_resolved(&region)),
                })
                .collect(),
        };
        let statuses = self
            .rpc(|mut client| async move { client.batch_put_from(request).await })?
            .into_inner()
            .statuses;
        if statuses.len() != items.len() {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_put_from returned {} statuses for {} items",
                statuses.len(),
                items.len()
            )));
        }
        Ok(statuses)
    }

    pub fn batch_put_from_multi_buffers(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<Vec<i32>> {
        let resolved = self.resolve_registered_batch(
            items
                .iter()
                .flat_map(|(_, buffers)| buffers.iter().copied()),
        )?;
        let mut slice_offset = 0usize;
        let mut request_items = Vec::with_capacity(items.len());
        for (key, buffers) in items {
            let end = slice_offset + buffers.len();
            let group = resolved[slice_offset..end]
                .iter()
                .map(shared_buffer_ref_from_resolved)
                .collect();
            slice_offset = end;
            request_items.push(pb::SharedMultiPutItem {
                key: key.clone(),
                buffers: Some(pb::SharedBufferGroup { buffers: group }),
            });
        }
        let request = pb::BatchPutFromMultiBuffersRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            tenant: tenant.unwrap_or_default().to_string(),
            replication: policy.map(replication_to_proto),
            items: request_items,
        };
        let statuses = self
            .rpc(|mut client| async move { client.batch_put_from_multi_buffers(request).await })?
            .into_inner()
            .statuses;
        if statuses.len() != items.len() {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_put_from_multi_buffers returned {} statuses for {} items",
                statuses.len(),
                items.len()
            )));
        }
        Ok(statuses)
    }

    pub fn put_from(
        &self,
        key: &str,
        buffer_ptr: usize,
        size: usize,
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<i32> {
        Ok(self
            .batch_put_from(&[(key.to_string(), buffer_ptr, size)], tenant, policy)?
            .into_iter()
            .next()
            .unwrap_or(-1))
    }

    pub fn batch_get_into(
        &self,
        items: &[(String, usize, usize)],
        tenant: Option<&str>,
    ) -> Result<Vec<i64>> {
        let mut lengths = vec![-1; items.len()];
        let Some(hot_replies) = self.batch_acquire_hot_cache(items, tenant)? else {
            let resolved =
                self.resolve_registered_batch(items.iter().map(|(_, ptr, size)| (*ptr, *size)))?;
            let request = pb::BatchGetIntoRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: items
                    .iter()
                    .zip(resolved)
                    .map(|((key, _, _), region)| pb::SharedGetItem {
                        key: key.clone(),
                        buffer: Some(shared_buffer_ref_from_resolved(&region)),
                    })
                    .collect(),
            };
            let miss_lengths = self
                .rpc(|mut client| async move { client.batch_get_into(request).await })?
                .into_inner()
                .lengths;
            if miss_lengths.len() != items.len() {
                return Err(StoreError::InvalidState(format!(
                    "dummy batch_get_into returned {} lengths for {} items",
                    miss_lengths.len(),
                    items.len()
                )));
            }
            return Ok(miss_lengths);
        };

        let has_hits = hot_replies.iter().any(|reply| reply.status == 0);
        let mut pins =
            has_hits.then(|| HotCachePins::new(|| self.release_hot_cache_hits(&hot_replies)));
        let mut miss_indices = Vec::new();

        if has_hits {
            let hot_region = self.hot_cache_snapshot().ok_or_else(|| {
                StoreError::NotFound("dummy hot cache shm is not mapped".to_string())
            })?;
            let mut resolved_hits = self
                .resolve_registered_batch(
                    items
                        .iter()
                        .zip(hot_replies.iter())
                        .filter(|(_, reply)| reply.status == 0)
                        .map(|((_, ptr, size), _)| (*ptr, *size)),
                )?
                .into_iter();

            for (index, ((_, _, _), reply)) in items.iter().zip(hot_replies.iter()).enumerate() {
                if reply.status == 0 {
                    let region = resolved_hits
                        .next()
                        .expect("resolved hit count matches hit replies");
                    lengths[index] =
                        copy_hot_cache_reply_to_resolved(&hot_region, reply, region)? as i64;
                } else {
                    miss_indices.push(index);
                }
            }
            // Release hot-cache pins immediately after copying hits, before any miss fallback RPC.
            if let Some(pins_guard) = pins.take() {
                pins_guard.release();
            }
        } else {
            miss_indices.extend(0..items.len());
        }

        if !miss_indices.is_empty() {
            let resolved_misses = self.resolve_registered_batch(
                miss_indices.iter().map(|&idx| (items[idx].1, items[idx].2)),
            )?;
            let request = pb::BatchGetIntoRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: miss_indices
                    .iter()
                    .zip(resolved_misses)
                    .map(|(&index, region)| pb::SharedGetItem {
                        key: items[index].0.clone(),
                        buffer: Some(shared_buffer_ref_from_resolved(&region)),
                    })
                    .collect(),
            };
            let miss_lengths = self
                .rpc(|mut client| async move { client.batch_get_into(request).await })?
                .into_inner()
                .lengths;
            if miss_lengths.len() != miss_indices.len() {
                return Err(StoreError::InvalidState(format!(
                    "dummy batch_get_into returned {} lengths for {} misses",
                    miss_lengths.len(),
                    miss_indices.len()
                )));
            }
            for (&index, length) in miss_indices.iter().zip(miss_lengths) {
                lengths[index] = length;
            }
        }

        if let Some(pins_guard) = pins {
            pins_guard.release();
        }
        Ok(lengths)
    }

    pub fn batch_get_into_multi_buffers(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
    ) -> Result<Vec<i64>> {
        let mut lengths = vec![-1; items.len()];
        let Some(hot_replies) = self.batch_acquire_hot_cache_multi(items, tenant)? else {
            let resolved_misses = self.resolve_registered_batch(
                items
                    .iter()
                    .flat_map(|(_, buffers)| buffers.iter().copied()),
            )?;
            let mut slice_offset = 0usize;
            let mut request_items = Vec::with_capacity(items.len());
            for (key, buffers) in items {
                let end = slice_offset + buffers.len();
                let item_resolved = &resolved_misses[slice_offset..end];
                slice_offset = end;
                validate_non_overlapping_ranges(item_resolved)?;
                let group = item_resolved
                    .iter()
                    .map(shared_buffer_ref_from_resolved)
                    .collect();
                request_items.push(pb::SharedMultiGetItem {
                    key: key.clone(),
                    buffers: Some(pb::SharedBufferGroup { buffers: group }),
                });
            }
            let request = pb::BatchGetIntoMultiBuffersRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: request_items,
            };
            let miss_lengths = self
                .rpc(
                    |mut client| async move { client.batch_get_into_multi_buffers(request).await },
                )?
                .into_inner()
                .lengths;
            if miss_lengths.len() != items.len() {
                return Err(StoreError::InvalidState(format!(
                    "dummy batch_get_into_multi_buffers returned {} lengths for {} items",
                    miss_lengths.len(),
                    items.len()
                )));
            }
            return Ok(miss_lengths);
        };

        let has_hits = hot_replies.iter().any(|reply| reply.status == 0);
        let mut pins =
            has_hits.then(|| HotCachePins::new(|| self.release_hot_cache_hits(&hot_replies)));
        let mut miss_indices = Vec::new();

        if has_hits {
            let hot_region = self.hot_cache_snapshot().ok_or_else(|| {
                StoreError::NotFound("dummy hot cache shm is not mapped".to_string())
            })?;
            let resolved_hits = self.resolve_registered_batch(
                items
                    .iter()
                    .zip(hot_replies.iter())
                    .filter(|(_, reply)| reply.status == 0)
                    .flat_map(|((_, buffers), _)| buffers.iter().copied()),
            )?;
            let mut slice_offset = 0usize;

            for (index, ((_, buffers), reply)) in items.iter().zip(hot_replies.iter()).enumerate() {
                if reply.status == 0 {
                    let end = slice_offset + buffers.len();
                    let item_resolved = &resolved_hits[slice_offset..end];
                    slice_offset = end;
                    validate_non_overlapping_ranges(item_resolved)?;
                    lengths[index] =
                        copy_hot_cache_reply_to_resolved_parts(&hot_region, reply, item_resolved)?
                            as i64;
                } else {
                    miss_indices.push(index);
                }
            }
            // Release hot-cache pins immediately after copying hits, before any miss fallback RPC.
            if let Some(pins_guard) = pins.take() {
                pins_guard.release();
            }
        } else {
            miss_indices.extend(0..items.len());
        }

        if !miss_indices.is_empty() {
            let resolved_misses = self.resolve_registered_batch(
                miss_indices
                    .iter()
                    .flat_map(|&idx| items[idx].1.iter().copied()),
            )?;
            let mut slice_offset = 0usize;
            let mut request_items = Vec::with_capacity(miss_indices.len());
            for &index in &miss_indices {
                let (key, buffers) = &items[index];
                let end = slice_offset + buffers.len();
                let item_resolved = &resolved_misses[slice_offset..end];
                slice_offset = end;
                validate_non_overlapping_ranges(item_resolved)?;
                let group = item_resolved
                    .iter()
                    .map(shared_buffer_ref_from_resolved)
                    .collect();
                request_items.push(pb::SharedMultiGetItem {
                    key: key.clone(),
                    buffers: Some(pb::SharedBufferGroup { buffers: group }),
                });
            }
            let request = pb::BatchGetIntoMultiBuffersRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: request_items,
            };
            let miss_lengths = self
                .rpc(
                    |mut client| async move { client.batch_get_into_multi_buffers(request).await },
                )?
                .into_inner()
                .lengths;
            if miss_lengths.len() != miss_indices.len() {
                return Err(StoreError::InvalidState(format!(
                    "dummy batch_get_into_multi_buffers returned {} lengths for {} misses",
                    miss_lengths.len(),
                    miss_indices.len()
                )));
            }
            for (&index, length) in miss_indices.iter().zip(miss_lengths) {
                lengths[index] = length;
            }
        }

        if let Some(pins_guard) = pins {
            pins_guard.release();
        }
        Ok(lengths)
    }

    pub fn get_into(
        &self,
        key: &str,
        buffer_ptr: usize,
        size: usize,
        tenant: Option<&str>,
    ) -> Result<i64> {
        Ok(self
            .batch_get_into(&[(key.to_string(), buffer_ptr, size)], tenant)?
            .into_iter()
            .next()
            .unwrap_or(-1))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_into_ranges(
        &self,
        buffer_ptrs: &[usize],
        buffer_sizes: &[usize],
        all_keys: &[Vec<String>],
        all_dst_offsets: &[Vec<Vec<usize>>],
        all_src_offsets: &[Vec<Vec<usize>>],
        all_sizes: &[Vec<Vec<usize>>],
        tenant: Option<&str>,
    ) -> Result<Vec<Vec<Vec<i64>>>> {
        const ERROR: i64 = -1;
        let buffer_count = buffer_ptrs.len();
        if buffer_count != buffer_sizes.len()
            || buffer_count != all_keys.len()
            || buffer_count != all_dst_offsets.len()
            || buffer_count != all_src_offsets.len()
            || buffer_count != all_sizes.len()
        {
            return Ok(vec![vec![vec![ERROR]]; buffer_count]);
        }

        let resolved_buffers = self.resolve_registered_batch(
            buffer_ptrs
                .iter()
                .copied()
                .zip(buffer_sizes.iter().copied()),
        )?;
        let mut buffers = Vec::with_capacity(buffer_count);
        let mut shape_errors: Vec<Option<Vec<Vec<i64>>>> = Vec::with_capacity(buffer_count);

        for i in 0..buffer_count {
            let region = resolved_buffers[i];
            let key_count = all_keys[i].len();

            if key_count != all_dst_offsets[i].len()
                || key_count != all_src_offsets[i].len()
                || key_count != all_sizes[i].len()
            {
                shape_errors.push(Some(
                    (0..key_count)
                        .map(|j| {
                            let frag_count =
                                all_dst_offsets[i].get(j).map_or(1, |v| v.len().max(1));
                            vec![ERROR; frag_count]
                        })
                        .collect(),
                ));
                buffers.push(pb::RangeBufferGroup {
                    buffer: None,
                    keys: vec![],
                });
                continue;
            }

            let mut keys = Vec::with_capacity(key_count);
            let mut key_errors: Vec<Option<Vec<i64>>> = Vec::new();
            let mut has_key_error = false;

            for j in 0..key_count {
                let fragment_count = all_dst_offsets[i][j].len();
                if fragment_count != all_src_offsets[i][j].len()
                    || fragment_count != all_sizes[i][j].len()
                {
                    key_errors.push(Some(vec![ERROR; fragment_count.max(1)]));
                    keys.push(pb::RangeKeyGroup {
                        key: String::new(),
                        fragments: vec![],
                    });
                    has_key_error = true;
                    continue;
                }
                key_errors.push(None);
                let mut fragments = Vec::with_capacity(fragment_count);
                for k in 0..fragment_count {
                    fragments.push(pb::RangeFragment {
                        dst_offset: all_dst_offsets[i][j][k] as u64,
                        src_offset: all_src_offsets[i][j][k] as u64,
                        size: all_sizes[i][j][k] as u64,
                    });
                }
                keys.push(pb::RangeKeyGroup {
                    key: all_keys[i][j].clone(),
                    fragments,
                });
            }

            if has_key_error {
                shape_errors.push(Some(
                    key_errors
                        .into_iter()
                        .enumerate()
                        .map(|(j, err)| {
                            err.unwrap_or_else(|| vec![ERROR; all_dst_offsets[i][j].len().max(1)])
                        })
                        .collect(),
                ));
                buffers.push(pb::RangeBufferGroup {
                    buffer: None,
                    keys: vec![],
                });
            } else {
                shape_errors.push(None);
                buffers.push(pb::RangeBufferGroup {
                    buffer: Some(pb::SharedBufferRef {
                        region_id: region.region_id,
                        offset: region.offset as u64,
                        length: region.len as u64,
                    }),
                    keys,
                });
            }
        }
        let request = pb::GetIntoRangesRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            tenant: tenant.unwrap_or_default().to_string(),
            buffers,
        };
        let reply = self
            .rpc(|mut client| async move { client.get_into_ranges(request).await })?
            .into_inner();
        if reply.buffer_results.len() != buffer_count {
            return Err(StoreError::InvalidState(format!(
                "dummy get_into_ranges returned {} buffer results for {} buffers",
                reply.buffer_results.len(),
                buffer_count
            )));
        }
        let results = reply
            .buffer_results
            .into_iter()
            .zip(shape_errors)
            .map(|(buf_result, shape_err)| {
                if let Some(error_results) = shape_err {
                    return error_results;
                }
                buf_result
                    .key_results
                    .into_iter()
                    .map(|key_result| key_result.fragment_results)
                    .collect()
            })
            .collect();
        Ok(results)
    }

    pub fn remove_all(&self, force: bool) -> Result<(i32, i64)> {
        let reply = self
            .rpc(
                |mut client| async move { client.remove_all(pb::RemoveAllRequest { force }).await },
            )?
            .into_inner();
        Ok((reply.status, reply.removed))
    }

    #[cfg(test)]
    pub(crate) fn has_hot_cache_mapping(&self) -> bool {
        self.hot_cache_region.read().is_some()
    }

    fn try_map_hot_cache(&self) {
        if let Ok(region) = request_hot_cache_region(&self.hot_cache_socket_path, self.client_id) {
            *self.hot_cache_region.write() = Some(Arc::new(region));
        }
    }

    fn hot_cache_snapshot(&self) -> Option<Arc<OwnedMappedRegion>> {
        self.hot_cache_region.read().clone()
    }

    fn try_get_hot_cache_bytes(&self, key: &str, tenant: Option<&str>) -> Result<Option<Vec<u8>>> {
        let Some(reply) = self.acquire_hot_cache(key, tenant)? else {
            return Ok(None);
        };
        let pins = HotCachePins::new(|| self.release_hot_cache_handle(&reply));
        let region = self
            .hot_cache_snapshot()
            .ok_or_else(|| StoreError::NotFound("dummy hot cache shm is not mapped".to_string()))?;
        let value = copy_hot_cache_reply_to_vec_region(&region, &reply)?;
        pins.release();
        Ok(Some(value))
    }

    fn acquire_hot_cache(
        &self,
        key: &str,
        tenant: Option<&str>,
    ) -> Result<Option<pb::HotCacheAcquireReply>> {
        if self.hot_cache_region.read().is_none() {
            return Ok(None);
        }
        let request = pb::HotCacheAcquireRequest {
            key: key.to_string(),
            tenant: tenant.unwrap_or_default().to_string(),
        };
        let reply = self
            .rpc(|mut client| async move { client.acquire_hot_cache(request).await })?
            .into_inner();
        if reply.status == 0 {
            Ok(Some(reply))
        } else {
            Ok(None)
        }
    }

    fn batch_acquire_hot_cache(
        &self,
        items: &[(String, usize, usize)],
        tenant: Option<&str>,
    ) -> Result<Option<Vec<pb::HotCacheAcquireReply>>> {
        if self.hot_cache_region.read().is_none() {
            return Ok(None);
        }
        let request = pb::BatchHotCacheAcquireRequest {
            objects: items
                .iter()
                .map(|(key, _, _)| pb::ObjectRef {
                    key: key.clone(),
                    tenant: tenant.unwrap_or_default().to_string(),
                })
                .collect(),
        };
        let replies = self
            .rpc(|mut client| async move { client.batch_acquire_hot_cache(request).await })?
            .into_inner()
            .items;
        if replies.len() != items.len() {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_acquire_hot_cache returned {} replies for {} items",
                replies.len(),
                items.len()
            )));
        }
        Ok(Some(replies))
    }

    fn batch_acquire_hot_cache_multi(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
    ) -> Result<Option<Vec<pb::HotCacheAcquireReply>>> {
        if self.hot_cache_region.read().is_none() {
            return Ok(None);
        }
        let request = pb::BatchHotCacheAcquireRequest {
            objects: items
                .iter()
                .map(|(key, _)| pb::ObjectRef {
                    key: key.clone(),
                    tenant: tenant.unwrap_or_default().to_string(),
                })
                .collect(),
        };
        let replies = self
            .rpc(|mut client| async move { client.batch_acquire_hot_cache(request).await })?
            .into_inner()
            .items;
        if replies.len() != items.len() {
            return Err(StoreError::InvalidState(format!(
                "dummy batch_acquire_hot_cache returned {} replies for {} items",
                replies.len(),
                items.len()
            )));
        }
        Ok(Some(replies))
    }

    fn release_hot_cache_handle(&self, reply: &pb::HotCacheAcquireReply) -> Result<()> {
        let request = pb::HotCacheReleaseRequest {
            block_id: reply.block_id,
            generation: reply.generation,
        };
        let reply =
            self.rpc(|mut client| async move { client.release_hot_cache(request).await })?;
        Self::check_release_status(reply.into_inner())
    }

    fn release_hot_cache_hits(&self, replies: &[pb::HotCacheAcquireReply]) -> Result<()> {
        let handles = replies
            .iter()
            .filter(|reply| reply.status == 0)
            .map(|reply| pb::HotCacheReleaseRequest {
                block_id: reply.block_id,
                generation: reply.generation,
            })
            .collect();
        self.batch_release_hot_cache_handles(handles)
    }

    fn batch_release_hot_cache_handles(
        &self,
        handles: Vec<pb::HotCacheReleaseRequest>,
    ) -> Result<()> {
        if handles.is_empty() {
            return Ok(());
        }
        let request = pb::BatchHotCacheReleaseRequest { handles };
        let reply =
            self.rpc(|mut client| async move { client.batch_release_hot_cache(request).await })?;
        Self::check_release_status(reply.into_inner())
    }

    fn check_release_status(reply: pb::StatusReply) -> Result<()> {
        if reply.status != 0 {
            return Err(StoreError::InvalidState(format!(
                "dummy hot cache release failed with status {}",
                reply.status
            )));
        }
        Ok(())
    }

    fn resolve_registered_batch<I>(&self, ranges: I) -> Result<Vec<ResolvedSharedRegion>>
    where
        I: IntoIterator<Item = (usize, usize)>,
    {
        let resolved = resolve_shared_regions_batch(ranges)?;
        if resolved.is_empty() {
            return Ok(resolved);
        }
        let regions = self.registered_regions.read();
        let mut last_registered_base: Option<usize> = None;
        for region in &resolved {
            if last_registered_base == Some(region.base) {
                continue;
            }
            if !matches!(
                regions.get(&region.base),
                Some(RegisteredRegionEntry::Registered(_))
            ) {
                return Err(StoreError::Allocator(format!(
                    "shared region {:#x} is not registered with dummy server",
                    region.base
                )));
            }
            last_registered_base = Some(region.base);
        }
        Ok(resolved)
    }

    fn rpc<F, Fut, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(pb::dummy_store_service_client::DummyStoreServiceClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, tonic::Status>>,
    {
        self.runtime
            .block_on(async {
                tokio::time::timeout(
                    self.rpc_timeout,
                    f(
                        pb::dummy_store_service_client::DummyStoreServiceClient::new(
                            self.channel.clone(),
                        ),
                    ),
                )
                .await
            })
            .map_err(|_| {
                StoreError::Transport(format!(
                    "dummy rpc timed out after {}ms",
                    self.rpc_timeout.as_millis()
                ))
            })?
            .map_err(|error| StoreError::Transport(format!("dummy rpc failed: {error}")))
    }
}

fn shared_buffer_ref_from_resolved(region: &ResolvedSharedRegion) -> pb::SharedBufferRef {
    pb::SharedBufferRef {
        region_id: region.region_id,
        offset: region.offset as u64,
        length: region.len as u64,
    }
}

fn validate_non_overlapping_ranges(resolved: &[ResolvedSharedRegion]) -> Result<()> {
    if resolved.len() <= 1 {
        return Ok(());
    }
    // Fast path: strictly increasing non-overlapping ranges in caller order.
    let mut prev_end = resolved[0]
        .base
        .checked_add(resolved[0].offset)
        .and_then(|start| start.checked_add(resolved[0].len))
        .ok_or_else(|| StoreError::Allocator("shared region range overflow".to_string()))?;
    let mut strictly_increasing = true;
    for region in &resolved[1..] {
        let start = region
            .base
            .checked_add(region.offset)
            .ok_or_else(|| StoreError::Allocator("shared region range overflow".to_string()))?;
        let end = start
            .checked_add(region.len)
            .ok_or_else(|| StoreError::Allocator("shared region range overflow".to_string()))?;
        if start < prev_end {
            strictly_increasing = false;
            break;
        }
        prev_end = end;
    }
    if strictly_increasing {
        return Ok(());
    }

    let mut intervals = Vec::with_capacity(resolved.len());
    for region in resolved {
        let start = region
            .base
            .checked_add(region.offset)
            .ok_or_else(|| StoreError::Allocator("shared region range overflow".to_string()))?;
        let end = start
            .checked_add(region.len)
            .ok_or_else(|| StoreError::Allocator("shared region range overflow".to_string()))?;
        intervals.push((start, end));
    }
    intervals.sort_unstable();
    for pair in intervals.windows(2) {
        if pair[0].1 > pair[1].0 {
            return Err(StoreError::Allocator(
                "overlapping destination buffers in batch_get_into_multi_buffers".to_string(),
            ));
        }
    }
    Ok(())
}

fn copy_hot_cache_reply_to_vec_region(
    region: &OwnedMappedRegion,
    reply: &pb::HotCacheAcquireReply,
) -> Result<Vec<u8>> {
    let offset = usize::try_from(reply.offset)
        .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
    let len = usize::try_from(reply.length)
        .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
    Ok(region.slice(offset, len)?.to_vec())
}

fn copy_hot_cache_reply_to_resolved(
    hot_region: &OwnedMappedRegion,
    reply: &pb::HotCacheAcquireReply,
    target_region: ResolvedSharedRegion,
) -> Result<usize> {
    let offset = usize::try_from(reply.offset)
        .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
    let len = usize::try_from(reply.length)
        .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
    if len > target_region.len {
        return Err(StoreError::Allocator(format!(
            "dummy hot cache target too small: value={len} target={}",
            target_region.len
        )));
    }
    let source = hot_region.slice(offset, len)?;
    let dst_ptr = (target_region.base + target_region.offset) as *mut u8;
    let target = unsafe { std::slice::from_raw_parts_mut(dst_ptr, target_region.len) };
    target[..len].copy_from_slice(source);
    Ok(len)
}

fn copy_hot_cache_reply_to_resolved_parts(
    hot_region: &OwnedMappedRegion,
    reply: &pb::HotCacheAcquireReply,
    targets: &[ResolvedSharedRegion],
) -> Result<usize> {
    let offset = usize::try_from(reply.offset)
        .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
    let len = usize::try_from(reply.length)
        .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
    let source = hot_region.slice(offset, len)?;
    let capacity = targets
        .iter()
        .try_fold(0usize, |acc, region| acc.checked_add(region.len))
        .ok_or_else(|| StoreError::Allocator("hot cache target capacity overflow".to_string()))?;
    if len > capacity {
        return Err(StoreError::Allocator(format!(
            "dummy hot cache targets too small: value={len} target={capacity}"
        )));
    }
    let mut copied = 0usize;
    for target_region in targets {
        if copied == len {
            break;
        }
        let chunk = target_region.len.min(len - copied);
        let dst_ptr = (target_region.base + target_region.offset) as *mut u8;
        let target = unsafe { std::slice::from_raw_parts_mut(dst_ptr, chunk) };
        target.copy_from_slice(&source[copied..copied + chunk]);
        copied += chunk;
    }
    Ok(len)
}

fn replication_to_proto(policy: &ReplicationPolicy) -> pb::ReplicationPolicy {
    pb::ReplicationPolicy {
        replica_count: policy.replica_count.unwrap_or(1) as u32,
        preferred_segments: policy
            .preferred_segments
            .iter()
            .map(|segment| segment.0.clone())
            .collect(),
        preferred_storage_owners: policy.preferred_storage_owners.clone(),
        prefer_local: policy.prefer_local,
        prefer_alloc_in_same_node: policy.prefer_alloc_in_same_node,
        with_soft_pin: policy.with_soft_pin,
        with_hard_pin: policy.storage_policy.with_hard_pin,
        group_ids: policy.storage_policy.group_ids.clone(),
        data_type: policy.storage_policy.data_type.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shm::map_registered_region;
    use crate::test_support::{bind_addr, build_client};
    use crate::{start_dummy_store_server, StoreDispatcher};

    fn with_dummy(cache_enabled: bool, test: impl FnOnce(&DummySession)) {
        // Both the SHM region registry and cache configuration are process-wide.
        // A concurrent mapping can change the result of the SHM free/range tests.
        const CHILD: &str = "MC_DUMMY_PIN_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let current = std::thread::current();
            let name = current.name().expect("named test thread");
            assert!(name.starts_with("dummy_client::tests::"));
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", name])
                .env(CHILD, "1")
                .env("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "1024")
                .env("MC_STORE_LOCAL_HOT_CACHE_USE_SHM", "1");
            if cache_enabled {
                command.env("MC_STORE_LOCAL_HOT_CACHE_SIZE", "3072");
            } else {
                command.env_remove("MC_STORE_LOCAL_HOT_CACHE_SIZE");
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "stdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let dispatcher = StoreDispatcher::spawn(build_client("dummy-pins"), "dummy-pins").unwrap();
        dispatcher.register_local_memory().unwrap();
        let server =
            start_dummy_store_server(Arc::new(dispatcher), &bind_addr(), "worker").unwrap();
        let dummy = DummySession::connect(server.address(), "worker").unwrap();
        assert_eq!(dummy.has_hot_cache_mapping(), cache_enabled);
        test(&dummy);
        dummy.close();
        server.shutdown().unwrap();
    }

    #[test]
    fn hot_cache_release_reports_server_rejection() {
        with_dummy(false, |dummy| {
            let single = dummy.release_hot_cache_handle(&pb::HotCacheAcquireReply::default());
            let batch =
                dummy.batch_release_hot_cache_handles(vec![pb::HotCacheReleaseRequest::default()]);
            for result in [single, batch] {
                assert!(
                    matches!(result, Err(StoreError::InvalidState(message)) if message.contains("status -1"))
                );
            }
        });
    }

    fn check_failed_copy(fail: impl FnOnce(&DummySession, usize) -> Result<()>) {
        with_dummy(true, |dummy| {
            let ptr = crate::allocate_shared_region(64).unwrap();
            dummy.register_buffer(ptr, 64).unwrap();
            let fill = |keys: [&str; 3]| {
                for key in keys {
                    assert_eq!(dummy.put(key, b"data", None, None).unwrap(), 0);
                }
                let items = keys.map(|key| (key.to_string(), ptr, 4));
                assert_eq!(dummy.batch_get_into(&items, None).unwrap(), [4; 3]);
            };
            fill(["a", "b", "c"]);
            assert!(matches!(fail(dummy, ptr), Err(StoreError::Allocator(_))));

            // All three blocks must be reusable, including hits after the failed copy.
            let replacements = ["x", "y", "z"];
            fill(replacements);
            for key in replacements {
                let hit = dummy
                    .acquire_hot_cache(key, None)
                    .unwrap()
                    .expect("replacement should be cached");
                dummy.release_hot_cache_handle(&hit).unwrap();
            }
            dummy.unregister_buffer(ptr, None).unwrap();
            crate::free_shared_region(ptr).unwrap();
        });
    }

    #[test]
    fn hot_cache_batch_copy_error_releases_all_hits() {
        check_failed_copy(|dummy, ptr| {
            let items = [
                ("a".into(), ptr, 4),
                ("b".into(), ptr + 4, 1),
                ("c".into(), ptr + 8, 4),
            ];
            dummy.batch_get_into(&items, None).map(|_| ())
        });
    }

    #[test]
    fn hot_cache_validation_error_releases_all_hits() {
        check_failed_copy(|dummy, ptr| {
            let items = [("a".into(), usize::MAX, 1), ("b".into(), ptr, 4)];
            dummy.batch_get_into(&items, None).map(|_| ())
        });
    }

    #[test]
    fn hot_cache_multi_buffer_copy_error_releases_all_hits() {
        check_failed_copy(|dummy, ptr| {
            let items = [
                ("a".into(), vec![(ptr, 2), (ptr + 2, 2)]),
                ("b".into(), vec![(ptr + 4, 1)]),
                ("c".into(), vec![(ptr + 8, 4)]),
            ];
            dummy.batch_get_into_multi_buffers(&items, None).map(|_| ())
        });
    }

    #[test]
    fn hot_cache_single_copy_error_releases_hit() {
        check_failed_copy(|dummy, ptr| {
            let registration = shared_region_for_registration(ptr, 64)?;
            let short = map_registered_region(registration.fd, 1)?;
            let original = dummy.hot_cache_region.write().replace(Arc::new(short));
            let result = dummy.get("a", None);
            *dummy.hot_cache_region.write() = original;
            result.map(|_| ())
        });
    }

    #[test]
    fn hot_cache_miss_validation_error_releases_all_hits() {
        check_failed_copy(|dummy, ptr| {
            let items = [
                ("a".into(), ptr, 4),
                ("b".into(), ptr + 4, 4),
                ("c".into(), ptr + 8, 4),
                ("miss".into(), usize::MAX, 4),
            ];
            dummy.batch_get_into(&items, None).map(|_| ())
        });
    }

    #[test]
    fn hot_cache_mixed_batch_fills_misses_and_releases_hits() {
        with_dummy(true, |dummy| {
            let ptr = crate::allocate_shared_region(64).unwrap();
            dummy.register_buffer(ptr, 64).unwrap();
            for (key, value) in [
                ("a", b"aaaa"),
                ("b", b"bbbb"),
                ("c", b"cccc"),
                ("d", b"dddd"),
                ("e", b"eeee"),
            ] {
                assert_eq!(dummy.put(key, value, None, None).unwrap(), 0);
            }
            // Warm two blocks in the 3-block cache so a mixed batch has 2 hits + 2 misses.
            let warm = [("a".into(), ptr, 4), ("b".into(), ptr + 4, 4)];
            assert_eq!(dummy.batch_get_into(&warm, None).unwrap(), [4, 4]);

            let mixed = [
                ("a".into(), ptr, 4),
                ("c".into(), ptr + 4, 4),
                ("b".into(), ptr + 8, 4),
                ("d".into(), ptr + 12, 4),
            ];
            assert_eq!(dummy.batch_get_into(&mixed, None).unwrap(), [4, 4, 4, 4]);
            let copied = unsafe { std::slice::from_raw_parts(ptr as *const u8, 16) };
            assert_eq!(copied, b"aaaaccccbbbbdddd");

            // Also verify mixed hits + misses on multi-buffer batch reads.
            let multi_mixed = [
                ("a".into(), vec![(ptr + 16, 2), (ptr + 18, 2)]),
                ("e".into(), vec![(ptr + 20, 2), (ptr + 22, 2)]),
                ("b".into(), vec![(ptr + 24, 2), (ptr + 26, 2)]),
                ("c".into(), vec![(ptr + 28, 2), (ptr + 30, 2)]),
            ];
            assert_eq!(
                dummy
                    .batch_get_into_multi_buffers(&multi_mixed, None)
                    .unwrap(),
                [4, 4, 4, 4]
            );
            let multi_copied = unsafe { std::slice::from_raw_parts((ptr + 16) as *const u8, 16) };
            assert_eq!(multi_copied, b"aaaaeeeebbbbcccc");

            // Also verify all 3 cache blocks pinned as hits + 1 miss succeeds without
            // error or deadlock even when no block is evictable during miss fallback.
            let fill_all = [
                ("a".into(), ptr, 4),
                ("b".into(), ptr + 4, 4),
                ("c".into(), ptr + 8, 4),
            ];
            assert_eq!(dummy.batch_get_into(&fill_all, None).unwrap(), [4, 4, 4]);
            let all_pinned_plus_miss = [
                ("a".into(), ptr, 4),
                ("b".into(), ptr + 4, 4),
                ("c".into(), ptr + 8, 4),
                ("d".into(), ptr + 12, 4),
            ];
            assert_eq!(
                dummy.batch_get_into(&all_pinned_plus_miss, None).unwrap(),
                [4, 4, 4, 4]
            );
            let all_pinned_copied = unsafe { std::slice::from_raw_parts(ptr as *const u8, 16) };
            assert_eq!(all_pinned_copied, b"aaaabbbbccccdddd");

            // All 3 cache blocks must be unpinned and reusable after the mixed batches.
            let replacements = ["x", "y", "z"];
            for key in replacements {
                assert_eq!(dummy.put(key, b"data", None, None).unwrap(), 0);
            }
            let items = replacements.map(|key| (key.to_string(), ptr, 4));
            assert_eq!(dummy.batch_get_into(&items, None).unwrap(), [4; 3]);
            for key in replacements {
                let hit = dummy
                    .acquire_hot_cache(key, None)
                    .unwrap()
                    .expect("replacement should be cached");
                dummy.release_hot_cache_handle(&hit).unwrap();
            }

            dummy.unregister_buffer(ptr, None).unwrap();
            crate::free_shared_region(ptr).unwrap();
        });
    }

    #[test]
    fn hot_cache_pins_releases_once_without_replay_on_error() {
        use std::cell::Cell;

        // Explicit release runs once and subsequent Drop does not run again.
        let attempts = Cell::new(0usize);
        {
            let pins = HotCachePins::new(|| {
                attempts.set(attempts.get() + 1);
                Ok(())
            });
            pins.release();
        }
        assert_eq!(attempts.get(), 1);

        // On an ambiguous transport error after server-side decrement (two concurrent
        // readers holding the same block/generation), explicit release must not replay
        // and steal the other reader's pin.
        let attempts = Cell::new(0usize);
        let shared_pins = Cell::new(2usize);
        {
            let pins = HotCachePins::new(|| {
                attempts.set(attempts.get() + 1);
                shared_pins.set(shared_pins.get() - 1);
                Err(StoreError::Transport(
                    "release reply lost after server decrement".into(),
                ))
            });
            pins.release();
        }
        assert_eq!(attempts.get(), 1);
        assert_eq!(shared_pins.get(), 1);

        // Server rejection also logs and continues after a single attempt.
        let attempts = Cell::new(0usize);
        {
            let pins = HotCachePins::new(|| {
                attempts.set(attempts.get() + 1);
                Err(StoreError::InvalidState(
                    "dummy hot cache release failed with status -1".into(),
                ))
            });
            pins.release();
        }
        assert_eq!(attempts.get(), 1);

        // Drop path likewise attempts release once without replaying on transport error.
        let attempts = Cell::new(0usize);
        let shared_pins = Cell::new(2usize);
        {
            let _pins = HotCachePins::new(|| {
                attempts.set(attempts.get() + 1);
                shared_pins.set(shared_pins.get() - 1);
                Err(StoreError::Transport(
                    "drop release reply lost after server decrement".into(),
                ))
            });
        }
        assert_eq!(attempts.get(), 1);
        assert_eq!(shared_pins.get(), 1);
    }

    #[test]
    fn register_buffer_duplicate_preserves_existing_and_unregister_size_mismatch_keeps_state() {
        with_dummy(true, |dummy| {
            let ptr = crate::allocate_shared_region(64).unwrap();
            assert_eq!(dummy.register_buffer(ptr, 64).unwrap(), 0);

            // Duplicate register must fail before sending SHM registration to server,
            // leaving the existing mapping intact and usable.
            assert!(matches!(
                dummy.register_buffer(ptr, 64),
                Err(StoreError::Allocator(_))
            ));
            assert_eq!(dummy.put("dup-ok", b"abcd", None, None).unwrap(), 0);
            assert_eq!(
                dummy
                    .batch_get_into(&[("dup-ok".into(), ptr, 4)], None)
                    .unwrap(),
                [4]
            );
            assert_eq!(
                unsafe { std::slice::from_raw_parts(ptr as *const u8, 4) },
                b"abcd"
            );

            // Size mismatch on unregister must fail without deleting tracking state.
            assert!(matches!(
                dummy.unregister_buffer(ptr, Some(32)),
                Err(StoreError::Allocator(_))
            ));
            assert_eq!(
                dummy
                    .batch_get_into(&[("dup-ok".into(), ptr, 4)], None)
                    .unwrap(),
                [4]
            );

            // Matching size unregisters cleanly, and repeating reports NotFound.
            assert_eq!(dummy.unregister_buffer(ptr, Some(64)).unwrap(), 0);
            assert!(matches!(
                dummy.unregister_buffer(ptr, Some(64)),
                Err(StoreError::NotFound(_))
            ));
            crate::free_shared_region(ptr).unwrap();
        });
    }

    #[test]
    fn batch_get_into_multi_buffers_rejects_overlapping_destinations() {
        with_dummy(true, |dummy| {
            let ptr = crate::allocate_shared_region(64).unwrap();
            dummy.register_buffer(ptr, 64).unwrap();
            assert_eq!(dummy.put("ov", b"abcdef", None, None).unwrap(), 0);

            // Warm hit and test both in-order and out-of-order overlapping destination slices.
            let overlapping_in_order = vec![("ov".into(), vec![(ptr, 4), (ptr + 2, 4)])];
            let overlapping_reverse = vec![("ov".into(), vec![(ptr + 4, 4), (ptr, 6)])];
            assert!(matches!(
                dummy.batch_get_into_multi_buffers(&overlapping_in_order, None),
                Err(StoreError::Allocator(_))
            ));
            assert!(matches!(
                dummy.batch_get_into_multi_buffers(&overlapping_reverse, None),
                Err(StoreError::Allocator(_))
            ));

            // Disjoint out-of-order slices still succeed cleanly.
            let disjoint_reverse = vec![("ov".into(), vec![(ptr + 3, 3), (ptr, 3)])];
            assert_eq!(
                dummy
                    .batch_get_into_multi_buffers(&disjoint_reverse, None)
                    .unwrap(),
                [6]
            );
            assert_eq!(
                unsafe { std::slice::from_raw_parts((ptr + 3) as *const u8, 3) },
                b"abc"
            );
            assert_eq!(
                unsafe { std::slice::from_raw_parts(ptr as *const u8, 3) },
                b"def"
            );

            // Hot-cache blocks must remain unpinned after rejected overlapping calls.
            let hit = dummy
                .acquire_hot_cache("ov", None)
                .unwrap()
                .expect("ov should remain cached and unpinned");
            dummy.release_hot_cache_handle(&hit).unwrap();

            dummy.unregister_buffer(ptr, Some(64)).unwrap();
            crate::free_shared_region(ptr).unwrap();
        });
    }

    #[derive(Default)]
    struct MockOrderState {
        events: parking_lot::Mutex<Vec<&'static str>>,
        truncate_replies: std::sync::atomic::AtomicBool,
        unregister_fail_transport: std::sync::atomic::AtomicBool,
    }

    struct MockOrderService {
        state: Arc<MockOrderState>,
    }

    #[tonic::async_trait]
    impl pb::dummy_store_service_server::DummyStoreService for MockOrderService {
        async fn health(
            &self,
            _: tonic::Request<pb::HealthRequest>,
        ) -> std::result::Result<tonic::Response<pb::HealthReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::HealthReply { status: 0 }))
        }
        async fn unregister_region(
            &self,
            _: tonic::Request<pb::UnregisterRegionRequest>,
        ) -> std::result::Result<tonic::Response<pb::StatusReply>, tonic::Status> {
            if self.state.unregister_fail_transport.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("injected transport failure"));
            }
            Ok(tonic::Response::new(pb::StatusReply { status: 0 }))
        }
        async fn put(
            &self,
            _: tonic::Request<pb::PutRequest>,
        ) -> std::result::Result<tonic::Response<pb::StatusReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::StatusReply { status: 0 }))
        }
        async fn get(
            &self,
            _: tonic::Request<pb::GetRequest>,
        ) -> std::result::Result<tonic::Response<pb::GetReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::GetReply::default()))
        }
        async fn remove(
            &self,
            _: tonic::Request<pb::RemoveRequest>,
        ) -> std::result::Result<tonic::Response<pb::StatusReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::StatusReply { status: 0 }))
        }
        async fn batch_remove(
            &self,
            _: tonic::Request<pb::BatchRemoveRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchStatusReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::BatchStatusReply::default()))
        }
        async fn batch_is_exist(
            &self,
            _: tonic::Request<pb::BatchIsExistRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchIsExistReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::BatchIsExistReply::default()))
        }
        async fn batch_put_from(
            &self,
            request: tonic::Request<pb::BatchPutFromRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchStatusReply>, tonic::Status> {
            let n = if self.state.truncate_replies.load(Ordering::SeqCst) {
                0
            } else {
                request.into_inner().items.len()
            };
            Ok(tonic::Response::new(pb::BatchStatusReply {
                statuses: vec![0; n],
            }))
        }
        async fn batch_put_from_multi_buffers(
            &self,
            request: tonic::Request<pb::BatchPutFromMultiBuffersRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchStatusReply>, tonic::Status> {
            let n = if self.state.truncate_replies.load(Ordering::SeqCst) {
                0
            } else {
                request.into_inner().items.len()
            };
            Ok(tonic::Response::new(pb::BatchStatusReply {
                statuses: vec![0; n],
            }))
        }
        async fn batch_get_into(
            &self,
            request: tonic::Request<pb::BatchGetIntoRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchGetIntoReply>, tonic::Status> {
            self.state.events.lock().push("miss_get");
            let n = if self.state.truncate_replies.load(Ordering::SeqCst) {
                0
            } else {
                request.into_inner().items.len()
            };
            Ok(tonic::Response::new(pb::BatchGetIntoReply {
                lengths: vec![4; n],
            }))
        }
        async fn batch_get_into_multi_buffers(
            &self,
            request: tonic::Request<pb::BatchGetIntoMultiBuffersRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchGetIntoReply>, tonic::Status> {
            let n = if self.state.truncate_replies.load(Ordering::SeqCst) {
                0
            } else {
                request.into_inner().items.len()
            };
            Ok(tonic::Response::new(pb::BatchGetIntoReply {
                lengths: vec![4; n],
            }))
        }
        async fn get_into_ranges(
            &self,
            _: tonic::Request<pb::GetIntoRangesRequest>,
        ) -> std::result::Result<tonic::Response<pb::GetIntoRangesReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::GetIntoRangesReply {
                buffer_results: vec![],
            }))
        }
        async fn remove_all(
            &self,
            _: tonic::Request<pb::RemoveAllRequest>,
        ) -> std::result::Result<tonic::Response<pb::RemoveAllReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::RemoveAllReply::default()))
        }
        async fn acquire_hot_cache(
            &self,
            _: tonic::Request<pb::HotCacheAcquireRequest>,
        ) -> std::result::Result<tonic::Response<pb::HotCacheAcquireReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::HotCacheAcquireReply {
                status: -1,
                ..Default::default()
            }))
        }
        async fn release_hot_cache(
            &self,
            _: tonic::Request<pb::HotCacheReleaseRequest>,
        ) -> std::result::Result<tonic::Response<pb::StatusReply>, tonic::Status> {
            Ok(tonic::Response::new(pb::StatusReply { status: 0 }))
        }
        async fn batch_acquire_hot_cache(
            &self,
            request: tonic::Request<pb::BatchHotCacheAcquireRequest>,
        ) -> std::result::Result<tonic::Response<pb::BatchHotCacheAcquireReply>, tonic::Status>
        {
            self.state.events.lock().push("acquire");
            let req = request.into_inner();
            let count = if self.state.truncate_replies.load(Ordering::SeqCst) {
                req.objects.len().saturating_sub(1)
            } else {
                req.objects.len()
            };
            let items = (0..count)
                .map(|i| {
                    if i == 0 {
                        pb::HotCacheAcquireReply {
                            status: 0,
                            offset: 0,
                            length: 4,
                            block_id: 1,
                            generation: 1,
                        }
                    } else {
                        pb::HotCacheAcquireReply {
                            status: -1,
                            ..Default::default()
                        }
                    }
                })
                .collect();
            Ok(tonic::Response::new(pb::BatchHotCacheAcquireReply {
                items,
            }))
        }
        async fn batch_release_hot_cache(
            &self,
            _: tonic::Request<pb::BatchHotCacheReleaseRequest>,
        ) -> std::result::Result<tonic::Response<pb::StatusReply>, tonic::Status> {
            self.state.events.lock().push("release");
            Ok(tonic::Response::new(pb::StatusReply { status: 0 }))
        }
    }

    fn spawn_mock_session() -> (
        Arc<MockOrderState>,
        DummySession,
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
        std::thread::JoinHandle<()>,
        PathBuf,
    ) {
        use tonic::transport::Server;

        let state = Arc::new(MockOrderState::default());
        let tcp_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_str = tcp_listener.local_addr().unwrap().to_string();
        tcp_listener.set_nonblocking(true).unwrap();
        let socket_path = dummy_ipc_socket_path(&addr_str, "worker");
        let listener = crate::shm::bind_shm_listener(&socket_path).unwrap();
        let shm_handle = std::thread::spawn(move || {
            for _ in 0..2 {
                if let Ok((stream, _, _)) = crate::shm::recv_shm_register_request(&listener) {
                    let _ = crate::shm::send_shm_register_reply(&stream, 0);
                }
            }
        });
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let svc = MockOrderService {
            state: Arc::clone(&state),
        };
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let incoming = tokio::net::TcpListener::from_std(tcp_listener).unwrap();
                let stream = tokio_stream::wrappers::TcpListenerStream::new(incoming);
                Server::builder()
                    .add_service(pb::dummy_store_service_server::DummyStoreServiceServer::new(svc))
                    .serve_with_incoming_shutdown(stream, async {
                        let _ = rx.await;
                    })
                    .await
                    .unwrap();
            });
        });
        let session = DummySession::connect(&addr_str, "worker").unwrap();
        (state, session, tx, handle, shm_handle, socket_path)
    }

    #[test]
    fn batch_get_into_releases_hot_cache_pins_before_miss_rpc_and_restores_on_transport_error() {
        let (state, session, shutdown_tx, handle, shm_handle, socket_path) = spawn_mock_session();
        // Map a valid hot cache region so batch_acquire_hot_cache is exercised.
        let hot_backing = crate::allocate_shared_region(64).unwrap();
        let reg = shared_region_for_registration(hot_backing, 64).unwrap();
        let mapped = map_registered_region(reg.fd, 64).unwrap();
        unsafe {
            std::ptr::copy_nonoverlapping(b"hit!".as_ptr(), mapped.base() as *mut u8, 4);
        }
        *session.hot_cache_region.write() = Some(Arc::new(mapped));

        let ptr = crate::allocate_shared_region(64).unwrap();
        let ptr2 = crate::allocate_shared_region(64).unwrap();
        session.register_buffer(ptr, 64).unwrap();
        session.register_buffer(ptr2, 64).unwrap();

        let items = vec![("hit".into(), ptr, 4), ("miss".into(), ptr + 8, 4)];
        let lengths = session.batch_get_into(&items, None).unwrap();
        assert_eq!(lengths, vec![4, 4]);
        assert_eq!(
            *state.events.lock(),
            vec!["acquire", "release", "miss_get"],
            "hot cache pins must be released before sending miss fallback RPC"
        );

        // Transport failure during unregister must restore registered tracking state.
        state
            .unregister_fail_transport
            .store(true, Ordering::SeqCst);
        assert!(matches!(
            session.unregister_buffer(ptr, Some(64)),
            Err(StoreError::Transport(_))
        ));
        state
            .unregister_fail_transport
            .store(false, Ordering::SeqCst);
        assert_eq!(session.unregister_buffer(ptr, Some(64)).unwrap(), 0);
        assert!(matches!(
            session.batch_get_into(&items, None),
            Err(StoreError::Allocator(_))
        ));

        // Truncated batch replies must return InvalidState instead of silently truncating.
        let items2 = vec![("hit".into(), ptr2, 4), ("miss".into(), ptr2 + 8, 4)];
        state.truncate_replies.store(true, Ordering::SeqCst);
        assert!(matches!(
            session.batch_get_into(&items2, None),
            Err(StoreError::InvalidState(_))
        ));
        *session.hot_cache_region.write() = None;
        assert!(matches!(
            session.batch_get_into(&items2, None),
            Err(StoreError::InvalidState(_))
        ));
        assert!(matches!(
            session.batch_put_from(&[("k".into(), ptr2, 4)], None, None),
            Err(StoreError::InvalidState(_))
        ));
        assert!(matches!(
            session.batch_put_from_multi_buffers(&[("k".into(), vec![(ptr2, 4)])], None, None),
            Err(StoreError::InvalidState(_))
        ));
        assert!(matches!(
            session.get_into_ranges(
                &[ptr2],
                &[64],
                &[vec!["k".into()]],
                &[vec![vec![0]]],
                &[vec![vec![0]]],
                &[vec![vec![4]]],
                None,
            ),
            Err(StoreError::InvalidState(_))
        ));

        *session.hot_cache_region.write() = None;
        let _ = shutdown_tx.send(());
        shm_handle.join().unwrap();
        let _ = std::fs::remove_file(&socket_path);
        handle.join().unwrap();
        crate::free_shared_region(hot_backing).unwrap();
        crate::free_shared_region(ptr).unwrap();
        crate::free_shared_region(ptr2).unwrap();
    }

    #[test]
    fn batch_shared_region_resolution_matches_single_lookup() {
        let ptr_a = crate::allocate_shared_region(4096).unwrap();
        let ptr_b = crate::allocate_shared_region(4096).unwrap();
        let ranges = [
            (ptr_a, 64),
            (ptr_a + 64, 128),
            (ptr_b + 256, 512),
            (ptr_b + 1024, 64),
            (ptr_a + 2048, 128),
        ];
        let batch = resolve_shared_regions_batch(ranges).unwrap();
        assert_eq!(batch.len(), ranges.len());
        for (&(ptr, size), actual) in ranges.iter().zip(batch.iter()) {
            let expected = crate::shm::resolve_shared_region(ptr, size).unwrap();
            assert_eq!(actual.region_id, expected.region_id);
            assert_eq!(actual.base, expected.base);
            assert_eq!(actual.offset, expected.offset);
            assert_eq!(actual.len, expected.len);
        }
        assert!(resolve_shared_regions_batch([(ptr_a, 64), (usize::MAX, 1)]).is_err());
        assert!(resolve_shared_regions_batch([(ptr_a + 4000, 200)]).is_err());

        crate::free_shared_region(ptr_a).unwrap();
        crate::free_shared_region(ptr_b).unwrap();
    }
}
