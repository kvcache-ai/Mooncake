use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use mooncake_store_client::ReplicationPolicy;
use mooncake_store_core::{Result, StoreError};
use parking_lot::Mutex;
use tokio::runtime::Runtime;
use tonic::transport::{Channel, Endpoint};

use crate::config::CompatTimeoutConfig;
use crate::dummy_service::pb;
use crate::shm::{
    dummy_ipc_socket_path, hot_cache_ipc_socket_path, request_hot_cache_region,
    resolve_shared_region, send_shm_register_request, shared_region_for_registration,
    DummyClientId, OwnedMappedRegion, ShmRegisterRequest,
};

pub struct DummySession {
    runtime: Arc<Runtime>,
    channel: Channel,
    server_addr: String,
    socket_path: PathBuf,
    hot_cache_socket_path: PathBuf,
    client_id: DummyClientId,
    rpc_timeout: Duration,
    registered_regions: Mutex<RegionLedger>,
    hot_cache_region: Mutex<Option<OwnedMappedRegion>>,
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

#[derive(Clone, Copy)]
struct PendingUnregister {
    buffer_ptr: usize,
    region: RegisteredRegion,
    generation: u64,
}

/// Tracks active registrations separately from regions pending unregister RPCs.
/// Removing a buffer from `active` immediately makes it invisible to operations,
/// while `pending_unregisters` keeps the region metadata alive for retries and
/// `close()` until the server responds.
#[derive(Default)]
struct RegionLedger {
    active: BTreeMap<usize, RegisteredRegion>,
    pending_unregisters: BTreeMap<u64, PendingUnregister>,
    next_pending_generation: u64,
}

impl RegionLedger {
    fn insert_pending(&mut self, buffer_ptr: usize, region: RegisteredRegion) -> u64 {
        let generation = self.next_pending_generation;
        self.next_pending_generation = self.next_pending_generation.wrapping_add(1);
        self.pending_unregisters.insert(
            region.region_id,
            PendingUnregister {
                buffer_ptr,
                region,
                generation,
            },
        );
        generation
    }

    fn remove_pending_if_matching(&mut self, region_id: u64, generation: u64) {
        if self
            .pending_unregisters
            .get(&region_id)
            .is_some_and(|entry| entry.generation == generation)
        {
            self.pending_unregisters.remove(&region_id);
        }
    }
}

fn validate_unregister_size(region: RegisteredRegion, size: Option<usize>) -> Result<()> {
    if let Some(size) = size {
        if size != region.requested_len {
            return Err(StoreError::Allocator(format!(
                "registered buffer size mismatch: requested={size} actual={}",
                region.requested_len
            )));
        }
    }
    Ok(())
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
            registered_regions: Mutex::new(RegionLedger::default()),
            hot_cache_region: Mutex::new(None),
        };
        session.try_map_hot_cache();
        Ok(session)
    }

    pub fn server_addr(&self) -> &str {
        &self.server_addr
    }

    pub fn close(&self) {
        let pending = {
            let mut regions = self.registered_regions.lock();
            // Immediately remove all active regions so they stop being visible
            // before sending unregister RPCs.
            let active = std::mem::take(&mut regions.active);
            for (buffer_ptr, region) in active {
                regions.insert_pending(buffer_ptr, region);
            }
            regions
                .pending_unregisters
                .values()
                .map(|entry| (entry.region, entry.generation))
                .collect::<Vec<_>>()
        };
        for (region, generation) in pending {
            let _ = self.send_unregister_region(region, generation);
        }
        let _ = self.hot_cache_region.lock().take();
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
        let registration = shared_region_for_registration(buffer_ptr, size)?;
        let request = ShmRegisterRequest::new(
            self.client_id,
            registration.region_id,
            registration.registered_len,
        )
        .with_transparent_hugepage(registration.transparent_hugepage);
        send_shm_register_request(&self.socket_path, &request, &registration.fd)?;

        let mut regions = self.registered_regions.lock();
        use std::collections::btree_map::Entry;
        match regions.active.entry(buffer_ptr) {
            Entry::Occupied(_) => Err(StoreError::Allocator(format!(
                "buffer {buffer_ptr:#x} is already registered"
            ))),
            Entry::Vacant(vacant) => {
                vacant.insert(RegisteredRegion {
                    region_id: registration.region_id,
                    requested_len: registration.requested_len,
                });
                // Clear any stale pending unregister for this same region_id now
                // that the server has installed the replacement mapping.
                regions.pending_unregisters.remove(&registration.region_id);
                Ok(0)
            }
        }
    }

    pub fn unregister_buffer(&self, buffer_ptr: usize, size: Option<usize>) -> Result<i32> {
        let (region, generation) = {
            let mut regions = self.registered_regions.lock();
            if let Some(&active) = regions.active.get(&buffer_ptr) {
                validate_unregister_size(active, size)?;
                // Remove from active immediately so the buffer stops being visible,
                // while keeping its lifetime separate for subsequent RPC retries.
                regions.active.remove(&buffer_ptr);
                let generation = regions.insert_pending(buffer_ptr, active);
                (active, generation)
            } else if let Some(&pending) = regions
                .pending_unregisters
                .values()
                .find(|entry| entry.buffer_ptr == buffer_ptr)
            {
                validate_unregister_size(pending.region, size)?;
                (pending.region, pending.generation)
            } else {
                return Err(StoreError::NotFound(format!(
                    "buffer {buffer_ptr:#x} is not registered"
                )));
            }
        };
        self.send_unregister_region(region, generation)
    }

    fn send_unregister_region(&self, region: RegisteredRegion, generation: u64) -> Result<i32> {
        let request = pb::UnregisterRegionRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            region_id: region.region_id,
        };
        let status = self
            .rpc(|mut client| async move { client.unregister_region(request).await })?
            .into_inner()
            .status;
        self.registered_regions
            .lock()
            .remove_pending_if_matching(region.region_id, generation);
        Ok(status)
    }

    pub fn batch_put_from(
        &self,
        items: &[(String, usize, usize)],
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<Vec<i32>> {
        let request = pb::BatchPutFromRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            tenant: tenant.unwrap_or_default().to_string(),
            replication: policy.map(replication_to_proto),
            items: items
                .iter()
                .map(|(key, ptr, size)| {
                    let region = resolve_shared_region(*ptr, *size)?;
                    self.ensure_region_registered(region.base)?;
                    Ok(pb::SharedPutItem {
                        key: key.clone(),
                        buffer: Some(pb::SharedBufferRef {
                            region_id: region.region_id,
                            offset: region.offset as u64,
                            length: region.len as u64,
                        }),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        };
        Ok(self
            .rpc(|mut client| async move { client.batch_put_from(request).await })?
            .into_inner()
            .statuses)
    }

    pub fn batch_put_from_multi_buffers(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
        policy: Option<&ReplicationPolicy>,
    ) -> Result<Vec<i32>> {
        let request = pb::BatchPutFromMultiBuffersRequest {
            client_id_hi: self.client_id.high,
            client_id_lo: self.client_id.low,
            tenant: tenant.unwrap_or_default().to_string(),
            replication: policy.map(replication_to_proto),
            items: items
                .iter()
                .map(|(key, buffers)| {
                    Ok(pb::SharedMultiPutItem {
                        key: key.clone(),
                        buffers: Some(pb::SharedBufferGroup {
                            buffers: buffers
                                .iter()
                                .map(|(ptr, size)| self.shared_buffer_ref(*ptr, *size))
                                .collect::<Result<Vec<_>>>()?,
                        }),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        };
        Ok(self
            .rpc(|mut client| async move { client.batch_put_from_multi_buffers(request).await })?
            .into_inner()
            .statuses)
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
        let hot_replies = self.batch_acquire_hot_cache(items, tenant)?;
        let pins = HotCachePins::new(|| self.release_hot_cache_hits(&hot_replies));
        let mut misses = Vec::new();

        for (index, ((key, ptr, size), reply)) in items.iter().zip(hot_replies.iter()).enumerate() {
            if reply.status == 0 {
                let region = resolve_shared_region(*ptr, *size)?;
                self.ensure_region_registered(region.base)?;
                let target = unsafe { std::slice::from_raw_parts_mut(*ptr as *mut u8, *size) };
                lengths[index] = self.copy_hot_cache_reply_to_slice(reply, target)? as i64;
            } else {
                misses.push((index, key.clone(), *ptr, *size));
            }
        }
        if !misses.is_empty() {
            let request = pb::BatchGetIntoRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: misses
                    .iter()
                    .map(|(_, key, ptr, size)| {
                        let region = resolve_shared_region(*ptr, *size)?;
                        self.ensure_region_registered(region.base)?;
                        Ok(pb::SharedGetItem {
                            key: key.clone(),
                            buffer: Some(pb::SharedBufferRef {
                                region_id: region.region_id,
                                offset: region.offset as u64,
                                length: region.len as u64,
                            }),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            };
            let miss_lengths = self
                .rpc(|mut client| async move { client.batch_get_into(request).await })?
                .into_inner()
                .lengths;
            for ((index, _, _, _), length) in misses.into_iter().zip(miss_lengths) {
                lengths[index] = length;
            }
        }

        pins.release();
        Ok(lengths)
    }

    pub fn batch_get_into_multi_buffers(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
    ) -> Result<Vec<i64>> {
        let mut lengths = vec![-1; items.len()];
        let hot_replies = self.batch_acquire_hot_cache_multi(items, tenant)?;
        let pins = HotCachePins::new(|| self.release_hot_cache_hits(&hot_replies));
        let mut misses = Vec::new();

        for (index, ((key, buffers), reply)) in items.iter().zip(hot_replies.iter()).enumerate() {
            if reply.status == 0 {
                let mut targets = buffers
                    .iter()
                    .map(|(ptr, size)| {
                        let region = resolve_shared_region(*ptr, *size)?;
                        self.ensure_region_registered(region.base)?;
                        Ok(unsafe { std::slice::from_raw_parts_mut(*ptr as *mut u8, *size) })
                    })
                    .collect::<Result<Vec<_>>>()?;
                lengths[index] =
                    self.copy_hot_cache_reply_to_slices(reply, targets.as_mut_slice())? as i64;
            } else {
                misses.push((index, key.clone(), buffers.clone()));
            }
        }
        if !misses.is_empty() {
            let request = pb::BatchGetIntoMultiBuffersRequest {
                client_id_hi: self.client_id.high,
                client_id_lo: self.client_id.low,
                tenant: tenant.unwrap_or_default().to_string(),
                items: misses
                    .iter()
                    .map(|(_, key, buffers)| {
                        Ok(pb::SharedMultiGetItem {
                            key: key.clone(),
                            buffers: Some(pb::SharedBufferGroup {
                                buffers: buffers
                                    .iter()
                                    .map(|(ptr, size)| self.shared_buffer_ref(*ptr, *size))
                                    .collect::<Result<Vec<_>>>()?,
                            }),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            };
            let miss_lengths = self
                .rpc(
                    |mut client| async move { client.batch_get_into_multi_buffers(request).await },
                )?
                .into_inner()
                .lengths;
            for ((index, _, _), length) in misses.into_iter().zip(miss_lengths) {
                lengths[index] = length;
            }
        }

        pins.release();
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

        let mut buffers = Vec::with_capacity(buffer_count);
        let mut shape_errors: Vec<Option<Vec<Vec<i64>>>> = Vec::with_capacity(buffer_count);

        for i in 0..buffer_count {
            let region = resolve_shared_region(buffer_ptrs[i], buffer_sizes[i])?;
            self.ensure_region_registered(region.base)?;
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
        self.hot_cache_region.lock().is_some()
    }

    #[cfg(test)]
    pub(crate) fn registered_region_count_for_test(&self) -> usize {
        self.registered_regions.lock().active.len()
    }

    #[cfg(test)]
    pub(crate) fn pending_unregister_count_for_test(&self) -> usize {
        self.registered_regions.lock().pending_unregisters.len()
    }

    fn try_map_hot_cache(&self) {
        if let Ok(region) = request_hot_cache_region(&self.hot_cache_socket_path, self.client_id) {
            *self.hot_cache_region.lock() = Some(region);
        }
    }

    fn try_get_hot_cache_bytes(&self, key: &str, tenant: Option<&str>) -> Result<Option<Vec<u8>>> {
        let Some(reply) = self.acquire_hot_cache(key, tenant)? else {
            return Ok(None);
        };
        let pins = HotCachePins::new(|| self.release_hot_cache_handle(&reply));
        let value = self.copy_hot_cache_reply_to_vec(&reply)?;
        pins.release();
        Ok(Some(value))
    }

    fn acquire_hot_cache(
        &self,
        key: &str,
        tenant: Option<&str>,
    ) -> Result<Option<pb::HotCacheAcquireReply>> {
        if self.hot_cache_region.lock().is_none() {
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
    ) -> Result<Vec<pb::HotCacheAcquireReply>> {
        if self.hot_cache_region.lock().is_none() {
            return Ok(vec![
                pb::HotCacheAcquireReply {
                    status: -1,
                    ..Default::default()
                };
                items.len()
            ]);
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
        Ok(self
            .rpc(|mut client| async move { client.batch_acquire_hot_cache(request).await })?
            .into_inner()
            .items)
    }

    fn batch_acquire_hot_cache_multi(
        &self,
        items: &[(String, Vec<(usize, usize)>)],
        tenant: Option<&str>,
    ) -> Result<Vec<pb::HotCacheAcquireReply>> {
        if self.hot_cache_region.lock().is_none() {
            return Ok(vec![
                pb::HotCacheAcquireReply {
                    status: -1,
                    ..Default::default()
                };
                items.len()
            ]);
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
        Ok(self
            .rpc(|mut client| async move { client.batch_acquire_hot_cache(request).await })?
            .into_inner()
            .items)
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

    fn copy_hot_cache_reply_to_vec(&self, reply: &pb::HotCacheAcquireReply) -> Result<Vec<u8>> {
        let region = self.hot_cache_region.lock();
        let Some(region) = region.as_ref() else {
            return Err(StoreError::NotFound(
                "dummy hot cache shm is not mapped".to_string(),
            ));
        };
        let offset = usize::try_from(reply.offset)
            .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
        let len = usize::try_from(reply.length)
            .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
        Ok(region.slice(offset, len)?.to_vec())
    }

    fn copy_hot_cache_reply_to_slice(
        &self,
        reply: &pb::HotCacheAcquireReply,
        target: &mut [u8],
    ) -> Result<usize> {
        let region = self.hot_cache_region.lock();
        let Some(region) = region.as_ref() else {
            return Err(StoreError::NotFound(
                "dummy hot cache shm is not mapped".to_string(),
            ));
        };
        let offset = usize::try_from(reply.offset)
            .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
        let len = usize::try_from(reply.length)
            .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
        if len > target.len() {
            return Err(StoreError::Allocator(format!(
                "dummy hot cache target too small: value={len} target={}",
                target.len()
            )));
        }
        target[..len].copy_from_slice(region.slice(offset, len)?);
        Ok(len)
    }

    fn copy_hot_cache_reply_to_slices(
        &self,
        reply: &pb::HotCacheAcquireReply,
        targets: &mut [&mut [u8]],
    ) -> Result<usize> {
        let region = self.hot_cache_region.lock();
        let Some(region) = region.as_ref() else {
            return Err(StoreError::NotFound(
                "dummy hot cache shm is not mapped".to_string(),
            ));
        };
        let offset = usize::try_from(reply.offset)
            .map_err(|_| StoreError::Allocator("hot cache offset overflow".to_string()))?;
        let len = usize::try_from(reply.length)
            .map_err(|_| StoreError::Allocator("hot cache length overflow".to_string()))?;
        let source = region.slice(offset, len)?;
        let capacity = targets.iter().map(|target| target.len()).sum::<usize>();
        if len > capacity {
            return Err(StoreError::Allocator(format!(
                "dummy hot cache targets too small: value={len} target={capacity}"
            )));
        }
        let mut copied = 0usize;
        for target in targets {
            if copied == len {
                break;
            }
            let chunk = target.len().min(len - copied);
            target[..chunk].copy_from_slice(&source[copied..copied + chunk]);
            copied += chunk;
        }
        Ok(len)
    }

    fn ensure_region_registered(&self, base_ptr: usize) -> Result<()> {
        if self
            .registered_regions
            .lock()
            .active
            .contains_key(&base_ptr)
        {
            return Ok(());
        }
        Err(StoreError::Allocator(format!(
            "shared region {base_ptr:#x} is not registered with dummy server"
        )))
    }

    fn shared_buffer_ref(&self, ptr: usize, size: usize) -> Result<pb::SharedBufferRef> {
        let region = resolve_shared_region(ptr, size)?;
        self.ensure_region_registered(region.base)?;
        Ok(pb::SharedBufferRef {
            region_id: region.region_id,
            offset: region.offset as u64,
            length: region.len as u64,
        })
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
            let original = dummy.hot_cache_region.lock().replace(short);
            let result = dummy.get("a", None);
            *dummy.hot_cache_region.lock() = original;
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
}
