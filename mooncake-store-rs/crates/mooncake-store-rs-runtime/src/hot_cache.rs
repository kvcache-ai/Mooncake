use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::os::fd::OwnedFd;
use std::ptr;
use std::sync::Arc;

use mooncake_store_core::{Result, StoreError};
use parking_lot::Mutex;
use tracing::{info, warn};

use crate::shm::{allocate_shared_region, free_shared_region, shared_region_for_registration};

const CACHE_SIZE_ENV: &str = "MC_STORE_LOCAL_HOT_CACHE_SIZE";
const BLOCK_SIZE_ENV: &str = "MC_STORE_LOCAL_HOT_BLOCK_SIZE";
const USE_SHM_ENV: &str = "MC_STORE_LOCAL_HOT_CACHE_USE_SHM";
const DEFAULT_BLOCK_SIZE: usize = 16 * 1024 * 1024;
const MIN_BLOCKS_PER_SHARD: usize = 32;
const MAX_SHARDS: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HotCacheKey {
    raw: String,
    tenant_len: usize,
}

impl HotCacheKey {
    #[cfg(test)]
    pub(crate) fn new(tenant: impl Into<String>, key: impl Into<String>) -> Self {
        let tenant = tenant.into();
        let key = key.into();
        Self::from_parts(tenant.as_str(), key.as_str())
    }

    fn from_parts(tenant: &str, key: &str) -> Self {
        let mut raw = String::with_capacity(tenant.len().saturating_add(key.len()));
        raw.push_str(tenant);
        raw.push_str(key);
        Self {
            raw,
            tenant_len: tenant.len(),
        }
    }
}

trait HotCacheKeyRef {
    fn tenant(&self) -> &str;
    fn key(&self) -> &str;
}

impl HotCacheKeyRef for HotCacheKey {
    fn tenant(&self) -> &str {
        &self.raw[..self.tenant_len]
    }

    fn key(&self) -> &str {
        &self.raw[self.tenant_len..]
    }
}

fn hash_key_parts<H: Hasher>(tenant: &str, key: &str, state: &mut H) {
    tenant.hash(state);
    key.hash(state);
}

impl Hash for HotCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_key_parts(self.tenant(), self.key(), state);
    }
}

impl Hash for dyn HotCacheKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_key_parts(self.tenant(), self.key(), state);
    }
}

impl PartialEq for dyn HotCacheKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.tenant() == other.tenant() && self.key() == other.key()
    }
}

impl Eq for dyn HotCacheKeyRef + '_ {}

#[inline]
fn hash_key_shard_parts(tenant: &str, key: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut h = FNV_OFFSET;
    for byte in tenant.as_bytes() {
        h ^= u64::from(*byte);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h ^= 0xff;
    h = h.wrapping_mul(FNV_PRIME);
    for byte in key.as_bytes() {
        h ^= u64::from(*byte);
        h = h.wrapping_mul(FNV_PRIME);
    }
    // Murmur3 fmix64 finalizer ensures uniform shard distribution even for
    // sequential keys differing only in the trailing characters.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[repr(transparent)]
struct SharedHotCacheKey(Arc<HotCacheKey>);

impl Hash for SharedHotCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl<'a> Borrow<dyn HotCacheKeyRef + 'a> for SharedHotCacheKey {
    fn borrow(&self) -> &(dyn HotCacheKeyRef + 'a) {
        self.0.as_ref()
    }
}

impl Borrow<HotCacheKey> for SharedHotCacheKey {
    fn borrow(&self) -> &HotCacheKey {
        self.0.as_ref()
    }
}

trait HotCacheKeySpec {
    fn as_key_ref(&self) -> &(dyn HotCacheKeyRef + '_);
    fn shard_hash(&self) -> u64;
    fn into_key(self) -> HotCacheKey;
}

impl HotCacheKeySpec for HotCacheKey {
    fn as_key_ref(&self) -> &(dyn HotCacheKeyRef + '_) {
        self
    }

    fn shard_hash(&self) -> u64 {
        hash_key_shard_parts(self.tenant(), self.key())
    }

    fn into_key(self) -> HotCacheKey {
        self
    }
}

struct BorrowedKeySpec<'a> {
    tenant: &'a str,
    key: &'a str,
}

impl HotCacheKeyRef for BorrowedKeySpec<'_> {
    fn tenant(&self) -> &str {
        self.tenant
    }

    fn key(&self) -> &str {
        self.key
    }
}

impl HotCacheKeySpec for BorrowedKeySpec<'_> {
    fn as_key_ref(&self) -> &(dyn HotCacheKeyRef + '_) {
        self
    }

    fn shard_hash(&self) -> u64 {
        hash_key_shard_parts(self.tenant, self.key)
    }

    fn into_key(self) -> HotCacheKey {
        HotCacheKey::from_parts(self.tenant, self.key)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct HotCacheHandle {
    pub(crate) block_id: u64,
    pub(crate) generation: u64,
    pub(crate) offset: usize,
    pub(crate) len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct HotCacheConfig {
    pub(crate) total_size: usize,
    pub(crate) block_size: usize,
    pub(crate) use_shm: bool,
}

impl HotCacheConfig {
    pub(crate) fn from_env() -> Option<Self> {
        let total_size = match positive_usize_env(CACHE_SIZE_ENV) {
            EnvValue::Missing | EnvValue::Invalid => return None,
            EnvValue::Value(value) => value,
        };
        let block_size = match positive_usize_env(BLOCK_SIZE_ENV) {
            EnvValue::Missing | EnvValue::Invalid => DEFAULT_BLOCK_SIZE,
            EnvValue::Value(value) => value,
        };
        let use_shm = std::env::var(USE_SHM_ENV).is_ok_and(|value| value == "1");
        Some(Self {
            total_size,
            block_size,
            use_shm,
        })
    }
}

enum EnvValue {
    Missing,
    Invalid,
    Value(usize),
}

fn positive_usize_env(name: &str) -> EnvValue {
    let Ok(raw) = std::env::var(name) else {
        return EnvValue::Missing;
    };
    let invalid = || {
        warn!(
            name,
            value = raw,
            "invalid local hot cache env, disabling override"
        );
        EnvValue::Invalid
    };
    if raw.starts_with('-') {
        return invalid();
    }
    match raw.parse::<u64>() {
        Ok(value) if value > 0 && value <= usize::MAX as u64 => EnvValue::Value(value as usize),
        _ => invalid(),
    }
}

#[repr(align(128))]
struct CacheShard {
    inner: Mutex<CacheInner>,
}

pub(crate) struct LocalHotCache {
    backing: CacheBacking,
    block_size: usize,
    shard_count: usize,
    shard_mask: usize,
    shard_shift: u32,
    blocks_per_shard: usize,
    shards: Box<[CacheShard]>,
}

enum CacheBacking {
    Private { base: usize },
    Shm { base: usize, len: usize },
}

struct CacheInner {
    blocks: Vec<CacheBlock>,
    /// Intrusive doubly-linked list of all unpinned (`pins == 0`) blocks.
    /// Recently used live blocks sit near `evictable_head`; invalidated or
    /// unused blocks are pushed to `evictable_tail` so eviction/reuse stays O(1).
    evictable_head: Option<usize>,
    evictable_tail: Option<usize>,
    key_to_block: HashMap<SharedHotCacheKey, usize>,
}

struct CacheBlock {
    key: Option<Arc<HotCacheKey>>,
    len: usize,
    generation: u64,
    pins: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

impl CacheInner {
    fn push_evictable_front(&mut self, block_id: usize) {
        self.blocks[block_id].prev = None;
        self.blocks[block_id].next = self.evictable_head;
        match self.evictable_head {
            Some(head) => self.blocks[head].prev = Some(block_id),
            None => self.evictable_tail = Some(block_id),
        }
        self.evictable_head = Some(block_id);
    }

    fn push_evictable_back(&mut self, block_id: usize) {
        self.blocks[block_id].next = None;
        self.blocks[block_id].prev = self.evictable_tail;
        match self.evictable_tail {
            Some(tail) => self.blocks[tail].next = Some(block_id),
            None => self.evictable_head = Some(block_id),
        }
        self.evictable_tail = Some(block_id);
    }

    fn unlink_evictable(&mut self, block_id: usize) {
        let prev = self.blocks[block_id].prev.take();
        let next = self.blocks[block_id].next.take();
        match prev {
            Some(prev_id) => self.blocks[prev_id].next = next,
            None => self.evictable_head = next,
        }
        match next {
            Some(next_id) => self.blocks[next_id].prev = prev,
            None => self.evictable_tail = prev,
        }
    }

    fn move_evictable_to_front(&mut self, block_id: usize) {
        if self.evictable_head == Some(block_id) {
            return;
        }
        self.unlink_evictable(block_id);
        self.push_evictable_front(block_id);
    }

    fn move_evictable_to_back(&mut self, block_id: usize) {
        if self.evictable_tail == Some(block_id) {
            return;
        }
        self.unlink_evictable(block_id);
        self.push_evictable_back(block_id);
    }

    fn lookup_block(&self, key: &(dyn HotCacheKeyRef + '_)) -> Option<usize> {
        self.key_to_block.get(key).copied()
    }

    fn invalidate_key(&mut self, key: &(dyn HotCacheKeyRef + '_)) {
        let Some(block_id) = self.key_to_block.remove(key) else {
            return;
        };
        let block = &mut self.blocks[block_id];
        block.key = None;
        if block.pins == 0 {
            block.len = 0;
            self.move_evictable_to_back(block_id);
        }
    }
}

struct PendingWriteGuard<'a> {
    cache: &'a LocalHotCache,
    shard_id: usize,
    local_block_id: usize,
    committed: bool,
}

impl Drop for PendingWriteGuard<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut inner = self.cache.shards[self.shard_id].inner.lock();
        let block = &mut inner.blocks[self.local_block_id];
        block.len = 0;
        block.key = None;
        block.pins = 0;
        inner.push_evictable_back(self.local_block_id);
    }
}

struct PinnedHandleGuard<'a> {
    cache: &'a LocalHotCache,
    handle: HotCacheHandle,
}

impl Drop for PinnedHandleGuard<'_> {
    fn drop(&mut self) {
        self.cache.release(self.handle);
    }
}

fn choose_shard_count(block_count: usize) -> usize {
    let max_by_blocks = block_count / MIN_BLOCKS_PER_SHARD;
    if max_by_blocks < 2 {
        return 1;
    }
    let capped = max_by_blocks.min(MAX_SHARDS);
    capped.checked_ilog2().map_or(1, |log| 1usize << log)
}

impl LocalHotCache {
    pub(crate) fn from_env() -> Result<Option<Self>> {
        let Some(config) = HotCacheConfig::from_env() else {
            return Ok(None);
        };
        Self::new(config).map(Some)
    }

    pub(crate) fn new(config: HotCacheConfig) -> Result<Self> {
        if config.total_size == 0 || config.block_size == 0 {
            return Err(StoreError::InvalidState(
                "local hot cache size and block size must be positive".to_string(),
            ));
        }
        let block_count = config.total_size / config.block_size;
        if block_count == 0 {
            return Err(StoreError::InvalidState(format!(
                "local hot cache total size {} is smaller than block size {}",
                config.total_size, config.block_size
            )));
        }
        let total_size = block_count
            .checked_mul(config.block_size)
            .ok_or_else(|| StoreError::Allocator("local hot cache size overflow".to_string()))?;
        let backing = if config.use_shm {
            CacheBacking::Shm {
                base: allocate_shared_region(total_size)?,
                len: total_size,
            }
        } else {
            CacheBacking::Private {
                base: allocate_private_region(total_size)?,
            }
        };
        let shard_count = choose_shard_count(block_count);
        let shard_mask = shard_count - 1;
        let shard_shift = shard_count.trailing_zeros();
        let blocks_per_shard = block_count / shard_count;
        let remainder = block_count % shard_count;
        debug_assert_eq!(remainder, 0);

        let mut shards = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            let blocks = (0..blocks_per_shard)
                .map(|block_id| CacheBlock {
                    key: None,
                    len: 0,
                    generation: 1,
                    pins: 0,
                    prev: block_id.checked_sub(1),
                    next: (block_id + 1 < blocks_per_shard).then_some(block_id + 1),
                })
                .collect::<Vec<_>>();
            let key_to_block = HashMap::with_capacity(blocks_per_shard);
            shards.push(CacheShard {
                inner: Mutex::new(CacheInner {
                    blocks,
                    evictable_head: Some(0),
                    evictable_tail: Some(blocks_per_shard - 1),
                    key_to_block,
                }),
            });
        }
        info!(
            total_size,
            block_size = config.block_size,
            block_count,
            shard_count,
            shm = config.use_shm,
            "local hot cache enabled"
        );
        Ok(Self {
            backing,
            block_size: config.block_size,
            shard_count,
            shard_mask,
            shard_shift,
            blocks_per_shard,
            shards: shards.into_boxed_slice(),
        })
    }

    pub(crate) fn duplicate_shm_fd(&self) -> Result<Option<(OwnedFd, usize)>> {
        let CacheBacking::Shm { base, len } = self.backing else {
            return Ok(None);
        };
        let registration = shared_region_for_registration(base, len)?;
        Ok(Some((registration.fd, registration.registered_len)))
    }

    #[inline]
    fn shard_index_for_hash(&self, hash: u64) -> usize {
        if self.shard_count == 1 {
            0
        } else {
            (hash as usize) & self.shard_mask
        }
    }

    #[inline]
    fn global_block_id(&self, shard_id: usize, local_block_id: usize) -> usize {
        (local_block_id << self.shard_shift) | shard_id
    }

    #[inline]
    fn split_global_block_id(&self, global_block_id: usize) -> Option<(usize, usize)> {
        let shard_id = global_block_id & self.shard_mask;
        let local_block_id = global_block_id >> self.shard_shift;
        if shard_id < self.shard_count && local_block_id < self.blocks_per_shard {
            Some((shard_id, local_block_id))
        } else {
            None
        }
    }

    #[cfg(test)]
    pub(crate) fn acquire(&self, key: &HotCacheKey) -> Option<HotCacheHandle> {
        self.acquire_spec(key)
    }

    pub(crate) fn acquire_parts(&self, tenant: &str, key: &str) -> Option<HotCacheHandle> {
        self.acquire_spec(&BorrowedKeySpec { tenant, key })
    }

    fn acquire_spec(&self, key: &impl HotCacheKeySpec) -> Option<HotCacheHandle> {
        let shard_id = self.shard_index_for_hash(key.shard_hash());
        let mut inner = self.shards[shard_id].inner.lock();
        let local_block_id = inner.lookup_block(key.as_key_ref())?;
        let (was_unpinned, generation, len) = {
            let block = inner.blocks.get_mut(local_block_id)?;
            let was_unpinned = block.pins == 0;
            block.pins = block.pins.saturating_add(1);
            (was_unpinned, block.generation, block.len)
        };
        if was_unpinned {
            inner.unlink_evictable(local_block_id);
        }
        let global_block_id = self.global_block_id(shard_id, local_block_id);
        Some(HotCacheHandle {
            block_id: global_block_id as u64,
            generation,
            offset: self.block_offset(global_block_id),
            len,
        })
    }

    pub(crate) fn release(&self, handle: HotCacheHandle) {
        let Ok(global_block_id) = usize::try_from(handle.block_id) else {
            return;
        };
        let Some((shard_id, local_block_id)) = self.split_global_block_id(global_block_id) else {
            return;
        };
        let mut inner = self.shards[shard_id].inner.lock();
        let Some(block) = inner.blocks.get_mut(local_block_id) else {
            return;
        };
        if block.generation == handle.generation && block.pins > 0 {
            block.pins -= 1;
            if block.pins == 0 {
                if block.key.is_none() {
                    block.len = 0;
                    inner.push_evictable_back(local_block_id);
                } else {
                    inner.push_evictable_front(local_block_id);
                }
            }
        }
    }

    #[cfg(test)]
    fn resolve_pinned_handle(&self, handle: HotCacheHandle) -> Option<(*const u8, usize)> {
        let global_block_id = usize::try_from(handle.block_id).ok()?;
        let (shard_id, local_block_id) = self.split_global_block_id(global_block_id)?;
        let inner = self.shards[shard_id].inner.lock();
        let block = inner.blocks.get(local_block_id)?;
        // Require an active pin so another thread cannot evict and overwrite
        // the backing block while the caller copies outside the mutex.
        if block.pins == 0 || block.generation != handle.generation || handle.len > block.len {
            return None;
        }
        let ptr = (self.base_addr() + handle.offset) as *const u8;
        Some((ptr, handle.len))
    }

    #[cfg(test)]
    pub(crate) fn copy_handle_to_vec(&self, handle: HotCacheHandle) -> Option<Vec<u8>> {
        let (ptr, len) = self.resolve_pinned_handle(handle)?;
        let data = unsafe { std::slice::from_raw_parts(ptr, len) };
        Some(data.to_vec())
    }

    #[cfg(test)]
    pub(crate) fn copy_handle_to_slice(
        &self,
        handle: HotCacheHandle,
        target: &mut [u8],
    ) -> Result<usize> {
        if handle.len > target.len() {
            return Err(StoreError::Allocator(format!(
                "hot cache target too small: value={} target={}",
                handle.len,
                target.len()
            )));
        }
        let (ptr, len) = self
            .resolve_pinned_handle(handle)
            .ok_or_else(|| StoreError::NotFound("hot cache handle is stale".to_string()))?;
        let data = unsafe { std::slice::from_raw_parts(ptr, len) };
        target[..len].copy_from_slice(data);
        Ok(len)
    }

    fn with_pinned<R>(
        &self,
        key: &impl HotCacheKeySpec,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<Option<R>> {
        let Some(handle) = self.acquire_spec(key) else {
            return Ok(None);
        };
        let _pin = PinnedHandleGuard {
            cache: self,
            handle,
        };
        let data = unsafe {
            std::slice::from_raw_parts((self.base_addr() + handle.offset) as *const u8, handle.len)
        };
        f(data).map(Some)
    }

    #[cfg(test)]
    pub(crate) fn get(&self, key: &HotCacheKey) -> Option<Vec<u8>> {
        self.with_pinned(key, |data| Ok(data.to_vec()))
            .ok()
            .flatten()
    }

    pub(crate) fn get_parts(&self, tenant: &str, key: &str) -> Option<Vec<u8>> {
        self.with_pinned(&BorrowedKeySpec { tenant, key }, |data| Ok(data.to_vec()))
            .ok()
            .flatten()
    }

    pub(crate) fn copy_into_parts(
        &self,
        tenant: &str,
        key: &str,
        target: &mut [u8],
    ) -> Result<Option<usize>> {
        self.with_pinned(&BorrowedKeySpec { tenant, key }, |data| {
            if data.len() > target.len() {
                return Err(StoreError::Allocator(format!(
                    "hot cache target too small: value={} target={}",
                    data.len(),
                    target.len()
                )));
            }
            target[..data.len()].copy_from_slice(data);
            Ok(data.len())
        })
    }

    pub(crate) fn copy_into_multi_parts(
        &self,
        tenant: &str,
        key: &str,
        targets: &mut [&mut [u8]],
    ) -> Result<Option<usize>> {
        self.with_pinned(&BorrowedKeySpec { tenant, key }, |data| {
            let capacity = targets
                .iter()
                .fold(0usize, |acc, target| acc.saturating_add(target.len()));
            if data.len() > capacity {
                return Err(StoreError::Allocator(format!(
                    "hot cache multi-buffer target too small: value={} target={capacity}",
                    data.len()
                )));
            }
            scatter_copy(data, targets);
            Ok(data.len())
        })
    }

    #[cfg(test)]
    pub(crate) fn insert(&self, key: HotCacheKey, value: &[u8]) -> bool {
        self.insert_with(key, value.len(), |dst| unsafe {
            ptr::copy_nonoverlapping(value.as_ptr(), dst.as_mut_ptr(), value.len());
        })
    }

    pub(crate) fn insert_parts(&self, tenant: &str, key: &str, value: &[u8]) -> bool {
        self.insert_with(BorrowedKeySpec { tenant, key }, value.len(), |dst| unsafe {
            ptr::copy_nonoverlapping(value.as_ptr(), dst.as_mut_ptr(), value.len());
        })
    }

    pub(crate) fn insert_from_slices_parts(
        &self,
        tenant: &str,
        key: &str,
        sources: &[&[u8]],
        len: usize,
    ) -> bool {
        if !slices_cover_len(sources, len) {
            return false;
        }
        self.insert_with(BorrowedKeySpec { tenant, key }, len, |dst| {
            scatter_copy_to_dst(dst, sources, len);
        })
    }

    fn insert_with(
        &self,
        key_spec: impl HotCacheKeySpec,
        len: usize,
        write_payload: impl FnOnce(&mut [u8]),
    ) -> bool {
        if len == 0 || len > self.block_size {
            return false;
        }
        let shard_id = self.shard_index_for_hash(key_spec.shard_hash());
        // Reserve an unpinned block under a short O(1) shard lock, then copy
        // payload bytes and allocate the owned key outside the mutex so
        // concurrent hits/inserts are never stalled behind large memcpy work.
        let local_block_id = {
            let mut inner = self.shards[shard_id].inner.lock();
            if let Some(existing_id) = inner.lookup_block(key_spec.as_key_ref()) {
                if inner.blocks[existing_id].pins == 0 {
                    inner.move_evictable_to_front(existing_id);
                }
                return true;
            }
            let Some(local_block_id) = inner.evictable_tail else {
                return false;
            };
            inner.unlink_evictable(local_block_id);
            if let Some(old_key) = inner.blocks[local_block_id].key.take() {
                inner.key_to_block.remove(old_key.as_ref());
            }
            let block = &mut inner.blocks[local_block_id];
            block.generation = block.generation.wrapping_add(1);
            block.pins = 1;
            local_block_id
        };

        let mut guard = PendingWriteGuard {
            cache: self,
            shard_id,
            local_block_id,
            committed: false,
        };

        let global_block_id = self.global_block_id(shard_id, local_block_id);
        let dst = unsafe {
            std::slice::from_raw_parts_mut(
                (self.base_addr() + self.block_offset(global_block_id)) as *mut u8,
                len,
            )
        };
        write_payload(dst);
        let key = Arc::new(key_spec.into_key());
        let map_key = SharedHotCacheKey(Arc::clone(&key));

        let mut inner = self.shards[shard_id].inner.lock();
        if let Some(existing_id) = inner.lookup_block(key.as_ref()) {
            inner.blocks[local_block_id].len = 0;
            inner.blocks[local_block_id].key = None;
            inner.blocks[local_block_id].pins = 0;
            inner.push_evictable_back(local_block_id);
            if inner.blocks[existing_id].pins == 0 {
                inner.move_evictable_to_front(existing_id);
            }
            guard.committed = true;
            return true;
        }
        let block = &mut inner.blocks[local_block_id];
        block.len = len;
        block.key = Some(key);
        block.pins = 0;
        inner.key_to_block.insert(map_key, local_block_id);
        inner.push_evictable_front(local_block_id);
        guard.committed = true;
        true
    }
}

#[allow(
    dead_code,
    reason = "invalidate_many cannot yet preserve in-flight pins"
)]
impl LocalHotCache {
    pub(crate) fn clear(&self) {
        for shard in self.shards.iter() {
            let mut inner = shard.inner.lock();
            inner.key_to_block.clear();
            inner.evictable_head = None;
            inner.evictable_tail = None;
            let block_count = inner.blocks.len();
            for block_id in 0..block_count {
                let block = &mut inner.blocks[block_id];
                block.key = None;
                block.prev = None;
                block.next = None;
                // In-flight readers still need the original generation and bytes.
                if block.pins == 0 {
                    block.len = 0;
                    inner.push_evictable_back(block_id);
                }
            }
        }
    }

    pub(crate) fn invalidate(&self, key: &HotCacheKey) {
        self.invalidate_spec(key);
    }

    pub(crate) fn invalidate_parts(&self, tenant: &str, key: &str) {
        self.invalidate_spec(&BorrowedKeySpec { tenant, key });
    }

    pub(crate) fn invalidate_many(&self, keys: impl IntoIterator<Item = HotCacheKey>) {
        for key in keys {
            self.invalidate(&key);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn contains(&self, key: &HotCacheKey) -> bool {
        self.contains_spec(key)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn contains_parts(&self, tenant: &str, key: &str) -> bool {
        self.contains_spec(&BorrowedKeySpec { tenant, key })
    }

    #[cfg(any(test, feature = "test-support"))]
    fn contains_spec(&self, key: &impl HotCacheKeySpec) -> bool {
        let shard_id = self.shard_index_for_hash(key.shard_hash());
        self.shards[shard_id]
            .inner
            .lock()
            .lookup_block(key.as_key_ref())
            .is_some()
    }

    fn invalidate_spec(&self, key: &impl HotCacheKeySpec) {
        let shard_id = self.shard_index_for_hash(key.shard_hash());
        self.shards[shard_id]
            .inner
            .lock()
            .invalidate_key(key.as_key_ref());
    }
}

impl LocalHotCache {
    fn block_offset(&self, block_id: usize) -> usize {
        block_id * self.block_size
    }

    fn base_addr(&self) -> usize {
        match self.backing {
            CacheBacking::Private { base, .. } | CacheBacking::Shm { base, .. } => base,
        }
    }
}

impl Drop for LocalHotCache {
    fn drop(&mut self) {
        match self.backing {
            CacheBacking::Private { base, .. } => unsafe {
                libc::free(base as *mut libc::c_void);
            },
            CacheBacking::Shm { base, .. } => {
                let _ = free_shared_region(base);
            }
        }
    }
}

fn allocate_private_region(size: usize) -> Result<usize> {
    let ptr = unsafe { libc::malloc(size) };
    if ptr.is_null() {
        return Err(StoreError::Allocator(format!(
            "malloc local hot cache failed for {size} bytes"
        )));
    }
    Ok(ptr as usize)
}

fn slices_cover_len(sources: &[&[u8]], len: usize) -> bool {
    if len == 0 {
        return false;
    }
    let mut available = 0usize;
    for source in sources {
        available = available.saturating_add(source.len());
        if available >= len {
            return true;
        }
    }
    false
}

fn scatter_copy(source: &[u8], targets: &mut [&mut [u8]]) {
    let mut copied = 0usize;
    for target in targets {
        if copied == source.len() {
            break;
        }
        let len = target.len().min(source.len() - copied);
        target[..len].copy_from_slice(&source[copied..copied + len]);
        copied += len;
    }
}

fn scatter_copy_to_dst(dst: &mut [u8], sources: &[&[u8]], len: usize) {
    let mut offset = 0usize;
    let mut remaining = len;
    for source in sources {
        if remaining == 0 {
            break;
        }
        let copied = remaining.min(source.len());
        dst[offset..offset + copied].copy_from_slice(&source[..copied]);
        offset += copied;
        remaining -= copied;
    }
    debug_assert_eq!(remaining, 0);
}

#[cfg(test)]
mod tests {
    use crate::test_support::env_test_lock;

    use super::*;

    #[test]
    fn env_config_uses_upstream_names() {
        let _guard = env_test_lock().lock();
        clear_env();
        assert_eq!(HotCacheConfig::from_env(), None);

        std::env::set_var(CACHE_SIZE_ENV, "4096");
        std::env::set_var(BLOCK_SIZE_ENV, "1024");
        std::env::set_var(USE_SHM_ENV, "1");
        assert_eq!(
            HotCacheConfig::from_env(),
            Some(HotCacheConfig {
                total_size: 4096,
                block_size: 1024,
                use_shm: true,
            })
        );

        std::env::set_var(CACHE_SIZE_ENV, "-1");
        assert_eq!(HotCacheConfig::from_env(), None);
        clear_env();
    }

    #[test]
    fn cache_hits_lru_and_respects_pins() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 8,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        let a = HotCacheKey::new("default", "a");
        let b = HotCacheKey::new("default", "b");
        let c = HotCacheKey::new("default", "c");

        assert!(cache.insert(a.clone(), b"aaaa"));
        assert!(cache.insert(b.clone(), b"bbbb"));
        let pinned = cache.acquire(&a).expect("a should hit");
        assert!(cache.insert(c.clone(), b"cccc"));

        assert_eq!(cache.get(&a).expect("a is pinned and mapped"), b"aaaa");
        assert!(cache.get(&b).is_none());
        assert_eq!(cache.get(&c).expect("c should hit"), b"cccc");
        cache.release(pinned);
    }

    #[test]
    fn cache_can_copy_multi_buffer_hits() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 8,
            block_size: 8,
            use_shm: false,
        })
        .expect("cache should allocate");
        let key = HotCacheKey::new("default", "multi");
        assert!(cache.insert(key.clone(), b"abcdef"));
        let mut a = [0u8; 2];
        let mut b = [0u8; 4];
        let mut targets = vec![a.as_mut_slice(), b.as_mut_slice()];
        assert_eq!(
            cache
                .copy_into_multi_parts("default", "multi", targets.as_mut_slice())
                .expect("copy should succeed"),
            Some(6)
        );
        assert_eq!(&a, b"ab");
        assert_eq!(&b, b"cdef");
    }

    #[test]
    fn invalidate_many_reclaims_pinned_block_after_release() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 4,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        let a = HotCacheKey::new("default", "a");
        let b = HotCacheKey::new("default", "b");

        assert!(cache.insert(a.clone(), b"aaaa"));
        let pinned = cache.acquire(&a).expect("a should hit");

        cache.invalidate_many([a.clone()]);
        assert!(!cache.contains(&a));
        assert!(cache.get(&a).is_none());
        assert!(
            !cache.insert(b.clone(), b"bbbb"),
            "pinned block must not be evicted before release"
        );

        cache.release(pinned);
        assert!(
            cache.insert(b.clone(), b"bbbb"),
            "released block must be reclaimed for reuse after invalidate_many"
        );
        assert_eq!(cache.get(&b).as_deref(), Some(b"bbbb".as_slice()));
    }

    #[test]
    fn invalidate_many_keeps_in_flight_pinned_handle_readable() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 4,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        let a = HotCacheKey::new("default", "a");

        assert!(cache.insert(a.clone(), b"aaaa"));
        let pinned = cache.acquire(&a).expect("a should hit");

        cache.invalidate_many([a.clone()]);
        assert_eq!(
            cache.copy_handle_to_vec(pinned).as_deref(),
            Some(b"aaaa".as_slice()),
            "in-flight pinned handle must remain readable until released"
        );

        cache.release(pinned);
        assert!(
            cache.copy_handle_to_vec(pinned).is_none(),
            "released invalidated handle must not remain readable"
        );
    }

    #[test]
    fn invalidate_many_clears_block_key_before_reinsert_and_eviction() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 8,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        let a = HotCacheKey::new("default", "a");
        let b = HotCacheKey::new("default", "b");

        assert!(cache.insert(a.clone(), b"aaaa"));
        cache.invalidate_many([a.clone()]);
        assert!(cache.insert(a.clone(), b"AAAA"));
        assert!(cache.insert(b.clone(), b"bbbb"));

        assert_eq!(
            cache.get(&a).as_deref(),
            Some(b"AAAA".as_slice()),
            "evicting the old invalidated block must not unmap the reinserted live key"
        );
        assert_eq!(cache.get(&b).as_deref(), Some(b"bbbb".as_slice()));
    }

    #[test]
    fn unpinned_or_released_handle_is_rejected_by_copy_helpers() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 4,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        let key = HotCacheKey::new("default", "a");
        assert!(cache.insert(key.clone(), b"abcd"));

        let handle = cache.acquire(&key).expect("key should hit");
        assert_eq!(
            cache.copy_handle_to_vec(handle).as_deref(),
            Some(&b"abcd"[..])
        );
        cache.release(handle);

        // Once released, copying through the stale handle must fail rather than
        // reading unlocked memory that another insert may concurrently overwrite.
        assert!(cache.copy_handle_to_vec(handle).is_none());
        let mut dst = [0u8; 4];
        assert!(matches!(
            cache.copy_handle_to_slice(handle, &mut dst),
            Err(StoreError::NotFound(_))
        ));
    }

    #[test]
    fn insert_from_slices_parts_rejects_short_input_without_evicting() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 4,
            block_size: 4,
            use_shm: false,
        })
        .expect("cache should allocate");
        assert!(cache.insert_parts("tenant-a", "live", b"1234"));
        let s1 = [1u8, 2];
        let s2 = [3u8];
        assert!(!cache.insert_from_slices_parts("tenant-a", "short", &[&s1, &s2], 4));
        assert!(cache.contains_parts("tenant-a", "live"));
        assert_eq!(
            cache.get_parts("tenant-a", "live").as_deref(),
            Some(&b"1234"[..])
        );
    }

    #[test]
    fn concurrent_same_key_inserts_and_reads_preserve_integrity() {
        let cache = Arc::new(
            LocalHotCache::new(HotCacheConfig {
                total_size: 4096,
                block_size: 256,
                use_shm: false,
            })
            .expect("cache should allocate"),
        );
        let payload = Arc::new(vec![0xABu8; 256]);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut threads = Vec::new();
        for tid in 0..8usize {
            let cache = Arc::clone(&cache);
            let payload = Arc::clone(&payload);
            let barrier = Arc::clone(&barrier);
            threads.push(std::thread::spawn(move || {
                barrier.wait();
                let half = payload.len() / 2;
                let slices = [&payload[..half], &payload[half..]];
                for iter in 0..200usize {
                    let key = format!("shared-{}", iter % 16);
                    if (tid + iter) % 2 == 0 {
                        assert!(cache.insert_from_slices_parts("t", &key, &slices, payload.len()));
                    } else if let Some(got) = cache.get_parts("t", &key) {
                        assert_eq!(got.as_slice(), payload.as_slice());
                    }
                    if iter % 37 == 0 {
                        cache.invalidate_parts("t", &key);
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().expect("worker should not panic");
        }
    }

    #[test]
    fn sharded_cache_handles_global_offsets_pins_invalidation_and_clear() {
        let cache = LocalHotCache::new(HotCacheConfig {
            total_size: 128 * 64,
            block_size: 64,
            use_shm: false,
        })
        .expect("sharded cache should allocate");
        assert!(cache.shard_count > 1);

        let payload_for = |i: usize| vec![(i as u8).wrapping_mul(3).wrapping_add(1); 64];
        // Insert half the total blocks so hash-sharded buckets remain well below capacity.
        for i in 0..64usize {
            let key = format!("key-{i:03}");
            assert!(cache.insert_parts("tenant-a", &key, &payload_for(i)));
        }
        for i in 0..64usize {
            let key = format!("key-{i:03}");
            let handle = cache
                .acquire_parts("tenant-a", &key)
                .expect("inserted key should hit");
            assert!(handle.offset + handle.len <= 128 * 64);
            let expected = payload_for(i);
            let mut dst = vec![0u8; 64];
            assert_eq!(
                cache
                    .copy_into_parts("tenant-a", &key, &mut dst)
                    .expect("copy should succeed"),
                Some(64)
            );
            assert_eq!(dst, expected);
            assert_eq!(
                cache.copy_handle_to_vec(handle).as_deref(),
                Some(expected.as_slice())
            );
            cache.release(handle);
        }
        // Pinning one key per block and invalidating must keep pinned bytes readable.
        let pinned = cache
            .acquire_parts("tenant-a", "key-007")
            .expect("key should hit");
        cache.invalidate_parts("tenant-a", "key-007");
        assert!(!cache.contains_parts("tenant-a", "key-007"));
        assert_eq!(
            cache.copy_handle_to_vec(pinned).as_deref(),
            Some(vec![22u8; 64].as_slice())
        );
        cache.clear();
        assert_eq!(
            cache.copy_handle_to_vec(pinned).as_deref(),
            Some(vec![22u8; 64].as_slice())
        );
        cache.release(pinned);
        assert!(cache.copy_handle_to_vec(pinned).is_none());
        assert!(cache.insert_parts("tenant-a", "after-clear", b"ok"));
        assert_eq!(
            cache.get_parts("tenant-a", "after-clear").as_deref(),
            Some(&b"ok"[..])
        );
    }

    fn clear_env() {
        std::env::remove_var(CACHE_SIZE_ENV);
        std::env::remove_var(BLOCK_SIZE_ENV);
        std::env::remove_var(USE_SHM_ENV);
    }
}
