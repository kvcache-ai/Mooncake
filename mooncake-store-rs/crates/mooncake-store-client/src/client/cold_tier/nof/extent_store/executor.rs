//! Mooncake-managed ExtentStore executor for NVMe-oF targets.

use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, c_void, CString};
use std::path::PathBuf;
use std::ptr::NonNull;
use std::sync::Arc;

use parking_lot::{Condvar, Mutex};

use mooncake_store_core::{Result, StoreError};

use crate::client::extent_store_engine::ExtentStoreBufferPool;
use crate::client::extent_store_format::{
    align_up_checked, scan_extent_store_headers, ExtentStoreLocator, ExtentStoreRecordHeader,
    EXTENT_STORE_ALIGNMENT, EXTENT_STORE_HEADER_LEN, EXTENT_STORE_RECORD_KIND_SINGLE,
};
use crate::client::{
    decode_cold_object_manifest, encode_cold_object_manifest, payload_checksum,
    ColdPayloadMetadata, FreeSpanSet, RecoveredColdObject,
};

use super::super::backing::NofBacking;
use super::super::managed::{
    NofManagedAllocationRequest, NofManagedAllocator, NofManagedLimits, NofManagedLocator,
    NofManagedRead, NofManagedReadRequest, NofManagedRecovery, NofManagedWrite,
    NofManagedWriteRequest,
};
use super::super::physical::{NofHealth, NofStorageHealth};

const DEFAULT_MAX_BATCH_ITEMS: usize = 1024;

#[derive(Clone, Debug)]
pub struct ExtentStoreExecutorConfig {
    pub start_offset: u64,
    pub device_bytes: u64,
    pub alignment: u64,
}

impl ExtentStoreExecutorConfig {
    pub fn new(start_offset: u64, device_bytes: u64) -> Self {
        Self {
            start_offset,
            device_bytes,
            alignment: EXTENT_STORE_ALIGNMENT,
        }
    }
}

struct AllocatorState {
    free: FreeSpanSet,
    releasing: BTreeMap<u64, ExtentRelease>,
}

struct ExtentRelease {
    record_len: u64,
    waiters: usize,
    outcome: Option<ExtentReleaseOutcome>,
}

#[derive(Clone)]
enum ExtentReleaseOutcome {
    Done,
    Failed(String),
}

/// Block I/O surface required by the managed ExtentStore executor.
///
/// Kept separate from the SPDK transport so the record layout and the release
/// path can be exercised without a live NVMe-oF target.
pub trait NofBlockIo: Send + Sync {
    fn capacity_bytes(&self) -> u64;
    fn sector_size(&self) -> u32;
    fn submit_chunk_bytes(&self) -> u64;
    fn write_all(&self, offset: u64, src: &[u8]) -> Result<()>;
    fn read_exact(&self, offset: u64, dst: &mut [u8]) -> Result<()>;
    fn flush(&self) -> Result<()>;
    fn health(&self) -> Result<()>;
}

pub struct ExtentStoreExecutor {
    device: Arc<dyn NofBlockIo>,
    config: ExtentStoreExecutorConfig,
    limits: NofManagedLimits,
    state: Mutex<AllocatorState>,
    release_cv: Condvar,
    buffer_pool: Arc<ExtentStoreBufferPool>,
}

impl ExtentStoreExecutor {
    pub fn new(device: Arc<dyn NofBlockIo>, config: ExtentStoreExecutorConfig) -> Result<Self> {
        let config = validate_config(config, device.capacity_bytes(), device.sector_size())?;
        let free_len = config.device_bytes - config.start_offset;
        let buffer_pool_bytes = usize::try_from(free_len).unwrap_or(usize::MAX);
        Ok(Self {
            device,
            limits: NofManagedLimits {
                max_batch_items: DEFAULT_MAX_BATCH_ITEMS,
                max_batch_bytes: free_len,
            }
            .validate()?,
            state: Mutex::new(AllocatorState {
                free: FreeSpanSet::from_range(config.start_offset, free_len),
                releasing: BTreeMap::new(),
            }),
            release_cv: Condvar::new(),
            buffer_pool: ExtentStoreBufferPool::new_untracked(buffer_pool_bytes),
            config,
        })
    }

    fn record_header(
        &self,
        payload_len: u64,
        manifest_len: usize,
        checksum: u64,
    ) -> Result<ExtentStoreRecordHeader> {
        // The payload only has to start on a device sector so the record can be
        // written without padding it out to the allocation alignment.
        ExtentStoreRecordHeader::single_with_alignments(
            manifest_len,
            payload_len,
            checksum,
            u64::from(self.device.sector_size()),
            self.config.alignment,
        )
    }

    /// Bytes that actually carry the record: header, manifest and payload,
    /// rounded up to the device sector. The slot stays `alignment`-sized for
    /// allocation and direct I/O; the unused tail is left untouched instead of
    /// being rewritten with zeros on every put.
    fn written_record_len(&self, locator: &ExtentStoreLocator) -> Result<usize> {
        let used = locator
            .value_offset
            .checked_add(locator.value_len)
            .ok_or_else(|| {
                StoreError::InvalidState("managed ExtentStore record length overflows".to_string())
            })?;
        let written = align_up_checked(used, u64::from(self.device.sector_size()))?;
        usize::try_from(written.min(locator.record_len)).map_err(|_| {
            StoreError::InvalidState("managed ExtentStore record is too large".to_string())
        })
    }

    fn validate_locator(
        &self,
        locator: ExtentStoreLocator,
        expected_len: u64,
    ) -> Result<ExtentStoreLocator> {
        if locator.segment_id != 0 || locator.value_len != expected_len {
            return Err(StoreError::InvalidState(format!(
                "managed ExtentStore locator length {} does not match expected {}",
                locator.value_len, expected_len
            )));
        }
        let end = locator
            .offset
            .checked_add(locator.record_len)
            .ok_or_else(|| {
                StoreError::InvalidState("managed ExtentStore locator overflows".to_string())
            })?;
        if locator.offset < self.config.start_offset || end > self.config.device_bytes {
            return Err(StoreError::InvalidState(
                "managed ExtentStore locator is outside configured device range".to_string(),
            ));
        }
        if !locator.offset.is_multiple_of(self.config.alignment)
            || !locator.record_len.is_multiple_of(self.config.alignment)
        {
            return Err(StoreError::InvalidState(
                "managed ExtentStore locator is not aligned".to_string(),
            ));
        }
        Ok(locator)
    }

    fn write_one(&self, request: &NofManagedWriteRequest<'_>) -> Result<()> {
        let locator = self.validate_locator(
            locator_from_managed(&request.locator)?,
            request.value.len() as u64,
        )?;
        let identity = request.route_identity.as_ref().ok_or_else(|| {
            StoreError::InvalidState(
                "managed ExtentStore write requires route identity".to_string(),
            )
        })?;
        let manifest = identity.manifest(
            request.locator.to_hex(),
            request.value.len() as u64,
            request.checksum,
        );
        let manifest_bytes = encode_cold_object_manifest(&manifest)?;
        let header = self.record_header(
            request.value.len() as u64,
            manifest_bytes.len(),
            request
                .checksum
                .unwrap_or_else(|| payload_checksum(request.value)),
        )?;
        if header.value_offset != locator.value_offset || header.record_len != locator.record_len {
            return Err(StoreError::InvalidState(
                "managed ExtentStore record layout does not match its reservation".to_string(),
            ));
        }
        let written_len = self.written_record_len(&locator)?;
        let mut record = self.buffer_pool.lease(written_len)?;
        record.fill(0);
        header.encode_into(&mut record[..EXTENT_STORE_HEADER_LEN]);
        let manifest_end = EXTENT_STORE_HEADER_LEN + manifest_bytes.len();
        record[EXTENT_STORE_HEADER_LEN..manifest_end].copy_from_slice(&manifest_bytes);
        let payload_offset = locator.value_offset as usize;
        record[payload_offset..payload_offset + request.value.len()].copy_from_slice(request.value);
        self.device.write_all(locator.offset, &record)
    }

    fn read_one(&self, request: &NofManagedReadRequest) -> Result<Option<Vec<u8>>> {
        let locator =
            self.validate_locator(locator_from_managed(&request.locator)?, request.length)?;
        let written_len = self.written_record_len(&locator)?;
        let mut record = self.buffer_pool.lease(written_len)?;
        match self.device.read_exact(locator.offset, &mut record) {
            Ok(()) => {}
            Err(StoreError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        }
        let header = ExtentStoreRecordHeader::decode(&record[..EXTENT_STORE_HEADER_LEN])?
            .ok_or_else(|| {
                StoreError::NotFound("managed ExtentStore record is missing".to_string())
            })?;
        if header.record_kind != EXTENT_STORE_RECORD_KIND_SINGLE
            || header.value_len != request.length
            || header.value_offset != locator.value_offset
            || header.record_len != locator.record_len
        {
            return Err(StoreError::InvalidState(format!(
                "managed ExtentStore record length {} does not match route length {}",
                header.value_len, request.length
            )));
        }
        let payload_offset = header.value_offset as usize;
        let value = record[payload_offset..payload_offset + header.value_len as usize].to_vec();
        let expected = request.checksum.unwrap_or(header.checksum);
        if expected != payload_checksum(&value) {
            return Err(StoreError::InvalidState(
                "managed ExtentStore checksum mismatch".to_string(),
            ));
        }
        Ok(Some(value))
    }

    fn release_one(&self, request: &NofManagedReadRequest) -> Result<()> {
        self.release_many(std::slice::from_ref(request))
            .pop()
            .unwrap_or_else(|| {
                Err(StoreError::InvalidState(
                    "managed ExtentStore release produced no result".to_string(),
                ))
            })
    }

    /// Releases a batch with one tombstone write per record and a single flush
    /// for the whole batch. A physical extent stays allocated until every
    /// release that claimed it has finished, so a second release cannot write
    /// a tombstone after the extent has been reused.
    fn release_many(&self, requests: &[NofManagedReadRequest]) -> Vec<Result<()>> {
        let mut results: Vec<Result<()>> = requests.iter().map(|_| Ok(())).collect();
        let mut leaders = Vec::with_capacity(requests.len());
        let mut followers = Vec::new();
        for (index, request) in requests.iter().enumerate() {
            let locator = match locator_from_managed(&request.locator)
                .and_then(|locator| self.validate_locator(locator, request.length))
            {
                Ok(locator) => locator,
                Err(error) => {
                    results[index] = Err(error);
                    continue;
                }
            };
            let mut state = self.state.lock();
            if state.free.contains(locator.offset, locator.record_len) {
                continue;
            }
            if state.free.overlaps(locator.offset, locator.record_len)
                || release_overlaps_other(&state, locator.offset, locator.record_len)
            {
                results[index] = Err(StoreError::InvalidState(
                    "managed ExtentStore release overlaps an existing free range".to_string(),
                ));
                continue;
            }
            if let Some(existing) = state.releasing.get_mut(&locator.offset) {
                if existing.record_len != locator.record_len {
                    results[index] = Err(StoreError::InvalidState(
                        "managed ExtentStore release overlaps an existing free range".to_string(),
                    ));
                    continue;
                }
                match existing.waiters.checked_add(1) {
                    Some(waiters) => existing.waiters = waiters,
                    None => {
                        results[index] = Err(StoreError::InvalidState(
                            "managed ExtentStore release waiters overflow".to_string(),
                        ));
                        continue;
                    }
                }
                followers.push((index, locator));
                continue;
            }
            state.releasing.insert(
                locator.offset,
                ExtentRelease {
                    record_len: locator.record_len,
                    waiters: 1,
                    outcome: None,
                },
            );
            leaders.push((index, locator));
        }

        if !leaders.is_empty() {
            // One zero-filled sector is enough to make a record header
            // unparsable; the rest of the slot stays owned by the allocator
            // and is overwritten when the extent is reused.
            match usize::try_from(self.device.sector_size())
                .ok()
                .and_then(|len| self.buffer_pool.lease(len).ok())
            {
                Some(mut tombstone) => {
                    tombstone.fill(0);
                    let mut invalidated = 0usize;
                    for (index, locator) in &leaders {
                        match self.device.write_all(locator.offset, &tombstone) {
                            Ok(()) => invalidated += 1,
                            Err(error) => results[*index] = Err(error),
                        }
                    }
                    if invalidated > 0 {
                        if let Err(error) = self.device.flush() {
                            let message =
                                format!("managed ExtentStore release flush failed: {error}");
                            for (index, _) in &leaders {
                                if results[*index].is_ok() {
                                    results[*index] = Err(StoreError::Transport(message.clone()));
                                }
                            }
                        }
                    }
                }
                None => {
                    for (index, _) in &leaders {
                        results[*index] = Err(StoreError::InvalidState(
                            "managed ExtentStore tombstone buffer is unavailable".to_string(),
                        ));
                    }
                }
            }
            self.finish_release_leaders(&leaders, &mut results);
        }
        self.finish_release_followers(&followers, &mut results);
        results
    }

    fn finish_release_leaders(
        &self,
        leaders: &[(usize, ExtentStoreLocator)],
        results: &mut [Result<()>],
    ) {
        let mut state = self.state.lock();
        for (index, locator) in leaders {
            let outcome = extent_release_outcome(&results[*index]);
            let Some(entry) = state.releasing.get_mut(&locator.offset) else {
                continue;
            };
            entry.outcome = Some(outcome);
            entry.waiters = entry.waiters.saturating_sub(1);
            if entry.waiters == 0 {
                if results[*index].is_ok() {
                    if let Err(error) = insert_released_extent(&mut state, locator) {
                        results[*index] = Err(error);
                    }
                }
                state.releasing.remove(&locator.offset);
            }
        }
        self.release_cv.notify_all();
    }

    fn finish_release_followers(
        &self,
        followers: &[(usize, ExtentStoreLocator)],
        results: &mut [Result<()>],
    ) {
        for (index, locator) in followers {
            let mut state = self.state.lock();
            loop {
                let Some(entry) = state.releasing.get_mut(&locator.offset) else {
                    if !state.free.contains(locator.offset, locator.record_len) {
                        results[*index] = Err(StoreError::InvalidState(
                            "managed ExtentStore release lost its in-flight claim".to_string(),
                        ));
                    }
                    break;
                };
                if entry.outcome.is_none() {
                    self.release_cv.wait(&mut state);
                    continue;
                }
                let outcome = entry.outcome.clone().unwrap_or_else(|| {
                    ExtentReleaseOutcome::Failed(
                        "managed ExtentStore release finished without an outcome".to_string(),
                    )
                });
                entry.waiters = entry.waiters.saturating_sub(1);
                if entry.waiters == 0 {
                    if matches!(outcome, ExtentReleaseOutcome::Done) {
                        if let Err(error) = insert_released_extent(&mut state, locator) {
                            results[*index] = Err(error);
                            state.releasing.remove(&locator.offset);
                            self.release_cv.notify_all();
                            break;
                        }
                    }
                    state.releasing.remove(&locator.offset);
                    self.release_cv.notify_all();
                }
                if results[*index].is_ok() {
                    results[*index] = result_from_release_outcome(&outcome);
                }
                break;
            }
        }
    }
}

fn release_overlaps_other(state: &AllocatorState, offset: u64, record_len: u64) -> bool {
    let end = offset.saturating_add(record_len);
    // In-flight claims do not overlap, and the map is ordered by offset, so
    // only the neighboring claims can intersect this extent.
    let overlaps = |other_offset: u64, other_len: u64| {
        let other_end = other_offset.saturating_add(other_len);
        offset < other_end && other_offset < end
    };
    if let Some((other_offset, release)) = state.releasing.range(..offset).next_back() {
        if overlaps(*other_offset, release.record_len) {
            return true;
        }
    }
    state
        .releasing
        .range((
            std::ops::Bound::Excluded(offset),
            std::ops::Bound::Unbounded,
        ))
        .next()
        .is_some_and(|(other_offset, release)| overlaps(*other_offset, release.record_len))
}

fn insert_released_extent(state: &mut AllocatorState, locator: &ExtentStoreLocator) -> Result<()> {
    if state.free.contains(locator.offset, locator.record_len) {
        return Ok(());
    }
    if state.free.overlaps(locator.offset, locator.record_len) {
        return Err(StoreError::InvalidState(
            "managed ExtentStore release overlaps an existing free range".to_string(),
        ));
    }
    state.free.insert(locator.offset, locator.record_len);
    Ok(())
}

fn extent_release_outcome(result: &Result<()>) -> ExtentReleaseOutcome {
    match result {
        Ok(()) => ExtentReleaseOutcome::Done,
        Err(error) => ExtentReleaseOutcome::Failed(error.to_string()),
    }
}

fn result_from_release_outcome(outcome: &ExtentReleaseOutcome) -> Result<()> {
    match outcome {
        ExtentReleaseOutcome::Done => Ok(()),
        ExtentReleaseOutcome::Failed(error) => Err(StoreError::Transport(error.clone())),
    }
}

impl NofManagedAllocator for ExtentStoreExecutor {
    fn recover(&self, records: &[NofManagedReadRequest]) -> Result<()> {
        let mut used = Vec::with_capacity(records.len());
        for record in records {
            used.push(
                self.validate_locator(locator_from_managed(&record.locator)?, record.length)?,
            );
        }
        used.sort_by_key(|locator| locator.offset);
        let mut cursor = self.config.start_offset;
        let mut free = FreeSpanSet::default();
        for locator in used {
            if locator.offset < cursor {
                return Err(StoreError::InvalidState(
                    "overlapping managed ExtentStore recovered locators".to_string(),
                ));
            }
            if locator.offset > cursor {
                free.insert(cursor, locator.offset - cursor);
            }
            cursor = locator.offset + locator.record_len;
        }
        if cursor < self.config.device_bytes {
            free.insert(cursor, self.config.device_bytes - cursor);
        }
        let mut state = self.state.lock();
        state.free = free;
        Ok(())
    }

    fn reserve_batch(
        &self,
        requests: &[NofManagedAllocationRequest],
    ) -> Vec<Result<NofManagedLocator>> {
        let mut state = self.state.lock();
        requests
            .iter()
            .map(|request| {
                let identity = request.route_identity.as_ref().ok_or_else(|| {
                    StoreError::InvalidState(
                        "managed ExtentStore reservation requires route identity".to_string(),
                    )
                })?;
                let manifest_len = encode_cold_object_manifest(&identity.manifest(
                    "0".repeat(ExtentStoreLocator::BINARY_LEN * 2),
                    request.length,
                    request.checksum,
                ))?
                .len();
                let header = self.record_header(
                    request.length,
                    manifest_len,
                    request.checksum.unwrap_or(0),
                )?;
                let offset = state
                    .free
                    .take_first_fit(header.record_len)
                    .ok_or_else(|| {
                        StoreError::Transport(
                            "managed ExtentStore target has no free extent".to_string(),
                        )
                    })?;
                let locator = ExtentStoreLocator {
                    segment_id: 0,
                    offset,
                    record_len: header.record_len,
                    value_offset: header.value_offset,
                    value_len: request.length,
                    generation: 0,
                };
                let managed = locator_to_managed(locator)?;
                Ok(managed)
            })
            .collect()
    }

    fn release_batch(&self, requests: &[NofManagedReadRequest]) -> Vec<Result<()>> {
        self.release_many(requests)
    }
}

impl NofManagedWrite for ExtentStoreExecutor {
    fn put_batch(&self, requests: &[NofManagedWriteRequest<'_>]) -> Vec<Result<()>> {
        requests
            .iter()
            .map(|request| self.write_one(request))
            .collect()
    }
    fn flush(&self) -> Result<()> {
        self.device.flush()
    }
}

impl NofManagedRead for ExtentStoreExecutor {
    fn get_batch(&self, requests: &[NofManagedReadRequest]) -> Vec<Result<Option<Vec<u8>>>> {
        requests
            .iter()
            .map(|request| self.read_one(request))
            .collect()
    }
}

impl NofManagedRecovery for ExtentStoreExecutor {
    fn scan_recovered_objects(&self, target_id: &str) -> Result<Vec<RecoveredColdObject>> {
        let mut recovered = Vec::new();
        let cache_len = self.device.submit_chunk_bytes().max(self.config.alignment)
            / self.config.alignment
            * self.config.alignment;
        let cache_len = cache_len.min(self.config.device_bytes - self.config.start_offset);
        let cache_len = usize::try_from(cache_len).map_err(|_| {
            StoreError::InvalidState("managed ExtentStore scan buffer is too large".to_string())
        })?;
        let mut header_cache = vec![0u8; cache_len];
        let mut cache_offset = u64::MAX;
        let mut cache_valid = 0usize;

        scan_extent_store_headers(
            self.config.start_offset,
            self.config.device_bytes,
            Some(self.config.alignment),
            |offset| {
                let cache_end = cache_offset.saturating_add(cache_valid as u64);
                if offset < cache_offset
                    || offset.saturating_add(EXTENT_STORE_HEADER_LEN as u64) > cache_end
                {
                    cache_offset = offset;
                    cache_valid = cache_len.min(
                        usize::try_from(self.config.device_bytes - offset).unwrap_or(usize::MAX),
                    );
                    match self
                        .device
                        .read_exact(offset, &mut header_cache[..cache_valid])
                    {
                        Ok(()) => {}
                        Err(StoreError::NotFound(_)) => return Ok(None),
                        Err(error) => return Err(error),
                    }
                }
                let start = usize::try_from(offset - cache_offset).expect("cached header offset");
                Ok(Some(
                    header_cache[start..start + EXTENT_STORE_HEADER_LEN]
                        .try_into()
                        .expect("extent store header slice length"),
                ))
            },
            |offset, header| {
                if header.record_kind != EXTENT_STORE_RECORD_KIND_SINGLE || header.key_len == 0 {
                    return Ok(());
                }
                let record_len = usize::try_from(header.record_len).map_err(|_| {
                    StoreError::InvalidState("managed ExtentStore record is too large".to_string())
                })?;
                let manifest_len = usize::try_from(header.key_len).map_err(|_| {
                    StoreError::InvalidState(
                        "managed ExtentStore manifest is too large".to_string(),
                    )
                })?;
                let manifest_end = EXTENT_STORE_HEADER_LEN + manifest_len;
                if manifest_end > header.value_offset as usize || manifest_end > record_len {
                    return Ok(());
                }
                let mut record = self.buffer_pool.lease(record_len)?;
                self.device.read_exact(offset, &mut record)?;
                let manifest =
                    decode_cold_object_manifest(&record[EXTENT_STORE_HEADER_LEN..manifest_end])?;
                if manifest.cold_tier_id == target_id {
                    recovered.push(RecoveredColdObject {
                        metadata: ColdPayloadMetadata {
                            length: manifest.length,
                            checksum: manifest.checksum,
                        },
                        path: PathBuf::from(format!(
                            "nof://{target_id}/{}",
                            manifest.object_locator
                        )),
                        manifest,
                    });
                }
                Ok(())
            },
        )?;
        Ok(recovered)
    }
}

impl NofHealth for ExtentStoreExecutor {
    fn health(&self) -> Result<NofStorageHealth> {
        self.device.health()?;
        let state = self.state.lock();
        Ok(NofStorageHealth {
            capacity_bytes: Some(self.config.device_bytes - self.config.start_offset),
            available_bytes: Some(state.free.total_bytes()),
        })
    }
}

impl NofBacking for ExtentStoreExecutor {
    fn health_capability(&self) -> Option<&dyn NofHealth> {
        Some(self)
    }
    fn managed_allocator(&self) -> Option<&dyn NofManagedAllocator> {
        Some(self)
    }
    fn managed_read(&self) -> Option<&dyn NofManagedRead> {
        Some(self)
    }
    fn managed_recovery(&self) -> Option<&dyn NofManagedRecovery> {
        Some(self)
    }
    fn managed_write(&self) -> Option<&dyn NofManagedWrite> {
        Some(self)
    }
    fn managed_limits(&self) -> Option<NofManagedLimits> {
        Some(self.limits)
    }
}

fn validate_config(
    mut config: ExtentStoreExecutorConfig,
    capacity: u64,
    sector_size: u32,
) -> Result<ExtentStoreExecutorConfig> {
    if sector_size == 0 || !sector_size.is_power_of_two() {
        return Err(StoreError::InvalidState(
            "managed ExtentStore sector size must be a non-zero power of two".to_string(),
        ));
    }
    if config.alignment == 0 || !config.alignment.is_power_of_two() {
        return Err(StoreError::InvalidState(
            "managed ExtentStore alignment must be a non-zero power of two".to_string(),
        ));
    }
    if !config.alignment.is_multiple_of(sector_size as u64) {
        return Err(StoreError::InvalidState(format!(
            "managed ExtentStore alignment {} is not a multiple of sector size {sector_size}",
            config.alignment
        )));
    }
    config.start_offset = align_up_checked(config.start_offset, config.alignment)?;
    if config.device_bytes == 0 || config.device_bytes > capacity {
        config.device_bytes = capacity;
    }
    config.device_bytes -= config.device_bytes % config.alignment;
    if config.start_offset >= config.device_bytes {
        return Err(StoreError::InvalidState(
            "managed ExtentStore configured range is empty".to_string(),
        ));
    }
    Ok(config)
}

fn locator_to_managed(locator: ExtentStoreLocator) -> Result<NofManagedLocator> {
    NofManagedLocator::new(locator.encode_binary())
}

fn locator_from_managed(locator: &NofManagedLocator) -> Result<ExtentStoreLocator> {
    ExtentStoreLocator::decode_binary(locator.as_bytes())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpdkNofTransport {
    Tcp,
    Rdma,
}

impl SpdkNofTransport {
    fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Rdma => "RDMA",
        }
    }
}

#[derive(Clone, Debug)]
pub struct SpdkNofBlockDeviceConfig {
    pub transport: SpdkNofTransport,
    pub traddr: String,
    pub port: String,
    pub subnqn: String,
    pub nsid: u32,
    pub hostnqn: Option<String>,
    pub no_huge: bool,
    pub submit_chunk_bytes: u64,
}

impl SpdkNofBlockDeviceConfig {
    pub fn tcp(traddr: &str, port: &str, subnqn: &str, nsid: u32) -> Self {
        Self::new(SpdkNofTransport::Tcp, traddr, port, subnqn, nsid)
    }

    pub fn rdma(traddr: &str, port: &str, subnqn: &str, nsid: u32) -> Self {
        Self::new(SpdkNofTransport::Rdma, traddr, port, subnqn, nsid)
    }

    fn new(transport: SpdkNofTransport, traddr: &str, port: &str, subnqn: &str, nsid: u32) -> Self {
        Self {
            transport,
            traddr: traddr.to_string(),
            port: port.to_string(),
            subnqn: subnqn.to_string(),
            nsid,
            hostnqn: None,
            no_huge: true,
            submit_chunk_bytes: 4 * 1024 * 1024,
        }
    }
}

pub struct SpdkNofBlockDevice {
    raw: parking_lot::Mutex<Option<NonNull<c_void>>>,
    config: SpdkNofBlockDeviceConfig,
    capacity_bytes: u64,
    sector_size: u32,
    submit_chunk_bytes: u64,
}

unsafe impl Send for SpdkNofBlockDevice {}
unsafe impl Sync for SpdkNofBlockDevice {}

impl SpdkNofBlockDevice {
    pub fn connect(config: SpdkNofBlockDeviceConfig) -> Result<Self> {
        let (raw, capacity_bytes, sector_size) = Self::open(&config)?;
        Ok(Self {
            raw: parking_lot::Mutex::new(Some(raw)),
            submit_chunk_bytes: config.submit_chunk_bytes.max(sector_size as u64),
            config,
            capacity_bytes,
            sector_size,
        })
    }

    fn open(config: &SpdkNofBlockDeviceConfig) -> Result<(NonNull<c_void>, u64, u32)> {
        let transport = cstring("transport", config.transport.as_str())?;
        let traddr = cstring("traddr", &config.traddr)?;
        let port = cstring("port", &config.port)?;
        let subnqn = cstring("subnqn", &config.subnqn)?;
        let hostnqn = config
            .hostnqn
            .as_deref()
            .map(|value| cstring("hostnqn", value))
            .transpose()?;
        let mut capacity = 0u64;
        let mut sector_size = 0u32;
        let mut error = vec![0 as c_char; 256];
        let raw = unsafe {
            mc_nof_connect(
                transport.as_ptr(),
                traddr.as_ptr(),
                port.as_ptr(),
                subnqn.as_ptr(),
                hostnqn
                    .as_ref()
                    .map_or(std::ptr::null(), |value| value.as_ptr()),
                config.nsid,
                i32::from(config.no_huge),
                &mut capacity,
                &mut sector_size,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let raw = NonNull::new(raw).ok_or_else(|| StoreError::Transport(read_error(&error)))?;
        if capacity == 0 || sector_size == 0 {
            unsafe { mc_nof_close(raw.as_ptr()) };
            return Err(StoreError::Transport(
                "SPDK NoF target reported an empty geometry".to_string(),
            ));
        }
        Ok((raw, capacity, sector_size))
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }
    pub fn sector_size(&self) -> u32 {
        self.sector_size
    }

    fn health(&self) -> Result<()> {
        let mut raw = self.raw.lock();
        if let Some(current) = *raw {
            if self.raw_health(current).is_ok() {
                return Ok(());
            }
        }
        self.reconnect(&mut raw)
    }

    fn raw_health(&self, raw: NonNull<c_void>) -> Result<()> {
        let mut error = vec![0 as c_char; 256];
        let rc = unsafe { mc_nof_health(raw.as_ptr(), error.as_mut_ptr(), error.len()) };
        if rc == 0 {
            Ok(())
        } else {
            Err(StoreError::Transport(read_error(&error)))
        }
    }

    fn reconnect(&self, raw: &mut Option<NonNull<c_void>>) -> Result<()> {
        if let Some(previous) = raw.take() {
            unsafe { mc_nof_close(previous.as_ptr()) };
        }
        let (next, capacity, sector_size) = Self::open(&self.config)?;
        if capacity != self.capacity_bytes || sector_size != self.sector_size {
            unsafe { mc_nof_close(next.as_ptr()) };
            return Err(StoreError::InvalidState(
                "SPDK NoF target geometry changed after reconnect".to_string(),
            ));
        }
        *raw = Some(next);
        Ok(())
    }

    fn with_reconnect(
        &self,
        mut operation: impl FnMut(NonNull<c_void>) -> Result<()>,
    ) -> Result<()> {
        let mut raw = self.raw.lock();
        if raw.is_none() {
            self.reconnect(&mut raw)?;
        }
        let current = raw.expect("SPDK reconnect returned without a device");
        match operation(current) {
            Ok(()) => Ok(()),
            Err(error) if self.raw_health(current).is_ok() => Err(error),
            Err(_) => {
                self.reconnect(&mut raw)?;
                operation(raw.expect("SPDK reconnect returned without a device"))
            }
        }
    }

    fn write_all(&self, offset: u64, src: &[u8]) -> Result<()> {
        self.for_each_chunk(offset, src.len() as u64, |chunk_offset, chunk_len| {
            let start = (chunk_offset - offset) as usize;
            self.write_chunk(chunk_offset, &src[start..start + chunk_len as usize])
        })
    }

    fn read_exact(&self, offset: u64, dst: &mut [u8]) -> Result<()> {
        let base = offset;
        self.for_each_chunk(offset, dst.len() as u64, |chunk_offset, chunk_len| {
            let start = (chunk_offset - base) as usize;
            self.read_chunk(chunk_offset, &mut dst[start..start + chunk_len as usize])
        })
    }

    fn flush(&self) -> Result<()> {
        self.with_reconnect(|raw| {
            let mut error = vec![0 as c_char; 256];
            let rc = unsafe { mc_nof_flush(raw.as_ptr(), error.as_mut_ptr(), error.len()) };
            (rc == 0)
                .then_some(())
                .ok_or_else(|| StoreError::Transport(read_error(&error)))
        })
    }

    fn for_each_chunk(
        &self,
        offset: u64,
        len: u64,
        mut f: impl FnMut(u64, u64) -> Result<()>,
    ) -> Result<()> {
        if !offset.is_multiple_of(self.sector_size as u64)
            || !len.is_multiple_of(self.sector_size as u64)
        {
            return Err(StoreError::InvalidState(
                "SPDK NoF I/O must be sector aligned".to_string(),
            ));
        }
        let mut remaining = len;
        let mut cursor = offset;
        while remaining > 0 {
            let chunk = remaining.min(self.submit_chunk_bytes);
            f(cursor, chunk)?;
            cursor += chunk;
            remaining -= chunk;
        }
        Ok(())
    }

    fn write_chunk(&self, offset: u64, src: &[u8]) -> Result<()> {
        self.with_reconnect(|raw| {
            let mut error = vec![0 as c_char; 256];
            let rc = unsafe {
                mc_nof_write(
                    raw.as_ptr(),
                    offset,
                    src.as_ptr() as *const c_void,
                    src.len() as u64,
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            (rc == 0)
                .then_some(())
                .ok_or_else(|| StoreError::Transport(read_error(&error)))
        })
    }

    fn read_chunk(&self, offset: u64, dst: &mut [u8]) -> Result<()> {
        self.with_reconnect(|raw| {
            let mut error = vec![0 as c_char; 256];
            let rc = unsafe {
                mc_nof_read(
                    raw.as_ptr(),
                    offset,
                    dst.as_mut_ptr() as *mut c_void,
                    dst.len() as u64,
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            (rc == 0)
                .then_some(())
                .ok_or_else(|| StoreError::Transport(read_error(&error)))
        })
    }
}

impl Drop for SpdkNofBlockDevice {
    fn drop(&mut self) {
        if let Some(raw) = self.raw.get_mut().take() {
            unsafe { mc_nof_close(raw.as_ptr()) };
        }
    }
}

impl NofBlockIo for SpdkNofBlockDevice {
    fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }

    fn sector_size(&self) -> u32 {
        self.sector_size
    }

    fn submit_chunk_bytes(&self) -> u64 {
        self.submit_chunk_bytes
    }

    fn write_all(&self, offset: u64, src: &[u8]) -> Result<()> {
        SpdkNofBlockDevice::write_all(self, offset, src)
    }

    fn read_exact(&self, offset: u64, dst: &mut [u8]) -> Result<()> {
        SpdkNofBlockDevice::read_exact(self, offset, dst)
    }

    fn flush(&self) -> Result<()> {
        SpdkNofBlockDevice::flush(self)
    }

    fn health(&self) -> Result<()> {
        SpdkNofBlockDevice::health(self)
    }
}

fn cstring(field: &str, value: &str) -> Result<CString> {
    CString::new(value).map_err(|_| StoreError::InvalidState(format!("SPDK {field} contains NUL")))
}

fn read_error(buffer: &[c_char]) -> String {
    let bytes = buffer
        .iter()
        .map(|byte| *byte as u8)
        .take_while(|byte| *byte != 0)
        .collect::<Vec<_>>();
    if bytes.is_empty() {
        "SPDK NoF operation failed".to_string()
    } else {
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

extern "C" {
    fn mc_nof_connect(
        transport: *const c_char,
        traddr: *const c_char,
        trsvcid: *const c_char,
        subnqn: *const c_char,
        hostnqn: *const c_char,
        nsid: u32,
        no_huge: c_int,
        capacity_bytes: *mut u64,
        sector_size: *mut u32,
        err: *mut c_char,
        err_len: usize,
    ) -> *mut c_void;
    fn mc_nof_close(device: *mut c_void);
    fn mc_nof_health(device: *mut c_void, err: *mut c_char, err_len: usize) -> c_int;
    fn mc_nof_write(
        device: *mut c_void,
        offset: u64,
        src: *const c_void,
        len: u64,
        err: *mut c_char,
        err_len: usize,
    ) -> c_int;
    fn mc_nof_read(
        device: *mut c_void,
        offset: u64,
        dst: *mut c_void,
        len: u64,
        err: *mut c_char,
        err_len: usize,
    ) -> c_int;
    fn mc_nof_flush(device: *mut c_void, err: *mut c_char, err_len: usize) -> c_int;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::cold_tier::nof::managed::NofManagedRouteIdentity;
    use mooncake_store_core::{ObjectKey, RouteVersion};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    const SECTOR: u32 = 512;
    const DEVICE_BYTES: u64 = 64 * 1024;

    struct FakeBlockIo {
        data: Mutex<Vec<u8>>,
        writes: Mutex<Vec<(u64, usize)>>,
        flushes: AtomicUsize,
        fail_flush: AtomicBool,
        block_writes: AtomicBool,
        blocked_writes: AtomicUsize,
    }

    impl FakeBlockIo {
        fn new() -> Self {
            Self {
                data: Mutex::new(vec![0u8; DEVICE_BYTES as usize]),
                writes: Mutex::new(Vec::new()),
                flushes: AtomicUsize::new(0),
                fail_flush: AtomicBool::new(false),
                block_writes: AtomicBool::new(false),
                blocked_writes: AtomicUsize::new(0),
            }
        }

        fn writes(&self) -> Vec<(u64, usize)> {
            self.writes.lock().clone()
        }

        fn flushes(&self) -> usize {
            self.flushes.load(Ordering::Relaxed)
        }

        fn last_write(&self) -> (u64, usize) {
            *self.writes.lock().last().expect("expected a device write")
        }
    }

    impl NofBlockIo for FakeBlockIo {
        fn capacity_bytes(&self) -> u64 {
            DEVICE_BYTES
        }

        fn sector_size(&self) -> u32 {
            SECTOR
        }

        fn submit_chunk_bytes(&self) -> u64 {
            4 * 1024
        }

        fn write_all(&self, offset: u64, src: &[u8]) -> Result<()> {
            assert!(offset.is_multiple_of(u64::from(SECTOR)));
            assert!(src.len().is_multiple_of(SECTOR as usize));
            if self.block_writes.load(Ordering::SeqCst) {
                self.blocked_writes.fetch_add(1, Ordering::SeqCst);
                while self.block_writes.load(Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
            self.writes.lock().push((offset, src.len()));
            let start = usize::try_from(offset).unwrap();
            self.data.lock()[start..start + src.len()].copy_from_slice(src);
            Ok(())
        }

        fn read_exact(&self, offset: u64, dst: &mut [u8]) -> Result<()> {
            let start = usize::try_from(offset).unwrap();
            dst.copy_from_slice(&self.data.lock()[start..start + dst.len()]);
            Ok(())
        }

        fn flush(&self) -> Result<()> {
            if self.fail_flush.load(Ordering::Relaxed) {
                return Err(StoreError::Transport("fake flush failure".to_string()));
            }
            self.flushes.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn health(&self) -> Result<()> {
            Ok(())
        }
    }

    fn identity() -> NofManagedRouteIdentity {
        NofManagedRouteIdentity {
            storage_policy: None,
            key: ObjectKey::new("object"),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            route_version: RouteVersion(1),
            target_id: "target".to_string(),
        }
    }

    fn executor(device: &Arc<FakeBlockIo>) -> ExtentStoreExecutor {
        ExtentStoreExecutor::new(
            device.clone(),
            ExtentStoreExecutorConfig::new(0, DEVICE_BYTES),
        )
        .unwrap()
    }

    fn allocate(executor: &ExtentStoreExecutor, length: u64) -> ExtentStoreLocator {
        let request = NofManagedAllocationRequest {
            key: "object".to_string(),
            length,
            checksum: None,
            route_identity: Some(identity()),
        };
        let locator = executor
            .reserve_batch(std::slice::from_ref(&request))
            .pop()
            .expect("one reservation")
            .expect("reservation succeeds");
        locator_from_managed(&locator).unwrap()
    }

    fn put(executor: &ExtentStoreExecutor, locator: &ExtentStoreLocator, value: &[u8]) {
        let locator = locator_to_managed(*locator).unwrap();
        let request = NofManagedWriteRequest {
            locator,
            value,
            checksum: None,
            route_identity: Some(identity()),
        };
        executor
            .put_batch(&[request])
            .pop()
            .expect("one write result")
            .expect("write succeeds");
    }

    fn read(
        executor: &ExtentStoreExecutor,
        locator: &ExtentStoreLocator,
    ) -> Result<Option<Vec<u8>>> {
        let request = NofManagedReadRequest {
            locator: locator_to_managed(*locator).unwrap(),
            length: locator.value_len,
            checksum: None,
        };
        executor
            .get_batch(&[request])
            .pop()
            .expect("one read result")
    }

    fn release(executor: &ExtentStoreExecutor, locators: &[ExtentStoreLocator]) -> Vec<Result<()>> {
        let requests = locators
            .iter()
            .map(|locator| NofManagedReadRequest {
                locator: locator_to_managed(*locator).unwrap(),
                length: locator.value_len,
                checksum: None,
            })
            .collect::<Vec<_>>();
        executor.release_batch(&requests)
    }

    #[test]
    fn release_batch_writes_one_tombstone_sector_per_record_and_flushes_once() {
        let device = Arc::new(FakeBlockIo::new());
        let executor = executor(&device);
        let values = [vec![7u8; 1024], vec![8u8; 2048], vec![9u8; 512]];
        let locators = values
            .iter()
            .map(|value| {
                let locator = allocate(&executor, value.len() as u64);
                put(&executor, &locator, value);
                locator
            })
            .collect::<Vec<_>>();
        device.writes.lock().clear();

        let results = release(&executor, &locators);
        assert!(results.into_iter().all(|result| result.is_ok()));

        let writes = device.writes();
        assert_eq!(writes.len(), locators.len());
        for (write, locator) in writes.iter().zip(locators.iter()) {
            assert_eq!(write.0, locator.offset);
            assert_eq!(write.1, SECTOR as usize);
        }
        assert_eq!(device.flushes(), 1);
        for locator in &locators {
            assert!(matches!(
                read(&executor, locator),
                Err(StoreError::NotFound(_))
            ));
        }
        let state = executor.state.lock();
        for locator in &locators {
            assert!(state.free.contains(locator.offset, locator.record_len));
        }
    }

    #[test]
    fn failed_flush_keeps_the_extents_allocated() {
        let device = Arc::new(FakeBlockIo::new());
        let executor = executor(&device);
        let value = vec![5u8; 1024];
        let locator = allocate(&executor, value.len() as u64);
        put(&executor, &locator, &value);
        device.fail_flush.store(true, Ordering::Relaxed);

        let results = release(&executor, &[locator]);
        assert!(results.into_iter().all(|result| result.is_err()));
        let state = executor.state.lock();
        assert!(!state.free.contains(locator.offset, locator.record_len));
    }

    #[test]
    fn concurrent_release_of_one_extent_tombstones_once_and_defers_reuse() {
        let device = Arc::new(FakeBlockIo::new());
        let executor = Arc::new(executor(&device));
        let value = vec![7u8; 1024];
        let locator = allocate(&executor, value.len() as u64);
        put(&executor, &locator, &value);
        device.writes.lock().clear();
        device.block_writes.store(true, Ordering::SeqCst);

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let executor = Arc::clone(&executor);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                release(&executor, &[locator])
            }));
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while executor
            .state
            .lock()
            .releasing
            .get(&locator.offset)
            .map(|release| release.waiters)
            .unwrap_or(0)
            < 2
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the second release did not join the in-flight release"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(
            device.blocked_writes.load(Ordering::SeqCst),
            1,
            "the joined release must not write a second tombstone"
        );
        assert!(
            !executor
                .state
                .lock()
                .free
                .contains(locator.offset, locator.record_len),
            "the extent must stay allocated while a release is still in flight"
        );
        device.block_writes.store(false, Ordering::SeqCst);

        let results = handles
            .into_iter()
            .map(|handle| handle.join().expect("release thread should finish"))
            .collect::<Vec<_>>();
        assert!(results.iter().all(|result| result[0].is_ok()));
        assert_eq!(device.writes().len(), 1);
        assert_eq!(device.flushes(), 1);
        assert!(executor
            .state
            .lock()
            .free
            .contains(locator.offset, locator.record_len));

        device.writes.lock().clear();
        let again = release(&executor, &[locator]);
        assert!(again.into_iter().all(|result| result.is_ok()));
        assert!(
            device.writes().is_empty(),
            "an already-freed extent must not be tombstoned again"
        );

        let replacement = vec![9u8; 1024];
        let reused = allocate(&executor, replacement.len() as u64);
        assert_eq!(reused.offset, locator.offset);
        put(&executor, &reused, &replacement);
        assert_eq!(read(&executor, &reused).unwrap().unwrap(), replacement);
    }

    #[test]
    fn small_record_writes_only_the_used_sector_range() {
        let device = Arc::new(FakeBlockIo::new());
        let executor = executor(&device);
        let value = vec![7u8; 1024];
        let locator = allocate(&executor, value.len() as u64);

        assert!(locator.offset.is_multiple_of(4096));
        assert!(locator.record_len.is_multiple_of(4096));
        assert!(locator.value_offset.is_multiple_of(u64::from(SECTOR)));

        put(&executor, &locator, &value);

        let (offset, len) = device.last_write();
        let expected =
            align_up_checked(locator.value_offset + locator.value_len, u64::from(SECTOR)).unwrap();
        assert_eq!(offset, locator.offset);
        assert_eq!(len as u64, expected);
        assert!(
            (len as u64) < locator.record_len,
            "padding must not be written"
        );
        assert_eq!(read(&executor, &locator).unwrap().unwrap(), value);
    }
}
