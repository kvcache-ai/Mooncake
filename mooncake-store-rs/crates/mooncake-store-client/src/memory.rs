use std::collections::{BTreeMap, BTreeSet};
use std::ffi::c_void;
use std::ops::Deref;
use std::ptr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mooncake_store_core::{
    ClientRuntimeId, HugePageConfig, PageMode, Result, SegmentAnnouncement, SegmentLifecycleState,
    SegmentName, SegmentTargetChunk, StoreError,
};
use mooncake_store_rs_transport::SegmentInfo;
use parking_lot::{Condvar, Mutex};

use crate::transport::{registration_chunks, StoreTransport};
use mooncake_store_transport_core::MemoryRegistration;

const DEFAULT_STORAGE_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_ALIGNMENT: usize = 64;
const DEFAULT_EVICTION_HIGH_WATERMARK_PERCENT: u8 = 90;
const DEFAULT_EVICTION_LOW_WATERMARK_PERCENT: u8 = 80;
const DEFAULT_EVICTION_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_NUMA_AWARE: bool = true;

#[derive(Clone, Debug)]
pub struct LocalMemoryConfig {
    pub storage_bytes: usize,
    pub scratch_bytes: usize,
    pub location: String,
    pub tags: Vec<String>,
    pub alignment: usize,
    pub reclaim_grace_ms: u64,
    pub eviction_high_watermark_percent: u8,
    pub eviction_low_watermark_percent: u8,
    pub eviction_poll_interval: Duration,
    pub hugepage_enabled: Option<bool>,
    pub hugepage_size_bytes: Option<usize>,
    pub madv_hugepage: Option<bool>,
    pub numa_aware: bool,
}

impl LocalMemoryConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn storage_bytes(mut self, storage_bytes: usize) -> Self {
        self.storage_bytes = storage_bytes;
        self
    }

    pub fn scratch_bytes(mut self, scratch_bytes: usize) -> Self {
        self.scratch_bytes = scratch_bytes;
        self
    }

    pub fn location(mut self, location: impl Into<String>) -> Self {
        self.location = location.into();
        self
    }

    pub fn tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    pub fn alignment(mut self, alignment: usize) -> Self {
        self.alignment = alignment.max(1);
        self
    }

    pub fn reclaim_grace_ms(mut self, reclaim_grace_ms: u64) -> Self {
        self.reclaim_grace_ms = reclaim_grace_ms;
        self
    }

    pub fn eviction_watermarks(mut self, high_percent: u8, low_percent: u8) -> Self {
        self.eviction_high_watermark_percent = high_percent;
        self.eviction_low_watermark_percent = low_percent;
        self
    }

    pub fn eviction_poll_interval(mut self, interval: Duration) -> Self {
        self.eviction_poll_interval = interval;
        self
    }

    pub fn use_hugepage(mut self, enabled: bool) -> Self {
        self.hugepage_enabled = Some(enabled);
        self
    }

    pub fn hugepage_size_bytes(mut self, hugepage_size_bytes: usize) -> Self {
        self.hugepage_size_bytes = Some(hugepage_size_bytes);
        self
    }

    pub fn numa_aware(mut self, enabled: bool) -> Self {
        self.numa_aware = enabled;
        self
    }

    /// Request transparent huge pages for host memory when HugeTLB is disabled.
    pub fn madv_hugepage(mut self, enabled: bool) -> Self {
        self.madv_hugepage = Some(enabled);
        self
    }

    pub(crate) fn page_mode(&self) -> Result<PageMode> {
        PageMode::resolve(
            self.hugepage_enabled,
            self.hugepage_size_bytes,
            self.madv_hugepage,
        )
    }

    pub fn hugepage(&self) -> Result<Option<HugePageConfig>> {
        HugePageConfig::resolve(self.hugepage_enabled, self.hugepage_size_bytes)
    }

    pub fn has_storage(&self) -> bool {
        self.storage_bytes != 0
    }

    pub fn has_scratch(&self) -> bool {
        self.scratch_bytes != 0
    }

    pub fn validate(&self) -> Result<()> {
        if !self.has_scratch() {
            return Err(StoreError::Allocator(
                "scratch_bytes must be greater than zero".to_string(),
            ));
        }
        if self.location.is_empty() {
            return Err(StoreError::Allocator(
                "location must not be empty".to_string(),
            ));
        }
        if self.eviction_high_watermark_percent == 0 || self.eviction_high_watermark_percent > 100 {
            return Err(StoreError::Allocator(
                "eviction_high_watermark_percent must be in 1..=100".to_string(),
            ));
        }
        if self.eviction_low_watermark_percent >= self.eviction_high_watermark_percent {
            return Err(StoreError::Allocator(
                "eviction_low_watermark_percent must be lower than eviction_high_watermark_percent"
                    .to_string(),
            ));
        }
        let _ = self.hugepage()?;
        Ok(())
    }

    pub fn storage_region_plans(
        &self,
        max_segment_bytes: Option<usize>,
    ) -> Result<Vec<LocalRegionPlan>> {
        self.region_plans(self.storage_bytes, max_segment_bytes)
    }

    fn scratch_region_plans(
        &self,
        max_segment_bytes: Option<usize>,
    ) -> Result<Vec<LocalRegionPlan>> {
        self.region_plans(self.scratch_bytes, max_segment_bytes)
    }

    fn region_plans(
        &self,
        total_bytes: usize,
        max_segment_bytes: Option<usize>,
    ) -> Result<Vec<LocalRegionPlan>> {
        if total_bytes == 0 {
            return Ok(Vec::new());
        }
        let locations = self.region_locations();
        let base = total_bytes / locations.len();
        let remainder = total_bytes % locations.len();
        let chunk_limit = max_segment_bytes.filter(|value| *value > 0);
        let mut remaining = locations
            .iter()
            .enumerate()
            .map(|(index, _)| base + usize::from(index < remainder))
            .collect::<Vec<_>>();
        let mut plans = Vec::new();
        while remaining.iter().any(|bytes| *bytes != 0) {
            for (index, location) in locations.iter().enumerate() {
                if remaining[index] == 0 {
                    continue;
                }
                let chunk = chunk_limit
                    .unwrap_or(remaining[index])
                    .min(remaining[index]);
                plans.push(LocalRegionPlan {
                    capacity_bytes: chunk,
                    location: location.clone(),
                });
                remaining[index] = remaining[index].saturating_sub(chunk);
            }
        }
        Ok(plans)
    }

    fn region_locations(&self) -> Vec<String> {
        if !self.numa_aware || !is_host_memory_location(&self.location) {
            return vec![self.location.clone()];
        }
        let mut discovered = discovered_cpu_locations();
        if discovered.is_empty() {
            vec![self.location.clone()]
        } else {
            if let Some(preferred_index) = parse_cpu_location(&self.location)
                .map(|node| format!("cpu:{node}"))
                .and_then(|preferred| {
                    discovered
                        .iter()
                        .position(|candidate| candidate == &preferred)
                })
            {
                discovered.rotate_left(preferred_index);
            }
            discovered
        }
    }
}

impl Default for LocalMemoryConfig {
    fn default() -> Self {
        Self {
            storage_bytes: DEFAULT_STORAGE_BYTES,
            scratch_bytes: DEFAULT_SCRATCH_BYTES,
            location: "cpu:0".to_string(),
            tags: vec!["dram".to_string()],
            alignment: DEFAULT_ALIGNMENT,
            reclaim_grace_ms: 1_000,
            eviction_high_watermark_percent: DEFAULT_EVICTION_HIGH_WATERMARK_PERCENT,
            eviction_low_watermark_percent: DEFAULT_EVICTION_LOW_WATERMARK_PERCENT,
            eviction_poll_interval: DEFAULT_EVICTION_POLL_INTERVAL,
            hugepage_enabled: None,
            hugepage_size_bytes: None,
            madv_hugepage: None,
            numa_aware: DEFAULT_NUMA_AWARE,
        }
    }
}

#[derive(Debug)]
pub struct LocalMemoryState {
    storage: BTreeMap<SegmentName, StorageExtent>,
    scratch: ScratchSpace,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalRegionPlan {
    pub capacity_bytes: usize,
    pub location: String,
}

#[derive(Clone, Debug)]
pub struct StorageSegmentSpec {
    pub segment_name: SegmentName,
    pub capacity_bytes: usize,
    pub state: SegmentLifecycleState,
    pub tags: Vec<String>,
    pub location: String,
    pub alignment: usize,
    pub page_mode: PageMode,
}

impl LocalMemoryState {
    #[cfg(test)]
    pub fn register(
        transport: &dyn StoreTransport,
        primary_segment: &SegmentName,
        config: &LocalMemoryConfig,
    ) -> Result<Self> {
        Self::register_with_storage_mode(transport, primary_segment, config, false)
    }

    pub fn register_startup_storage(
        transport: &dyn StoreTransport,
        primary_segment: &SegmentName,
        config: &LocalMemoryConfig,
    ) -> Result<Self> {
        Self::register_with_storage_mode(transport, primary_segment, config, true)
    }

    fn register_with_storage_mode(
        transport: &dyn StoreTransport,
        primary_segment: &SegmentName,
        config: &LocalMemoryConfig,
        startup_storage: bool,
    ) -> Result<Self> {
        config.validate()?;
        let page_mode = config.page_mode()?;
        let storage = if config.has_storage() {
            Some(RegisteredRegion::register_with_mode(
                transport,
                config.storage_bytes,
                &config.location,
                config.alignment,
                page_mode,
                startup_storage,
            )?)
        } else {
            None
        };
        let registration_limit = transport
            .max_registration_bytes()
            .filter(|value| *value > 0);
        let scratch = match ScratchSpace::register(
            transport,
            &config.scratch_region_plans(registration_limit)?,
            config.alignment,
            page_mode,
        ) {
            Ok(scratch) => scratch,
            Err(error) => {
                if let Some(storage) = storage {
                    let _ = storage.release(transport);
                }
                return Err(error);
            }
        };
        let mut segments = BTreeMap::new();
        if let Some(storage) = storage {
            segments.insert(
                primary_segment.clone(),
                StorageExtent {
                    region: Arc::new(storage),
                    state: SegmentLifecycleState::Active,
                    tags: config.tags.clone(),
                },
            );
        }
        Ok(Self {
            storage: segments,
            scratch,
        })
    }

    pub fn add_storage_segment(
        &mut self,
        transport: &dyn StoreTransport,
        spec: StorageSegmentSpec,
    ) -> Result<()> {
        self.add_storage_segment_with_mode(transport, spec, false)
    }

    fn add_storage_segment_with_mode(
        &mut self,
        transport: &dyn StoreTransport,
        spec: StorageSegmentSpec,
        startup_storage: bool,
    ) -> Result<()> {
        if self.storage.contains_key(&spec.segment_name) {
            return Err(StoreError::Conflict(format!(
                "storage segment {} already exists",
                spec.segment_name.0
            )));
        }
        let region = RegisteredRegion::register_with_mode(
            transport,
            spec.capacity_bytes,
            &spec.location,
            spec.alignment,
            spec.page_mode,
            startup_storage,
        )?;
        self.storage.insert(
            spec.segment_name,
            StorageExtent {
                region: Arc::new(region),
                state: spec.state,
                tags: spec.tags,
            },
        );
        Ok(())
    }

    pub(crate) fn insert_registered_storage_segment(
        &mut self,
        segment_name: SegmentName,
        region: RegisteredRegion,
        state: SegmentLifecycleState,
        tags: Vec<String>,
    ) -> Result<()> {
        if self.storage.contains_key(&segment_name) {
            return Err(StoreError::Conflict(format!(
                "storage segment {} already exists",
                segment_name.0
            )));
        }
        self.storage.insert(
            segment_name,
            StorageExtent {
                region: Arc::new(region),
                state,
                tags,
            },
        );
        Ok(())
    }

    pub fn plan_scratch(&self, lengths: &[usize]) -> Result<ScratchReservation> {
        self.scratch.plan(lengths)
    }

    pub(crate) fn scratch_waiter(&self, length: usize) -> Option<ScratchWaiter> {
        let region = self.scratch.regions.iter().find(|region| {
            length != 0
                && length <= region.capacity
                && align_up(length, region.alignment) <= region.capacity
        })?;
        Some(ScratchWaiter {
            state: Arc::clone(&self.scratch.state),
            bytes: align_up(length, region.alignment),
        })
    }

    pub(crate) fn plan_scratch_prefix<I>(&self, lengths: I) -> Result<Option<ScratchReservation>>
    where
        I: IntoIterator<Item = usize>,
    {
        self.scratch.plan_prefix(lengths)
    }

    pub(crate) fn plan_scratch_batch<I>(
        &self,
        items: I,
    ) -> Result<(usize, Option<ScratchReservation>)>
    where
        I: IntoIterator<Item = Option<usize>>,
    {
        self.scratch.plan_batch(items)
    }

    pub fn has_storage_segment(&self, segment: &SegmentName) -> bool {
        self.storage.contains_key(segment)
    }

    pub(crate) fn all_storage_segment_names(&self) -> BTreeSet<SegmentName> {
        self.storage.keys().cloned().collect()
    }

    pub fn storage_address(
        &self,
        segment: &SegmentName,
        relative_offset: usize,
    ) -> Result<*mut c_void> {
        self.storage
            .get(segment)
            .ok_or_else(|| {
                StoreError::NotFound(format!("storage segment {} not found", segment.0))
            })?
            .region
            .address_at(relative_offset)
    }

    pub(crate) fn storage_slice(
        &self,
        segment: &SegmentName,
        relative_offset: usize,
        len: usize,
    ) -> Result<StorageRegionSlice> {
        let extent = self.storage.get(segment).ok_or_else(|| {
            StoreError::NotFound(format!("storage segment {} not found", segment.0))
        })?;
        let end = relative_offset
            .checked_add(len)
            .ok_or_else(|| StoreError::Allocator("storage slice range overflow".to_string()))?;
        if end > extent.region.capacity {
            return Err(StoreError::Allocator(format!(
                "storage slice exceeds segment {}: offset={relative_offset} len={len} capacity={}",
                segment.0, extent.region.capacity
            )));
        }
        Ok(StorageRegionSlice {
            region: Arc::clone(&extent.region),
            offset: relative_offset,
            len,
        })
    }

    pub fn copy_storage_target_to(
        &self,
        segment: &SegmentName,
        target_info: &SegmentInfo,
        target_offset: u64,
        destination: *mut u8,
        length: usize,
        max_registration_bytes: Option<usize>,
    ) -> Result<()> {
        self
            .storage
            .get(segment)
            .ok_or_else(|| {
                StoreError::NotFound(format!("storage segment {} not found", segment.0))
            })?
            .region
            .copy_target_to(
                target_info,
                target_offset,
                destination,
                length,
                max_registration_bytes,
            )
            .map_err(|error| {
                StoreError::Allocator(format!(
                    "target offset {target_offset} length {length} is outside local storage segment {}: {error}",
                    segment.0
                ))
            })
    }

    pub(crate) fn prepare_storage_copy_instructions(
        &self,
        segment: &SegmentName,
        target_info: &SegmentInfo,
        target_offset: u64,
        length: usize,
        max_registration_bytes: Option<usize>,
    ) -> Result<PreparedCopy> {
        let region = self
            .storage
            .get(segment)
            .ok_or_else(|| {
                StoreError::NotFound(format!("storage segment {} not found", segment.0))
            })?
            .region
            .clone();
        region
            .build_copy_instructions(
                target_info,
                target_offset,
                length,
                max_registration_bytes,
            )
            .map_err(|error| {
                StoreError::Allocator(format!(
                    "target offset {target_offset} length {length} is outside local storage segment {}: {error}",
                    segment.0
                ))
            })
    }

    pub fn update_storage_state(
        &mut self,
        segment: &SegmentName,
        next: SegmentLifecycleState,
    ) -> Result<()> {
        let extent = self.storage.get_mut(segment).ok_or_else(|| {
            StoreError::NotFound(format!("storage segment {} not found", segment.0))
        })?;
        extent.state = next;
        Ok(())
    }

    pub fn storage_segments(&self) -> Vec<StorageExtentInfo> {
        self.storage
            .iter()
            .map(|(segment_name, extent)| StorageExtentInfo {
                segment_name: segment_name.clone(),
                capacity_bytes: extent.region.capacity as u64,
                alignment_bytes: extent.region.alignment as u64,
                target_chunks: extent.region.target_chunks.clone(),
                state: extent.state,
                tags: extent.tags.clone(),
            })
            .collect()
    }

    pub fn remove_storage_segment(
        &mut self,
        transport: &dyn StoreTransport,
        segment: &SegmentName,
    ) -> Result<()> {
        let extent = self.storage.remove(segment).ok_or_else(|| {
            StoreError::NotFound(format!("storage segment {} not found", segment.0))
        })?;
        match Arc::try_unwrap(extent.region) {
            Ok(region) => region.release(transport),
            Err(region) => {
                self.storage.insert(
                    segment.clone(),
                    StorageExtent {
                        region,
                        state: extent.state,
                        tags: extent.tags,
                    },
                );
                Err(StoreError::InvalidState(format!(
                    "storage segment {} has active copy instructions",
                    segment.0
                )))
            }
        }
    }

    pub fn release_scratch(self, transport: &dyn StoreTransport) -> Result<()> {
        self.scratch.release(transport)
    }
}

#[derive(Clone, Debug)]
pub struct StorageExtentInfo {
    pub segment_name: SegmentName,
    pub capacity_bytes: u64,
    pub alignment_bytes: u64,
    pub target_chunks: Vec<SegmentTargetChunk>,
    pub state: SegmentLifecycleState,
    pub tags: Vec<String>,
}

impl StorageExtentInfo {
    pub(crate) fn announcement(
        &self,
        owner: ClientRuntimeId,
        used_bytes: u64,
    ) -> SegmentAnnouncement {
        SegmentAnnouncement {
            owner,
            segment_name: self.segment_name.clone(),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: self.capacity_bytes,
            used_bytes,
            target_chunks: self.target_chunks.clone(),
            state: self.state,
            alignment_bytes: self.alignment_bytes,
            tags: self.tags.clone(),
        }
    }
}

#[derive(Debug)]
struct StorageExtent {
    region: Arc<RegisteredRegion>,
    state: SegmentLifecycleState,
    tags: Vec<String>,
}

#[derive(Debug)]
struct ScratchSpace {
    regions: Vec<RegisteredRegion>,
    state: Arc<Mutex<ScratchAllocatorState>>,
}

impl ScratchSpace {
    fn register(
        transport: &dyn StoreTransport,
        plans: &[LocalRegionPlan],
        alignment: usize,
        page_mode: PageMode,
    ) -> Result<Self> {
        if plans.is_empty() {
            return Err(StoreError::Allocator(
                "scratch region plans must not be empty".to_string(),
            ));
        }
        let mut regions = Vec::with_capacity(plans.len());
        for plan in plans {
            match RegisteredRegion::register(
                transport,
                plan.capacity_bytes,
                &plan.location,
                alignment,
                page_mode,
            ) {
                Ok(region) => regions.push(region),
                Err(error) => {
                    let _ = release_registered_regions(transport, regions);
                    return Err(error);
                }
            }
        }
        Ok(Self {
            state: Arc::new(Mutex::new(ScratchAllocatorState::new(&regions))),
            regions,
        })
    }

    fn reserve_next(
        &self,
        state: &mut ScratchAllocatorState,
        scratch_index: usize,
        length: usize,
    ) -> Result<(RegionAllocation, ScratchRegionReservation)> {
        let start = scratch_index % self.regions.len();
        for step in 0..self.regions.len() {
            let region_index = (start + step) % self.regions.len();
            let region = &self.regions[region_index];
            match state.reserve(region_index, region, length) {
                Ok(allocation) => return Ok(allocation),
                Err(StoreError::Allocator(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Allocator(format!(
            "scratch capacity exhausted: requested={length}"
        )))
    }

    fn plan(&self, lengths: &[usize]) -> Result<ScratchReservation> {
        let mut allocations = ReservationAllocations::with_capacity(lengths.len());
        let mut reservations = ReservationEntries::with_capacity(lengths.len());
        if lengths.is_empty() {
            return Ok(ScratchReservation {
                allocations,
                reservations,
                state: Arc::clone(&self.state),
            });
        }
        let mut state = self.state.lock();
        for (index, length) in lengths.iter().copied().enumerate() {
            match self.reserve_next(&mut state, index, length) {
                Ok((allocation, reservation)) => {
                    allocations.push(allocation);
                    reservations.push(reservation);
                }
                Err(error) => {
                    state.release_all(&reservations);
                    return Err(error);
                }
            }
        }
        Ok(ScratchReservation {
            allocations,
            reservations,
            state: Arc::clone(&self.state),
        })
    }

    fn plan_prefix<I>(&self, lengths: I) -> Result<Option<ScratchReservation>>
    where
        I: IntoIterator<Item = usize>,
    {
        let iter = lengths.into_iter();
        let prealloc = iter.size_hint().0;
        let mut allocations = if prealloc > SCRATCH_INLINE_CAP {
            ReservationAllocations::Heap(Vec::with_capacity(prealloc))
        } else {
            ReservationAllocations::new_inline()
        };
        let mut reservations = if prealloc > SCRATCH_INLINE_CAP {
            ReservationEntries::Heap(Vec::with_capacity(prealloc))
        } else {
            ReservationEntries::new_inline()
        };
        let mut state = self.state.lock();
        // Reservations and waiters also own the allocator. Use that only as a
        // contention hint, never to decide whether a range is safe to reuse.
        let mut budget = if Arc::strong_count(&self.state) > 1 {
            state.total_free_bytes() / 2
        } else {
            usize::MAX
        };
        for (index, length) in iter.enumerate() {
            // Finish the object crossing the midpoint, even for a single large item.
            if index != 0 && budget == 0 {
                break;
            }
            match self.reserve_next(&mut state, index, length) {
                Ok((allocation, reservation)) => {
                    budget = budget.saturating_sub(reservation.len);
                    allocations.push(allocation);
                    reservations.push(reservation);
                }
                Err(StoreError::Allocator(_)) => break,
                Err(error) => {
                    state.release_all(&reservations);
                    return Err(error);
                }
            }
        }
        if allocations.is_empty() {
            return Ok(None);
        }
        Ok(Some(ScratchReservation {
            allocations,
            reservations,
            state: Arc::clone(&self.state),
        }))
    }

    fn plan_batch<I>(&self, items: I) -> Result<(usize, Option<ScratchReservation>)>
    where
        I: IntoIterator<Item = Option<usize>>,
    {
        let iter = items.into_iter();
        let prealloc = iter.size_hint().0;
        let mut state_guard = None;
        let mut allocations = if prealloc > SCRATCH_INLINE_CAP {
            ReservationAllocations::Heap(Vec::with_capacity(prealloc))
        } else {
            ReservationAllocations::new_inline()
        };
        let mut reservations = if prealloc > SCRATCH_INLINE_CAP {
            ReservationEntries::Heap(Vec::with_capacity(prealloc))
        } else {
            ReservationEntries::new_inline()
        };
        let mut accepted = 0usize;
        for maybe_len in iter {
            if let Some(length) = maybe_len {
                let state = state_guard.get_or_insert_with(|| self.state.lock());
                match self.reserve_next(state, allocations.len(), length) {
                    Ok((allocation, reservation)) => {
                        allocations.push(allocation);
                        reservations.push(reservation);
                    }
                    Err(StoreError::Allocator(_)) if accepted > 0 => break,
                    Err(error) => {
                        state.release_all(&reservations);
                        return Err(error);
                    }
                }
            }
            accepted += 1;
        }
        drop(state_guard);
        let scratch = (!allocations.is_empty()).then(|| ScratchReservation {
            allocations,
            reservations,
            state: Arc::clone(&self.state),
        });
        Ok((accepted, scratch))
    }

    fn release(self, transport: &dyn StoreTransport) -> Result<()> {
        release_registered_regions(transport, self.regions)
    }
}

#[derive(Debug)]
struct ScratchAllocatorState {
    regions: Vec<ScratchRegionState>,
    available: Arc<Condvar>,
    waiters: BTreeMap<usize, usize>,
    min_waiter_bytes: usize,
}

impl ScratchAllocatorState {
    fn new(regions: &[RegisteredRegion]) -> Self {
        Self {
            available: Arc::new(Condvar::new()),
            regions: regions
                .iter()
                .map(|region| ScratchRegionState::with_alignment(region.capacity, region.alignment))
                .collect(),
            waiters: BTreeMap::new(),
            min_waiter_bytes: usize::MAX,
        }
    }

    fn total_free_bytes(&self) -> usize {
        self.regions
            .iter()
            .map(ScratchRegionState::free_bytes)
            .fold(0usize, usize::saturating_add)
    }

    fn max_free_len(&self) -> usize {
        self.regions
            .iter()
            .map(ScratchRegionState::max_free_len)
            .max()
            .unwrap_or(0)
    }

    fn register_waiter(&mut self, bytes: usize) {
        *self.waiters.entry(bytes).or_insert(0) += 1;
        self.min_waiter_bytes = self.min_waiter_bytes.min(bytes);
    }

    fn unregister_waiter(&mut self, bytes: usize) {
        if let std::collections::btree_map::Entry::Occupied(mut entry) = self.waiters.entry(bytes) {
            let count = entry.get_mut();
            if *count <= 1 {
                entry.remove();
                self.min_waiter_bytes = self.waiters.keys().next().copied().unwrap_or(usize::MAX);
            } else {
                *count -= 1;
            }
        }
    }

    fn should_notify_waiters(&self) -> bool {
        !self.waiters.is_empty() && self.max_free_len() >= self.min_waiter_bytes
    }

    fn reserve(
        &mut self,
        region_index: usize,
        region: &RegisteredRegion,
        length: usize,
    ) -> Result<(RegionAllocation, ScratchRegionReservation)> {
        self.regions[region_index].reserve(region, region_index, length)
    }

    fn release_all(&mut self, reservations: &[ScratchRegionReservation]) {
        for reservation in reservations.iter().rev().copied() {
            self.regions[reservation.region_index].release(reservation);
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ScratchRegionReservation {
    region_index: usize,
    offset: usize,
    len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ScratchFreeRange {
    offset: usize,
    len: usize,
}

/// Size class with 8 sub-buckets per power-of-two octave.
///
/// For any aligned allocation >= 8 bytes (including all default 64-byte aligned
/// requests), every range in the same class has length >= the class floor, so
/// exact first-fit-by-offset lookup needs at most one `BTreeSet::first()` probe
/// per non-empty class >= target_class (O(log N) worst-case even under heavy
/// fragmentation).
fn range_size_class(len: usize) -> u16 {
    debug_assert!(len > 0);
    let k = (usize::BITS - 1 - len.leading_zeros()) as usize;
    if k < 3 {
        return (k * 8) as u16;
    }
    let sub = ((len >> (k - 3)) & 7) as u16;
    (k * 8) as u16 + sub
}

fn range_size_class_floor(len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let k = (usize::BITS - 1 - len.leading_zeros()) as usize;
    if k < 3 {
        1usize << k
    } else {
        len & !((1usize << (k - 3)) - 1)
    }
}

fn range_size_class_upper_bound(class: u16) -> usize {
    let k = (class / 8) as usize;
    let sub = (class % 8) as usize;
    if k < 3 {
        (1usize << (k + 1)) - 1
    } else {
        let shift = k - 3;
        let base = (8 + sub) << shift;
        let width = 1usize << shift;
        base.saturating_add(width).saturating_sub(1)
    }
}

const SCRATCH_SMALL_MAX: usize = 64;
const SCRATCH_DEMOTE_MIN: usize = 16;

#[derive(Debug)]
enum ScratchFreeRangeIndex {
    Small(Vec<ScratchFreeRange>),
    Indexed {
        by_offset: BTreeMap<usize, usize>,
        by_class: BTreeMap<u16, BTreeSet<usize>>,
    },
}

/// Adaptive two-tier free-range index supporting:
/// - Low-fragmentation fast path (`Small(Vec<ScratchFreeRange>)`, `<= 64` ranges):
///   zero tree-node allocation/churn and L1-contiguous operations for unfragmented
///   and lightly-contended concurrent workloads.
/// - High-fragmentation O(log N) path (`Indexed { by_offset, by_class }`, `> 64`
///   ranges with hysteresis demotion at `<= 16` ranges): exact first-fit-by-offset
///   reservation and O(log N) coalescing release under arbitrary fragmentation.
#[derive(Debug)]
struct ScratchFreeRangeTree {
    index: ScratchFreeRangeIndex,
    free_bytes: usize,
    max_len: usize,
    alignment: usize,
    unaligned_ranges_present: bool,
}

impl ScratchFreeRangeTree {
    fn with_alignment(capacity: usize, alignment: usize) -> Self {
        let ranges = if capacity == 0 {
            Vec::new()
        } else {
            vec![ScratchFreeRange {
                offset: 0,
                len: capacity,
            }]
        };
        Self {
            index: ScratchFreeRangeIndex::Small(ranges),
            free_bytes: capacity,
            max_len: capacity,
            alignment: alignment.max(1),
            unaligned_ranges_present: false,
        }
    }

    fn free_bytes(&self) -> usize {
        self.free_bytes
    }

    fn max_len(&self) -> usize {
        self.max_len
    }

    fn recompute_max_len_small(ranges: &[ScratchFreeRange]) -> usize {
        ranges.iter().map(|range| range.len).max().unwrap_or(0)
    }

    fn recompute_max_len_indexed(
        by_offset: &BTreeMap<usize, usize>,
        by_class: &BTreeMap<u16, BTreeSet<usize>>,
    ) -> usize {
        if let Some((_, offsets)) = by_class.iter().next_back() {
            let mut best = 0usize;
            for &off in offsets {
                if let Some(&len) = by_offset.get(&off) {
                    best = best.max(len);
                }
            }
            return best;
        }
        0
    }

    fn insert_indexed(
        by_offset: &mut BTreeMap<usize, usize>,
        by_class: &mut BTreeMap<u16, BTreeSet<usize>>,
        range: ScratchFreeRange,
    ) {
        if range.len == 0 {
            return;
        }
        by_offset.insert(range.offset, range.len);
        let class = range_size_class(range.len);
        by_class.entry(class).or_default().insert(range.offset);
    }

    fn remove_indexed(
        by_offset: &mut BTreeMap<usize, usize>,
        by_class: &mut BTreeMap<u16, BTreeSet<usize>>,
        offset: usize,
        len: usize,
    ) {
        by_offset.remove(&offset);
        let class = range_size_class(len);
        let empty = if let Some(offsets) = by_class.get_mut(&class) {
            offsets.remove(&offset);
            offsets.is_empty()
        } else {
            false
        };
        if empty {
            by_class.remove(&class);
        }
    }

    fn promote_to_indexed(&mut self) {
        if let ScratchFreeRangeIndex::Small(ranges) = &mut self.index {
            let mut by_offset = BTreeMap::new();
            let mut by_class = BTreeMap::new();
            for range in ranges.drain(..) {
                Self::insert_indexed(&mut by_offset, &mut by_class, range);
            }
            self.index = ScratchFreeRangeIndex::Indexed {
                by_offset,
                by_class,
            };
        }
    }

    fn maybe_demote_to_small(&mut self) {
        let should_demote = match &self.index {
            ScratchFreeRangeIndex::Indexed { by_offset, .. } => {
                by_offset.len() <= SCRATCH_DEMOTE_MIN
            }
            ScratchFreeRangeIndex::Small(_) => false,
        };
        if should_demote {
            if let ScratchFreeRangeIndex::Indexed { by_offset, .. } = &self.index {
                let ranges: Vec<ScratchFreeRange> = by_offset
                    .iter()
                    .map(|(&offset, &len)| ScratchFreeRange { offset, len })
                    .collect();
                self.index = ScratchFreeRangeIndex::Small(ranges);
            }
        }
    }

    fn reserve_first_fit(
        &mut self,
        alignment: usize,
        reserved_len: usize,
    ) -> Result<Option<usize>> {
        if reserved_len == 0 || self.max_len < reserved_len {
            return Ok(None);
        }

        if let ScratchFreeRangeIndex::Small(ranges) = &mut self.index {
            for range_index in 0..ranges.len() {
                let range = ranges[range_index];
                let start = align_up(range.offset, alignment);
                let Some(end) = start.checked_add(reserved_len) else {
                    return Err(StoreError::Allocator("allocation overflow".to_string()));
                };
                let range_end = range.offset.saturating_add(range.len);
                if end > range_end {
                    continue;
                }

                let mut recompute_max = range.len == self.max_len;
                if start == range.offset {
                    if end == range_end {
                        ranges.remove(range_index);
                    } else {
                        let rem = ScratchFreeRange {
                            offset: end,
                            len: range_end - end,
                        };
                        ranges[range_index] = rem;
                        if rem.len == self.max_len {
                            recompute_max = false;
                        }
                    }
                } else if end == range_end {
                    let rem = ScratchFreeRange {
                        offset: range.offset,
                        len: start - range.offset,
                    };
                    ranges[range_index] = rem;
                    if rem.len == self.max_len {
                        recompute_max = false;
                    }
                } else {
                    let left = ScratchFreeRange {
                        offset: range.offset,
                        len: start - range.offset,
                    };
                    let right = ScratchFreeRange {
                        offset: end,
                        len: range_end - end,
                    };
                    ranges[range_index] = left;
                    ranges.insert(range_index + 1, right);
                    if left.len == self.max_len || right.len == self.max_len {
                        recompute_max = false;
                    }
                }
                if recompute_max {
                    self.max_len = Self::recompute_max_len_small(ranges);
                }
                self.free_bytes = self.free_bytes.saturating_sub(reserved_len);
                if ranges.len() > SCRATCH_SMALL_MAX {
                    self.promote_to_indexed();
                }
                return Ok(Some(start));
            }
            return Ok(None);
        }

        let target_class = range_size_class(reserved_len);
        let exact_class = range_size_class_floor(reserved_len) == reserved_len;
        let aligned_fast = !self.unaligned_ranges_present && alignment <= self.alignment;

        let chosen = match &self.index {
            ScratchFreeRangeIndex::Indexed {
                by_offset,
                by_class,
            } => {
                let mut best_offset: Option<usize> = None;
                let mut upper_bound = usize::MAX;

                for (_, offsets) in by_class.range((target_class + 1)..) {
                    if aligned_fast {
                        if let Some(&first_off) = offsets.first() {
                            if first_off < upper_bound {
                                let &len =
                                    by_offset.get(&first_off).expect("indexed offset exists");
                                let start = align_up(first_off, alignment);
                                let Some(end) = start.checked_add(reserved_len) else {
                                    return Err(StoreError::Allocator(
                                        "allocation overflow".to_string(),
                                    ));
                                };
                                if end <= first_off.saturating_add(len) {
                                    upper_bound = first_off;
                                    best_offset = Some(first_off);
                                }
                            }
                        }
                    } else {
                        for &off in offsets.range(..upper_bound) {
                            let &len = by_offset.get(&off).expect("indexed offset exists");
                            let start = align_up(off, alignment);
                            let Some(end) = start.checked_add(reserved_len) else {
                                return Err(StoreError::Allocator(
                                    "allocation overflow".to_string(),
                                ));
                            };
                            if end <= off.saturating_add(len) {
                                upper_bound = off;
                                best_offset = Some(off);
                                break;
                            }
                        }
                    }
                }

                if let Some(offsets) = by_class.get(&target_class) {
                    if exact_class && aligned_fast {
                        if let Some(&first_off) = offsets.first() {
                            if first_off < upper_bound {
                                let &len =
                                    by_offset.get(&first_off).expect("indexed offset exists");
                                let start = align_up(first_off, alignment);
                                let Some(end) = start.checked_add(reserved_len) else {
                                    return Err(StoreError::Allocator(
                                        "allocation overflow".to_string(),
                                    ));
                                };
                                if end <= first_off.saturating_add(len) {
                                    upper_bound = first_off;
                                    best_offset = Some(first_off);
                                }
                            }
                        }
                    } else {
                        for &off in offsets.range(..upper_bound) {
                            let &len = by_offset.get(&off).expect("indexed offset exists");
                            let start = align_up(off, alignment);
                            let Some(end) = start.checked_add(reserved_len) else {
                                return Err(StoreError::Allocator(
                                    "allocation overflow".to_string(),
                                ));
                            };
                            if end <= off.saturating_add(len) {
                                upper_bound = off;
                                best_offset = Some(off);
                                break;
                            }
                        }
                    }
                }

                if !exact_class {
                    for (&class, offsets) in by_class.range(..target_class).rev() {
                        if range_size_class_upper_bound(class) < reserved_len {
                            break;
                        }
                        for &off in offsets.range(..upper_bound) {
                            let &len = by_offset.get(&off).expect("indexed offset exists");
                            let start = align_up(off, alignment);
                            let Some(end) = start.checked_add(reserved_len) else {
                                return Err(StoreError::Allocator(
                                    "allocation overflow".to_string(),
                                ));
                            };
                            if end <= off.saturating_add(len) {
                                upper_bound = off;
                                best_offset = Some(off);
                                break;
                            }
                        }
                    }
                }

                best_offset
            }
            ScratchFreeRangeIndex::Small(_) => None,
        };

        let Some(chosen_offset) = chosen else {
            return Ok(None);
        };

        let ScratchFreeRangeIndex::Indexed {
            by_offset,
            by_class,
        } = &mut self.index
        else {
            unreachable!("chosen only occurs in Indexed state");
        };

        let range_len = by_offset
            .remove(&chosen_offset)
            .expect("chosen offset exists in by_offset");
        let old_class = range_size_class(range_len);
        let class_empty = if let Some(offsets) = by_class.get_mut(&old_class) {
            offsets.remove(&chosen_offset);
            offsets.is_empty()
        } else {
            false
        };
        if class_empty {
            by_class.remove(&old_class);
        }

        let start = align_up(chosen_offset, alignment);
        let end = start
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("allocation overflow".to_string()))?;
        let range_end = chosen_offset.saturating_add(range_len);

        let mut recompute_max = range_len == self.max_len;
        if start == chosen_offset {
            if end < range_end {
                let rem = ScratchFreeRange {
                    offset: end,
                    len: range_end - end,
                };
                Self::insert_indexed(by_offset, by_class, rem);
                if rem.len == self.max_len {
                    recompute_max = false;
                }
            }
        } else if end == range_end {
            let rem = ScratchFreeRange {
                offset: chosen_offset,
                len: start - chosen_offset,
            };
            Self::insert_indexed(by_offset, by_class, rem);
            if rem.len == self.max_len {
                recompute_max = false;
            }
        } else {
            let left = ScratchFreeRange {
                offset: chosen_offset,
                len: start - chosen_offset,
            };
            let right = ScratchFreeRange {
                offset: end,
                len: range_end - end,
            };
            Self::insert_indexed(by_offset, by_class, left);
            Self::insert_indexed(by_offset, by_class, right);
            if left.len == self.max_len || right.len == self.max_len {
                recompute_max = false;
            }
        }

        if recompute_max {
            self.max_len = Self::recompute_max_len_indexed(by_offset, by_class);
        }
        self.free_bytes = self.free_bytes.saturating_sub(reserved_len);
        self.maybe_demote_to_small();
        Ok(Some(start))
    }

    fn release(&mut self, offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        if !offset.is_multiple_of(self.alignment) {
            self.unaligned_ranges_present = true;
        }

        if let ScratchFreeRangeIndex::Small(ranges) = &mut self.index {
            let mut start = offset;
            let mut merged_end = start.saturating_add(len);
            let mut removed_bytes = 0usize;

            let first_idx = ranges.partition_point(|r| r.offset < start);
            let mut remove_start = first_idx;
            if first_idx > 0 {
                let left = ranges[first_idx - 1];
                let left_end = left.offset.saturating_add(left.len);
                if left_end >= start {
                    remove_start = first_idx - 1;
                    start = left.offset;
                    merged_end = merged_end.max(left_end);
                    removed_bytes = removed_bytes.saturating_add(left.len);
                }
            }

            let mut merged_len =
                merged_end
                    .saturating_sub(start)
                    .max(if start == offset { len } else { 0 });

            let mut remove_end = first_idx;
            while remove_end < ranges.len() && ranges[remove_end].offset <= merged_end {
                let right = ranges[remove_end];
                removed_bytes = removed_bytes.saturating_add(right.len);
                let right_end = right.offset.saturating_add(right.len);
                if right_end > merged_end {
                    merged_end = right_end;
                }
                merged_len = merged_len.max(merged_end.saturating_sub(start));
                remove_end += 1;
            }

            let inserted = ScratchFreeRange {
                offset: start,
                len: merged_len,
            };
            let new_len = ranges.len() - (remove_end - remove_start) + 1;
            if remove_start < remove_end {
                if remove_end - remove_start == 1 {
                    ranges[remove_start] = inserted;
                } else {
                    ranges[remove_start] = inserted;
                    ranges.drain((remove_start + 1)..remove_end);
                }
            } else {
                ranges.insert(remove_start, inserted);
            }

            if merged_len > self.max_len {
                self.max_len = merged_len;
            }
            self.free_bytes = self
                .free_bytes
                .saturating_sub(removed_bytes)
                .saturating_add(merged_len);

            if new_len > SCRATCH_SMALL_MAX {
                self.promote_to_indexed();
            }
            return;
        }

        let mut start = offset;
        let mut merged_end = start.saturating_add(len);
        let mut removed_bytes = 0usize;

        let ScratchFreeRangeIndex::Indexed {
            by_offset,
            by_class,
        } = &mut self.index
        else {
            unreachable!();
        };

        if let Some((&left_offset, &left_len)) = by_offset.range(..=start).next_back() {
            let left_end = left_offset.saturating_add(left_len);
            if left_end >= start {
                Self::remove_indexed(by_offset, by_class, left_offset, left_len);
                start = left_offset;
                merged_end = merged_end.max(left_end);
                removed_bytes = removed_bytes.saturating_add(left_len);
            }
        }

        let mut merged_len =
            merged_end
                .saturating_sub(start)
                .max(if start == offset { len } else { 0 });

        while let Some((&right_offset, &right_len)) = by_offset.range(start..).next() {
            if right_offset > merged_end {
                break;
            }
            Self::remove_indexed(by_offset, by_class, right_offset, right_len);
            removed_bytes = removed_bytes.saturating_add(right_len);
            let right_end = right_offset.saturating_add(right_len);
            if right_end > merged_end {
                merged_end = right_end;
            }
            merged_len = merged_len.max(merged_end.saturating_sub(start));
        }

        Self::insert_indexed(
            by_offset,
            by_class,
            ScratchFreeRange {
                offset: start,
                len: merged_len,
            },
        );
        if merged_len > self.max_len {
            self.max_len = merged_len;
        }
        self.free_bytes = self
            .free_bytes
            .saturating_sub(removed_bytes)
            .saturating_add(merged_len);
        self.maybe_demote_to_small();
    }

    #[cfg(test)]
    fn iter(&self) -> Vec<ScratchFreeRange> {
        match &self.index {
            ScratchFreeRangeIndex::Small(ranges) => ranges.clone(),
            ScratchFreeRangeIndex::Indexed { by_offset, .. } => by_offset
                .iter()
                .map(|(&offset, &len)| ScratchFreeRange { offset, len })
                .collect(),
        }
    }
}

#[derive(Debug)]
struct ScratchRegionState {
    free_ranges: ScratchFreeRangeTree,
}

impl ScratchRegionState {
    #[cfg(test)]
    fn new(capacity: usize) -> Self {
        Self::with_alignment(capacity, 1)
    }

    fn with_alignment(capacity: usize, alignment: usize) -> Self {
        Self {
            free_ranges: ScratchFreeRangeTree::with_alignment(capacity, alignment),
        }
    }

    fn free_bytes(&self) -> usize {
        self.free_ranges.free_bytes()
    }

    fn max_free_len(&self) -> usize {
        self.free_ranges.max_len()
    }

    fn reserve(
        &mut self,
        region: &RegisteredRegion,
        region_index: usize,
        length: usize,
    ) -> Result<(RegionAllocation, ScratchRegionReservation)> {
        if length == 0 {
            return Err(StoreError::Allocator(
                "zero-length allocations are not supported".to_string(),
            ));
        }

        let reserved_len = align_up(length, region.alignment);
        let Some(start) = self
            .free_ranges
            .reserve_first_fit(region.alignment, reserved_len)?
        else {
            return Err(StoreError::Allocator(format!(
                "region capacity exhausted: requested={length}"
            )));
        };

        Ok((
            region.allocation_at(start)?,
            ScratchRegionReservation {
                region_index,
                offset: start,
                len: reserved_len,
            },
        ))
    }

    fn release(&mut self, reservation: ScratchRegionReservation) {
        self.free_ranges
            .release(reservation.offset, reservation.len);
    }
}

const SCRATCH_INLINE_CAP: usize = 8;

#[derive(Debug)]
enum ReservationAllocations {
    Inline {
        buf: [RegionAllocation; SCRATCH_INLINE_CAP],
        len: u8,
    },
    Heap(Vec<RegionAllocation>),
}

impl ReservationAllocations {
    fn new_inline() -> Self {
        Self::Inline {
            buf: [RegionAllocation {
                addr: std::ptr::null_mut(),
            }; SCRATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn with_capacity(cap: usize) -> Self {
        if cap <= SCRATCH_INLINE_CAP {
            Self::new_inline()
        } else {
            Self::Heap(Vec::with_capacity(cap))
        }
    }

    fn push(&mut self, value: RegionAllocation) {
        match self {
            Self::Inline { buf, len } => {
                let idx = usize::from(*len);
                if idx < SCRATCH_INLINE_CAP {
                    buf[idx] = value;
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(SCRATCH_INLINE_CAP * 2);
                    vec.extend_from_slice(&buf[..SCRATCH_INLINE_CAP]);
                    vec.push(value);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(value),
        }
    }

    fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn as_slice(&self) -> &[RegionAllocation] {
        match self {
            Self::Inline { buf, len } => &buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

#[derive(Debug)]
enum ReservationEntries {
    Inline {
        buf: [ScratchRegionReservation; SCRATCH_INLINE_CAP],
        len: u8,
    },
    Heap(Vec<ScratchRegionReservation>),
}

impl ReservationEntries {
    fn new_inline() -> Self {
        Self::Inline {
            buf: [ScratchRegionReservation {
                region_index: 0,
                offset: 0,
                len: 0,
            }; SCRATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn with_capacity(cap: usize) -> Self {
        if cap <= SCRATCH_INLINE_CAP {
            Self::new_inline()
        } else {
            Self::Heap(Vec::with_capacity(cap))
        }
    }

    fn push(&mut self, value: ScratchRegionReservation) {
        match self {
            Self::Inline { buf, len } => {
                let idx = usize::from(*len);
                if idx < SCRATCH_INLINE_CAP {
                    buf[idx] = value;
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(SCRATCH_INLINE_CAP * 2);
                    vec.extend_from_slice(&buf[..SCRATCH_INLINE_CAP]);
                    vec.push(value);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(value),
        }
    }

    fn as_slice(&self) -> &[ScratchRegionReservation] {
        match self {
            Self::Inline { buf, len } => &buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

impl Deref for ReservationEntries {
    type Target = [ScratchRegionReservation];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

#[derive(Debug)]
pub struct ScratchReservation {
    allocations: ReservationAllocations,
    reservations: ReservationEntries,
    state: Arc<Mutex<ScratchAllocatorState>>,
}

impl Deref for ScratchReservation {
    type Target = [RegionAllocation];

    fn deref(&self) -> &Self::Target {
        self.allocations.as_slice()
    }
}

struct WaiterGuard<'a> {
    state: &'a Mutex<ScratchAllocatorState>,
    bytes: usize,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.state.lock().unregister_waiter(self.bytes);
    }
}

pub(crate) struct ScratchWaiter {
    state: Arc<Mutex<ScratchAllocatorState>>,
    bytes: usize,
}

impl ScratchWaiter {
    pub(crate) fn wait_until(self, deadline: Instant) {
        let mut state = self.state.lock();
        if state.max_free_len() >= self.bytes {
            return;
        }
        // A release may have raced with dropping the client lock.
        let available = Arc::clone(&state.available);
        state.register_waiter(self.bytes);
        let _guard = WaiterGuard {
            state: &self.state,
            bytes: self.bytes,
        };
        available.wait_while_until(
            &mut state,
            |state| state.max_free_len() < self.bytes,
            deadline,
        );
        drop(state);
    }
}

impl Drop for ScratchReservation {
    fn drop(&mut self) {
        if self.reservations.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.release_all(&self.reservations);
        if state.should_notify_waiters() {
            state.available.notify_all();
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct RegionAllocation {
    pub addr: *mut c_void,
}

// SAFETY: RegionAllocation is a pointer-sized handle into registered local memory.
// Ownership and reuse are controlled by ScratchReservation's allocator mutex, not
// by the pointer value itself.
unsafe impl Send for RegionAllocation {}
unsafe impl Sync for RegionAllocation {}

/// An immutable view into registered storage memory that keeps the backing
/// region alive while an external I/O operation borrows its bytes.
#[derive(Clone, Debug)]
pub(crate) struct StorageRegionSlice {
    region: Arc<RegisteredRegion>,
    offset: usize,
    len: usize,
}

impl StorageRegionSlice {
    pub(crate) fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        let ptr = unsafe { (self.region.base_addr as *const u8).add(self.offset) };
        unsafe { std::slice::from_raw_parts(ptr, self.len) }
    }
}

fn storage_target_chunks(
    base: *mut c_void,
    capacity: usize,
    max_registration_bytes: Option<usize>,
) -> Result<Vec<SegmentTargetChunk>> {
    let base_addr = base as usize;
    registration_chunks(base, capacity, max_registration_bytes)?
        .into_iter()
        .map(|(chunk_addr, chunk_len)| {
            let chunk_base = chunk_addr as usize;
            let logical_offset = chunk_base.checked_sub(base_addr).ok_or_else(|| {
                StoreError::Allocator("storage registration chunk precedes region base".to_string())
            })?;
            Ok(SegmentTargetChunk {
                logical_offset: logical_offset as u64,
                target_offset: chunk_base as u64,
                length_bytes: chunk_len as u64,
            })
        })
        .collect()
}

#[derive(Debug)]
pub(crate) struct RegisteredRegion {
    base_addr: usize,
    capacity: usize,
    alignment: usize,
    target_chunks: Vec<SegmentTargetChunk>,
    owner: RegionOwner,
}

impl RegisteredRegion {
    fn base_ptr(&self) -> *mut c_void {
        self.base_addr as *mut c_void
    }

    fn register(
        transport: &dyn StoreTransport,
        capacity: usize,
        location: &str,
        alignment: usize,
        page_mode: PageMode,
    ) -> Result<Self> {
        Self::register_with_mode(transport, capacity, location, alignment, page_mode, false)
    }

    pub(crate) fn register_startup_storage(
        transport: &dyn StoreTransport,
        capacity: usize,
        location: &str,
        alignment: usize,
        page_mode: PageMode,
    ) -> Result<Self> {
        Self::register_with_mode(transport, capacity, location, alignment, page_mode, true)
    }

    fn register_with_mode(
        transport: &dyn StoreTransport,
        capacity: usize,
        location: &str,
        alignment: usize,
        page_mode: PageMode,
        startup_storage: bool,
    ) -> Result<Self> {
        let alignment = alignment.max(1);
        let (base, capacity, owner) = match page_mode {
            PageMode::HugeTlb(hugepage) => {
                allocate_hugepage_region(capacity, alignment, location, hugepage)?
            }
            PageMode::Transparent if is_host_memory_location(location) => {
                allocate_transparent_hugepage_region(capacity, alignment, location)?
            }
            PageMode::Default | PageMode::Transparent => (
                transport.allocate_memory(capacity, location)?,
                capacity,
                RegionOwner::Transport,
            ),
        };
        if let Err(error) = transport.adopt_local_memory(base, capacity, location) {
            let _ = owner.release(transport, base);
            return Err(error);
        }
        let registrations = [MemoryRegistration {
            addr: base,
            size: capacity,
        }];
        let registration_result = if startup_storage {
            transport.register_startup_memory_batch(&registrations)
        } else {
            transport.register_memory(base, capacity)
        };
        if let Err(error) = registration_result {
            let _ = owner.release(transport, base);
            return Err(error);
        }
        let target_chunks =
            storage_target_chunks(base, capacity, transport.max_registration_bytes())?;
        Ok(Self {
            base_addr: base as usize,
            capacity,
            alignment,
            target_chunks,
            owner,
        })
    }

    #[cfg(test)]
    fn plan(&self, cursor: usize, length: usize) -> Result<RegionAllocation> {
        self.reserve(cursor, length)
            .map(|(allocation, _)| allocation)
    }

    #[cfg(test)]
    fn reserve(&self, cursor: usize, length: usize) -> Result<(RegionAllocation, usize)> {
        if length == 0 {
            return Err(StoreError::Allocator(
                "zero-length allocations are not supported".to_string(),
            ));
        }
        let reserved_len = align_up(length, self.alignment);
        let offset = align_up(cursor, self.alignment);
        let end = offset
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("allocation overflow".to_string()))?;
        if end > self.capacity {
            return Err(StoreError::Allocator(format!(
                "region capacity exhausted: requested={length} remaining={}",
                self.capacity.saturating_sub(offset)
            )));
        }
        Ok((self.allocation_at(offset)?, end))
    }

    fn allocation_at(&self, offset: usize) -> Result<RegionAllocation> {
        let addr = unsafe { (self.base_addr as *mut u8).add(offset).cast::<c_void>() };
        Ok(RegionAllocation { addr })
    }

    fn address_at(&self, offset: usize) -> Result<*mut c_void> {
        if offset >= self.capacity {
            return Err(StoreError::Allocator(format!(
                "offset {offset} exceeds region capacity {}",
                self.capacity
            )));
        }
        Ok(unsafe { (self.base_addr as *mut u8).add(offset).cast::<c_void>() })
    }

    fn build_copy_instructions(
        self: &Arc<Self>,
        target_info: &SegmentInfo,
        target_offset: u64,
        length: usize,
        max_registration_bytes: Option<usize>,
    ) -> Result<PreparedCopy> {
        let region_guard = Arc::clone(self);
        if length == 0 {
            return Ok(PreparedCopy {
                _region_guard: region_guard,
                instructions: Vec::new(),
            });
        }
        let mut mappings =
            self.target_mappings(target_info, target_offset, length, max_registration_bytes)?;
        mappings.sort_by_key(|mapping| mapping.target_start);

        let total_len = u64::try_from(length).map_err(|_| {
            StoreError::Allocator("copy length does not fit target coordinate".to_string())
        })?;
        let target_end = target_offset
            .checked_add(total_len)
            .ok_or_else(|| StoreError::Allocator("target range overflow".to_string()))?;
        let mut instructions = Vec::new();
        let mut cursor = target_offset;
        let mut written = 0usize;
        while cursor < target_end {
            let mapping = mappings
                .iter()
                .find(|mapping| cursor >= mapping.target_start && cursor < mapping.target_end)
                .ok_or_else(|| {
                    StoreError::Allocator(format!("target cursor {cursor} is outside target map"))
                })?;
            let target_available = mapping.target_end - cursor;
            let remaining = target_end - cursor;
            let copy_len = usize::try_from(target_available.min(remaining)).map_err(|_| {
                StoreError::Allocator("target copy span does not fit usize".to_string())
            })?;
            let local_offset = usize::try_from(cursor - mapping.target_start).map_err(|_| {
                StoreError::Allocator("target-to-local offset does not fit usize".to_string())
            })?;
            let source = mapping
                .local_start
                .checked_add(local_offset)
                .ok_or_else(|| StoreError::Allocator("local source overflow".to_string()))?
                as *const u8;
            instructions.push(CopyInstruction {
                source,
                dest_offset: written,
                copy_len,
            });
            written = written
                .checked_add(copy_len)
                .ok_or_else(|| StoreError::Allocator("destination offset overflow".to_string()))?;
            cursor = cursor
                .checked_add(copy_len as u64)
                .ok_or_else(|| StoreError::Allocator("target cursor overflow".to_string()))?;
        }
        Ok(PreparedCopy {
            _region_guard: region_guard,
            instructions,
        })
    }

    fn copy_target_to(
        self: &Arc<Self>,
        target_info: &SegmentInfo,
        target_offset: u64,
        destination: *mut u8,
        length: usize,
        max_registration_bytes: Option<usize>,
    ) -> Result<()> {
        let instructions = self.build_copy_instructions(
            target_info,
            target_offset,
            length,
            max_registration_bytes,
        )?;
        execute_copy_instructions(&instructions, destination);
        Ok(())
    }

    fn target_mappings(
        &self,
        target_info: &SegmentInfo,
        target_offset: u64,
        length: usize,
        max_registration_bytes: Option<usize>,
    ) -> Result<Vec<TargetMapping>> {
        let local_chunks =
            registration_chunks(self.base_ptr(), self.capacity, max_registration_bytes)?;
        let mut target_buffers = target_info.buffers.iter().collect::<Vec<_>>();
        target_buffers.sort_by_key(|buffer| buffer.base);
        if local_chunks.is_empty() || target_buffers.len() < local_chunks.len() {
            return Err(StoreError::Allocator(format!(
                "local chunk count {} cannot match target buffer count {}",
                local_chunks.len(),
                target_buffers.len()
            )));
        }
        let target_len = u64::try_from(length)
            .map_err(|_| StoreError::Allocator("copy length does not fit u64".to_string()))?;
        let target_end = target_offset
            .checked_add(target_len)
            .ok_or_else(|| StoreError::Allocator("target range overflow".to_string()))?;

        let mut selected = None;
        for window in target_buffers.windows(local_chunks.len()) {
            let Some(mappings) = build_target_mappings(&local_chunks, window)? else {
                continue;
            };
            if target_range_covered_by_mappings(&mappings, target_offset, target_end) {
                if selected.is_some() {
                    return Err(StoreError::Allocator(
                        "target range matches multiple local storage extents".to_string(),
                    ));
                }
                selected = Some(mappings);
            }
        }
        selected.ok_or_else(|| {
            StoreError::Allocator(format!(
                "target range [{target_offset}, {target_end}) does not match local storage extent \
                 local_chunks={:?} target_buffers={:?}",
                local_chunks
                    .iter()
                    .map(|(addr, len)| (*addr as usize, *len))
                    .collect::<Vec<_>>(),
                target_buffers
                    .iter()
                    .map(|buffer| (buffer.base, buffer.length))
                    .collect::<Vec<_>>()
            ))
        })
    }

    pub(crate) fn release(self, transport: &dyn StoreTransport) -> Result<()> {
        let base = self.base_ptr();
        transport.unregister_memory(base, self.capacity)?;
        self.owner.release(transport, base)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedCopy {
    _region_guard: Arc<RegisteredRegion>,
    instructions: Vec<CopyInstruction>,
}

#[derive(Clone, Debug)]
struct CopyInstruction {
    source: *const u8,
    dest_offset: usize,
    copy_len: usize,
}

/// Execute pre-computed copy instructions into `destination`.
///
/// # Safety
/// The prepared copy keeps its source region alive. Callers must ensure that
/// `destination` is large enough for every instruction.
pub(crate) fn execute_copy_instructions(copy: &PreparedCopy, destination: *mut u8) {
    for instr in &copy.instructions {
        unsafe {
            ptr::copy_nonoverlapping(
                instr.source,
                destination.add(instr.dest_offset),
                instr.copy_len,
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct TargetMapping {
    target_start: u64,
    target_end: u64,
    local_start: usize,
}

fn build_target_mappings(
    local_chunks: &[(*mut c_void, usize)],
    target_buffers: &[&mooncake_store_rs_transport::SegmentBuffer],
) -> Result<Option<Vec<TargetMapping>>> {
    let mut mappings = Vec::with_capacity(local_chunks.len());
    for ((local_addr, local_len), target_buffer) in local_chunks.iter().zip(target_buffers.iter()) {
        let target_len = usize::try_from(target_buffer.length).map_err(|_| {
            StoreError::Allocator("target buffer length does not fit usize".to_string())
        })?;
        if *local_len != target_len {
            return Ok(None);
        }
        let target_end = target_buffer
            .base
            .checked_add(target_buffer.length)
            .ok_or_else(|| StoreError::Allocator("target buffer end overflow".to_string()))?;
        mappings.push(TargetMapping {
            target_start: target_buffer.base,
            target_end,
            local_start: *local_addr as usize,
        });
    }
    Ok(Some(mappings))
}

fn target_range_covered_by_mappings(
    mappings: &[TargetMapping],
    target_start: u64,
    target_end: u64,
) -> bool {
    let mut cursor = target_start;
    while cursor < target_end {
        let Some(mapping) = mappings
            .iter()
            .find(|mapping| cursor >= mapping.target_start && cursor < mapping.target_end)
        else {
            return false;
        };
        if mapping.target_end <= cursor {
            return false;
        }
        cursor = mapping.target_end.min(target_end);
    }
    true
}

#[derive(Debug)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
enum RegionOwner {
    Transport,
    HugePageMmap { mapped_len: usize },
    TransparentHugePageMmap { mapped_len: usize },
}

impl RegionOwner {
    fn release(self, transport: &dyn StoreTransport, base: *mut c_void) -> Result<()> {
        match self {
            Self::Transport => transport.free_memory(base),
            Self::HugePageMmap { mapped_len } | Self::TransparentHugePageMmap { mapped_len } => {
                free_hugepage_region(base, mapped_len)
            }
        }
    }
}

fn allocate_hugepage_region(
    capacity: usize,
    alignment: usize,
    location: &str,
    hugepage: HugePageConfig,
) -> Result<(*mut c_void, usize, RegionOwner)> {
    if capacity == 0 {
        return Err(StoreError::Allocator(
            "hugepage allocation size must be greater than zero".to_string(),
        ));
    }
    if !(location == "*" || location.starts_with("cpu")) {
        return Err(StoreError::Unsupported(format!(
            "hugepage local memory only supports cpu locations, got {location}"
        )));
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (alignment, hugepage);
        return Err(StoreError::Unsupported(
            "hugepage local memory is only supported on Linux".to_string(),
        ));
    }

    #[cfg(target_os = "linux")]
    {
        let effective_alignment = alignment.max(hugepage.bytes());
        let mapped_len = align_up(capacity, effective_alignment);
        let flags = libc::MAP_PRIVATE
            | libc::MAP_ANONYMOUS
            | libc::MAP_POPULATE
            | libc::MAP_HUGETLB
            | hugepage_map_flag(hugepage);
        let base = unsafe {
            libc::mmap(
                ptr::null_mut(),
                mapped_len,
                libc::PROT_READ | libc::PROT_WRITE,
                flags,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(StoreError::Allocator(format!(
                "hugepage mmap failed for {} (size={}): {} (check /proc/sys/vm/nr_hugepages)",
                hugepage.label(),
                mapped_len,
                std::io::Error::last_os_error()
            )));
        }
        bind_mapped_region_to_location(base, mapped_len, location);
        Ok((base, mapped_len, RegionOwner::HugePageMmap { mapped_len }))
    }
}

fn allocate_transparent_hugepage_region(
    capacity: usize,
    alignment: usize,
    location: &str,
) -> Result<(*mut c_void, usize, RegionOwner)> {
    if capacity == 0 {
        return Err(StoreError::Allocator(
            "transparent hugepage allocation size must be greater than zero".to_string(),
        ));
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (alignment, location);
        return Err(StoreError::Unsupported(
            "transparent hugepage local memory is only supported on Linux".to_string(),
        ));
    }

    #[cfg(target_os = "linux")]
    {
        let effective_alignment = alignment.max(PageMode::TRANSPARENT_ALIGNMENT);
        let mapped_len = capacity
            .checked_next_multiple_of(PageMode::TRANSPARENT_ALIGNMENT)
            .ok_or_else(|| {
                StoreError::Allocator("transparent hugepage mapping overflow".to_string())
            })?;
        use mooncake_store_core::hugepage::linux::{
            map_aligned, warn_if_thp_policy_disabled, ThpMapping,
        };
        let aligned_base = map_aligned(mapped_len, effective_alignment, None)?;
        bind_mapped_region_to_location(aligned_base, mapped_len, location);
        warn_if_thp_policy_disabled(ThpMapping::Anonymous);
        let advice_result = unsafe { libc::madvise(aligned_base, mapped_len, libc::MADV_HUGEPAGE) };
        if advice_result != 0 {
            let error = std::io::Error::last_os_error();
            tracing::warn!(%error, mapped_len, "MADV_HUGEPAGE failed; retaining the mapping");
        }
        // Fault fresh anonymous pages after applying the NUMA policy and THP advice.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        for offset in (0..mapped_len).step_by(page_size) {
            unsafe { aligned_base.cast::<u8>().add(offset).write_volatile(0) };
        }
        Ok((
            aligned_base,
            mapped_len,
            RegionOwner::TransparentHugePageMmap { mapped_len },
        ))
    }
}

fn free_hugepage_region(base: *mut c_void, mapped_len: usize) -> Result<()> {
    let rc = unsafe { libc::munmap(base, mapped_len) };
    if rc == 0 {
        return Ok(());
    }
    Err(StoreError::Allocator(format!(
        "munmap hugepage region failed: {}",
        std::io::Error::last_os_error()
    )))
}

#[cfg(target_os = "linux")]
fn hugepage_map_flag(hugepage: HugePageConfig) -> i32 {
    match hugepage.bytes() {
        size if size == 2 * 1024 * 1024 => libc::MAP_HUGE_2MB,
        size if size == 512 * 1024 * 1024 => libc::MAP_HUGE_512MB,
        size if size == 1024 * 1024 * 1024 => libc::MAP_HUGE_1GB,
        _ => 0,
    }
}

fn release_registered_regions(
    transport: &dyn StoreTransport,
    regions: Vec<RegisteredRegion>,
) -> Result<()> {
    let mut first_error = None;
    for region in regions.into_iter().rev() {
        if let Err(error) = region.release(transport) {
            first_error.get_or_insert(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn align_up(value: usize, alignment: usize) -> usize {
    let mask = alignment.saturating_sub(1);
    value.saturating_add(mask) & !mask
}

fn is_host_memory_location(location: &str) -> bool {
    location == "*" || parse_cpu_location(location).is_some()
}

fn parse_cpu_location(location: &str) -> Option<i32> {
    let node = location.strip_prefix("cpu:")?.parse::<i32>().ok()?;
    (node >= 0).then_some(node)
}

fn discovered_cpu_locations() -> Vec<String> {
    #[cfg(test)]
    if let Some(locations) = test_numa_locations() {
        return locations;
    }
    discovered_cpu_locations_impl()
}

#[cfg(target_os = "linux")]
fn discovered_cpu_locations_impl() -> Vec<String> {
    if !linux_numa_available() {
        return Vec::new();
    }
    let configured = configured_linux_numa_nodes();
    let allowed = current_process_allowed_numa_nodes();
    let nodes = match (configured.is_empty(), allowed) {
        (_, Some(allowed)) if allowed.is_empty() => Vec::new(),
        (true, Some(allowed)) => allowed,
        (false, Some(allowed)) => configured
            .into_iter()
            .filter(|node| allowed.binary_search(node).is_ok())
            .collect(),
        (false, None) => configured,
        (true, None) => Vec::new(),
    };
    nodes
        .into_iter()
        .map(|node| format!("cpu:{node}"))
        .collect()
}

#[cfg(target_os = "linux")]
fn configured_linux_numa_nodes() -> Vec<i32> {
    let count = unsafe { linux_numa::numa_num_configured_nodes() };
    if count <= 0 {
        return Vec::new();
    }
    (0..count).collect()
}

#[cfg(target_os = "linux")]
fn current_process_allowed_numa_nodes() -> Option<Vec<i32>> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        line.strip_prefix("Mems_allowed_list:")
            .and_then(parse_numa_node_list)
    })
}

#[cfg(target_os = "linux")]
fn parse_numa_node_list(value: &str) -> Option<Vec<i32>> {
    let mut nodes = Vec::new();
    for part in value.trim().split(',').filter(|part| !part.is_empty()) {
        let (start, end): (i32, i32) = match part.split_once('-') {
            Some((start, end)) => (
                start.trim().parse::<i32>().ok()?,
                end.trim().parse::<i32>().ok()?,
            ),
            None => {
                let node = part.trim().parse::<i32>().ok()?;
                (node, node)
            }
        };
        if start > end || start < 0 {
            return None;
        }
        nodes.extend(start..=end);
    }
    nodes.sort_unstable();
    nodes.dedup();
    Some(nodes)
}

#[cfg(not(target_os = "linux"))]
fn discovered_cpu_locations_impl() -> Vec<String> {
    Vec::new()
}

#[cfg(target_os = "linux")]
fn bind_mapped_region_to_location(base: *mut c_void, size: usize, location: &str) {
    let Some(node) = parse_cpu_location(location) else {
        return;
    };
    bind_mapped_region_to_numa_node(base, size, node);
}

#[cfg(target_os = "linux")]
fn bind_mapped_region_to_numa_node(base: *mut c_void, size: usize, node: i32) {
    if !linux_numa_available() {
        return;
    }
    unsafe { linux_numa::numa_tonode_memory(base, size, node) };
}

#[cfg(target_os = "linux")]
fn linux_numa_available() -> bool {
    unsafe { linux_numa::numa_available() >= 0 }
}

#[cfg(target_os = "linux")]
mod linux_numa {
    use std::ffi::c_void;

    #[link(name = "numa")]
    extern "C" {
        pub fn numa_available() -> i32;
        pub fn numa_num_configured_nodes() -> i32;
        pub fn numa_tonode_memory(start: *mut c_void, size: usize, node: i32);
    }
}

#[cfg(test)]
static TEST_NUMA_LOCATIONS: std::sync::Mutex<Option<Vec<String>>> = std::sync::Mutex::new(None);
#[cfg(test)]
static TEST_NUMA_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
fn test_numa_locations() -> Option<Vec<String>> {
    TEST_NUMA_LOCATIONS
        .lock()
        .ok()
        .and_then(|guard| guard.clone())
}

#[cfg(test)]
pub(crate) fn with_test_numa_locations<T>(locations: &[&str], f: impl FnOnce() -> T) -> T {
    let _guard = TEST_NUMA_GUARD
        .lock()
        .expect("test numa guard lock should not be poisoned");
    {
        let mut guard = TEST_NUMA_LOCATIONS
            .lock()
            .expect("test numa locations lock should not be poisoned");
        *guard = Some(
            locations
                .iter()
                .map(|location| (*location).to_string())
                .collect(),
        );
    }
    let result = f();
    let mut guard = TEST_NUMA_LOCATIONS
        .lock()
        .expect("test numa locations lock should not be poisoned");
    *guard = None;
    result
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ffi::c_void;
    use std::sync::Arc;

    use mooncake_store_core::{HugePageConfig, SegmentLifecycleState, SegmentName, StoreError};
    use mooncake_store_rs_transport::{
        SegmentBuffer, SegmentInfo, SegmentKind, TransferProgress, TransferRequest, TransferStatus,
    };
    use parking_lot::Mutex;

    use super::{
        align_up, allocate_hugepage_region, with_test_numa_locations, LocalMemoryConfig,
        LocalMemoryState, LocalRegionPlan, MemoryRegistration, PageMode, RegionOwner,
        RegisteredRegion, StorageSegmentSpec, StoreTransport,
    };
    #[cfg(target_os = "linux")]
    use super::{allocate_transparent_hugepage_region, free_hugepage_region, hugepage_map_flag};

    struct NoopTransport;

    #[derive(Default, Clone)]
    struct RecordingTransport {
        inner: Arc<Mutex<RecordingTransportState>>,
        max_registration_bytes: Option<usize>,
    }

    #[derive(Default)]
    struct RecordingTransportState {
        allocations: BTreeMap<usize, Box<[u8]>>,
        registered: BTreeMap<usize, usize>,
        register_calls: usize,
        startup_batch_calls: usize,
        startup_batch_entry_sizes: Vec<usize>,
    }

    #[derive(Clone)]
    struct FailingTransport {
        inner: Arc<Mutex<FailingTransportState>>,
        fail_adopt: bool,
        fail_register: bool,
    }

    #[derive(Default)]
    struct FailingTransportState {
        allocations: BTreeMap<usize, Box<[u8]>>,
    }

    impl StoreTransport for NoopTransport {
        fn segment_name(&self) -> mooncake_store_core::Result<String> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn rpc_server_address(&self) -> mooncake_store_core::Result<(String, u16)> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn open_segment(&self, _segment_name: &str) -> mooncake_store_core::Result<u64> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn close_segment(&self, _handle: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn get_segment_info(&self, _handle: u64) -> mooncake_store_core::Result<SegmentInfo> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn allocate_memory(
            &self,
            _size: usize,
            _location: &str,
        ) -> mooncake_store_core::Result<*mut c_void> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn free_memory(&self, _addr: *mut c_void) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn register_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
        ) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn unregister_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
        ) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn allocate_batch(&self, _batch_size: usize) -> mooncake_store_core::Result<u64> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn free_batch(&self, _batch_id: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn submit(
            &self,
            _batch_id: u64,
            _requests: &[TransferRequest],
        ) -> mooncake_store_core::Result<()> {
            Err(mooncake_store_core::StoreError::Unsupported(
                "unused in hugepage test".to_string(),
            ))
        }

        fn task_status(
            &self,
            _batch_id: u64,
            _task_id: usize,
        ) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }

        fn overall_status(&self, _batch_id: u64) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }
    }

    impl StoreTransport for RecordingTransport {
        fn segment_name(&self) -> mooncake_store_core::Result<String> {
            Ok("recording-segment".to_string())
        }

        fn rpc_server_address(&self) -> mooncake_store_core::Result<(String, u16)> {
            Ok(("127.0.0.1".to_string(), 0))
        }

        fn open_segment(&self, _segment_name: &str) -> mooncake_store_core::Result<u64> {
            Ok(1)
        }

        fn close_segment(&self, _handle: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn get_segment_info(&self, _handle: u64) -> mooncake_store_core::Result<SegmentInfo> {
            Err(StoreError::Unsupported(
                "unused in memory tests".to_string(),
            ))
        }

        fn adopt_local_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
            _location: &str,
        ) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn allocate_memory(
            &self,
            size: usize,
            _location: &str,
        ) -> mooncake_store_core::Result<*mut c_void> {
            let mut memory = vec![0u8; size].into_boxed_slice();
            let base = memory.as_mut_ptr() as usize;
            self.inner.lock().allocations.insert(base, memory);
            Ok(base as *mut c_void)
        }

        fn free_memory(&self, addr: *mut c_void) -> mooncake_store_core::Result<()> {
            let base = addr as usize;
            self.inner
                .lock()
                .allocations
                .remove(&base)
                .ok_or_else(|| StoreError::NotFound(format!("allocation {base:#x} not found")))?;
            Ok(())
        }

        fn max_registration_bytes(&self) -> Option<usize> {
            self.max_registration_bytes
        }

        fn register_memory(
            &self,
            addr: *mut c_void,
            size: usize,
        ) -> mooncake_store_core::Result<()> {
            let mut state = self.inner.lock();
            state.register_calls += 1;
            state.registered.insert(addr as usize, size);
            Ok(())
        }

        fn register_startup_memory_batch(
            &self,
            entries: &[MemoryRegistration],
        ) -> mooncake_store_core::Result<()> {
            let mut state = self.inner.lock();
            state.startup_batch_calls += 1;
            state
                .startup_batch_entry_sizes
                .push(entries.iter().map(|entry| entry.size).sum());
            for entry in entries {
                state.registered.insert(entry.addr as usize, entry.size);
            }
            Ok(())
        }

        fn unregister_memory(
            &self,
            addr: *mut c_void,
            size: usize,
        ) -> mooncake_store_core::Result<()> {
            let base = addr as usize;
            match self.inner.lock().registered.remove(&base) {
                Some(recorded) if recorded == size => Ok(()),
                Some(recorded) => Err(StoreError::Allocator(format!(
                    "registered size mismatch: expected={recorded} actual={size}"
                ))),
                None => Err(StoreError::NotFound(format!(
                    "registered allocation {base:#x} not found"
                ))),
            }
        }

        fn allocate_batch(&self, _batch_size: usize) -> mooncake_store_core::Result<u64> {
            Ok(1)
        }

        fn free_batch(&self, _batch_id: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn submit(
            &self,
            _batch_id: u64,
            _requests: &[TransferRequest],
        ) -> mooncake_store_core::Result<()> {
            Err(StoreError::Unsupported(
                "unused in memory tests".to_string(),
            ))
        }

        fn task_status(
            &self,
            _batch_id: u64,
            _task_id: usize,
        ) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }

        fn overall_status(&self, _batch_id: u64) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }
    }

    impl FailingTransport {
        fn adopt_failure() -> Self {
            Self {
                inner: Arc::new(Mutex::new(FailingTransportState::default())),
                fail_adopt: true,
                fail_register: false,
            }
        }

        fn register_failure() -> Self {
            Self {
                inner: Arc::new(Mutex::new(FailingTransportState::default())),
                fail_adopt: false,
                fail_register: true,
            }
        }
    }

    impl StoreTransport for FailingTransport {
        fn segment_name(&self) -> mooncake_store_core::Result<String> {
            Err(StoreError::Unsupported(
                "unused in failure tests".to_string(),
            ))
        }

        fn rpc_server_address(&self) -> mooncake_store_core::Result<(String, u16)> {
            Err(StoreError::Unsupported(
                "unused in failure tests".to_string(),
            ))
        }

        fn open_segment(&self, _segment_name: &str) -> mooncake_store_core::Result<u64> {
            Err(StoreError::Unsupported(
                "unused in failure tests".to_string(),
            ))
        }

        fn close_segment(&self, _handle: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn get_segment_info(&self, _handle: u64) -> mooncake_store_core::Result<SegmentInfo> {
            Err(StoreError::Unsupported(
                "unused in failure tests".to_string(),
            ))
        }

        fn adopt_local_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
            _location: &str,
        ) -> mooncake_store_core::Result<()> {
            if self.fail_adopt {
                return Err(StoreError::Transport("adopt failed".to_string()));
            }
            Ok(())
        }

        fn allocate_memory(
            &self,
            size: usize,
            _location: &str,
        ) -> mooncake_store_core::Result<*mut c_void> {
            let mut memory = vec![0u8; size].into_boxed_slice();
            let base = memory.as_mut_ptr() as usize;
            self.inner.lock().allocations.insert(base, memory);
            Ok(base as *mut c_void)
        }

        fn free_memory(&self, addr: *mut c_void) -> mooncake_store_core::Result<()> {
            self.inner
                .lock()
                .allocations
                .remove(&(addr as usize))
                .ok_or_else(|| StoreError::NotFound("allocation not found".to_string()))?;
            Ok(())
        }

        fn register_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
        ) -> mooncake_store_core::Result<()> {
            if self.fail_register {
                return Err(StoreError::Transport("register failed".to_string()));
            }
            Ok(())
        }

        fn unregister_memory(
            &self,
            _addr: *mut c_void,
            _size: usize,
        ) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn allocate_batch(&self, _batch_size: usize) -> mooncake_store_core::Result<u64> {
            Ok(1)
        }

        fn free_batch(&self, _batch_id: u64) -> mooncake_store_core::Result<()> {
            Ok(())
        }

        fn submit(
            &self,
            _batch_id: u64,
            _requests: &[TransferRequest],
        ) -> mooncake_store_core::Result<()> {
            Err(StoreError::Unsupported(
                "unused in failure tests".to_string(),
            ))
        }

        fn task_status(
            &self,
            _batch_id: u64,
            _task_id: usize,
        ) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }

        fn overall_status(&self, _batch_id: u64) -> mooncake_store_core::Result<TransferProgress> {
            Ok(TransferProgress {
                status: TransferStatus::Completed,
                transferred_bytes: 0,
            })
        }
    }

    fn hugepages_available(bytes: usize) -> bool {
        let path = if bytes == 2 * 1024 * 1024 {
            "/sys/kernel/mm/hugepages/hugepages-2048kB/free_hugepages"
        } else if bytes == 1024 * 1024 * 1024 {
            "/sys/kernel/mm/hugepages/hugepages-1048576kB/free_hugepages"
        } else {
            return false;
        };
        std::fs::read_to_string(path)
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .is_some_and(|count| count > 0)
    }

    #[test]
    fn alignment_rounds_up_without_branch_explosion() {
        assert_eq!(align_up(1, 64), 64);
        assert_eq!(align_up(64, 64), 64);
        assert_eq!(align_up(65, 64), 128);
    }

    #[test]
    fn local_memory_config_resolves_explicit_hugepage() {
        let config = LocalMemoryConfig::new()
            .numa_aware(false)
            .use_hugepage(true)
            .hugepage_size_bytes(2 * 1024 * 1024);
        let hugepage = config
            .hugepage()
            .expect("hugepage config should resolve")
            .expect("hugepage config should be enabled");
        assert_eq!(
            hugepage,
            HugePageConfig::new(2 * 1024 * 1024).expect("2MB is supported")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_transparent_hugepage_allocator_respects_alignment() {
        let alignment = PageMode::TRANSPARENT_ALIGNMENT * 2;
        let (base, mapped_len, owner) =
            allocate_transparent_hugepage_region(4096, alignment, "cpu:0")
                .expect("THP mmap should succeed");
        assert_eq!(base as usize % alignment, 0);
        assert_eq!(mapped_len, PageMode::TRANSPARENT_ALIGNMENT);
        assert!(matches!(owner, RegionOwner::TransparentHugePageMmap { .. }));
        owner
            .release(&NoopTransport, base)
            .expect("THP munmap should succeed");
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires a Linux host that promotes advised anonymous mappings to 2 MiB THP"]
    fn native_transparent_hugepage_allocator_promotes_anonymous_pages() {
        let alignment = PageMode::TRANSPARENT_ALIGNMENT;
        let (base, mapped_len, _) =
            allocate_transparent_hugepage_region(alignment, alignment, "cpu:0")
                .expect("THP allocation should succeed");
        let smaps = std::fs::read_to_string("/proc/self/smaps");
        free_hugepage_region(base, mapped_len).expect("THP free should succeed");
        let smaps = smaps.expect("/proc/self/smaps should be readable");
        let header = format!("{:x}-", base as usize);
        let huge_kib = smaps
            .lines()
            .skip_while(|line| !line.starts_with(&header))
            .skip(1)
            .find_map(|line| line.strip_prefix("AnonHugePages:"))
            .and_then(|value| value.split_ascii_whitespace().next())
            .and_then(|value| value.parse::<usize>().ok())
            .expect("expected AnonHugePages for the THP mapping");
        assert!(huge_kib >= alignment / 1024);
    }

    #[test]
    fn disabling_hugetlb_keeps_thp_independent_of_size_and_setter_order() {
        let config = LocalMemoryConfig::new().madv_hugepage(true);
        let size = 1024 * 1024 * 1024;
        for config in [
            config.clone().use_hugepage(false).hugepage_size_bytes(size),
            config.hugepage_size_bytes(size).use_hugepage(false),
        ] {
            assert_eq!(config.page_mode().unwrap(), PageMode::Transparent);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_hugepage_allocator_uses_real_hugetlb_when_available() {
        let hugepage = HugePageConfig::new(2 * 1024 * 1024).expect("2MB is supported");
        if !hugepages_available(hugepage.bytes()) {
            return;
        }
        let (base, mapped_len, owner) = allocate_hugepage_region(4096, 64, "cpu:0", hugepage)
            .expect("hugetlb mmap should succeed");
        assert_eq!(mapped_len, hugepage.bytes());
        assert!(matches!(owner, RegionOwner::HugePageMmap { .. }));
        owner
            .release(&NoopTransport, base)
            .expect("hugetlb region should unmap cleanly");
    }

    #[test]
    fn local_memory_config_validate_rejects_invalid_inputs() {
        LocalMemoryConfig::new()
            .numa_aware(false)
            .storage_bytes(0)
            .validate()
            .expect("zero storage should be allowed for rw-only clients");

        let error = LocalMemoryConfig::new()
            .numa_aware(false)
            .scratch_bytes(0)
            .validate()
            .expect_err("zero scratch must fail");
        assert!(matches!(error, StoreError::Allocator(_)));

        let error = LocalMemoryConfig::new()
            .numa_aware(false)
            .location("")
            .validate()
            .expect_err("empty location must fail");
        assert!(matches!(error, StoreError::Allocator(_)));
    }

    #[test]
    fn local_memory_config_builder_keeps_tags_and_alignment_floor() {
        let config = LocalMemoryConfig::new()
            .numa_aware(false)
            .tags(vec!["nvme".to_string(), "warm".to_string()])
            .alignment(0)
            .reclaim_grace_ms(7);
        assert_eq!(config.tags, vec!["nvme".to_string(), "warm".to_string()]);
        assert_eq!(config.alignment, 1);
        assert_eq!(config.reclaim_grace_ms, 7);
    }

    #[test]
    fn local_memory_config_distributes_regions_across_test_numa_nodes() {
        with_test_numa_locations(&["cpu:0", "cpu:1"], || {
            let config = LocalMemoryConfig::new()
                .storage_bytes(10)
                .scratch_bytes(6)
                .location("cpu:0")
                .numa_aware(true);
            assert_eq!(
                config
                    .storage_region_plans(Some(3))
                    .expect("storage plans should succeed"),
                vec![
                    LocalRegionPlan {
                        capacity_bytes: 3,
                        location: "cpu:0".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 3,
                        location: "cpu:1".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 2,
                        location: "cpu:0".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 2,
                        location: "cpu:1".to_string(),
                    },
                ]
            );
            assert_eq!(
                config
                    .scratch_region_plans(None)
                    .expect("scratch plans should succeed"),
                vec![
                    LocalRegionPlan {
                        capacity_bytes: 3,
                        location: "cpu:0".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 3,
                        location: "cpu:1".to_string(),
                    },
                ]
            );
        });
    }

    #[test]
    fn local_memory_config_honors_preferred_numa_start_node() {
        with_test_numa_locations(&["cpu:0", "cpu:1", "cpu:2"], || {
            let config = LocalMemoryConfig::new()
                .storage_bytes(9)
                .scratch_bytes(3)
                .location("cpu:1")
                .numa_aware(true);

            assert_eq!(
                config
                    .storage_region_plans(Some(2))
                    .expect("storage plans should succeed"),
                vec![
                    LocalRegionPlan {
                        capacity_bytes: 2,
                        location: "cpu:1".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 2,
                        location: "cpu:2".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 2,
                        location: "cpu:0".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 1,
                        location: "cpu:1".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 1,
                        location: "cpu:2".to_string(),
                    },
                    LocalRegionPlan {
                        capacity_bytes: 1,
                        location: "cpu:0".to_string(),
                    },
                ]
            );
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn numa_node_list_parser_handles_cgroup_ranges() {
        assert_eq!(super::parse_numa_node_list("0"), Some(vec![0]));
        assert_eq!(super::parse_numa_node_list("0-2,4"), Some(vec![0, 1, 2, 4]));
        assert_eq!(super::parse_numa_node_list("2,0-1,2"), Some(vec![0, 1, 2]));
        assert_eq!(super::parse_numa_node_list("3-1"), None);
        assert_eq!(super::parse_numa_node_list("bad"), None);
    }

    #[test]
    fn registered_region_plan_rejects_zero_length_and_overflow() {
        let region = RegisteredRegion {
            base_addr: 0x1000,
            capacity: 64,
            alignment: 16,
            target_chunks: Vec::new(),
            owner: RegionOwner::Transport,
        };

        let error = region
            .plan(0, 0)
            .expect_err("zero-length allocations are invalid");
        assert!(matches!(error, StoreError::Allocator(_)));

        let allocation = region
            .plan(7, 15)
            .expect("aligned allocation should succeed");
        assert_eq!(allocation.addr as usize, 0x1010);

        let error = region
            .plan(64, 16)
            .expect_err("exhausted region should fail");
        assert!(matches!(error, StoreError::Allocator(_)));

        let error = region
            .address_at(64)
            .expect_err("address_at should enforce capacity");
        assert!(matches!(error, StoreError::Allocator(_)));
    }

    #[test]
    fn registered_region_copies_from_transport_target_map() {
        let mut storage = vec![0u8; 64];
        let payload = b"mapped-target";
        storage[16..16 + payload.len()].copy_from_slice(payload);
        let region = Arc::new(RegisteredRegion {
            base_addr: storage.as_mut_ptr() as usize,
            capacity: storage.len(),
            alignment: 8,
            target_chunks: Vec::new(),
            owner: RegionOwner::Transport,
        });
        let target_base = 0xabc0_0000u64;
        let target_info = SegmentInfo {
            kind: SegmentKind::Memory,
            buffers: vec![
                SegmentBuffer {
                    base: target_base - 0x1000,
                    length: 8,
                    location: "cpu:0".to_string(),
                },
                SegmentBuffer {
                    base: target_base,
                    length: storage.len() as u64,
                    location: "cpu:0".to_string(),
                },
            ],
        };
        let mut out = vec![0u8; payload.len()];

        region
            .copy_target_to(
                &target_info,
                target_base + 16,
                out.as_mut_ptr(),
                out.len(),
                None,
            )
            .expect("target map should translate to local storage");

        assert_eq!(out, payload);
    }

    #[test]
    fn local_memory_state_does_not_release_segment_with_active_copy_instructions() {
        let transport = RecordingTransport::default();
        let primary = SegmentName::new("primary");
        let mut state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(128)
                .scratch_bytes(64)
                .alignment(8),
        )
        .expect("initial local memory registration should succeed");
        let segment = state
            .storage_segments()
            .into_iter()
            .find(|segment| segment.segment_name == primary)
            .expect("primary segment should be present");
        let target_info = SegmentInfo {
            kind: SegmentKind::Memory,
            buffers: segment
                .target_chunks
                .iter()
                .map(|chunk| SegmentBuffer {
                    base: chunk.target_offset,
                    length: chunk.length_bytes,
                    location: "cpu:0".to_string(),
                })
                .collect(),
        };
        let instructions = state
            .prepare_storage_copy_instructions(
                &primary,
                &target_info,
                segment.target_chunks[0].target_offset,
                8,
                transport.max_registration_bytes(),
            )
            .expect("copy instructions should keep the region alive");

        let error = state
            .remove_storage_segment(&transport, &primary)
            .expect_err("active copy instructions must block segment release");
        assert!(matches!(error, StoreError::InvalidState(_)));
        assert!(state.has_storage_segment(&primary));

        drop(instructions);
        state
            .remove_storage_segment(&transport, &primary)
            .expect("segment release should succeed after copy instructions drop");
        state
            .release_scratch(&transport)
            .expect("scratch release should succeed");
    }

    #[test]
    fn registered_region_register_rolls_back_allocations_on_transport_failures() {
        let adopt_failure = FailingTransport::adopt_failure();
        let error = RegisteredRegion::register(&adopt_failure, 64, "cpu:0", 8, PageMode::Default)
            .expect_err("adopt failures must roll back transport allocations");
        assert!(matches!(error, StoreError::Transport(_)));
        assert!(adopt_failure.inner.lock().allocations.is_empty());

        let register_failure = FailingTransport::register_failure();
        let error =
            RegisteredRegion::register(&register_failure, 64, "cpu:0", 8, PageMode::Default)
                .expect_err("register failures must roll back transport allocations");
        assert!(matches!(error, StoreError::Transport(_)));
        assert!(register_failure.inner.lock().allocations.is_empty());
    }

    #[test]
    fn transparent_hugepage_mode_keeps_non_host_transport_allocation() {
        let transport = RecordingTransport::default();
        let region = RegisteredRegion::register(&transport, 64, "gpu:0", 8, PageMode::Transparent)
            .expect("THP mode should allow non-host transport allocation");
        assert!(matches!(region.owner, RegionOwner::Transport));
        assert_eq!(region.capacity, 64);
        region.release(&transport).expect("region should release");
    }

    #[test]
    fn registered_region_startup_storage_uses_startup_batch_hook() {
        let transport = RecordingTransport::default();
        let region = RegisteredRegion::register_startup_storage(
            &transport,
            64,
            "cpu:0",
            8,
            PageMode::Default,
        )
        .expect("startup registration should succeed");
        let state = transport.inner.lock();
        assert_eq!(state.startup_batch_calls, 1);
        assert_eq!(state.startup_batch_entry_sizes, vec![64]);
        assert_eq!(state.register_calls, 0);
        drop(state);
        region
            .release(&transport)
            .expect("startup-registered region should release");
    }

    #[test]
    fn local_memory_state_registers_and_manages_segments() {
        let transport = RecordingTransport::default();
        let primary = SegmentName::new("primary");
        let mut state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(256)
                .scratch_bytes(128)
                .alignment(16)
                .reclaim_grace_ms(0),
        )
        .expect("initial local memory registration should succeed");

        assert!(state.has_storage_segment(&primary));
        let allocations = state
            .plan_scratch(&[1, 17])
            .expect("scratch planning should succeed");
        assert_eq!(allocations.len(), 2);
        assert_eq!((allocations[1].addr as usize) % 16, 0);
        assert!(
            state
                .storage_address(&primary, 32)
                .expect("storage address should resolve") as usize
                > 0
        );

        state
            .update_storage_state(&primary, SegmentLifecycleState::Draining)
            .expect("state transition should succeed");
        let info = state.storage_segments();
        assert_eq!(info.len(), 1);
        assert_eq!(info[0].state, SegmentLifecycleState::Draining);

        let extra = SegmentName::new("extra");
        state
            .add_storage_segment(
                &transport,
                StorageSegmentSpec {
                    segment_name: extra.clone(),
                    capacity_bytes: 64,
                    state: SegmentLifecycleState::Active,
                    tags: vec!["nvme".to_string()],
                    location: "cpu:0".to_string(),
                    alignment: 8,
                    page_mode: PageMode::Default,
                },
            )
            .expect("adding a second segment should succeed");
        assert!(state.has_storage_segment(&extra));
        state
            .remove_storage_segment(&transport, &extra)
            .expect("removing extra segment should succeed");
        assert!(!state.has_storage_segment(&extra));

        state
            .remove_storage_segment(&transport, &primary)
            .expect("removing primary segment should succeed");
        state
            .release_scratch(&transport)
            .expect("releasing scratch region should succeed");
        assert!(transport.inner.lock().registered.is_empty());
    }

    #[test]
    fn local_memory_state_splits_scratch_by_registration_limit() {
        let transport = RecordingTransport {
            max_registration_bytes: Some(64),
            ..RecordingTransport::default()
        };
        let primary = SegmentName::new("primary");
        let state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(0)
                .scratch_bytes(160)
                .alignment(8)
                .reclaim_grace_ms(0),
        )
        .expect("scratch registration should split by MR limit");

        let mut registered_sizes = transport
            .inner
            .lock()
            .registered
            .values()
            .copied()
            .collect::<Vec<_>>();
        registered_sizes.sort_unstable();
        assert_eq!(registered_sizes, vec![32, 64, 64]);
        assert!(state.plan_scratch(&[65]).is_err());
    }

    #[test]
    fn local_memory_state_reports_missing_and_duplicate_segments() {
        let transport = RecordingTransport::default();
        let primary = SegmentName::new("primary");
        let mut state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(64)
                .scratch_bytes(64)
                .alignment(8),
        )
        .expect("initial registration should succeed");

        let error = state
            .add_storage_segment(
                &transport,
                StorageSegmentSpec {
                    segment_name: primary.clone(),
                    capacity_bytes: 64,
                    state: SegmentLifecycleState::Active,
                    tags: Vec::new(),
                    location: "cpu:0".to_string(),
                    alignment: 8,
                    page_mode: PageMode::Default,
                },
            )
            .expect_err("duplicate segment names must be rejected");
        assert!(matches!(error, StoreError::Conflict(_)));

        let missing = SegmentName::new("missing");
        assert!(matches!(
            state.storage_address(&missing, 0),
            Err(StoreError::NotFound(_))
        ));
        assert!(matches!(
            state.update_storage_state(&missing, SegmentLifecycleState::Retired),
            Err(StoreError::NotFound(_))
        ));
        assert!(matches!(
            state.remove_storage_segment(&transport, &missing),
            Err(StoreError::NotFound(_))
        ));

        state
            .remove_storage_segment(&transport, &primary)
            .expect("cleanup should succeed");
        state
            .release_scratch(&transport)
            .expect("scratch cleanup should succeed");
    }

    #[test]
    fn local_memory_state_supports_scratch_only_registration() {
        let transport = RecordingTransport::default();
        let primary = SegmentName::new("primary");
        let state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(0)
                .scratch_bytes(128)
                .alignment(16),
        )
        .expect("scratch-only registration should succeed");

        assert!(!state.has_storage_segment(&primary));
        assert!(state.storage_segments().is_empty());
        assert!(matches!(
            state.storage_address(&primary, 0),
            Err(StoreError::NotFound(_))
        ));
        assert_eq!(
            state
                .plan_scratch(&[1, 17])
                .expect("scratch planning should still work")
                .len(),
            2
        );
        assert_eq!(transport.inner.lock().registered.len(), 1);

        state
            .release_scratch(&transport)
            .expect("scratch region should release cleanly");
        assert!(transport.inner.lock().registered.is_empty());
    }

    #[test]
    fn local_memory_state_tracks_live_scratch_reservations() {
        let transport = RecordingTransport::default();
        let primary = SegmentName::new("primary");
        let state = LocalMemoryState::register(
            &transport,
            &primary,
            &LocalMemoryConfig::new()
                .numa_aware(false)
                .storage_bytes(0)
                .scratch_bytes(64)
                .alignment(8),
        )
        .expect("scratch-only registration should succeed");

        let first = state
            .plan_scratch(&[32])
            .expect("first scratch reservation should succeed");
        let second = state
            .plan_scratch(&[32])
            .expect("second scratch reservation should use a different slot");
        assert_ne!(first[0].addr as usize, second[0].addr as usize);
        assert!(state.plan_scratch(&[8]).is_err());

        let second_addr = second[0].addr as usize;
        drop(second);
        let third = state
            .plan_scratch(&[32])
            .expect("released scratch slot should be reusable");
        assert_eq!(third[0].addr as usize, second_addr);

        drop(third);
        drop(first);
        state
            .release_scratch(&transport)
            .expect("scratch region should release cleanly");
    }

    #[test]
    fn noop_transport_smoke_contract_covers_stubbed_methods() {
        let transport = NoopTransport;
        assert!(matches!(
            transport.segment_name(),
            Err(StoreError::Unsupported(_))
        ));
        assert!(matches!(
            transport.rpc_server_address(),
            Err(StoreError::Unsupported(_))
        ));
        assert!(matches!(
            transport.open_segment("segment"),
            Err(StoreError::Unsupported(_))
        ));
        transport.close_segment(1).expect("close should be a no-op");
        assert!(matches!(
            transport.get_segment_info(1),
            Err(StoreError::Unsupported(_))
        ));
        assert!(matches!(
            transport.allocate_memory(16, "cpu:0"),
            Err(StoreError::Unsupported(_))
        ));
        transport
            .free_memory(std::ptr::null_mut())
            .expect("free should be a no-op");
        transport
            .register_memory(std::ptr::null_mut(), 0)
            .expect("register should be a no-op");
        transport
            .unregister_memory(std::ptr::null_mut(), 0)
            .expect("unregister should be a no-op");
        assert!(matches!(
            transport.allocate_batch(1),
            Err(StoreError::Unsupported(_))
        ));
        transport
            .free_batch(1)
            .expect("free batch should be a no-op");
        assert!(matches!(
            transport.submit(1, &[]),
            Err(StoreError::Unsupported(_))
        ));
        assert_eq!(
            transport
                .task_status(1, 0)
                .expect("task status should succeed")
                .status,
            TransferStatus::Completed
        );
        assert_eq!(
            transport
                .overall_status(1)
                .expect("overall status should succeed")
                .status,
            TransferStatus::Completed
        );
    }

    #[test]
    fn recording_transport_smoke_contract_covers_stubbed_methods() {
        let transport = RecordingTransport::default();
        assert_eq!(
            transport
                .segment_name()
                .expect("segment name should resolve"),
            "recording-segment"
        );
        assert_eq!(
            transport
                .rpc_server_address()
                .expect("rpc address should resolve"),
            ("127.0.0.1".to_string(), 0)
        );
        assert_eq!(
            transport
                .open_segment("segment")
                .expect("open should succeed"),
            1
        );
        transport.close_segment(1).expect("close should be a no-op");
        assert!(matches!(
            transport.get_segment_info(1),
            Err(StoreError::Unsupported(_))
        ));
        transport
            .adopt_local_memory(std::ptr::null_mut(), 0, "cpu:0")
            .expect("adopt should be a no-op");
        let addr = transport
            .allocate_memory(16, "cpu:0")
            .expect("allocation should succeed");
        transport
            .register_memory(addr, 16)
            .expect("register should succeed");
        let batch_id = transport.allocate_batch(1).expect("batch should allocate");
        transport
            .free_batch(batch_id)
            .expect("free batch should succeed");
        assert!(matches!(
            transport.submit(batch_id, &[]),
            Err(StoreError::Unsupported(_))
        ));
        assert_eq!(
            transport
                .task_status(batch_id, 0)
                .expect("task status should succeed")
                .status,
            TransferStatus::Completed
        );
        assert_eq!(
            transport
                .overall_status(batch_id)
                .expect("overall status should succeed")
                .status,
            TransferStatus::Completed
        );
        transport
            .unregister_memory(addr, 16)
            .expect("unregister should succeed");
        transport.free_memory(addr).expect("free should succeed");
    }

    #[test]
    fn recording_transport_unregister_surfaces_mismatch_and_missing_paths() {
        let transport = RecordingTransport::default();
        let addr = transport
            .allocate_memory(16, "cpu:0")
            .expect("allocation should succeed");
        transport
            .register_memory(addr, 16)
            .expect("register should succeed");
        transport.inner.lock().registered.insert(addr as usize, 8);
        assert!(matches!(
            transport.unregister_memory(addr, 16),
            Err(StoreError::Allocator(_))
        ));
        assert!(matches!(
            transport.unregister_memory(addr, 16),
            Err(StoreError::NotFound(_))
        ));
        transport.free_memory(addr).expect("free should succeed");
        assert!(matches!(
            transport.free_memory(addr),
            Err(StoreError::NotFound(_))
        ));
    }

    #[test]
    fn failing_transport_smoke_contract_covers_stubbed_methods() {
        let register_failure = FailingTransport::register_failure();
        assert!(matches!(
            register_failure.segment_name(),
            Err(StoreError::Unsupported(_))
        ));
        assert!(matches!(
            register_failure.rpc_server_address(),
            Err(StoreError::Unsupported(_))
        ));
        assert!(matches!(
            register_failure.open_segment("segment"),
            Err(StoreError::Unsupported(_))
        ));
        register_failure
            .close_segment(1)
            .expect("close should be a no-op");
        assert!(matches!(
            register_failure.get_segment_info(1),
            Err(StoreError::Unsupported(_))
        ));
        register_failure
            .adopt_local_memory(std::ptr::null_mut(), 0, "cpu:0")
            .expect("adopt should succeed when fail_adopt is disabled");
        let addr = register_failure
            .allocate_memory(16, "cpu:0")
            .expect("allocation should succeed");
        assert!(matches!(
            register_failure.register_memory(addr, 16),
            Err(StoreError::Transport(_))
        ));
        register_failure
            .unregister_memory(addr, 16)
            .expect("unregister should be a no-op");
        let batch_id = register_failure
            .allocate_batch(1)
            .expect("batch allocation should succeed");
        register_failure
            .free_batch(batch_id)
            .expect("free batch should succeed");
        assert!(matches!(
            register_failure.submit(batch_id, &[]),
            Err(StoreError::Unsupported(_))
        ));
        assert_eq!(
            register_failure
                .task_status(batch_id, 0)
                .expect("task status should succeed")
                .status,
            TransferStatus::Completed
        );
        assert_eq!(
            register_failure
                .overall_status(batch_id)
                .expect("overall status should succeed")
                .status,
            TransferStatus::Completed
        );
        register_failure
            .free_memory(addr)
            .expect("free should succeed after allocation");

        let adopt_failure = FailingTransport::adopt_failure();
        assert!(matches!(
            adopt_failure.adopt_local_memory(std::ptr::null_mut(), 0, "cpu:0"),
            Err(StoreError::Transport(_))
        ));
        adopt_failure
            .register_memory(std::ptr::null_mut(), 0)
            .expect("register should succeed when fail_register is disabled");
    }

    #[test]
    fn registered_region_plan_reports_checked_add_overflow() {
        let region = RegisteredRegion {
            base_addr: 0x1000,
            capacity: usize::MAX,
            alignment: 8,
            target_chunks: Vec::new(),
            owner: RegionOwner::Transport,
        };
        let error = region
            .plan(usize::MAX, 8)
            .expect_err("checked_add overflow must surface as allocator error");
        assert!(matches!(error, StoreError::Allocator(_)));
    }

    #[test]
    fn scratch_region_reserve_and_release_matches_reference_model() {
        fn ref_reserve(
            free_ranges: &mut Vec<(usize, usize)>,
            alignment: usize,
            length: usize,
        ) -> Option<(usize, usize)> {
            if length == 0 {
                return None;
            }
            let reserved_len = align_up(length, alignment);
            for idx in 0..free_ranges.len() {
                let (off, len) = free_ranges[idx];
                let start = align_up(off, alignment);
                let end = start.checked_add(reserved_len)?;
                let range_end = off.saturating_add(len);
                if end > range_end {
                    continue;
                }
                free_ranges.remove(idx);
                if start > off {
                    free_ranges.insert(idx, (off, start - off));
                }
                if end < range_end {
                    let pos = free_ranges
                        .iter()
                        .position(|&(o, _)| o > end)
                        .unwrap_or(free_ranges.len());
                    free_ranges.insert(pos, (end, range_end - end));
                }
                return Some((start, reserved_len));
            }
            None
        }

        fn ref_release(free_ranges: &mut Vec<(usize, usize)>, offset: usize, len: usize) {
            free_ranges.push((offset, len));
            free_ranges.sort_by_key(|&(o, _)| o);
            let mut merged: Vec<(usize, usize)> = Vec::with_capacity(free_ranges.len());
            for (o, l) in free_ranges.drain(..) {
                if let Some(prev) = merged.last_mut() {
                    let prev_end = prev.0.saturating_add(prev.1);
                    if prev_end >= o {
                        let end = o.saturating_add(l);
                        prev.1 = prev_end.max(end).saturating_sub(prev.0);
                        continue;
                    }
                }
                merged.push((o, l));
            }
            *free_ranges = merged;
        }

        for &alignment in &[1usize, 8, 64] {
            let capacity = 4096;
            let region = RegisteredRegion {
                base_addr: 0x10_0000,
                capacity,
                alignment,
                target_chunks: Vec::new(),
                owner: RegionOwner::Transport,
            };
            let mut actual = super::ScratchRegionState::new(capacity);
            let mut reference = vec![(0usize, capacity)];
            let mut live_actual = Vec::new();
            let mut live_ref = Vec::new();

            let mut rng: u64 = 0x9e37_79b9_7f4a_7c15 ^ (alignment as u64);
            let mut next_u64 = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };

            for _ in 0..800 {
                let do_release = !live_actual.is_empty() && (next_u64() % 3 == 0);
                if do_release {
                    let pick = (next_u64() as usize) % live_actual.len();
                    let res = live_actual.swap_remove(pick);
                    let (off, len) = live_ref.swap_remove(pick);
                    actual.release(res);
                    ref_release(&mut reference, off, len);
                } else {
                    let req = ((next_u64() as usize) % 256) + 1;
                    let a_res = actual.reserve(&region, 0, req).ok();
                    let r_res = ref_reserve(&mut reference, alignment, req);
                    match (a_res, r_res) {
                        (Some((alloc, res)), Some((off, len))) => {
                            assert_eq!(alloc.addr as usize, region.base_addr + off);
                            assert_eq!(res.offset, off);
                            assert_eq!(res.len, len);
                            live_actual.push(res);
                            live_ref.push((off, len));
                        }
                        (None, None) => {}
                        (a, r) => panic!("reserve mismatch: actual={a:?} ref={r:?}"),
                    }
                }
                let actual_ranges: Vec<(usize, usize)> = actual
                    .free_ranges
                    .iter()
                    .into_iter()
                    .map(|r| (r.offset, r.len))
                    .collect();
                assert_eq!(actual_ranges, reference);
            }

            while !live_actual.is_empty() {
                let pick = (next_u64() as usize) % live_actual.len();
                let res = live_actual.swap_remove(pick);
                let (off, len) = live_ref.swap_remove(pick);
                actual.release(res);
                ref_release(&mut reference, off, len);
            }
            let actual_ranges: Vec<(usize, usize)> = actual
                .free_ranges
                .iter()
                .into_iter()
                .map(|r| (r.offset, r.len))
                .collect();
            assert_eq!(actual_ranges, vec![(0, capacity)]);
        }
    }

    #[test]
    fn scratch_region_release_preserves_overflowing_span_without_truncation() {
        let mut state = super::ScratchRegionState::new(0);
        state.release(super::ScratchRegionReservation {
            region_index: 0,
            offset: usize::MAX - 5,
            len: 10,
        });
        let ranges = state.free_ranges.iter();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].offset, usize::MAX - 5);
        assert_eq!(ranges[0].len, 10);

        let mut at_max = super::ScratchRegionState::new(0);
        at_max.release(super::ScratchRegionReservation {
            region_index: 0,
            offset: usize::MAX,
            len: 10,
        });
        let at_max_ranges = at_max.free_ranges.iter();
        assert_eq!(at_max_ranges.len(), 1);
        assert_eq!(at_max_ranges[0].offset, usize::MAX);
        assert_eq!(at_max_ranges[0].len, 10);
    }

    #[test]
    fn scratch_region_btree_matches_reference_under_deep_multi_leaf_churn() {
        fn ref_reserve(
            free_ranges: &mut Vec<(usize, usize)>,
            alignment: usize,
            length: usize,
        ) -> Option<(usize, usize)> {
            if length == 0 {
                return None;
            }
            let reserved_len = align_up(length, alignment);
            for idx in 0..free_ranges.len() {
                let (off, len) = free_ranges[idx];
                let start = align_up(off, alignment);
                let end = start.checked_add(reserved_len)?;
                let range_end = off.saturating_add(len);
                if end > range_end {
                    continue;
                }
                free_ranges.remove(idx);
                if start > off {
                    free_ranges.insert(idx, (off, start - off));
                }
                if end < range_end {
                    let pos = free_ranges
                        .iter()
                        .position(|&(o, _)| o > end)
                        .unwrap_or(free_ranges.len());
                    free_ranges.insert(pos, (end, range_end - end));
                }
                return Some((start, reserved_len));
            }
            None
        }

        fn ref_release(free_ranges: &mut Vec<(usize, usize)>, offset: usize, len: usize) {
            if len == 0 {
                return;
            }
            free_ranges.push((offset, len));
            free_ranges.sort_by_key(|&(o, _)| o);
            let mut merged: Vec<(usize, usize)> = Vec::with_capacity(free_ranges.len());
            for (o, l) in free_ranges.drain(..) {
                if let Some(prev) = merged.last_mut() {
                    let prev_end = prev.0.saturating_add(prev.1);
                    if prev_end >= o {
                        let end = o.saturating_add(l);
                        prev.1 = prev_end.max(end).saturating_sub(prev.0);
                        continue;
                    }
                }
                merged.push((o, l));
            }
            *free_ranges = merged;
        }

        let capacity = 512 * 1024;
        let alignment = 64;
        let region = RegisteredRegion {
            base_addr: 0x20_0000,
            capacity,
            alignment,
            target_chunks: Vec::new(),
            owner: RegionOwner::Transport,
        };
        let mut actual = super::ScratchRegionState::with_alignment(capacity, alignment);
        let mut reference = vec![(0usize, capacity)];
        let mut live_actual = Vec::new();
        let mut live_ref = Vec::new();

        // Pre-fragment into 4,096 non-adjacent 64B holes + 256 KiB tail to trigger Indexed tier.
        let slots = capacity / alignment;
        let mut all_slots = Vec::with_capacity(slots);
        for _ in 0..slots {
            let (_, res) = actual.reserve(&region, 0, alignment).unwrap();
            let (off, len) = ref_reserve(&mut reference, alignment, alignment).unwrap();
            all_slots.push((res, (off, len)));
        }
        for (idx, (res, (off, len))) in all_slots.into_iter().enumerate() {
            if idx % 2 == 0 {
                live_actual.push(res);
                live_ref.push((off, len));
            } else {
                actual.release(res);
                ref_release(&mut reference, off, len);
            }
        }
        assert_eq!(actual.free_ranges.iter().len(), slots / 2);

        let mut rng: u64 = 0x517c_c1b7_2722_0a95;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for step in 0..4_000 {
            let release_bias = if live_actual.len() > 512 { 3 } else { 2 };
            if !live_actual.is_empty() && (next_u64() % release_bias == 0) {
                let pick = (next_u64() as usize) % live_actual.len();
                let res = live_actual.swap_remove(pick);
                let (off, len) = live_ref.swap_remove(pick);
                actual.release(res);
                ref_release(&mut reference, off, len);
            } else {
                let req = ((next_u64() as usize) % 512) + 1;
                let a_res = actual.reserve(&region, 0, req).ok();
                let r_res = ref_reserve(&mut reference, alignment, req);
                match (a_res, r_res) {
                    (Some((alloc, res)), Some((off, len))) => {
                        assert_eq!(alloc.addr as usize, region.base_addr + off);
                        assert_eq!((res.offset, res.len), (off, len));
                        live_actual.push(res);
                        live_ref.push((off, len));
                    }
                    (None, None) => {}
                    (a, r) => panic!("step {step} mismatch: actual={a:?} ref={r:?}"),
                }
            }
            if step % 16 == 0 {
                let actual_ranges: Vec<(usize, usize)> = actual
                    .free_ranges
                    .iter()
                    .into_iter()
                    .map(|r| (r.offset, r.len))
                    .collect();
                assert_eq!(actual_ranges, reference);
                let ref_free_bytes: usize = reference.iter().map(|(_, len)| *len).sum();
                let ref_max_len: usize = reference.iter().map(|(_, len)| *len).max().unwrap_or(0);
                assert_eq!(actual.free_bytes(), ref_free_bytes);
                assert_eq!(actual.max_free_len(), ref_max_len);
            }
        }

        // Drain everything and verify demotion back to a single coalesced range.
        while !live_actual.is_empty() {
            let pick = (next_u64() as usize) % live_actual.len();
            let res = live_actual.swap_remove(pick);
            let (off, len) = live_ref.swap_remove(pick);
            actual.release(res);
            ref_release(&mut reference, off, len);
        }
        let actual_ranges: Vec<(usize, usize)> = actual
            .free_ranges
            .iter()
            .into_iter()
            .map(|r| (r.offset, r.len))
            .collect();
        assert_eq!(actual_ranges, vec![(0, capacity)]);
        assert_eq!(actual.free_bytes(), capacity);
        assert_eq!(actual.max_free_len(), capacity);
    }

    #[test]
    fn scratch_waiter_notification_tracks_min_threshold_and_clears() {
        let transport = RecordingTransport::default();
        let config = LocalMemoryConfig::new()
            .numa_aware(false)
            .storage_bytes(0)
            .scratch_bytes(256)
            .alignment(16);
        let state = Arc::new(
            LocalMemoryState::register(&transport, &SegmentName::new("waiter-notify"), &config)
                .expect("scratch-only state should register"),
        );

        let held_all = state.plan_scratch(&[256]).unwrap();
        assert!(!state.scratch.state.lock().should_notify_waiters());

        let waiter = state.scratch_waiter(128).unwrap();
        let handle = std::thread::spawn(move || {
            waiter.wait_until(std::time::Instant::now() + std::time::Duration::from_secs(2));
        });

        let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while state.scratch.state.lock().waiters.is_empty() {
            assert!(std::time::Instant::now() < wait_deadline);
            std::thread::yield_now();
        }
        assert_eq!(state.scratch.state.lock().min_waiter_bytes, 128);

        // Releasing a smaller range than min_waiter_bytes must not wake waiters.
        drop(held_all);
        let small = state.plan_scratch(&[192]).unwrap();
        let medium = state.plan_scratch(&[64]).unwrap();
        drop(medium);
        assert!(!state.scratch.state.lock().should_notify_waiters());

        // Releasing enough to satisfy 128 bytes wakes the waiter cleanly.
        drop(small);
        handle.join().expect("waiter thread should join");
        assert!(state.scratch.state.lock().waiters.is_empty());
        assert!(!state.scratch.state.lock().should_notify_waiters());

        let full = state.plan_scratch(&[256]).unwrap();
        drop(full);
        drop(state);
        let _ = transport;
    }

    #[test]
    fn scratch_indexed_unaligned_class_head_does_not_skip_aligned_fit() {
        let alignment = 64;
        // Sub-case 1: larger tail exists at 68,672 -> must pick exact first-fit 2,112, not 68,672.
        // Sub-case 2: no larger tail -> must still find 2,112 instead of failing with exhaustion.
        for has_tail in [true, false] {
            let capacity = if has_tail { 256 * 1024 } else { 68_672 };
            let region = RegisteredRegion {
                base_addr: 0x30_0000,
                capacity,
                alignment,
                target_chunks: Vec::new(),
                owner: RegionOwner::Transport,
            };
            let mut state = super::ScratchRegionState::with_alignment(capacity, alignment);

            // Carve an isolated [64, 1024) gap guarded by aligned [0, 64) and [1024, 2048).
            let (_, guard_lo) = state.reserve(&region, 0, 64).unwrap();
            assert_eq!(guard_lo.offset, 0);
            let (_, gap_slot) = state.reserve(&region, 0, 960).unwrap();
            assert_eq!(gap_slot.offset, 64);
            let (_, guard_hi) = state.reserve(&region, 0, 1024).unwrap();
            assert_eq!(guard_hi.offset, 1024);

            // Carve 65 aligned 960B free ranges in class 79 (floor=960, width=64 == alignment),
            // each separated by a 64B guard, starting at offset 2112 (so [2048, 2112) is guard).
            let (_, first_guard) = state.reserve(&region, 0, 64).unwrap();
            assert_eq!(first_guard.offset, 2048);
            let mut blocks = Vec::with_capacity(130);
            for _ in 0..65 {
                let (_, slot) = state.reserve(&region, 0, 960).unwrap();
                blocks.push(slot);
                let (_, sep) = state.reserve(&region, 0, 64).unwrap();
                blocks.push(sep);
            }
            assert_eq!(blocks[0].offset, 2112);
            for idx in (0..blocks.len()).step_by(2) {
                let res = blocks[idx];
                state.release(res);
            }

            // Release an unaligned 959B span at offset 65 (fills [65, 1024), class 79, width 64 == alignment).
            // Aligning 65 up to 128 needs 1088 > 1024, so (65, 959) does not fit 960 bytes.
            state.release(super::ScratchRegionReservation {
                region_index: 0,
                offset: 65,
                len: 959,
            });

            // Exact first-fit-by-offset must scan past the unaligned class head at 65 and pick 2112.
            let (alloc, res) = state
                .reserve(&region, 0, 960)
                .expect("aligned 960B range at offset 2112 should be selected");
            assert_eq!(alloc.addr as usize, region.base_addr + 2112);
            assert_eq!((res.offset, res.len), (2112, 960));
            let _ = (guard_lo, gap_slot, guard_hi, first_guard);
        }
    }

    #[test]
    fn plan_scratch_prefix_and_batch_match_plan_scratch_semantics() {
        let transport = RecordingTransport::default();
        let config = LocalMemoryConfig::new()
            .numa_aware(false)
            .storage_bytes(0)
            .scratch_bytes(128)
            .alignment(16);
        let state = LocalMemoryState::register(
            &transport,
            &SegmentName::new("scratch-prefix-test"),
            &config,
        )
        .expect("scratch-only state should register");

        assert!(state
            .plan_scratch_prefix(std::iter::empty())
            .unwrap()
            .is_none());
        assert!(state.plan_scratch_prefix([256usize, 16]).unwrap().is_none());
        assert!(state.plan_scratch_prefix([0usize, 16]).unwrap().is_none());
        assert!(state.scratch_waiter(0).is_none());
        assert!(state.scratch_waiter(129).is_none());
        let busy = state.plan_scratch(&[16]).unwrap();
        let shared = state.plan_scratch_prefix([16; 8]).unwrap().unwrap();
        assert_eq!(shared.len(), 4);
        let other = state.plan_scratch_prefix([16; 3]).unwrap().unwrap();
        assert_eq!(other.len(), 2);
        let last = state.plan_scratch_prefix([16]).unwrap().unwrap();
        drop((shared, other, last));
        let large = state.plan_scratch_prefix([96]).unwrap().unwrap();
        assert_eq!(large.len(), 1);
        drop((large, busy));
        let exclusive = state.plan_scratch_prefix([16; 8]).unwrap().unwrap();
        assert_eq!(exclusive.len(), 8);
        drop(exclusive);
        let held = state.plan_scratch(&[128]).unwrap();
        let waiter = state.scratch_waiter(64).unwrap();
        drop(held);
        // A release before the waiter starts must not be lost.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        waiter.wait_until(deadline);
        assert!(std::time::Instant::now() < deadline);

        let prefix = state
            .plan_scratch_prefix([20usize, 25, 32, 17, 16])
            .unwrap()
            .expect("first 4 items should fit");
        assert_eq!(prefix.len(), 4);
        let prefix_addrs: Vec<usize> = prefix.iter().map(|a| a.addr as usize).collect();
        drop(prefix);

        let direct = state.plan_scratch(&[20, 25, 32, 17]).unwrap();
        let direct_addrs: Vec<usize> = direct.iter().map(|a| a.addr as usize).collect();
        assert_eq!(prefix_addrs, direct_addrs);
        drop(direct);

        assert!(matches!(
            state.plan_scratch_batch([Some(256), Some(16)]),
            Err(StoreError::Allocator(_))
        ));

        let (accepted, scratch) = state.plan_scratch_batch([None, Some(256)]).unwrap();
        assert_eq!(accepted, 1);
        assert!(scratch.is_none());

        // Verify lazy short-circuiting: on a 128B scratch window with 1,000 x 128B items,
        // plan_scratch_batch must pull only 2 items (item 0 fits, item 1 stops immediately).
        let mut pulled = 0usize;
        let (accepted, scratch) = state
            .plan_scratch_batch((0..1000).map(|_| {
                pulled += 1;
                Some(128)
            }))
            .unwrap();
        assert_eq!(accepted, 1);
        assert_eq!(pulled, 2);
        assert_eq!(scratch.expect("one 128B slot").len(), 1);

        let (accepted, scratch) = state
            .plan_scratch_batch([None, Some(64), None, Some(64), Some(16)])
            .unwrap();
        assert_eq!(accepted, 4);
        let scratch = scratch.expect("two 64-byte scratch allocations should exist");
        assert_eq!(scratch.len(), 2);
        drop(scratch);

        let full = state.plan_scratch(&[128]).expect("full capacity recovered");
        assert_eq!(full.len(), 1);
    }

    #[test]
    fn scratch_prefix_is_safe_under_concurrent_threads() {
        let transport = RecordingTransport::default();
        let config = LocalMemoryConfig::new()
            .numa_aware(false)
            .storage_bytes(0)
            .scratch_bytes(1024)
            .alignment(64);
        let state = Arc::new(
            LocalMemoryState::register(
                &transport,
                &SegmentName::new("scratch-concurrent-test"),
                &config,
            )
            .expect("scratch-only state should register"),
        );
        // Tracks every concurrently held [start, end) range across all threads.
        let active_ranges: Arc<Mutex<BTreeMap<usize, usize>>> =
            Arc::new(Mutex::new(BTreeMap::new()));

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let state = Arc::clone(&state);
                let active_ranges = Arc::clone(&active_ranges);
                scope.spawn(move || {
                    for _ in 0..100 {
                        if let Some(res) = state
                            .plan_scratch_prefix([64usize; 4])
                            .expect("concurrent prefix should not error")
                        {
                            let starts: Vec<usize> =
                                res.iter().map(|a| a.addr as usize).collect();
                            {
                                let mut active = active_ranges.lock();
                                for &start in &starts {
                                    let end = start + 64;
                                    if let Some((&prev_start, &prev_end)) =
                                        active.range(..=start).next_back()
                                    {
                                        assert!(
                                            prev_end <= start,
                                            "cross-thread overlap: [{prev_start:#x}, {prev_end:#x}) vs [{start:#x}, {end:#x})"
                                        );
                                    }
                                    if let Some((&next_start, &next_end)) =
                                        active.range(start..).next()
                                    {
                                        assert!(
                                            end <= next_start,
                                            "cross-thread overlap: [{start:#x}, {end:#x}) vs [{next_start:#x}, {next_end:#x})"
                                        );
                                    }
                                    active.insert(start, end);
                                }
                            }
                            std::thread::yield_now();
                            {
                                let mut active = active_ranges.lock();
                                for &start in &starts {
                                    assert_eq!(active.remove(&start), Some(start + 64));
                                }
                            }
                        }
                    }
                });
            }
        });

        assert!(active_ranges.lock().is_empty());
        let full = state
            .plan_scratch(&[1024])
            .expect("full capacity recovered");
        assert_eq!(full.len(), 1);
    }

    #[test]
    fn hugepage_allocator_rejects_invalid_inputs_before_syscall() {
        let hugepage = HugePageConfig::new(2 * 1024 * 1024).expect("2MB hugepage should resolve");

        let error = allocate_hugepage_region(0, 64, "cpu:0", hugepage)
            .expect_err("zero-sized hugepage allocation must fail");
        assert!(matches!(error, StoreError::Allocator(_)));

        let error = allocate_hugepage_region(4096, 64, "gpu:0", hugepage)
            .expect_err("non-cpu hugepage allocation must fail");
        assert!(matches!(error, StoreError::Unsupported(_)));
    }

    #[test]
    fn hugepage_allocator_surfaces_kernel_result_without_hidden_branches() {
        let hugepage = HugePageConfig::new(2 * 1024 * 1024).expect("2MB hugepage should resolve");
        let result = allocate_hugepage_region(4096, 64, "cpu:0", hugepage);
        #[cfg(not(target_os = "linux"))]
        {
            assert!(matches!(result, Err(StoreError::Unsupported(_))));
        }
        #[cfg(target_os = "linux")]
        {
            if hugepages_available(hugepage.bytes()) {
                let (base, mapped_len, owner) =
                    result.expect("hugetlb mmap should succeed when pages are available");
                assert_eq!(mapped_len, hugepage.bytes());
                owner
                    .release(&NoopTransport, base)
                    .expect("hugetlb region should unmap cleanly");
            } else {
                assert!(matches!(result, Err(StoreError::Allocator(_))));
            }

            let one_gb =
                HugePageConfig::new(1024 * 1024 * 1024).expect("1GB hugepage should resolve");
            let half_gb =
                HugePageConfig::new(512 * 1024 * 1024).expect("512MB hugepage should resolve");
            assert_eq!(hugepage_map_flag(hugepage), libc::MAP_HUGE_2MB);
            assert_eq!(hugepage_map_flag(half_gb), libc::MAP_HUGE_512MB);
            assert_eq!(hugepage_map_flag(one_gb), libc::MAP_HUGE_1GB);
            assert!(matches!(
                free_hugepage_region(std::ptr::dangling_mut::<c_void>(), 4096),
                Err(StoreError::Allocator(_))
            ));
        }
    }
}
