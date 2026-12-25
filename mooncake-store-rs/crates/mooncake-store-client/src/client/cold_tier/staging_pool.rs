use std::sync::Arc;
use std::time::{Duration, Instant};

use mooncake_store_core::{SegmentName, SegmentTargetChunk, StoreError};
use mooncake_store_transport_core::StoreTransport;
use parking_lot::{Condvar, Mutex};
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub(in super::super) struct StagingPoolUtilization {
    pub cursor: u64,
    pub capacity: u64,
    pub free_span_count: usize,
    pub free_span_bytes: u64,
    pub used_bytes: u64,
    pub used_pct: f64,
}

type Result<T> = std::result::Result<T, StoreError>;

const ALLOC_ALIGNMENT: u64 = 4096;

fn align_up(value: u64, alignment: u64) -> Option<u64> {
    value
        .checked_add(alignment.checked_sub(1)?)
        .map(|aligned| aligned & !(alignment - 1))
}

#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
struct FreeSpan {
    offset: u64,
    length: u64,
}

#[derive(Debug, Default)]
struct StagingAllocatorState {
    cursor: u64,
    free_spans: Vec<FreeSpan>,
    #[cfg(test)]
    blocked_waiters: usize,
}

impl StagingAllocatorState {
    fn utilization(&self, capacity: u64) -> StagingPoolUtilization {
        let free_span_count = self.free_spans.len();
        let free_span_bytes: u64 = self.free_spans.iter().map(|s| s.length).sum();
        let used_bytes = self.cursor.saturating_sub(free_span_bytes);
        let used_pct = if capacity > 0 {
            (used_bytes as f64 / capacity as f64) * 100.0
        } else {
            0.0
        };
        StagingPoolUtilization {
            cursor: self.cursor,
            capacity,
            free_span_count,
            free_span_bytes,
            used_bytes,
            used_pct,
        }
    }

    fn allocate(&mut self, capacity: u64, alloc_len: u64) -> Option<u64> {
        if let Some(idx) = self
            .free_spans
            .iter()
            .position(|span| span.length >= alloc_len)
        {
            let offset = self.free_spans[idx].offset;
            if self.free_spans[idx].length > alloc_len {
                self.free_spans[idx].offset += alloc_len;
                self.free_spans[idx].length -= alloc_len;
            } else {
                self.free_spans.remove(idx);
            }
            return Some(offset);
        }

        let next_cursor = self.cursor.checked_add(alloc_len)?;
        if next_cursor <= capacity {
            let offset = self.cursor;
            self.cursor = next_cursor;
            return Some(offset);
        }

        None
    }

    /// Returns an owned allocation `[offset, offset + alloc_len)` back to the pool.
    ///
    /// Precondition: the caller must only release disjoint, currently-allocated spans
    /// produced by [`Self::allocate`]; coalescing merges adjacent or overlapping ranges
    /// and does not guard against double-free.
    fn release(&mut self, offset: u64, alloc_len: u64) {
        if alloc_len == 0 {
            return;
        }
        self.free_spans.push(FreeSpan {
            offset,
            length: alloc_len,
        });
        Self::coalesce(&mut self.free_spans);
        while let Some(last) = self.free_spans.last() {
            if last.offset.saturating_add(last.length) == self.cursor {
                self.cursor = last.offset;
                self.free_spans.pop();
            } else {
                break;
            }
        }
    }

    fn coalesce(spans: &mut Vec<FreeSpan>) {
        if spans.len() < 2 {
            return;
        }
        spans.sort_by_key(|s| s.offset);
        let mut write = 0usize;
        for read in 1..spans.len() {
            let prev_end = spans[write].offset.saturating_add(spans[write].length);
            let next = &spans[read];
            if prev_end >= next.offset {
                let next_end = next.offset.saturating_add(next.length);
                spans[write].length = prev_end.max(next_end) - spans[write].offset;
            } else {
                write += 1;
                spans.swap(write, read);
            }
        }
        spans.truncate(write + 1);
    }
}

pub(in super::super) struct ColdRestoreStagingPool {
    base_addr: usize,
    capacity: u64,
    allocator: Mutex<StagingAllocatorState>,
    space_available: Condvar,
    #[cfg(test)]
    waiter_registered: Condvar,
    segment_name: SegmentName,
    target_chunks: Vec<SegmentTargetChunk>,
    transport_endpoint: Option<String>,
    transport_segment_descriptor: Option<String>,
    transport: Arc<dyn StoreTransport>,
}

pub(in super::super) struct StagingSlot {
    pool: Arc<ColdRestoreStagingPool>,
    pub addr: *mut u8,
    #[allow(dead_code)]
    pub len: usize,
    pub segment_name: SegmentName,
    pub offset: u64,
    alloc_len: u64,
}

unsafe impl Send for StagingSlot {}

impl StagingSlot {
    pub(in super::super) fn io_len(&self) -> usize {
        self.alloc_len as usize
    }
}

impl Drop for StagingSlot {
    fn drop(&mut self) {
        self.pool.release(self.offset, self.alloc_len);
    }
}

pub(in super::super) struct StagingPoolInitParams {
    pub transport: Arc<dyn StoreTransport>,
    pub total_bytes: usize,
}

impl ColdRestoreStagingPool {
    pub(in super::super) fn new(params: StagingPoolInitParams) -> Result<Arc<Self>> {
        let capacity = params.total_bytes.max(ALLOC_ALIGNMENT as usize);
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                capacity,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(StoreError::Allocator(format!(
                "staging pool mmap failed: size={capacity}: {}",
                std::io::Error::last_os_error()
            )));
        }

        if let Err(error) = params.transport.register_memory(base, capacity) {
            unsafe { libc::munmap(base, capacity) };
            return Err(error);
        }

        if let Err(error) = params
            .transport
            .adopt_local_memory(base, capacity, "staging_pool")
        {
            warn!(?error, "staging pool adopt_local_memory failed");
        }

        let base_addr = base as usize;
        let target_chunks = match crate::transport::registration_chunks(
            base,
            capacity,
            params.transport.max_registration_bytes(),
        )
        .and_then(|chunks| {
            chunks
                .into_iter()
                .map(|(chunk_addr, chunk_len)| {
                    let chunk_base = chunk_addr as usize;
                    let logical_offset = chunk_base.checked_sub(base_addr).ok_or_else(|| {
                        StoreError::Allocator(
                            "staging registration chunk precedes region base".to_string(),
                        )
                    })?;
                    Ok(SegmentTargetChunk {
                        logical_offset: logical_offset as u64,
                        target_offset: chunk_base as u64,
                        length_bytes: chunk_len as u64,
                    })
                })
                .collect::<Result<Vec<_>>>()
        }) {
            Ok(target_chunks) => target_chunks,
            Err(error) => {
                let _ = params.transport.unregister_memory(base, capacity);
                unsafe { libc::munmap(base, capacity) };
                return Err(error);
            }
        };
        let transport_endpoint = params
            .transport
            .segment_name()
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let transport_segment_descriptor =
            params.transport.local_segment_descriptor().ok().flatten();
        let segment_name = SegmentName::new("__staging_cold_restore__");

        info!(
            capacity,
            base_addr = base as usize,
            target_chunks = target_chunks.len(),
            transport_endpoint = transport_endpoint.as_deref().unwrap_or(""),
            "cold restore staging pool initialized"
        );

        Ok(Arc::new(Self {
            base_addr: base as usize,
            capacity: capacity as u64,
            allocator: Mutex::new(StagingAllocatorState::default()),
            space_available: Condvar::new(),
            #[cfg(test)]
            waiter_registered: Condvar::new(),
            segment_name,
            target_chunks,
            transport_endpoint,
            transport_segment_descriptor,
            transport: params.transport,
        }))
    }

    pub(in super::super) fn utilization(&self) -> StagingPoolUtilization {
        self.allocator.lock().utilization(self.capacity)
    }

    fn checked_alloc_len(&self, needed_bytes: usize) -> Option<u64> {
        if needed_bytes == 0 {
            warn!("staging allocation length must be greater than zero");
            return None;
        }
        let Some(alloc_len) = align_up(needed_bytes as u64, ALLOC_ALIGNMENT) else {
            warn!(needed_bytes, "staging allocation length overflow");
            return None;
        };
        if alloc_len > self.capacity {
            warn!(
                needed_bytes,
                capacity = self.capacity,
                "staging allocation exceeds capacity"
            );
            return None;
        }
        Some(alloc_len)
    }

    pub(in super::super) fn try_allocate(
        self: &Arc<Self>,
        needed_bytes: usize,
    ) -> Option<StagingSlot> {
        let alloc_len = self.checked_alloc_len(needed_bytes)?;

        let mut allocator = self.allocator.lock();
        if let Some(offset) = allocator.allocate(self.capacity, alloc_len) {
            drop(allocator);
            return Some(self.build_slot(offset, needed_bytes, alloc_len));
        }

        let util = allocator.utilization(self.capacity);
        drop(allocator);
        warn!(
            needed_bytes,
            alloc_len,
            cursor = util.cursor,
            capacity = util.capacity,
            free_span_count = util.free_span_count,
            free_span_bytes = util.free_span_bytes,
            used_bytes = util.used_bytes,
            used_pct = format_args!("{:.1}", util.used_pct),
            "staging pool exhausted"
        );
        None
    }

    pub(in super::super) fn allocate_blocking(
        self: &Arc<Self>,
        needed_bytes: usize,
        timeout: Duration,
    ) -> Option<StagingSlot> {
        let alloc_len = self.checked_alloc_len(needed_bytes)?;

        let t_start = Instant::now();
        let deadline = t_start.checked_add(timeout);
        let mut waited = false;
        let mut allocator = self.allocator.lock();
        loop {
            if let Some(offset) = allocator.allocate(self.capacity, alloc_len) {
                drop(allocator);
                if waited {
                    info!(
                        needed_bytes,
                        wait_ms = t_start.elapsed().as_millis() as u64,
                        "staging pool allocation waited for returned slot"
                    );
                }
                return Some(self.build_slot(offset, needed_bytes, alloc_len));
            }

            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let util = allocator.utilization(self.capacity);
                    drop(allocator);
                    warn!(
                        needed_bytes,
                        alloc_len,
                        timeout_ms = timeout.as_millis() as u64,
                        wait_ms = t_start.elapsed().as_millis() as u64,
                        cursor = util.cursor,
                        capacity = util.capacity,
                        free_span_count = util.free_span_count,
                        free_span_bytes = util.free_span_bytes,
                        used_bytes = util.used_bytes,
                        used_pct = format_args!("{:.1}", util.used_pct),
                        "staging pool allocation timed out"
                    );
                    return None;
                }
                waited = true;
                self.wait_for_space(&mut allocator, Some(remaining));
            } else {
                waited = true;
                self.wait_for_space(&mut allocator, None);
            }
        }
    }

    fn wait_for_space(
        &self,
        allocator: &mut parking_lot::MutexGuard<'_, StagingAllocatorState>,
        remaining: Option<Duration>,
    ) {
        #[cfg(test)]
        {
            allocator.blocked_waiters += 1;
            self.waiter_registered.notify_all();
        }
        match remaining {
            Some(duration) => {
                self.space_available.wait_for(allocator, duration);
            }
            None => {
                self.space_available.wait(allocator);
            }
        }
        #[cfg(test)]
        {
            allocator.blocked_waiters -= 1;
        }
    }

    #[cfg(test)]
    fn wait_for_blocked_waiters(&self, expected: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut allocator = self.allocator.lock();
        while allocator.blocked_waiters < expected {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {expected} blocked waiters (observed {})",
                allocator.blocked_waiters
            );
            self.waiter_registered.wait_for(&mut allocator, remaining);
        }
    }

    fn build_slot(
        self: &Arc<Self>,
        offset: u64,
        needed_bytes: usize,
        alloc_len: u64,
    ) -> StagingSlot {
        let addr = (self.base_addr + offset as usize) as *mut u8;
        StagingSlot {
            pool: Arc::clone(self),
            addr,
            len: needed_bytes,
            segment_name: self.segment_name.clone(),
            offset,
            alloc_len,
        }
    }

    fn release(&self, offset: u64, alloc_len: u64) {
        if alloc_len == 0 {
            return;
        }
        let util = {
            let mut allocator = self.allocator.lock();
            allocator.release(offset, alloc_len);
            allocator.utilization(self.capacity)
        };
        self.space_available.notify_all();
        info!(
            offset,
            alloc_len,
            free_span_count = util.free_span_count,
            free_span_bytes = util.free_span_bytes,
            used_bytes = util.used_bytes,
            used_pct = format_args!("{:.1}", util.used_pct),
            capacity = util.capacity,
            "staging slot returned to pool"
        );
    }

    pub(in super::super) fn target_chunks(&self) -> &[SegmentTargetChunk] {
        &self.target_chunks
    }

    pub(in super::super) fn transport_endpoint(&self) -> Option<&str> {
        self.transport_endpoint.as_deref()
    }

    pub(in super::super) fn transport_segment_descriptor(&self) -> Option<&str> {
        self.transport_segment_descriptor.as_deref()
    }
}

impl Drop for ColdRestoreStagingPool {
    fn drop(&mut self) {
        info!(
            base_addr = self.base_addr,
            capacity = self.capacity,
            "cold restore staging pool shutting down"
        );
        let addr = self.base_addr as *mut libc::c_void;
        if let Err(error) = self
            .transport
            .unregister_memory(addr, self.capacity as usize)
        {
            warn!(?error, "cold restore staging pool unregister_memory failed");
        }
        unsafe {
            libc::munmap(addr, self.capacity as usize);
        }
    }
}

unsafe impl Send for ColdRestoreStagingPool {}
unsafe impl Sync for ColdRestoreStagingPool {}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_test_utils::transport::TestTransport;

    const WAIT_WATCHDOG: Duration = Duration::from_secs(5);
    const BLOCKING_ALLOC_TIMEOUT: Duration = Duration::from_secs(15);

    fn test_pool(capacity_pages: usize) -> Arc<ColdRestoreStagingPool> {
        let transport: Arc<dyn StoreTransport> = Arc::new(TestTransport::new("staging-pool-test"));
        ColdRestoreStagingPool::new(StagingPoolInitParams {
            transport,
            total_bytes: capacity_pages * ALLOC_ALIGNMENT as usize,
        })
        .expect("staging pool should initialize")
    }

    #[test]
    fn allocator_state_partial_span_split_preserves_order_and_coalesces() {
        let mut state = StagingAllocatorState::default();
        let cap = 8 * ALLOC_ALIGNMENT; // 32 KiB

        let s0 = state.allocate(cap, ALLOC_ALIGNMENT).unwrap(); // [0, 4K)
        let s1 = state.allocate(cap, ALLOC_ALIGNMENT).unwrap(); // [4K, 8K)
        let s2 = state.allocate(cap, 3 * ALLOC_ALIGNMENT).unwrap(); // [8K, 20K)
        let s3 = state.allocate(cap, ALLOC_ALIGNMENT).unwrap(); // [20K, 24K)
        let s4 = state.allocate(cap, ALLOC_ALIGNMENT).unwrap(); // [24K, 28K)
        let s5 = state.allocate(cap, ALLOC_ALIGNMENT).unwrap(); // [28K, 32K)
        assert_eq!(state.cursor, cap);

        // Create three disjoint holes: [0, 4K), [8K, 20K), [24K, 28K).
        state.release(s0, ALLOC_ALIGNMENT);
        state.release(s2, 3 * ALLOC_ALIGNMENT);
        state.release(s4, ALLOC_ALIGNMENT);
        assert_eq!(
            state.free_spans,
            vec![
                FreeSpan {
                    offset: 0,
                    length: ALLOC_ALIGNMENT,
                },
                FreeSpan {
                    offset: 2 * ALLOC_ALIGNMENT,
                    length: 3 * ALLOC_ALIGNMENT,
                },
                FreeSpan {
                    offset: 6 * ALLOC_ALIGNMENT,
                    length: ALLOC_ALIGNMENT,
                },
            ]
        );

        // Partial split of the middle 12 KiB span must stay sorted in place.
        let split = state.allocate(cap, 2 * ALLOC_ALIGNMENT).unwrap();
        assert_eq!(split, 2 * ALLOC_ALIGNMENT);
        assert_eq!(
            state.free_spans,
            vec![
                FreeSpan {
                    offset: 0,
                    length: ALLOC_ALIGNMENT,
                },
                FreeSpan {
                    offset: 4 * ALLOC_ALIGNMENT,
                    length: ALLOC_ALIGNMENT,
                },
                FreeSpan {
                    offset: 6 * ALLOC_ALIGNMENT,
                    length: ALLOC_ALIGNMENT,
                },
            ]
        );

        let util = state.utilization(cap);
        assert_eq!(util.cursor, cap);
        assert_eq!(util.free_span_count, 3);
        assert_eq!(util.free_span_bytes, 3 * ALLOC_ALIGNMENT);
        assert_eq!(util.used_bytes, 5 * ALLOC_ALIGNMENT);

        // Zero-length release is a no-op.
        state.release(0, 0);
        assert_eq!(state.free_spans.len(), 3);

        // Releasing all remaining spans coalesces and trims cursor back to 0.
        state.release(s1, ALLOC_ALIGNMENT);
        state.release(split, 2 * ALLOC_ALIGNMENT);
        state.release(s3, ALLOC_ALIGNMENT);
        state.release(s5, ALLOC_ALIGNMENT);
        assert_eq!(state.cursor, 0);
        assert!(state.free_spans.is_empty());
        assert_eq!(state.utilization(cap).used_bytes, 0);
    }

    #[test]
    fn reclaims_tail_free_space_across_cursor_boundary() {
        let pool = test_pool(10); // 40 KiB

        // Advance cursor to 24 KiB, then free everything so the pool is 100% empty.
        let initial = pool
            .try_allocate(6 * ALLOC_ALIGNMENT as usize)
            .expect("24 KiB allocation should succeed");
        drop(initial);

        // Must be able to allocate 32 KiB (> previous cursor 24 KiB and > unallocated tail 16 KiB).
        let large = pool
            .try_allocate(8 * ALLOC_ALIGNMENT as usize)
            .expect("32 KiB allocation must succeed on an empty 40 KiB pool");
        assert_eq!(large.offset, 0);
        drop(large);

        let util = pool.utilization();
        assert_eq!(util.used_bytes, 0);
        assert_eq!(
            util.cursor, 0,
            "releasing the only allocation should trim cursor back to 0"
        );
        assert_eq!(util.free_span_count, 0);

        // Partial tail straddle: keep [0..4 KiB), release [4..16 KiB) and [16..24 KiB),
        // leaving 36 KiB of contiguous free space across the old 24 KiB cursor boundary.
        let keep = pool
            .try_allocate(ALLOC_ALIGNMENT as usize)
            .expect("4 KiB head allocation should succeed");
        let mid = pool
            .try_allocate(3 * ALLOC_ALIGNMENT as usize)
            .expect("12 KiB mid allocation should succeed");
        let tail = pool
            .try_allocate(2 * ALLOC_ALIGNMENT as usize)
            .expect("8 KiB tail allocation should succeed");
        drop(mid);
        drop(tail);

        let spanning = pool.try_allocate(9 * ALLOC_ALIGNMENT as usize).expect(
            "36 KiB allocation must succeed by coalescing freed tail with [cursor..capacity)",
        );
        assert_eq!(spanning.offset, ALLOC_ALIGNMENT);
        drop(spanning);
        drop(keep);

        // Full capacity must be allocatable once drained.
        let full = pool
            .try_allocate(10 * ALLOC_ALIGNMENT as usize)
            .expect("full 40 KiB capacity must be allocatable after all slots return");
        assert_eq!(full.offset, 0);
    }

    #[test]
    fn allocate_blocking_wakes_all_waiters_when_single_release_satisfies_multiple() {
        let pool = test_pool(4); // 16 KiB
        let full = pool
            .try_allocate(4 * ALLOC_ALIGNMENT as usize)
            .expect("initial full allocation should succeed");

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));

        let mut handles = Vec::new();
        for _ in 0..2 {
            let pool = Arc::clone(&pool);
            let done_tx = done_tx.clone();
            let release_rx = Arc::clone(&release_rx);
            handles.push(std::thread::spawn(move || {
                let slot =
                    pool.allocate_blocking(2 * ALLOC_ALIGNMENT as usize, BLOCKING_ALLOC_TIMEOUT);
                let range = slot.as_ref().map(|s| (s.offset, s.alloc_len));
                let _ = done_tx.send(range);
                // Keep the slot pinned until main observes both outcomes, mirroring RDMA reads.
                if slot.is_some() {
                    let _ = release_rx.lock().recv();
                }
                drop(slot);
            }));
        }

        // Wait deterministically until both waiters are parked in space_available.
        pool.wait_for_blocked_waiters(2, WAIT_WATCHDOG);
        drop(full);

        // Both waiters must wake promptly (well before BLOCKING_ALLOC_TIMEOUT).
        let first = done_rx.recv_timeout(WAIT_WATCHDOG);
        let second = done_rx.recv_timeout(WAIT_WATCHDOG);
        drop(release_tx);
        for handle in handles {
            handle.join().expect("waiter thread should not panic");
        }

        let first = first.expect("first 8 KiB waiter should wake promptly after 16 KiB release");
        let second = second.expect(
            "second 8 KiB waiter must wake promptly instead of stalling until timeout (lost wakeup)",
        );
        let mut ranges = vec![
            first.expect("first waiter should acquire slot"),
            second.expect("second waiter should acquire slot"),
        ];
        ranges.sort_by_key(|(offset, _)| *offset);
        assert_eq!(
            ranges,
            vec![
                (0, 2 * ALLOC_ALIGNMENT),
                (2 * ALLOC_ALIGNMENT, 2 * ALLOC_ALIGNMENT),
            ]
        );
    }

    #[test]
    fn allocate_blocking_wakes_smaller_waiter_when_larger_waiter_cannot_fit() {
        let pool = test_pool(8); // 32 KiB
        let small_held = pool
            .try_allocate(2 * ALLOC_ALIGNMENT as usize)
            .expect("8 KiB slot should allocate");
        let big_held = pool
            .try_allocate(6 * ALLOC_ALIGNMENT as usize)
            .expect("24 KiB slot should allocate");

        // Park large waiters first so a single notify_one is consumed by an unsatisfiable waiter.
        let mut large_handles = Vec::new();
        for _ in 0..2 {
            let pool = Arc::clone(&pool);
            large_handles.push(std::thread::spawn(move || {
                pool.allocate_blocking(6 * ALLOC_ALIGNMENT as usize, BLOCKING_ALLOC_TIMEOUT)
                    .map(|slot| slot.offset)
            }));
        }
        pool.wait_for_blocked_waiters(2, WAIT_WATCHDOG);

        // Now park a smaller waiter that CAN fit into the 8 KiB slot once released.
        let (small_tx, small_rx) = std::sync::mpsc::channel();
        let small_pool = Arc::clone(&pool);
        let small_handle = std::thread::spawn(move || {
            let slot =
                small_pool.allocate_blocking(2 * ALLOC_ALIGNMENT as usize, BLOCKING_ALLOC_TIMEOUT);
            let _ = small_tx.send(slot.as_ref().map(|s| s.offset));
            drop(slot);
        });
        pool.wait_for_blocked_waiters(3, WAIT_WATCHDOG);

        // Release only the 8 KiB slot while still holding the 24 KiB slot.
        drop(small_held);

        let small_result = small_rx.recv_timeout(WAIT_WATCHDOG);

        // Release remaining 24 KiB slot so all waiters finish cleanly.
        drop(big_held);
        small_handle.join().expect("small waiter should not panic");
        let large_results: Vec<Option<u64>> = large_handles
            .into_iter()
            .map(|h| h.join().expect("large waiter should not panic"))
            .collect();

        let small_offset = small_result.expect(
            "small 8 KiB waiter must wake promptly even when larger 24 KiB waiters are blocked",
        );
        assert!(
            small_offset.is_some(),
            "small 8 KiB waiter should acquire the freed 8 KiB slot"
        );
        assert!(
            large_results.iter().all(Option::is_some),
            "large waiters should succeed once 24 KiB frees, got {large_results:?}"
        );
    }

    #[test]
    fn allocate_blocking_handles_zero_and_max_timeouts() {
        let pool = test_pool(4); // 16 KiB

        // Duration::ZERO succeeds immediately when capacity is available.
        let first = pool
            .allocate_blocking(ALLOC_ALIGNMENT as usize, Duration::ZERO)
            .expect("zero-timeout allocation should succeed when space is free");
        let rest = pool
            .try_allocate(3 * ALLOC_ALIGNMENT as usize)
            .expect("remaining 12 KiB should allocate");

        // Duration::ZERO returns None immediately when pool is full.
        assert!(pool
            .allocate_blocking(ALLOC_ALIGNMENT as usize, Duration::ZERO)
            .is_none());

        // Duration::MAX must not panic on Instant::checked_add overflow and wakes on release.
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter_pool = Arc::clone(&pool);
        let handle = std::thread::spawn(move || {
            let slot = waiter_pool.allocate_blocking(ALLOC_ALIGNMENT as usize, Duration::MAX);
            let _ = tx.send(slot.as_ref().map(|s| (s.offset, s.alloc_len)));
            drop(slot);
        });
        pool.wait_for_blocked_waiters(1, WAIT_WATCHDOG);

        drop(first);
        let acquired = rx
            .recv_timeout(WAIT_WATCHDOG)
            .expect("Duration::MAX waiter should wake promptly on slot release");
        handle
            .join()
            .expect("Duration::MAX waiter should not panic");
        assert_eq!(acquired, Some((0, ALLOC_ALIGNMENT)));

        drop(rest);
        assert_eq!(pool.utilization().cursor, 0);
    }

    #[test]
    fn checked_alloc_len_rejects_zero_overflow_and_over_capacity() {
        let pool = test_pool(4); // 16 KiB
        let held = pool
            .try_allocate(ALLOC_ALIGNMENT as usize)
            .expect("4 KiB slot should allocate");

        assert_eq!(pool.checked_alloc_len(0), None);
        assert_eq!(pool.checked_alloc_len(usize::MAX), None);
        assert_eq!(pool.checked_alloc_len(pool.capacity as usize + 1), None);
        assert_eq!(pool.checked_alloc_len(1), Some(ALLOC_ALIGNMENT));
        assert_eq!(
            pool.checked_alloc_len(pool.capacity as usize),
            Some(pool.capacity)
        );

        assert!(pool.try_allocate(0).is_none());
        assert!(pool.allocate_blocking(0, Duration::ZERO).is_none());
        assert!(pool.try_allocate(usize::MAX).is_none());
        assert!(pool.allocate_blocking(usize::MAX, Duration::ZERO).is_none());

        let util = pool.utilization();
        assert_eq!(util.free_span_count, 0);
        assert_eq!(util.used_bytes, ALLOC_ALIGNMENT);
        drop(held);
    }

    #[test]
    fn concurrent_alloc_release_preserves_disjoint_ranges_and_reclaims_full_capacity() {
        let pool = test_pool(16); // 64 KiB
        let live_ranges: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
        let sizes = [
            ALLOC_ALIGNMENT as usize,
            2 * ALLOC_ALIGNMENT as usize,
            3 * ALLOC_ALIGNMENT as usize,
            4 * ALLOC_ALIGNMENT as usize,
        ];

        let mut handles = Vec::new();
        for tid in 0..8usize {
            let pool = Arc::clone(&pool);
            let live_ranges = Arc::clone(&live_ranges);
            handles.push(std::thread::spawn(move || {
                for iter in 0..25usize {
                    let needed = sizes[(tid + iter) % sizes.len()];
                    let slot = pool
                        .allocate_blocking(needed, WAIT_WATCHDOG)
                        .expect("concurrent blocking allocation should succeed");
                    let range = (slot.offset, slot.alloc_len);
                    {
                        let mut ranges = live_ranges.lock();
                        for &(other_off, other_len) in ranges.iter() {
                            let overlaps = range.0 < other_off + other_len
                                && other_off < range.0 + range.1;
                            assert!(
                                !overlaps,
                                "overlapping live staging slots: {range:?} vs ({other_off}, {other_len})"
                            );
                        }
                        ranges.push(range);
                    }

                    // Write and verify unique pattern to ensure no memory overlap.
                    let pattern = ((tid * 31 + iter) & 0xff) as u8;
                    unsafe {
                        let slice = std::slice::from_raw_parts_mut(slot.addr, slot.len);
                        slice.fill(pattern);
                        std::thread::yield_now();
                        assert!(slice.iter().all(|&b| b == pattern));
                    }

                    let util = pool.utilization();
                    assert_eq!(
                        util.used_bytes + util.free_span_bytes,
                        util.cursor,
                        "utilization snapshot must be internally consistent: {util:?}"
                    );
                    assert!(util.cursor <= util.capacity);

                    {
                        let mut ranges = live_ranges.lock();
                        let pos = ranges
                            .iter()
                            .position(|r| *r == range)
                            .expect("live range must exist");
                        ranges.swap_remove(pos);
                    }
                    drop(slot);
                }
            }));
        }

        for handle in handles {
            handle.join().expect("worker thread should not panic");
        }

        let util = pool.utilization();
        assert_eq!(util.used_bytes, 0);
        assert_eq!(util.free_span_bytes, 0);
        assert_eq!(util.free_span_count, 0);
        assert_eq!(util.cursor, 0);

        let full = pool
            .try_allocate(16 * ALLOC_ALIGNMENT as usize)
            .expect("full 64 KiB capacity must be reusable after concurrent workload");
        assert_eq!(full.offset, 0);
    }
}
